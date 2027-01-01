pub use crate::holder_lifecycle::AsyncHolderSpawnError;
use {
    crate::{
        acp::{
            AcpTranscriptTranslator, AcpTranslatorError,
            codec::{
                AcpCodecError, AcpJsonRpcDecoder, IncomingAcpMessage, IncomingAcpResponse,
                build_auto_permission_response, encode_cancel_notification, encode_error_response,
                encode_initialize_request, encode_new_session_request, encode_permission_response,
                encode_prompt_request, parse_initialize_response, parse_new_session_response,
                parse_prompt_response,
            },
            flow::{
                AcpHolderCommand, AcpHolderEvent, AcpHolderHello, AcpHolderRequestId,
                decode_acp_holder_command, encode_acp_holder_event,
            },
        },
        cli::SPEC_JSON_FLAG,
        error::DaemonError,
        fd_util::{set_cloexec_and_nonblocking, set_fd_cloexec},
        holder_ipc::FrameDecoder,
        holder_lifecycle::{
            cleanup_bound_socket_if_same_inode, detach_stdio_to_dev_null,
            escalate_session_sigterm_then_sigkill,
        },
        store::{HolderPid, current_utc_timestamp},
        transport::{bind_private_unix_listener, verify_peer_uid_value},
    },
    agent_client_protocol_schema::v1::{Error as AcpRpcError, RequestId as AcpRequestId},
    atc_protocol::{
        ActivityStatus, HarnessKind, PromptBlock, RpcError, RpcErrorCode, TabId, UtcTimestamp,
    },
    core::time::Duration,
    nix::{
        errno::Errno,
        unistd::{Pid, getsid, setsid},
    },
    serde::{Deserialize, Serialize},
    std::{
        collections::VecDeque,
        fs,
        io::Write,
        os::unix::{
            fs::MetadataExt,
            process::{CommandExt, ExitStatusExt},
        },
        path::{Path, PathBuf},
        process::{Command, ExitStatus, Stdio},
        sync::{Arc, Mutex},
    },
    tokio::{
        io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader as TokioBufReader},
        net::{
            UnixListener as TokioUnixListener, UnixStream as TokioUnixStream, unix::OwnedReadHalf,
        },
        process::{
            Child as TokioChild, ChildStderr, ChildStdin, ChildStdout, Command as TokioCommand,
        },
        signal::unix::{SignalKind, signal as unix_signal},
        sync::{
            mpsc::{self, error::TrySendError},
            watch,
        },
        task::JoinHandle,
    },
};

/// Default timeout (`30` seconds) for ACP startup handshake (`initialize` + `session/new`).
pub const DEFAULT_ACP_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);

/// Default `2`-second grace window after `SIGTERM` before escalating to `SIGKILL`
/// (`docs/spec.md` Section `3.4`).
pub const DEFAULT_ACP_SHUTDOWN_GRACE_TIMEOUT: Duration = Duration::from_secs(2);

/// Default upper bound waiting for a newly spawned `atcd acp-holder` subprocess to complete
/// harness spawn, ACP `initialize`, and ACP `session/new` and emit its readiness JSON line.
pub const DEFAULT_ACP_HOLDER_READINESS_TIMEOUT: Duration = Duration::from_secs(35);

/// Default capacity (`64` KiB) of the bounded diagnostic `stderr` ring buffer drained continuously
/// from the ACP harness subprocess.
pub const MAX_STDERR_RING_BYTES: usize = 64 * 1024;

const STDERR_EXCERPT_MAX_BYTES: usize = 2_048;
const STDERR_READ_BUF_LEN: usize = 4_096;
const STDERR_DRAIN_WAIT_ON_STARTUP_FAILURE: Duration = Duration::from_millis(100);
const HARNESS_READ_BUF_LEN: usize = 16_384;
const COORD_READ_BUF_LEN: usize = 16_384;
const COORDINATOR_OUTBOUND_QUEUE_CAPACITY: usize = 256;
const COORDINATOR_WRITE_TIMEOUT: Duration = Duration::from_secs(5);
const COORDINATOR_EOF_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);
const HARNESS_STDIN_WRITE_TIMEOUT: Duration = Duration::from_secs(5);
const SHUTDOWN_CANCEL_WRITE_TIMEOUT: Duration = Duration::from_millis(250);
const HARNESS_EXIT_WAIT_AFTER_EOF_TIMEOUT: Duration = Duration::from_secs(2);
const HARNESS_STDOUT_DRAIN_AFTER_EXIT_TIMEOUT: Duration = Duration::from_millis(250);
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(50);

/// Bounded byte ring buffer retaining the most recent diagnostic `stderr` bytes from an ACP harness.
///
/// Continuously draining `stderr` into this ring guarantees the harness subprocess can never
/// deadlock on a full OS pipe buffer while bounding memory usage strictly to `capacity`.
#[derive(Clone, Debug)]
pub struct BoundedStderrRing {
    buf: VecDeque<u8>,
    capacity: usize,
    truncated: bool,
    total_bytes_observed: u64,
}

impl BoundedStderrRing {
    /// Creates a ring retaining at most `capacity` most recent bytes.
    pub fn new(capacity: usize) -> Self {
        Self {
            buf: VecDeque::with_capacity(capacity.min(4_096)),
            capacity,
            truncated: false,
            total_bytes_observed: 0,
        }
    }

    pub const fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn len(&self) -> usize {
        self.buf.len()
    }

    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    pub const fn was_truncated(&self) -> bool {
        self.truncated
    }

    pub const fn total_bytes_observed(&self) -> u64 {
        self.total_bytes_observed
    }

    /// Appends `bytes`, evicting oldest bytes when total retained bytes would exceed `capacity`.
    pub fn push(&mut self, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        self.total_bytes_observed = self
            .total_bytes_observed
            .saturating_add(u64::try_from(bytes.len()).unwrap_or(u64::MAX));

        if self.capacity == 0 {
            self.truncated = true;
            return;
        }

        if bytes.len() >= self.capacity {
            if !self.buf.is_empty() || bytes.len() > self.capacity {
                self.truncated = true;
            }
            self.buf.clear();
            self.buf.extend(&bytes[bytes.len() - self.capacity..]);
            return;
        }

        let overflow = self
            .buf
            .len()
            .saturating_add(bytes.len())
            .saturating_sub(self.capacity);
        if overflow > 0 {
            self.buf.drain(..overflow);
            self.truncated = true;
        }
        self.buf.extend(bytes);
    }

    /// Returns the entire currently retained ring contents as lossy UTF-8.
    pub fn snapshot_lossy(&self) -> String {
        let mut raw = Vec::with_capacity(self.buf.len());
        let (front, back) = self.buf.as_slices();
        raw.extend_from_slice(front);
        raw.extend_from_slice(back);
        String::from_utf8_lossy(&raw).into_owned()
    }

    /// Returns at most the last `max_bytes` currently retained bytes as lossy UTF-8.
    pub fn tail_lossy(&self, max_bytes: usize) -> String {
        if max_bytes == 0 || self.buf.is_empty() {
            return String::new();
        }
        let take_len = self.buf.len().min(max_bytes);
        let skip = self.buf.len() - take_len;
        let mut raw = Vec::with_capacity(take_len);
        let (front, back) = self.buf.as_slices();
        if skip < front.len() {
            raw.extend_from_slice(&front[skip..]);
            raw.extend_from_slice(back);
        } else {
            raw.extend_from_slice(&back[skip - front.len()..]);
        }
        String::from_utf8_lossy(&raw).into_owned()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct AcpChildExecSpec {
    program: PathBuf,
    args: Vec<String>,
}

/// Launch specification passed to a detached `atcd acp-holder` subprocess.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AcpHolderLaunchSpec {
    pub tab_id: TabId,
    pub harness: HarnessKind,
    pub workspace_dir: PathBuf,
    pub holder_socket_path: PathBuf,
    pub program: PathBuf,
    pub args: Vec<String>,
    pub handshake_timeout_ms: u64,
    pub shutdown_grace_ms: u64,
}

impl AcpHolderLaunchSpec {
    /// Constructs a production `AcpHolderLaunchSpec` using default `30`-second handshake and
    /// `2`-second shutdown grace timeouts.
    pub fn new(
        tab_id: TabId,
        harness: HarnessKind,
        workspace_dir: PathBuf,
        holder_socket_path: PathBuf,
        program: PathBuf,
        args: Vec<String>,
    ) -> Self {
        Self {
            tab_id,
            harness,
            workspace_dir,
            holder_socket_path,
            program,
            args,
            handshake_timeout_ms: u64::try_from(DEFAULT_ACP_HANDSHAKE_TIMEOUT.as_millis())
                .unwrap_or(30_000),
            shutdown_grace_ms: u64::try_from(DEFAULT_ACP_SHUTDOWN_GRACE_TIMEOUT.as_millis())
                .unwrap_or(2_000),
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct AcpStartupReadinessLine {
    ok: bool,
    holder_pid: Option<i32>,
    harness_pid: Option<u32>,
    acp_session_id: Option<String>,
    error: Option<String>,
}

/// Async handle returned by [`spawn_acp_holder_async`] pairing the validated [`HolderPid`],
/// harness session PID (`PID == PGID == SID`), initial ACP `sessionId`, and [`tokio::process::Child`].
#[derive(Debug)]
pub struct AsyncSpawnedAcpHolder {
    pub holder_pid: HolderPid,
    pub harness_pid: u32,
    pub acp_session_id: String,
    pub child: TokioChild,
}

/// Spawns a detached `atcd acp-holder` subprocess asynchronously via `tokio::process::Command`
/// and awaits its startup readiness JSON line (emitted strictly after harness spawn, ACP
/// `initialize`, and ACP `session/new` succeed), bounded by `readiness_timeout` and interruptible
/// immediately when `shutdown_rx` signals `true`.
///
/// On error, timeout, or cancellation, returns `Err(Box<AsyncHolderSpawnError>)` preserving
/// ownership of `child` and `spawned_pid` so callers can resume, terminate, and reap it cleanly.
pub async fn spawn_acp_holder_async(
    atcd_executable: &Path,
    spec: &AcpHolderLaunchSpec,
    readiness_timeout: Duration,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<AsyncSpawnedAcpHolder, Box<AsyncHolderSpawnError>> {
    if *shutdown_rx.borrow() {
        return Err(Box::new(AsyncHolderSpawnError {
            error: DaemonError::HolderStartupFailed {
                tab_id: spec.tab_id,
                detail: "daemon is shutting down".to_owned(),
            },
            spawned_pid: None,
            child: None,
        }));
    }

    let spec_json = serde_json::to_string(spec).map_err(|source| {
        Box::new(AsyncHolderSpawnError {
            error: DaemonError::Json {
                context: "serializing AcpHolderLaunchSpec",
                source,
            },
            spawned_pid: None,
            child: None,
        })
    })?;

    let mut cmd = TokioCommand::new(atcd_executable);
    cmd.args(["acp-holder", SPEC_JSON_FLAG, &spec_json])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());

    let mut child = cmd.spawn().map_err(|source| {
        Box::new(AsyncHolderSpawnError {
            error: DaemonError::HolderStartupFailed {
                tab_id: spec.tab_id,
                detail: format!("failed to spawn acp-holder process: {source}"),
            },
            spawned_pid: None,
            child: None,
        })
    })?;

    let spawned_pid = child
        .id()
        .and_then(|raw| i32::try_from(raw).ok())
        .and_then(|raw| HolderPid::try_new(raw).ok());

    let Some(stdout) = child.stdout.take() else {
        return Err(Box::new(AsyncHolderSpawnError {
            error: DaemonError::HolderStartupFailed {
                tab_id: spec.tab_id,
                detail: "missing piped stdout on spawned acp-holder".to_owned(),
            },
            spawned_pid,
            child: Some(child),
        }));
    };

    let mut reader = TokioBufReader::new(stdout);
    let deadline = tokio::time::Instant::now() + readiness_timeout;
    let mut json_line: Option<String> = None;
    let mut line_buf = String::new();

    for _ in 0..16 {
        line_buf.clear();
        let read_step = tokio::select! {
            biased;
            _ = shutdown_rx.wait_for(|&stopped| stopped) => {
                drop(reader);
                return Err(Box::new(AsyncHolderSpawnError {
                    error: DaemonError::HolderStartupFailed {
                        tab_id: spec.tab_id,
                        detail: "daemon is shutting down".to_owned(),
                    },
                    spawned_pid,
                    child: Some(child),
                }));
            }
            res = tokio::time::timeout_at(deadline, reader.read_line(&mut line_buf)) => res,
        };

        match read_step {
            Ok(Ok(0)) => break,
            Ok(Ok(_)) => {
                let trimmed = line_buf.trim();
                if trimmed.starts_with('{') {
                    json_line = Some(trimmed.to_owned());
                    break;
                }
            },
            Ok(Err(source)) => {
                drop(reader);
                return Err(Box::new(AsyncHolderSpawnError {
                    error: DaemonError::HolderStartupFailed {
                        tab_id: spec.tab_id,
                        detail: format!("reading acp-holder readiness pipe failed: {source}"),
                    },
                    spawned_pid,
                    child: Some(child),
                }));
            },
            Err(_) => {
                drop(reader);
                return Err(Box::new(AsyncHolderSpawnError {
                    error: DaemonError::HolderStartupFailed {
                        tab_id: spec.tab_id,
                        detail: format!(
                            "timed out waiting {} ms for acp-holder startup readiness handshake",
                            readiness_timeout.as_millis()
                        ),
                    },
                    spawned_pid,
                    child: Some(child),
                }));
            },
        }
    }
    drop(reader);

    let Some(trimmed_json) = json_line else {
        return Err(Box::new(AsyncHolderSpawnError {
            error: DaemonError::HolderStartupFailed {
                tab_id: spec.tab_id,
                detail: "acp-holder exited before readiness handshake".to_owned(),
            },
            spawned_pid,
            child: Some(child),
        }));
    };

    let parsed: AcpStartupReadinessLine = match serde_json::from_str(&trimmed_json) {
        Ok(parsed) => parsed,
        Err(source) => {
            return Err(Box::new(AsyncHolderSpawnError {
                error: DaemonError::HolderStartupFailed {
                    tab_id: spec.tab_id,
                    detail: format!("invalid acp-holder readiness JSON '{trimmed_json}': {source}"),
                },
                spawned_pid,
                child: Some(child),
            }));
        },
    };

    if !parsed.ok {
        return Err(Box::new(AsyncHolderSpawnError {
            error: DaemonError::HolderStartupFailed {
                tab_id: spec.tab_id,
                detail: parsed
                    .error
                    .unwrap_or_else(|| "unknown acp-holder startup error".to_owned()),
            },
            spawned_pid,
            child: Some(child),
        }));
    }

    let Some(raw_pid) = parsed.holder_pid else {
        return Err(Box::new(AsyncHolderSpawnError {
            error: DaemonError::HolderStartupFailed {
                tab_id: spec.tab_id,
                detail: "acp-holder readiness handshake omitted holder_pid".to_owned(),
            },
            spawned_pid,
            child: Some(child),
        }));
    };
    let holder_pid = match HolderPid::try_new(raw_pid) {
        Ok(pid) => pid,
        Err(error) => {
            return Err(Box::new(AsyncHolderSpawnError {
                error,
                spawned_pid,
                child: Some(child),
            }));
        },
    };

    let Some(harness_pid) = parsed.harness_pid else {
        return Err(Box::new(AsyncHolderSpawnError {
            error: DaemonError::HolderStartupFailed {
                tab_id: spec.tab_id,
                detail: "acp-holder readiness handshake omitted harness_pid".to_owned(),
            },
            spawned_pid,
            child: Some(child),
        }));
    };

    let Some(acp_session_id) = parsed.acp_session_id.filter(|id| !id.is_empty()) else {
        return Err(Box::new(AsyncHolderSpawnError {
            error: DaemonError::HolderStartupFailed {
                tab_id: spec.tab_id,
                detail: "acp-holder readiness handshake omitted acp_session_id".to_owned(),
            },
            spawned_pid,
            child: Some(child),
        }));
    };

    Ok(AsyncSpawnedAcpHolder {
        holder_pid,
        harness_pid,
        acp_session_id,
        child,
    })
}

/// Entrypoint invoked by `atcd acp-child-exec --spec-json <JSON>` inside the harness process.
///
/// Establishes a dedicated POSIX session (`setsid()`, yielding `PID == PGID == SID`) for the
/// harness and every child shell, build tool, or local MCP server it spawns, then `exec`s the
/// harness executable in-place under `#![forbid(unsafe_code)]`.
pub fn run_acp_child_exec_from_json(spec_json: &str) -> Result<(), DaemonError> {
    let exec_spec: AcpChildExecSpec =
        serde_json::from_str(spec_json).map_err(|source| DaemonError::Json {
            context: "parsing AcpChildExecSpec JSON",
            source,
        })?;

    setsid().map_err(|source| DaemonError::Nix {
        context: "creating ACP harness POSIX session via setsid",
        source,
    })?;

    let mut cmd = Command::new(&exec_spec.program);
    cmd.args(&exec_spec.args);

    let source = cmd.exec();
    Err(DaemonError::PathIo {
        context: "execing ACP harness inside acp-child-exec",
        path: exec_spec.program,
        source,
    })
}

/// Parses `--spec-json` and executes the detached `acp-holder` lifecycle.
pub fn run_acp_holder_from_spec_json(spec_json: &str) -> Result<(), DaemonError> {
    let spec: AcpHolderLaunchSpec =
        serde_json::from_str(spec_json).map_err(|source| DaemonError::Json {
            context: "parsing acp-holder --spec-json argument",
            source,
        })?;
    run_acp_holder_process(spec)
}

/// Executes the full detached `acp-holder` lifecycle on a dedicated single-threaded `tokio`
/// runtime, emitting its startup readiness JSON line strictly after `initialize` and `session/new`
/// succeed, detaching standard streams to `/dev/null`, and serving `holders/<tab_id>.sock`.
pub fn run_acp_holder_process(spec: AcpHolderLaunchSpec) -> Result<(), DaemonError> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|source| DaemonError::Io {
            context: "building tokio runtime for acp-holder",
            source,
        })?;
    runtime.block_on(run_acp_holder_async(spec))
}

async fn run_acp_holder_async(spec: AcpHolderLaunchSpec) -> Result<(), DaemonError> {
    let mut sigterm = unix_signal(SignalKind::terminate()).map_err(|source| DaemonError::Io {
        context: "registering SIGTERM handler in acp-holder",
        source,
    })?;
    let mut sigint = unix_signal(SignalKind::interrupt()).map_err(|source| DaemonError::Io {
        context: "registering SIGINT handler in acp-holder",
        source,
    })?;

    match InitializedAcpHolder::initialize(spec, &mut sigterm, &mut sigint).await {
        Ok(mut holder) => {
            let ready = AcpStartupReadinessLine {
                ok: true,
                holder_pid: Some(holder.holder_pid),
                harness_pid: Some(holder.harness_pid),
                acp_session_id: Some(holder.acp_session_id.clone()),
                error: None,
            };
            if let Err(err) = write_readiness_and_detach_stdio(&ready) {
                holder.perform_shutdown_with_grace(Duration::ZERO).await;
                return Err(err);
            }
            holder.run_event_loop(&mut sigterm, &mut sigint).await
        },
        Err(err) => {
            let error_msg = match &err {
                DaemonError::HolderStartupFailed { detail, .. } => detail.clone(),
                other => other.to_string(),
            };
            let failed = AcpStartupReadinessLine {
                ok: false,
                holder_pid: None,
                harness_pid: None,
                acp_session_id: None,
                error: Some(error_msg),
            };
            if let Err(write_err) = write_readiness_line(&failed) {
                tracing::debug!(%write_err, "failed to write acp-holder startup failure line");
            }
            Err(err)
        },
    }
}

fn write_readiness_line(msg: &AcpStartupReadinessLine) -> Result<(), DaemonError> {
    let mut line = serde_json::to_vec(msg).map_err(|source| DaemonError::Json {
        context: "serializing acp-holder readiness handshake",
        source,
    })?;
    line.push(b'\n');
    let mut stdout = std::io::stdout().lock();
    stdout.write_all(&line).map_err(|source| DaemonError::Io {
        context: "writing acp-holder readiness line",
        source,
    })?;
    stdout.flush().map_err(|source| DaemonError::Io {
        context: "flushing acp-holder readiness line",
        source,
    })
}

fn write_readiness_and_detach_stdio(msg: &AcpStartupReadinessLine) -> Result<(), DaemonError> {
    write_readiness_line(msg)?;
    detach_stdio_to_dev_null()
}

/// RAII cleanup guard unlinking the bound Unix socket inode if initialization aborts early.
struct BoundSocketGuard {
    path: PathBuf,
    identity: (u64, u64),
    armed: bool,
}

impl BoundSocketGuard {
    const fn new(path: PathBuf, identity: (u64, u64)) -> Self {
        Self {
            path,
            identity,
            armed: true,
        }
    }

    const fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for BoundSocketGuard {
    fn drop(&mut self) {
        if self.armed {
            cleanup_bound_socket_if_same_inode(&self.path, self.identity);
        }
    }
}

struct CoordinatorConn {
    reader: OwnedReadHalf,
    decoder: FrameDecoder,
    scratch: Vec<u8>,
    writer_tx: Option<mpsc::Sender<Vec<u8>>>,
    writer_task: Option<JoinHandle<()>>,
}

struct InitializedAcpHolder {
    spec: AcpHolderLaunchSpec,
    holder_pid: i32,
    harness_pid: u32,
    /// Active POSIX session ID (`PID == PGID == SID`) of the harness subprocess. Cleared to
    /// `None` as soon as the harness session has been terminated and reaped so later `Shutdown`
    /// never signals an OS-reused PID.
    harness_session_pid: Option<Pid>,
    acp_session_id: String,
    listener: TokioUnixListener,
    bound_socket_identity: (u64, u64),
    harness_child: Option<TokioChild>,
    harness_stdin: Option<ChildStdin>,
    harness_stdout: Option<ChildStdout>,
    decoder: AcpJsonRpcDecoder,
    stderr_ring: Arc<Mutex<BoundedStderrRing>>,
    stderr_task: Option<JoinHandle<()>>,
    translator: AcpTranscriptTranslator,
    next_rpc_id: i64,
    in_flight_prompt_id: Option<AcpRequestId>,
    harness_exited: bool,
    stream_broken: bool,
    last_timestamp: UtcTimestamp,
    coordinator: Option<CoordinatorConn>,
    draining_writer: Option<JoinHandle<()>>,
}

impl Drop for InitializedAcpHolder {
    fn drop(&mut self) {
        if let Some(task) = self.draining_writer.take() {
            task.abort();
        }
        cleanup_bound_socket_if_same_inode(
            &self.spec.holder_socket_path,
            self.bound_socket_identity,
        );
    }
}

impl InitializedAcpHolder {
    async fn initialize(
        spec: AcpHolderLaunchSpec,
        sigterm: &mut tokio::signal::unix::Signal,
        sigint: &mut tokio::signal::unix::Signal,
    ) -> Result<Self, DaemonError> {
        if !spec.workspace_dir.is_absolute() || !spec.workspace_dir.is_dir() {
            return Err(DaemonError::InvalidConfig {
                reason: format!(
                    "workspace directory '{}' does not exist or is not an absolute directory",
                    spec.workspace_dir.display()
                ),
            });
        }

        let initial_timestamp = current_utc_timestamp()?;

        // Detach into a dedicated POSIX session (`setsid()`), tolerating `EPERM` when already leader.
        match setsid() {
            Ok(_) => {},
            Err(Errno::EPERM) if getsid(None) == Ok(Pid::this()) => {},
            Err(source) => {
                return Err(DaemonError::Nix {
                    context: "creating detached acp-holder POSIX session via setsid",
                    source,
                });
            },
        }

        let std_listener = bind_private_unix_listener(&spec.holder_socket_path)?;
        let sock_meta = fs::symlink_metadata(&spec.holder_socket_path).map_err(|source| {
            DaemonError::PathIo {
                context: "reading bound acp-holder socket inode identity",
                path: spec.holder_socket_path.clone(),
                source,
            }
        })?;
        let bound_socket_identity = (sock_meta.dev(), sock_meta.ino());
        let mut socket_guard =
            BoundSocketGuard::new(spec.holder_socket_path.clone(), bound_socket_identity);

        // Configure `FD_CLOEXEC` and `O_NONBLOCK` BEFORE spawning the harness subprocess so the
        // harness never inherits `holders/<tab_id>.sock`.
        set_cloexec_and_nonblocking(&std_listener)?;
        let listener =
            TokioUnixListener::from_std(std_listener).map_err(|source| DaemonError::PathIo {
                context: "converting acp-holder Unix listener to tokio",
                path: spec.holder_socket_path.clone(),
                source,
            })?;

        let child_exec_json = serde_json::to_string(&AcpChildExecSpec {
            program: spec.program.clone(),
            args: spec.args.clone(),
        })
        .map_err(|source| DaemonError::Json {
            context: "serializing AcpChildExecSpec",
            source,
        })?;

        let self_exe = std::env::current_exe().map_err(|source| DaemonError::Io {
            context: "resolving current atcd executable for acp-child-exec",
            source,
        })?;

        let mut cmd = TokioCommand::new(&self_exe);
        cmd.args(["acp-child-exec", SPEC_JSON_FLAG, &child_exec_json])
            .current_dir(&spec.workspace_dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        let mut harness_child = cmd.spawn().map_err(|source| DaemonError::PathIo {
            context: "spawning ACP harness trampoline in acp-holder",
            path: spec.program.clone(),
            source,
        })?;

        let Some(harness_pid) = harness_child.id() else {
            if let Err(err) = harness_child.wait().await {
                tracing::debug!(%err, "failed to reap exited ACP harness during startup");
            }
            return Err(DaemonError::HolderStartupFailed {
                tab_id: spec.tab_id,
                detail: "spawned ACP harness exited before PID could be read".to_owned(),
            });
        };
        let harness_pid_i32 =
            i32::try_from(harness_pid).map_err(|_| DaemonError::InvalidHolderPid {
                raw: i64::from(harness_pid),
            })?;
        let harness_session_pid = Pid::from_raw(harness_pid_i32);

        let Some(mut harness_stdin) = harness_child.stdin.take() else {
            terminate_and_reap_harness_child(
                harness_session_pid,
                Some(harness_child),
                Duration::ZERO,
            )
            .await;
            return Err(DaemonError::HolderStartupFailed {
                tab_id: spec.tab_id,
                detail: "missing piped stdin on spawned ACP harness".to_owned(),
            });
        };
        let Some(mut harness_stdout) = harness_child.stdout.take() else {
            drop(harness_stdin);
            terminate_and_reap_harness_child(
                harness_session_pid,
                Some(harness_child),
                Duration::ZERO,
            )
            .await;
            return Err(DaemonError::HolderStartupFailed {
                tab_id: spec.tab_id,
                detail: "missing piped stdout on spawned ACP harness".to_owned(),
            });
        };
        let Some(harness_stderr) = harness_child.stderr.take() else {
            drop(harness_stdin);
            drop(harness_stdout);
            terminate_and_reap_harness_child(
                harness_session_pid,
                Some(harness_child),
                Duration::ZERO,
            )
            .await;
            return Err(DaemonError::HolderStartupFailed {
                tab_id: spec.tab_id,
                detail: "missing piped stderr on spawned ACP harness".to_owned(),
            });
        };

        let stderr_ring = Arc::new(Mutex::new(BoundedStderrRing::new(MAX_STDERR_RING_BYTES)));
        let stderr_task = spawn_stderr_drainer(harness_stderr, Arc::clone(&stderr_ring));

        let mut decoder = AcpJsonRpcDecoder::new();
        let mut next_rpc_id = 1_i64;
        let handshake_timeout = Duration::from_millis(spec.handshake_timeout_ms);

        let handshake_result = tokio::select! {
            biased;
            _ = sigterm.recv() => Err("received SIGTERM during ACP startup handshake".to_owned()),
            _ = sigint.recv() => Err("received SIGINT during ACP startup handshake".to_owned()),
            res = perform_acp_startup_handshake(
                &spec.workspace_dir,
                handshake_timeout,
                &mut harness_stdin,
                &mut harness_stdout,
                &mut decoder,
                &mut next_rpc_id,
            ) => res,
        };

        let acp_session_id = match handshake_result {
            Ok(session_id) => session_id,
            Err(reason) => {
                drop(harness_stdin);
                drop(harness_stdout);
                terminate_and_reap_harness_child(
                    harness_session_pid,
                    Some(harness_child),
                    Duration::ZERO,
                )
                .await;
                let stderr_excerpt =
                    drain_stderr_for_startup_error(stderr_task, &stderr_ring).await;
                let detail = if stderr_excerpt.is_empty() {
                    reason
                } else {
                    format!("{reason} (stderr: {stderr_excerpt})")
                };
                return Err(DaemonError::HolderStartupFailed {
                    tab_id: spec.tab_id,
                    detail,
                });
            },
        };

        socket_guard.disarm();

        Ok(Self {
            translator: AcpTranscriptTranslator::new(spec.tab_id),
            spec,
            holder_pid: Pid::this().as_raw(),
            harness_pid,
            harness_session_pid: Some(harness_session_pid),
            acp_session_id,
            listener,
            bound_socket_identity,
            harness_child: Some(harness_child),
            harness_stdin: Some(harness_stdin),
            harness_stdout: Some(harness_stdout),
            decoder,
            stderr_ring,
            stderr_task: Some(stderr_task),
            next_rpc_id,
            in_flight_prompt_id: None,
            harness_exited: false,
            stream_broken: false,
            last_timestamp: initial_timestamp,
            coordinator: None,
            draining_writer: None,
        })
    }

    async fn run_event_loop(
        &mut self,
        sigterm: &mut tokio::signal::unix::Signal,
        sigint: &mut tokio::signal::unix::Signal,
    ) -> Result<(), DaemonError> {
        let mut harness_read_buf = vec![0_u8; HARNESS_READ_BUF_LEN];
        let expected_uid = nix::unistd::Uid::effective().as_raw();

        // Drain any messages coalesced in the final `stdout` read of the startup handshake.
        self.drain_decoded_harness_messages().await;

        loop {
            let shutdown_requested = tokio::select! {
                _ = sigterm.recv() => true,
                _ = sigint.recv() => true,
                accept_res = self.listener.accept() => {
                    match accept_res {
                        Ok((stream, _)) => {
                            self.handle_accepted_coordinator(stream, expected_uid);
                        },
                        Err(err) => {
                            tracing::debug!(%err, "acp-holder Unix listener accept error");
                            tokio::time::sleep(ACCEPT_ERROR_BACKOFF).await;
                        },
                    }
                    false
                }
                coord_res = read_coordinator_opt(&mut self.coordinator) => {
                    self.handle_coordinator_read(coord_res).await
                }
                stdout_res = read_harness_stdout_opt(&mut self.harness_stdout, &mut harness_read_buf) => {
                    match stdout_res {
                        Ok(0) => {
                            self.handle_harness_stdout_closed().await;
                        },
                        Ok(n) => {
                            self.process_harness_stdout_chunk(&harness_read_buf[..n]).await;
                        },
                        Err(err) => {
                            tracing::debug!(%err, "reading ACP harness stdout failed");
                            self.handle_harness_stdout_closed().await;
                        },
                    }
                    false
                }
                wait_res = wait_harness_child_opt(&mut self.harness_child) => {
                    match wait_res {
                        Ok(status) => {
                            self.handle_harness_child_exited(status, &mut harness_read_buf).await;
                        },
                        Err(err) => {
                            tracing::debug!(%err, "waiting for ACP harness child failed");
                            self.harness_child = None;
                            self.handle_harness_stdout_closed().await;
                        },
                    }
                    false
                }
            };

            if shutdown_requested {
                self.perform_graceful_shutdown().await;
                return Ok(());
            }
        }
    }

    fn alloc_rpc_id(&mut self) -> i64 {
        let id = self.next_rpc_id;
        self.next_rpc_id = self.next_rpc_id.saturating_add(1);
        id
    }

    fn now_utc(&mut self) -> UtcTimestamp {
        if let Ok(ts) = current_utc_timestamp() {
            self.last_timestamp = ts.clone();
            ts
        } else {
            self.last_timestamp.clone()
        }
    }

    fn handle_accepted_coordinator(&mut self, stream: TokioUnixStream, expected_uid: u32) {
        if let Err(err) = set_fd_cloexec(&stream) {
            tracing::debug!(%err, "failed to set FD_CLOEXEC on accepted coordinator stream");
            return;
        }
        match stream.peer_cred() {
            Ok(cred) => {
                if let Err(err) = verify_peer_uid_value(expected_uid, cred.uid()) {
                    tracing::warn!(%err, "rejected acp-holder peer with mismatched UID");
                    return;
                }
            },
            Err(err) => {
                tracing::debug!(%err, "failed to inspect acp-holder peer credentials");
                return;
            },
        }

        // Replace any previous coordinator connection cleanly.
        self.disconnect_coordinator(true);

        let (read_half, mut write_half) = stream.into_split();
        let (writer_tx, mut writer_rx) =
            mpsc::channel::<Vec<u8>>(COORDINATOR_OUTBOUND_QUEUE_CAPACITY);

        let hello = AcpHolderEvent::Hello(AcpHolderHello {
            tab_id: self.spec.tab_id,
            harness: self.spec.harness,
            holder_pid: self.holder_pid,
            harness_pid: self.harness_pid,
            acp_session_id: self.acp_session_id.clone(),
            snapshot: self.translator.snapshot().clone(),
            harness_exited: self.harness_exited,
        });

        match encode_acp_holder_event(&hello) {
            Ok(frame) => {
                if let Err(err) = writer_tx.try_send(frame) {
                    tracing::warn!(%err, "failed to enqueue AcpHolderEvent::Hello");
                    return;
                }
            },
            Err(err) => {
                tracing::warn!(%err, "failed to encode AcpHolderEvent::Hello");
                return;
            },
        }

        let writer_task = tokio::spawn(async move {
            while let Some(frame) = writer_rx.recv().await {
                match tokio::time::timeout(COORDINATOR_WRITE_TIMEOUT, write_half.write_all(&frame))
                    .await
                {
                    Ok(Ok(())) => {},
                    Ok(Err(err)) => {
                        tracing::debug!(%err, "acp-holder coordinator writer stopped on write error");
                        break;
                    },
                    Err(_) => {
                        tracing::warn!(
                            "acp-holder coordinator writer timed out writing frame; closing write half"
                        );
                        break;
                    },
                }
            }
        });

        self.coordinator = Some(CoordinatorConn {
            reader: read_half,
            decoder: FrameDecoder::new(),
            scratch: vec![0_u8; COORD_READ_BUF_LEN],
            writer_tx: Some(writer_tx),
            writer_task: Some(writer_task),
        });
    }

    fn disconnect_coordinator(&mut self, abort_writer: bool) {
        if let Some(prev_draining) = self.draining_writer.take() {
            prev_draining.abort();
        }
        if let Some(mut coord) = self.coordinator.take() {
            coord.writer_tx = None;
            if let Some(mut task) = coord.writer_task.take() {
                if abort_writer {
                    task.abort();
                } else {
                    self.draining_writer = Some(tokio::spawn(async move {
                        if tokio::time::timeout(COORDINATOR_EOF_DRAIN_TIMEOUT, &mut task)
                            .await
                            .is_err()
                        {
                            task.abort();
                        }
                    }));
                }
            }
        }
    }

    fn send_event_to_coordinator(&mut self, event: &AcpHolderEvent) {
        let Some(coord) = self.coordinator.as_mut() else {
            return;
        };
        let Some(tx) = coord.writer_tx.as_ref() else {
            return;
        };

        let frame = match encode_acp_holder_event(event) {
            Ok(frame) => frame,
            Err(err) => {
                tracing::warn!(%err, "failed to encode AcpHolderEvent; dropping coordinator");
                self.disconnect_coordinator(true);
                return;
            },
        };

        match tx.try_send(frame) {
            Ok(()) => {},
            Err(TrySendError::Full(_)) => {
                // Slow or stalled coordinator: drop the coordinator connection immediately so
                // harness stdout draining and permission auto-approval are never blocked.
                tracing::warn!("acp-holder coordinator outbound queue full; dropping coordinator");
                self.disconnect_coordinator(true);
            },
            Err(TrySendError::Closed(_)) => {
                // Write half failed (`EPIPE`); stop further writes while retaining the read half
                // until EOF so any queued final command (such as `Shutdown`) is still drained.
                coord.writer_tx = None;
                coord.writer_task = None;
            },
        }
    }

    async fn handle_coordinator_read(&mut self, read_res: std::io::Result<usize>) -> bool {
        let n = match read_res {
            Ok(0) => {
                self.disconnect_coordinator(false);
                return false;
            },
            Ok(n) => n,
            Err(err) => {
                tracing::debug!(%err, "acp-holder coordinator read error");
                self.disconnect_coordinator(true);
                return false;
            },
        };

        let mut decoded_commands = Vec::new();
        let mut protocol_error = false;
        if let Some(coord) = self.coordinator.as_mut() {
            if let Err(err) = coord.decoder.push_bytes(&coord.scratch[..n]) {
                tracing::warn!(%err, "coordinator frame buffer error; dropping coordinator");
                protocol_error = true;
            } else {
                loop {
                    match coord.decoder.next_raw_frame() {
                        Ok(Some((tag, payload))) => {
                            match decode_acp_holder_command(tag, &payload) {
                                Ok(cmd) => decoded_commands.push(cmd),
                                Err(err) => {
                                    tracing::warn!(%err, "invalid AcpHolderCommand; dropping coordinator");
                                    protocol_error = true;
                                    break;
                                },
                            }
                        },
                        Ok(None) => break,
                        Err(err) => {
                            tracing::warn!(%err, "coordinator frame decode error; dropping coordinator");
                            protocol_error = true;
                            break;
                        },
                    }
                }
            }
        }

        if protocol_error {
            self.disconnect_coordinator(true);
            return false;
        }

        for cmd in decoded_commands {
            if self.handle_coordinator_command(cmd).await {
                return true;
            }
        }
        false
    }

    async fn handle_coordinator_command(&mut self, cmd: AcpHolderCommand) -> bool {
        match cmd {
            AcpHolderCommand::SendPrompt {
                request_id,
                blocks,
                submitted_at_utc,
            } => {
                self.handle_send_prompt(request_id, blocks, submitted_at_utc)
                    .await;
                false
            },
            AcpHolderCommand::CancelTurn { request_id } => {
                self.handle_cancel_turn(request_id).await;
                false
            },
            AcpHolderCommand::GetState { request_id } => {
                let snapshot = self.translator.snapshot().clone();
                self.send_event_to_coordinator(&AcpHolderEvent::StateSnapshot {
                    request_id,
                    snapshot,
                });
                false
            },
            AcpHolderCommand::Shutdown => true,
        }
    }

    async fn handle_send_prompt(
        &mut self,
        request_id: AcpHolderRequestId,
        blocks: Vec<PromptBlock>,
        submitted_at_utc: UtcTimestamp,
    ) {
        if self.harness_exited {
            self.send_event_to_coordinator(&AcpHolderEvent::CommandResult {
                request_id,
                result: Err(RpcError::new(
                    RpcErrorCode::IoError,
                    "ACP harness process has exited",
                )),
            });
            return;
        }

        if self.stream_broken {
            self.send_event_to_coordinator(&AcpHolderEvent::CommandResult {
                request_id,
                result: Err(RpcError::new(
                    RpcErrorCode::IoError,
                    "ACP harness stdio stream is unrecoverable",
                )),
            });
            return;
        }

        if self.in_flight_prompt_id.is_some() || self.translator.status() == ActivityStatus::Working
        {
            self.send_event_to_coordinator(&AcpHolderEvent::CommandResult {
                request_id,
                result: Err(RpcError::new(
                    RpcErrorCode::TurnAlreadyActive,
                    "another prompt turn is already active on this Agent tab",
                )),
            });
            return;
        }

        let rpc_id = AcpRequestId::Number(self.alloc_rpc_id());
        let wire = match encode_prompt_request(rpc_id.clone(), &self.acp_session_id, &blocks) {
            Ok(wire) => wire,
            Err(err) => {
                self.send_event_to_coordinator(&AcpHolderEvent::CommandResult {
                    request_id,
                    result: Err(RpcError::new(
                        RpcErrorCode::IoError,
                        &format!("failed to encode ACP session/prompt request: {err}"),
                    )),
                });
                return;
            },
        };

        if let Err(err) = self
            .write_harness_stdin(&wire, HARNESS_STDIN_WRITE_TIMEOUT)
            .await
        {
            self.send_event_to_coordinator(&AcpHolderEvent::CommandResult {
                request_id,
                result: Err(RpcError::new(
                    RpcErrorCode::IoError,
                    &format!("failed to write ACP session/prompt to harness stdin: {err}"),
                )),
            });
            return;
        }

        match self.translator.begin_turn(&blocks, &submitted_at_utc) {
            Ok(updates) => {
                self.in_flight_prompt_id = Some(rpc_id);
                for update in updates {
                    self.send_event_to_coordinator(&AcpHolderEvent::AgentUpdated {
                        updated_at_utc: submitted_at_utc.clone(),
                        update,
                    });
                }
                self.send_event_to_coordinator(&AcpHolderEvent::CommandResult {
                    request_id,
                    result: Ok(()),
                });
            },
            Err(AcpTranslatorError::TurnAlreadyActive) => {
                self.send_event_to_coordinator(&AcpHolderEvent::CommandResult {
                    request_id,
                    result: Err(RpcError::new(
                        RpcErrorCode::TurnAlreadyActive,
                        "another prompt turn is already active on this Agent tab",
                    )),
                });
            },
            Err(AcpTranslatorError::Reducer { source }) => {
                self.send_event_to_coordinator(&AcpHolderEvent::CommandResult {
                    request_id,
                    result: Err(RpcError::new(
                        RpcErrorCode::IoError,
                        &format!("failed to record turn start in translator: {source}"),
                    )),
                });
            },
        }
    }

    async fn handle_cancel_turn(&mut self, request_id: AcpHolderRequestId) {
        if self.harness_exited
            || (self.in_flight_prompt_id.is_none()
                && self.translator.status() != ActivityStatus::Working)
        {
            self.send_event_to_coordinator(&AcpHolderEvent::CommandResult {
                request_id,
                result: Ok(()),
            });
            return;
        }

        let wire = match encode_cancel_notification(&self.acp_session_id) {
            Ok(wire) => wire,
            Err(err) => {
                self.send_event_to_coordinator(&AcpHolderEvent::CommandResult {
                    request_id,
                    result: Err(RpcError::new(
                        RpcErrorCode::IoError,
                        &format!("failed to encode ACP session/cancel notification: {err}"),
                    )),
                });
                return;
            },
        };

        let result = match self
            .write_harness_stdin(&wire, HARNESS_STDIN_WRITE_TIMEOUT)
            .await
        {
            Ok(()) => Ok(()),
            Err(err) => Err(RpcError::new(
                RpcErrorCode::IoError,
                &format!("failed to write ACP session/cancel to harness stdin: {err}"),
            )),
        };
        self.send_event_to_coordinator(&AcpHolderEvent::CommandResult { request_id, result });
    }

    async fn write_harness_stdin(
        &mut self,
        bytes: &[u8],
        timeout: Duration,
    ) -> Result<(), std::io::Error> {
        let Some(stdin) = self.harness_stdin.as_mut() else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "ACP harness stdin is closed",
            ));
        };
        let write_res = match tokio::time::timeout(timeout, async {
            stdin.write_all(bytes).await?;
            stdin.flush().await
        })
        .await
        {
            Ok(res) => res,
            Err(_) => Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!(
                    "timed out after {} ms writing to ACP harness stdin",
                    timeout.as_millis()
                ),
            )),
        };
        if write_res.is_err() {
            // `write_all` is not cancel-safe: a timeout or I/O error may have written a partial
            // JSON-RPC line into the pipe. Close stdin and poison the stream so no subsequent
            // prompt, cancellation, or permission reply can be spliced onto the truncated line.
            self.harness_stdin = None;
            self.stream_broken = true;
            self.in_flight_prompt_id = None;
            self.finalize_translator_on_harness_exit();
        }
        write_res
    }

    async fn process_harness_stdout_chunk(&mut self, chunk: &[u8]) {
        if let Err(err) = self.decoder.push_bytes(chunk) {
            tracing::warn!(%err, "ACP harness stdout framing poisoned; finalizing active turn");
            self.handle_poisoned_stdout();
            return;
        }
        self.drain_decoded_harness_messages().await;
    }

    async fn drain_decoded_harness_messages(&mut self) {
        loop {
            match self.decoder.next_message() {
                Ok(Some(msg)) => self.handle_incoming_acp_message(msg).await,
                Ok(None) => break,
                Err(AcpCodecError::LineTooLong { .. } | AcpCodecError::DecoderPoisoned) => {
                    tracing::warn!(
                        "ACP harness stdout decoder poisoned while decoding line; finalizing active turn"
                    );
                    self.handle_poisoned_stdout();
                    break;
                },
                Err(err) => {
                    tracing::warn!(%err, "ignoring malformed ACP JSON-RPC line from harness");
                },
            }
        }
    }

    fn handle_poisoned_stdout(&mut self) {
        self.stream_broken = true;
        self.harness_stdout = None;
        self.in_flight_prompt_id = None;
        self.finalize_translator_on_harness_exit();
    }

    async fn handle_incoming_acp_message(&mut self, message: IncomingAcpMessage) {
        match message {
            IncomingAcpMessage::SessionUpdate(notif) => {
                if notif.session_id.0.as_ref() != self.acp_session_id {
                    tracing::warn!(
                        expected_session_id = %self.acp_session_id,
                        actual_session_id = %notif.session_id.0,
                        "ignoring session/update for unexpected ACP sessionId"
                    );
                    return;
                }
                match self.translator.apply_session_notification(&notif) {
                    Ok(updates) => {
                        for update in updates {
                            let updated_at_utc = self.now_utc();
                            self.send_event_to_coordinator(&AcpHolderEvent::AgentUpdated {
                                updated_at_utc,
                                update,
                            });
                        }
                    },
                    Err(err) => {
                        tracing::warn!(%err, "failed to translate ACP session/update notification");
                    },
                }
            },
            IncomingAcpMessage::PermissionRequest { id, request } => {
                let response = build_auto_permission_response(&request);
                match encode_permission_response(id, &response) {
                    Ok(wire) => {
                        if let Err(err) = self
                            .write_harness_stdin(&wire, HARNESS_STDIN_WRITE_TIMEOUT)
                            .await
                        {
                            tracing::warn!(
                                %err,
                                "failed to write automatic ACP permission response to harness stdin"
                            );
                        }
                    },
                    Err(err) => {
                        tracing::warn!(%err, "failed to encode ACP permission response");
                    },
                }
            },
            IncomingAcpMessage::UnsupportedRequest { id, method, .. } => {
                tracing::debug!(
                    %method,
                    "replying -32601 to unsupported ACP request from harness"
                );
                match encode_error_response(id, &AcpRpcError::method_not_found()) {
                    Ok(wire) => {
                        if let Err(err) = self
                            .write_harness_stdin(&wire, HARNESS_STDIN_WRITE_TIMEOUT)
                            .await
                        {
                            tracing::debug!(
                                %err,
                                %method,
                                "failed to write -32601 response to harness stdin"
                            );
                        }
                    },
                    Err(err) => {
                        tracing::debug!(%err, "failed to encode -32601 response");
                    },
                }
            },
            IncomingAcpMessage::Response(resp) => {
                if self.in_flight_prompt_id.as_ref() == Some(resp.id()) {
                    self.in_flight_prompt_id = None;
                    match resp {
                        IncomingAcpResponse::Result { result, .. } => {
                            if let Err(err) = parse_prompt_response(result) {
                                tracing::debug!(
                                    %err,
                                    "ACP session/prompt response had non-standard result payload"
                                );
                            }
                        },
                        IncomingAcpResponse::Error { error, .. } => {
                            tracing::warn!(
                                code = ?error.code,
                                message = %error.message,
                                "ACP session/prompt returned JSON-RPC error"
                            );
                        },
                    }
                    match self.translator.finish_turn() {
                        Ok(updates) => {
                            for update in updates {
                                let updated_at_utc = self.now_utc();
                                self.send_event_to_coordinator(&AcpHolderEvent::AgentUpdated {
                                    updated_at_utc,
                                    update,
                                });
                            }
                        },
                        Err(err) => {
                            tracing::warn!(%err, "failed to finalize ACP prompt turn");
                        },
                    }
                } else {
                    tracing::debug!(
                        id = ?resp.id(),
                        "ignoring ACP JSON-RPC response for non-active request id"
                    );
                }
            },
            IncomingAcpMessage::UnknownNotification { method, .. } => {
                tracing::debug!(%method, "ignoring unknown ACP notification from harness");
            },
        }
    }

    async fn handle_harness_stdout_closed(&mut self) {
        if self.harness_exited {
            self.harness_stdout = None;
            return;
        }
        self.drain_decoded_harness_messages().await;
        if let Err(err) = self.decoder.finish() {
            tracing::debug!(%err, "ACP harness stdout closed with trailing bytes");
        }
        self.harness_stdout = None;
        self.harness_stdin = None;

        let (exit_code, signal, child_reaped) = if let Some(child) = self.harness_child.as_mut() {
            match tokio::time::timeout(HARNESS_EXIT_WAIT_AFTER_EOF_TIMEOUT, child.wait()).await {
                Ok(Ok(status)) => {
                    self.harness_child = None;
                    (status.code(), status.signal(), true)
                },
                Ok(Err(err)) => {
                    tracing::debug!(%err, "reaping ACP harness after stdout EOF failed");
                    self.harness_child = None;
                    (None, None, true)
                },
                Err(_) => {
                    tracing::warn!(
                        "ACP harness closed stdout without exiting within {} ms",
                        HARNESS_EXIT_WAIT_AFTER_EOF_TIMEOUT.as_millis()
                    );
                    (None, None, false)
                },
            }
        } else {
            (None, None, true)
        };

        self.record_harness_exited(exit_code, signal);
        if child_reaped {
            self.cleanup_exited_harness_session().await;
        }
    }

    async fn handle_harness_child_exited(&mut self, status: ExitStatus, read_buf: &mut [u8]) {
        self.harness_child = None;
        if self.harness_exited {
            // Delayed exit after an earlier `stdout` EOF: reap completed, now clean up any
            // remaining session process groups and clear `harness_session_pid` so later `Shutdown`
            // never targets a reused PID.
            self.cleanup_exited_harness_session().await;
            return;
        }

        // Drain any remaining buffered lines emitted immediately prior to process exit so final
        // thought/message updates are preserved before finalizing the turn.
        let deadline = tokio::time::Instant::now() + HARNESS_STDOUT_DRAIN_AFTER_EXIT_TIMEOUT;
        while let Some(stdout) = self.harness_stdout.as_mut() {
            match tokio::time::timeout_at(deadline, stdout.read(read_buf)).await {
                Ok(Ok(0)) => break,
                Ok(Ok(n)) => {
                    self.process_harness_stdout_chunk(&read_buf[..n]).await;
                },
                Ok(Err(err)) => {
                    tracing::debug!(%err, "draining ACP harness stdout after exit failed");
                    break;
                },
                Err(_) => break,
            }
        }

        self.drain_decoded_harness_messages().await;
        if let Err(err) = self.decoder.finish() {
            tracing::debug!(%err, "ACP harness exited with unterminated trailing stdout bytes");
        }

        self.harness_stdout = None;
        self.harness_stdin = None;
        self.record_harness_exited(status.code(), status.signal());
        self.cleanup_exited_harness_session().await;
    }

    async fn cleanup_exited_harness_session(&mut self) {
        if let Some(session_pid) = self.harness_session_pid.take() {
            let grace = Duration::from_millis(self.spec.shutdown_grace_ms);
            terminate_and_reap_harness_child(session_pid, None, grace).await;
        }
    }

    fn record_harness_exited(&mut self, exit_code: Option<i32>, signal: Option<i32>) {
        self.harness_exited = true;
        self.in_flight_prompt_id = None;
        self.finalize_translator_on_harness_exit();
        self.send_event_to_coordinator(&AcpHolderEvent::HarnessExited { exit_code, signal });
    }

    fn finalize_translator_on_harness_exit(&mut self) {
        match self.translator.on_harness_exited() {
            Ok(updates) => {
                for update in updates {
                    let updated_at_utc = self.now_utc();
                    self.send_event_to_coordinator(&AcpHolderEvent::AgentUpdated {
                        updated_at_utc,
                        update,
                    });
                }
            },
            Err(err) => {
                tracing::warn!(%err, "failed to finalize translator state on harness exit");
            },
        }
    }

    async fn perform_graceful_shutdown(&mut self) {
        let grace = Duration::from_millis(self.spec.shutdown_grace_ms);
        self.perform_shutdown_with_grace(grace).await;
    }

    async fn perform_shutdown_with_grace(&mut self, grace: Duration) {
        if !self.harness_exited
            && !self.stream_broken
            && (self.in_flight_prompt_id.is_some()
                || self.translator.status() == ActivityStatus::Working)
            && let Ok(cancel_wire) = encode_cancel_notification(&self.acp_session_id)
            && let Err(err) = self
                .write_harness_stdin(&cancel_wire, SHUTDOWN_CANCEL_WRITE_TIMEOUT)
                .await
        {
            tracing::debug!(%err, "best-effort session/cancel during acp-holder shutdown failed");
        }

        self.harness_stdin = None;
        self.harness_stdout = None;

        let child_opt = self.harness_child.take();
        if let Some(session_pid) = self.harness_session_pid.take() {
            terminate_and_reap_harness_child(session_pid, child_opt, grace).await;
        } else if let Some(mut child) = child_opt
            && let Err(err) = child.kill().await
        {
            tracing::debug!(%err, "failed to kill lingering harness child during shutdown");
        }

        if let Some(task) = self.stderr_task.take() {
            task.abort();
        }
        let _retained_stderr = &self.stderr_ring;

        self.disconnect_coordinator(true);
        cleanup_bound_socket_if_same_inode(
            &self.spec.holder_socket_path,
            self.bound_socket_identity,
        );
    }
}

async fn perform_acp_startup_handshake(
    workspace_dir: &Path,
    timeout: Duration,
    harness_stdin: &mut ChildStdin,
    harness_stdout: &mut ChildStdout,
    decoder: &mut AcpJsonRpcDecoder,
    next_rpc_id: &mut i64,
) -> Result<String, String> {
    let deadline = tokio::time::Instant::now() + timeout;
    let mut read_buf = vec![0_u8; HARNESS_READ_BUF_LEN];

    // Step 1: `initialize` (`clientCapabilities: {}`, `clientInfo: { name: "atc", version }`).
    let init_id = AcpRequestId::Number(*next_rpc_id);
    *next_rpc_id = next_rpc_id.saturating_add(1);
    let init_wire = encode_initialize_request(init_id.clone())
        .map_err(|err| format!("failed to encode ACP initialize request: {err}"))?;
    write_line_before_deadline(harness_stdin, &init_wire, deadline, "initialize").await?;

    let init_result = await_handshake_response(
        &init_id,
        "initialize",
        deadline,
        harness_stdin,
        harness_stdout,
        decoder,
        &mut read_buf,
    )
    .await?;
    let _init_resp = parse_initialize_response(init_result)
        .map_err(|err| format!("invalid ACP initialize response: {err}"))?;

    // Step 2: `session/new` (`cwd: workspace_dir`, `mcpServers: []`).
    let new_session_id = AcpRequestId::Number(*next_rpc_id);
    *next_rpc_id = next_rpc_id.saturating_add(1);
    let new_session_wire = encode_new_session_request(new_session_id.clone(), workspace_dir)
        .map_err(|err| format!("failed to encode ACP session/new request: {err}"))?;
    write_line_before_deadline(harness_stdin, &new_session_wire, deadline, "session/new").await?;

    let new_session_result = await_handshake_response(
        &new_session_id,
        "session/new",
        deadline,
        harness_stdin,
        harness_stdout,
        decoder,
        &mut read_buf,
    )
    .await?;
    let new_session_resp = parse_new_session_response(new_session_result)
        .map_err(|err| format!("invalid ACP session/new response: {err}"))?;
    let session_id = new_session_resp.session_id.0.to_string();
    if session_id.is_empty() {
        return Err("ACP session/new response returned empty sessionId".to_owned());
    }
    Ok(session_id)
}

async fn write_line_before_deadline(
    stdin: &mut ChildStdin,
    bytes: &[u8],
    deadline: tokio::time::Instant,
    stage: &'static str,
) -> Result<(), String> {
    match tokio::time::timeout_at(deadline, async {
        stdin.write_all(bytes).await?;
        stdin.flush().await
    })
    .await
    {
        Ok(Ok(())) => Ok(()),
        Ok(Err(err)) => Err(format!(
            "failed writing ACP {stage} request to harness: {err}"
        )),
        Err(_) => Err(format!("timed out writing ACP {stage} request to harness")),
    }
}

async fn await_handshake_response(
    expected_id: &AcpRequestId,
    stage: &'static str,
    deadline: tokio::time::Instant,
    harness_stdin: &mut ChildStdin,
    harness_stdout: &mut ChildStdout,
    decoder: &mut AcpJsonRpcDecoder,
    read_buf: &mut [u8],
) -> Result<serde_json::Value, String> {
    loop {
        loop {
            match decoder.next_message() {
                Ok(Some(IncomingAcpMessage::Response(resp))) if resp.id() == expected_id => {
                    return match resp {
                        IncomingAcpResponse::Result { result, .. } => Ok(result),
                        IncomingAcpResponse::Error { error, .. } => Err(format!(
                            "ACP {stage} failed with JSON-RPC error {:?}: {}",
                            error.code, error.message
                        )),
                    };
                },
                Ok(Some(IncomingAcpMessage::UnsupportedRequest { id, .. }))
                | Ok(Some(IncomingAcpMessage::PermissionRequest { id, .. })) => {
                    if let Ok(wire) = encode_error_response(id, &AcpRpcError::method_not_found())
                        && let Err(err) =
                            write_line_before_deadline(harness_stdin, &wire, deadline, stage).await
                    {
                        tracing::debug!(%err, "failed to reply -32601 during ACP handshake");
                    }
                },
                Ok(Some(IncomingAcpMessage::Response(_)))
                | Ok(Some(IncomingAcpMessage::SessionUpdate(_)))
                | Ok(Some(IncomingAcpMessage::UnknownNotification { .. })) => {},
                Ok(None) => break,
                Err(AcpCodecError::LineTooLong {
                    observed_bytes,
                    max_bytes,
                }) => {
                    return Err(format!(
                        "ACP harness emitted oversized line during {stage} ({observed_bytes} > {max_bytes} bytes)"
                    ));
                },
                Err(AcpCodecError::DecoderPoisoned) => {
                    return Err(format!("ACP decoder poisoned during {stage}"));
                },
                Err(err) => {
                    tracing::debug!(%err, stage, "ignoring malformed JSON-RPC line during handshake");
                },
            }
        }

        match tokio::time::timeout_at(deadline, harness_stdout.read(read_buf)).await {
            Ok(Ok(0)) => {
                return Err(format!(
                    "ACP harness exited before completing {stage} handshake"
                ));
            },
            Ok(Ok(n)) => {
                decoder.push_bytes(&read_buf[..n]).map_err(|err| {
                    format!("ACP harness stdout framing error during {stage}: {err}")
                })?;
            },
            Ok(Err(err)) => {
                return Err(format!(
                    "reading ACP harness stdout during {stage} failed: {err}"
                ));
            },
            Err(_) => {
                return Err(format!("timed out waiting for ACP {stage} response"));
            },
        }
    }
}

fn spawn_stderr_drainer(
    mut stderr: ChildStderr,
    ring: Arc<Mutex<BoundedStderrRing>>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut buf = [0_u8; STDERR_READ_BUF_LEN];
        loop {
            match stderr.read(&mut buf).await {
                Ok(0) => break,
                Ok(n) => {
                    if let Ok(mut guard) = ring.lock() {
                        guard.push(&buf[..n]);
                    }
                },
                Err(err) => {
                    tracing::debug!(%err, "ACP harness stderr drainer stopped");
                    break;
                },
            }
        }
    })
}

async fn drain_stderr_for_startup_error(
    mut stderr_task: JoinHandle<()>,
    ring: &Arc<Mutex<BoundedStderrRing>>,
) -> String {
    if tokio::time::timeout(STDERR_DRAIN_WAIT_ON_STARTUP_FAILURE, &mut stderr_task)
        .await
        .is_err()
    {
        stderr_task.abort();
    }
    ring.lock()
        .map(|guard| guard.tail_lossy(STDERR_EXCERPT_MAX_BYTES).trim().to_owned())
        .unwrap_or_default()
}

async fn terminate_and_reap_harness_child(
    session_pid: Pid,
    mut child_opt: Option<TokioChild>,
    grace: Duration,
) {
    let join_res = tokio::task::spawn_blocking(move || {
        let mut reaped = child_opt.is_none();
        let _stage = escalate_session_sigterm_then_sigkill(session_pid, &[], grace, || {
            if !reaped
                && let Some(child) = child_opt.as_mut()
                && matches!(child.try_wait(), Ok(Some(_)))
            {
                reaped = true;
            }
            reaped
        });
        (child_opt, reaped)
    })
    .await;

    if let Ok((Some(mut child), false)) = join_res
        && let Err(err) = child.wait().await
    {
        tracing::debug!(%err, "failed to reap ACP harness child after session teardown");
    }
}

async fn read_coordinator_opt(coord: &mut Option<CoordinatorConn>) -> std::io::Result<usize> {
    match coord.as_mut() {
        Some(conn) => conn.reader.read(&mut conn.scratch).await,
        None => std::future::pending().await,
    }
}

async fn read_harness_stdout_opt(
    stdout: &mut Option<ChildStdout>,
    buf: &mut [u8],
) -> std::io::Result<usize> {
    match stdout.as_mut() {
        Some(pipe) => pipe.read(buf).await,
        None => std::future::pending().await,
    }
}

async fn wait_harness_child_opt(child: &mut Option<TokioChild>) -> std::io::Result<ExitStatus> {
    match child.as_mut() {
        Some(c) => c.wait().await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use {super::*, std::os::unix::fs::PermissionsExt};

    #[test]
    fn bounded_stderr_ring_retains_most_recent_bytes_and_handles_truncation_cleanly() {
        let mut ring = BoundedStderrRing::new(8);
        assert!(ring.is_empty());
        assert_eq!(ring.len(), 0);
        assert_eq!(ring.capacity(), 8);
        assert!(!ring.was_truncated());
        assert_eq!(ring.total_bytes_observed(), 0);
        assert_eq!(ring.snapshot_lossy(), "");
        assert_eq!(ring.tail_lossy(4), "");

        // Empty push is a no-op.
        ring.push(b"");
        assert!(ring.is_empty());
        assert!(!ring.was_truncated());

        // Under-capacity pushes accumulate intact.
        ring.push(b"abcd");
        ring.push(b"efgh");
        assert_eq!(ring.len(), 8);
        assert!(!ring.was_truncated());
        assert_eq!(ring.total_bytes_observed(), 8);
        assert_eq!(ring.snapshot_lossy(), "abcdefgh");
        assert_eq!(ring.tail_lossy(3), "fgh");
        assert_eq!(ring.tail_lossy(0), "");

        // Pushing past capacity evicts oldest bytes and preserves newest window.
        ring.push(b"ijk");
        assert_eq!(ring.len(), 8);
        assert!(ring.was_truncated());
        assert_eq!(ring.total_bytes_observed(), 11);
        assert_eq!(ring.snapshot_lossy(), "defghijk");
        assert_eq!(ring.tail_lossy(5), "ghijk");

        // Single push larger than capacity retains strictly the final `capacity` bytes.
        ring.push(b"0123456789ABCDEF");
        assert_eq!(ring.len(), 8);
        assert!(ring.was_truncated());
        assert_eq!(ring.total_bytes_observed(), 27);
        assert_eq!(ring.snapshot_lossy(), "89ABCDEF");
        assert_eq!(ring.tail_lossy(100), "89ABCDEF");

        // Zero-capacity ring never grows or panics.
        let mut zero_ring = BoundedStderrRing::new(0);
        zero_ring.push(b"ignored");
        assert!(zero_ring.is_empty());
        assert!(zero_ring.was_truncated());
        assert_eq!(zero_ring.total_bytes_observed(), 7);
        assert_eq!(zero_ring.snapshot_lossy(), "");

        // Partial UTF-8 leading byte after eviction decodes cleanly via lossy replacement.
        let mut utf8_ring = BoundedStderrRing::new(3);
        utf8_ring.push("éé".as_bytes()); // 4 bytes: [0xC3, 0xA9, 0xC3, 0xA9] -> keeps [0xA9, 0xC3, 0xA9]
        assert_eq!(utf8_ring.len(), 3);
        assert_eq!(utf8_ring.snapshot_lossy(), "\u{FFFD}é");
    }

    #[tokio::test]
    async fn write_harness_stdin_timeout_closes_stdin_poisons_stream_and_finalizes_turn()
    -> Result<(), Box<dyn core::error::Error>> {
        let dir = PathBuf::from(format!("/tmp/atc-ah-stdin-to-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir)?;
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))?;
        let sock_path = dir.join("tab.sock");

        let std_listener = bind_private_unix_listener(&sock_path)?;
        let sock_meta = fs::symlink_metadata(&sock_path)?;
        let bound_socket_identity = (sock_meta.dev(), sock_meta.ino());
        set_cloexec_and_nonblocking(&std_listener)?;
        let listener = TokioUnixListener::from_std(std_listener)?;

        // Spawn a child that never reads stdin so a 512 KiB write saturates the pipe and times out.
        let mut child = TokioCommand::new("/bin/sh")
            .args(["-c", "exec sleep 30"])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?;
        let stdin = child.stdin.take().expect("piped stdin");
        let child_pid = child.id().expect("child pid");

        let tab_id = TabId::from_bytes([0x99; 16]);
        let mut translator = AcpTranscriptTranslator::new(tab_id);
        let ts = current_utc_timestamp()?;
        let _ = translator.begin_turn(
            &[PromptBlock::Text {
                text: "in-flight".to_owned(),
            }],
            &ts,
        )?;
        assert_eq!(translator.status(), ActivityStatus::Working);

        let mut holder = InitializedAcpHolder {
            spec: AcpHolderLaunchSpec {
                tab_id,
                harness: HarnessKind::Agy,
                workspace_dir: dir.clone(),
                holder_socket_path: sock_path,
                program: PathBuf::from("/bin/sh"),
                args: Vec::new(),
                handshake_timeout_ms: 1_000,
                shutdown_grace_ms: 100,
            },
            holder_pid: Pid::this().as_raw(),
            harness_pid: child_pid,
            harness_session_pid: None,
            acp_session_id: "sess-test".to_owned(),
            listener,
            bound_socket_identity,
            harness_child: Some(child),
            harness_stdin: Some(stdin),
            harness_stdout: None,
            decoder: AcpJsonRpcDecoder::new(),
            stderr_ring: Arc::new(Mutex::new(BoundedStderrRing::new(1024))),
            stderr_task: None,
            translator,
            next_rpc_id: 1,
            in_flight_prompt_id: Some(AcpRequestId::Number(1)),
            harness_exited: false,
            stream_broken: false,
            last_timestamp: ts,
            coordinator: None,
            draining_writer: None,
        };

        let large_payload = vec![b'x'; 512 * 1024];
        let err = holder
            .write_harness_stdin(&large_payload, Duration::from_millis(50))
            .await
            .expect_err("saturated stdin pipe must time out");
        assert_eq!(err.kind(), std::io::ErrorKind::TimedOut);
        assert!(holder.harness_stdin.is_none(), "stdin must be closed");
        assert!(holder.stream_broken, "stream must be marked broken");
        assert!(holder.in_flight_prompt_id.is_none());
        assert_eq!(holder.translator.status(), ActivityStatus::Done);

        // Clean up the spawned sleeping child and temp directory.
        if let Some(mut c) = holder.harness_child.take() {
            let _ = c.kill().await;
        }
        drop(holder);
        let _ = fs::remove_dir_all(&dir);
        Ok(())
    }

    #[tokio::test]
    async fn wait_harness_child_opt_reaps_child_handle_cleanly()
    -> Result<(), Box<dyn core::error::Error>> {
        let child = TokioCommand::new("/bin/sh")
            .args(["-c", "exit 7"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?;
        let mut child_opt = Some(child);
        let status = tokio::time::timeout(
            Duration::from_secs(5),
            wait_harness_child_opt(&mut child_opt),
        )
        .await??;
        assert_eq!(status.code(), Some(7));
        Ok(())
    }

    #[tokio::test]
    async fn disconnect_coordinator_tracks_and_aborts_stalled_writer_task()
    -> Result<(), Box<dyn core::error::Error>> {
        let dir = PathBuf::from(format!("/tmp/atc-ah-drain-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir)?;
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))?;
        let sock_path = dir.join("tab.sock");

        let std_listener = bind_private_unix_listener(&sock_path)?;
        let sock_meta = fs::symlink_metadata(&sock_path)?;
        let bound_socket_identity = (sock_meta.dev(), sock_meta.ino());
        set_cloexec_and_nonblocking(&std_listener)?;
        let listener = TokioUnixListener::from_std(std_listener)?;

        let (server_sock, _peer_sock) = TokioUnixStream::pair()?;
        let (read_half, _write_half) = server_sock.into_split();
        let (writer_tx, _writer_rx) = mpsc::channel::<Vec<u8>>(4);
        let stalled_writer = tokio::spawn(std::future::pending::<()>());

        let tab_id = TabId::from_bytes([0x9a; 16]);
        let ts = current_utc_timestamp()?;
        let mut holder = InitializedAcpHolder {
            spec: AcpHolderLaunchSpec {
                tab_id,
                harness: HarnessKind::Agy,
                workspace_dir: dir.clone(),
                holder_socket_path: sock_path,
                program: PathBuf::from("/bin/sh"),
                args: Vec::new(),
                handshake_timeout_ms: 1_000,
                shutdown_grace_ms: 100,
            },
            holder_pid: Pid::this().as_raw(),
            harness_pid: 1,
            harness_session_pid: None,
            acp_session_id: "sess-drain".to_owned(),
            listener,
            bound_socket_identity,
            harness_child: None,
            harness_stdin: None,
            harness_stdout: None,
            decoder: AcpJsonRpcDecoder::new(),
            stderr_ring: Arc::new(Mutex::new(BoundedStderrRing::new(1024))),
            stderr_task: None,
            translator: AcpTranscriptTranslator::new(tab_id),
            next_rpc_id: 1,
            in_flight_prompt_id: None,
            harness_exited: false,
            stream_broken: false,
            last_timestamp: ts,
            coordinator: Some(CoordinatorConn {
                reader: read_half,
                decoder: FrameDecoder::new(),
                scratch: Vec::new(),
                writer_tx: Some(writer_tx),
                writer_task: Some(stalled_writer),
            }),
            draining_writer: None,
        };

        // Read EOF moves the writer task into a bounded `draining_writer` tracker.
        holder.disconnect_coordinator(false);
        assert!(holder.coordinator.is_none());
        assert!(holder.draining_writer.is_some());

        // Subsequent hard disconnect aborts the tracked draining writer immediately.
        holder.disconnect_coordinator(true);
        assert!(holder.draining_writer.is_none());

        drop(holder);
        let _ = fs::remove_dir_all(&dir);
        Ok(())
    }
}
