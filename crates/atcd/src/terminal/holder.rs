use {
    crate::{
        cli::SPEC_JSON_FLAG,
        error::DaemonError,
        fd_util::{set_fd_cloexec, set_fd_nonblocking},
        holder_ipc::NonblockingFramedConn,
        store::HolderPid,
        terminal::{
            flow::{
                HolderCommand, HolderEvent, HolderHello, HolderInputFlow,
                MAX_HOLDER_OUTBOUND_EVENT_BYTES, MAX_PTY_INPUT_QUEUE_BYTES, TerminalWindowSize,
                decode_holder_command, encode_holder_event_parts,
            },
            ring_log::{MAX_SEGMENT_PAYLOAD_LEN, RingLog},
            stream::{DEFAULT_TERMINAL_TAB_TITLE, OscTitleScanner},
        },
        transport::{accept_verified_unix_peer, bind_private_unix_listener},
    },
    atc_protocol::TabId,
    core::time::Duration,
    nix::{
        errno::Errno,
        poll::{PollFd, PollFlags, PollTimeout, poll},
        pty::{OpenptyResult, openpty},
        sys::signal::{Signal, killpg},
        unistd::{Pid, Uid, User, dup2_stderr, dup2_stdin, dup2_stdout, getsid, setsid, tcgetpgrp},
    },
    rustix::{process::ioctl_tiocsctty, termios::tcsetwinsize},
    serde::{Deserialize, Serialize},
    std::{
        fs::{self, OpenOptions},
        io::{BufRead, BufReader, ErrorKind, Write},
        os::{
            fd::{AsFd, OwnedFd},
            unix::{
                fs::{MetadataExt, PermissionsExt},
                net::UnixListener,
                process::{CommandExt, ExitStatusExt},
            },
        },
        path::{Path, PathBuf},
        process::{Child, Command, Stdio},
        time::Instant,
    },
    tokio::{
        io::{AsyncBufReadExt, BufReader as TokioBufReader},
        process::{Child as TokioChild, Command as TokioCommand},
        sync::watch,
    },
};

/// Default `2`-second grace window after `SIGHUP` before escalating to `SIGTERM` / `SIGKILL` (`docs/spec.md` Section `3.4`).
pub const DEFAULT_SHUTDOWN_GRACE_TIMEOUT: Duration = Duration::from_secs(2);

/// Default upper bound waiting for a newly spawned `atcd pty-holder` subprocess to emit its
/// startup readiness JSON line before cancelling and reclaiming the child process.
pub const DEFAULT_HOLDER_READINESS_TIMEOUT: Duration = Duration::from_secs(5);

const SIGTERM_ESCALATION_WAIT: Duration = Duration::from_millis(250);
const SHUTDOWN_POLL_INTERVAL: Duration = Duration::from_millis(10);
const EVENT_LOOP_POLL_TIMEOUT_MS: u16 = 50;

const PTY_READ_CHUNK_LEN: usize = 32_768;
const MAX_PTY_READ_CHUNKS_PER_TURN: usize = 8;
const MAX_COORD_READ_CHUNKS_PER_TURN: usize = 64;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct PtyChildExecSpec {
    program: PathBuf,
    args: Vec<String>,
    #[serde(default = "default_attach_ctty")]
    attach_ctty: bool,
}

const fn default_attach_ctty() -> bool {
    true
}

/// Command executed inside the subsidiary PTY by `atcd pty-holder`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum HolderShellCommand {
    /// Standard production login shell (`$SHELL -l`, falling back to `passwd` shell `-l`, then `/bin/sh -l`).
    LoginShell,
    /// Explicit executable and argument vector (used for deterministic testing).
    Custom {
        program: PathBuf,
        args: Vec<String>,
        /// Whether `pty-child-exec` attaches the subsidiary PTY as the child session's
        /// controlling terminal via `TIOCSCTTY` (defaults to `true`).
        #[serde(default = "default_attach_ctty")]
        attach_ctty: bool,
    },
}

/// Launch specification passed to a detached `atcd pty-holder` subprocess.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PtyHolderLaunchSpec {
    pub tab_id: TabId,
    pub workspace_dir: PathBuf,
    pub holder_socket_path: PathBuf,
    pub scrollback_dir: PathBuf,
    pub initial_size: TerminalWindowSize,
    pub shell: HolderShellCommand,
    pub max_segment_payload_len: usize,
    pub shutdown_grace_ms: u64,
}

impl PtyHolderLaunchSpec {
    /// Constructs a production `PtyHolderLaunchSpec` with `4`-MiB `RingLog` segments and a `2`-second shutdown grace timeout.
    pub fn new_login_shell(
        tab_id: TabId,
        workspace_dir: PathBuf,
        holder_socket_path: PathBuf,
        scrollback_dir: PathBuf,
        initial_size: TerminalWindowSize,
    ) -> Self {
        Self {
            tab_id,
            workspace_dir,
            holder_socket_path,
            scrollback_dir,
            initial_size,
            shell: HolderShellCommand::LoginShell,
            max_segment_payload_len: MAX_SEGMENT_PAYLOAD_LEN,
            shutdown_grace_ms: u64::try_from(DEFAULT_SHUTDOWN_GRACE_TIMEOUT.as_millis())
                .unwrap_or(2_000),
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct StartupReadinessLine {
    ok: bool,
    holder_pid: Option<i32>,
    shell_pid: Option<u32>,
    error: Option<String>,
}

/// Pure login-shell path selector implementing Section `3.2`:
/// `$SHELL` -> `passwd` shell -> `/bin/sh`.
pub fn select_shell_path(
    env_shell: Option<&str>,
    passwd_shell: Option<&str>,
    is_executable_file: impl Fn(&Path) -> bool,
) -> PathBuf {
    for candidate in [env_shell, passwd_shell].into_iter().flatten() {
        if !candidate.is_empty() && !candidate.contains('\0') {
            let path = Path::new(candidate);
            if path.is_absolute() && is_executable_file(path) {
                return path.to_path_buf();
            }
        }
    }
    PathBuf::from("/bin/sh")
}

/// Resolves the active user's login shell executable on the host OS.
pub fn resolve_login_shell_path() -> PathBuf {
    let env_shell = std::env::var("SHELL").ok();
    let passwd_shell = User::from_uid(Uid::effective())
        .ok()
        .flatten()
        .and_then(|u| u.shell.into_os_string().into_string().ok());

    select_shell_path(
        env_shell.as_deref(),
        passwd_shell.as_deref(),
        is_executable_regular_file,
    )
}

fn is_executable_regular_file(path: &Path) -> bool {
    fs::metadata(path)
        .map(|meta| meta.is_file() && (meta.permissions().mode() & 0o111) != 0)
        .unwrap_or(false)
}

/// Handle returned by [`spawn_pty_holder`] pairing the validated [`HolderPid`] with the [`Child`] handle
/// so the spawning coordinator can reap the holder upon shutdown without leaving a zombie entry.
#[derive(Debug)]
pub struct SpawnedPtyHolder {
    pub holder_pid: HolderPid,
    pub child: Child,
}

/// Async handle returned by [`spawn_pty_holder_async`] pairing the validated [`HolderPid`],
/// optional `shell_pid` reported in the readiness handshake, and [`tokio::process::Child`] handle.
#[derive(Debug)]
pub struct AsyncSpawnedPtyHolder {
    pub holder_pid: HolderPid,
    pub shell_pid: Option<u32>,
    pub child: TokioChild,
}

/// Failure returned by [`spawn_pty_holder_async`] preserving ownership of any still-live spawned
/// [`tokio::process::Child`] and its PID so the caller can resume, terminate, and reap it safely
/// across readiness timeouts or daemon shutdown.
#[derive(Debug)]
pub struct AsyncHolderSpawnError {
    pub error: DaemonError,
    pub spawned_pid: Option<HolderPid>,
    pub child: Option<TokioChild>,
}

/// Spawns a detached `atcd pty-holder` subprocess asynchronously via `tokio::process::Command`
/// and awaits its startup readiness JSON line bounded by `readiness_timeout` and interruptible
/// immediately when `shutdown_rx` signals `true`.
///
/// Never blocks a `spawn_blocking` thread on `read_line`: if the child is paused before emitting
/// its readiness line, cancellation or timeout returns `Err(AsyncHolderSpawnError)` carrying
/// ownership of `child` and `spawned_pid` so the caller can resume, terminate, and reap it cleanly.
pub async fn spawn_pty_holder_async(
    atcd_executable: &Path,
    spec: &PtyHolderLaunchSpec,
    readiness_timeout: Duration,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Result<AsyncSpawnedPtyHolder, Box<AsyncHolderSpawnError>> {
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
                context: "serializing PtyHolderLaunchSpec",
                source,
            },
            spawned_pid: None,
            child: None,
        })
    })?;

    let mut cmd = TokioCommand::new(atcd_executable);
    cmd.args(["pty-holder", SPEC_JSON_FLAG, &spec_json])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());

    let mut child = cmd.spawn().map_err(|source| {
        Box::new(AsyncHolderSpawnError {
            error: DaemonError::HolderStartupFailed {
                tab_id: spec.tab_id,
                detail: format!("failed to spawn pty-holder process: {source}"),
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
                detail: "missing piped stdout on spawned pty-holder".to_owned(),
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
                        detail: format!("reading readiness pipe failed: {source}"),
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
                            "timed out waiting {} ms for pty-holder startup readiness handshake",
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
                detail: "pty-holder exited before readiness handshake".to_owned(),
            },
            spawned_pid,
            child: Some(child),
        }));
    };

    let parsed: StartupReadinessLine = match serde_json::from_str(&trimmed_json) {
        Ok(parsed) => parsed,
        Err(source) => {
            return Err(Box::new(AsyncHolderSpawnError {
                error: DaemonError::HolderStartupFailed {
                    tab_id: spec.tab_id,
                    detail: format!("invalid readiness JSON '{trimmed_json}': {source}"),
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
                    .unwrap_or_else(|| "unknown pty-holder startup error".to_owned()),
            },
            spawned_pid,
            child: Some(child),
        }));
    }

    let Some(raw_pid) = parsed.holder_pid else {
        return Err(Box::new(AsyncHolderSpawnError {
            error: DaemonError::HolderStartupFailed {
                tab_id: spec.tab_id,
                detail: "readiness handshake omitted holder_pid".to_owned(),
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

    Ok(AsyncSpawnedPtyHolder {
        holder_pid,
        shell_pid: parsed.shell_pid,
        child,
    })
}

/// Spawns a detached `atcd pty-holder` subprocess using `atcd_executable` (`["pty-holder", "--spec-json", ...]`)
/// and waits for its pipe readiness handshake confirming `setsid()`, `openpty(3)`, `RingLog`, and `holders/<tab_id>.sock` bind.
pub fn spawn_pty_holder(
    atcd_executable: &Path,
    spec: &PtyHolderLaunchSpec,
) -> Result<SpawnedPtyHolder, DaemonError> {
    let spec_json = serde_json::to_string(spec).map_err(|source| DaemonError::Json {
        context: "serializing PtyHolderLaunchSpec",
        source,
    })?;
    let mut cmd = Command::new(atcd_executable);
    cmd.args(["pty-holder", SPEC_JSON_FLAG, &spec_json]);
    let (holder_pid, child) = spawn_prepared_holder_command(cmd, spec.tab_id)?;
    Ok(SpawnedPtyHolder { holder_pid, child })
}

fn spawn_prepared_holder_command(
    mut cmd: Command,
    tab_id: TabId,
) -> Result<(HolderPid, Child), DaemonError> {
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());

    let mut child = cmd
        .spawn()
        .map_err(|source| DaemonError::HolderStartupFailed {
            tab_id,
            detail: format!("failed to spawn pty-holder process: {source}"),
        })?;

    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| DaemonError::HolderStartupFailed {
            tab_id,
            detail: "missing piped stdout on spawned pty-holder".to_owned(),
        })?;

    let mut reader = BufReader::new(stdout);
    let mut json_line: Option<String> = None;
    let mut line_buf = String::new();
    for _ in 0..16 {
        line_buf.clear();
        match reader.read_line(&mut line_buf) {
            Ok(0) => break,
            Ok(_) => {
                let trimmed = line_buf.trim();
                if trimmed.starts_with('{') {
                    json_line = Some(trimmed.to_owned());
                    break;
                }
            },
            Err(source) => {
                drop(reader);
                if let Err(wait_err) = child.wait() {
                    tracing::debug!(%wait_err, "failed to reap pty-holder after readiness read error");
                }
                return Err(DaemonError::HolderStartupFailed {
                    tab_id,
                    detail: format!("reading readiness pipe failed: {source}"),
                });
            },
        }
    }
    drop(reader);

    let Some(trimmed_json) = json_line else {
        let status = child.wait().ok();
        return Err(DaemonError::HolderStartupFailed {
            tab_id,
            detail: format!("pty-holder exited before readiness handshake (status: {status:?})"),
        });
    };

    let parsed: StartupReadinessLine = serde_json::from_str(&trimmed_json).map_err(|source| {
        if let Err(wait_err) = child.wait() {
            tracing::debug!(%wait_err, "failed to reap pty-holder after invalid readiness JSON");
        }
        DaemonError::HolderStartupFailed {
            tab_id,
            detail: format!("invalid readiness JSON '{trimmed_json}': {source}"),
        }
    })?;

    if !parsed.ok {
        if let Err(wait_err) = child.wait() {
            tracing::debug!(%wait_err, "failed to reap pty-holder after startup error");
        }
        return Err(DaemonError::HolderStartupFailed {
            tab_id,
            detail: parsed
                .error
                .unwrap_or_else(|| "unknown pty-holder startup error".to_owned()),
        });
    }

    let raw_pid = parsed
        .holder_pid
        .ok_or_else(|| DaemonError::HolderStartupFailed {
            tab_id,
            detail: "readiness handshake omitted holder_pid".to_owned(),
        })?;
    let holder_pid = HolderPid::try_new(raw_pid)?;
    Ok((holder_pid, child))
}

/// Entrypoint invoked by `atcd pty-child-exec --spec-json <JSON>` inside the child shell process.
///
/// Establishes a dedicated POSIX session (`setsid()`), attaches standard input (the subsidiary PTY)
/// as that session's controlling terminal (`TIOCSCTTY`), and `exec`s the login shell in-place.
pub fn run_pty_child_exec_from_json(spec_json: &str) -> Result<(), DaemonError> {
    let exec_spec: PtyChildExecSpec =
        serde_json::from_str(spec_json).map_err(|source| DaemonError::Json {
            context: "parsing PtyChildExecSpec JSON",
            source,
        })?;

    setsid().map_err(|source| DaemonError::Nix {
        context: "creating child shell POSIX session via setsid",
        source,
    })?;

    if exec_spec.attach_ctty {
        ioctl_tiocsctty(std::io::stdin()).map_err(|source| DaemonError::Rustix {
            context: "attaching subsidiary PTY as child shell controlling terminal (TIOCSCTTY)",
            source,
        })?;
    }

    let mut cmd = Command::new(&exec_spec.program);
    cmd.args(&exec_spec.args);

    let source = cmd.exec();
    Err(DaemonError::PathIo {
        context: "execing child shell inside pty-child-exec",
        path: exec_spec.program,
        source,
    })
}

/// Parses `--spec-json` and executes the detached `pty-holder` lifecycle.
pub fn run_pty_holder_from_spec_json(spec_json: &str) -> Result<(), DaemonError> {
    let spec: PtyHolderLaunchSpec =
        serde_json::from_str(spec_json).map_err(|source| DaemonError::Json {
            context: "parsing pty-holder --spec-json argument",
            source,
        })?;
    run_pty_holder_process(spec)
}

/// Executes the full detached `pty-holder` lifecycle in the current subprocess, emitting the JSON
/// readiness line on `stdout`, detaching standard streams to `/dev/null`, and serving `holders/<tab_id>.sock`.
pub fn run_pty_holder_process(spec: PtyHolderLaunchSpec) -> Result<(), DaemonError> {
    match InitializedHolder::initialize(spec) {
        Ok(mut holder) => {
            let ready = StartupReadinessLine {
                ok: true,
                holder_pid: Some(holder.holder_pid),
                shell_pid: Some(holder.shell_pid),
                error: None,
            };
            if let Err(err) = write_readiness_and_detach_stdio(&ready) {
                if let Err(sd_err) = holder.perform_shutdown_with_grace(Duration::ZERO) {
                    tracing::debug!(%sd_err, "pty-holder shutdown after readiness write error failed");
                }
                return Err(err);
            }
            holder.run_event_loop()
        },
        Err(err) => {
            let failed = StartupReadinessLine {
                ok: false,
                holder_pid: None,
                shell_pid: None,
                error: Some(err.to_string()),
            };
            if let Err(write_err) = write_readiness_line(&failed) {
                tracing::debug!(%write_err, "failed to write pty-holder startup failure line");
            }
            Err(err)
        },
    }
}

fn write_readiness_line(msg: &StartupReadinessLine) -> Result<(), DaemonError> {
    let mut line = serde_json::to_vec(msg).map_err(|source| DaemonError::Json {
        context: "serializing pty-holder readiness handshake",
        source,
    })?;
    line.push(b'\n');
    let mut stdout = std::io::stdout().lock();
    stdout.write_all(&line).map_err(|source| DaemonError::Io {
        context: "writing pty-holder readiness line",
        source,
    })?;
    stdout.flush().map_err(|source| DaemonError::Io {
        context: "flushing pty-holder readiness line",
        source,
    })
}

fn write_readiness_and_detach_stdio(msg: &StartupReadinessLine) -> Result<(), DaemonError> {
    write_readiness_line(msg)?;

    let dev_null = OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/null")
        .map_err(|source| DaemonError::PathIo {
            context: "opening /dev/null to detach pty-holder stdio",
            path: PathBuf::from("/dev/null"),
            source,
        })?;
    dup2_stdin(&dev_null).map_err(|source| DaemonError::Nix {
        context: "redirecting pty-holder stdin to /dev/null",
        source,
    })?;
    dup2_stdout(&dev_null).map_err(|source| DaemonError::Nix {
        context: "redirecting pty-holder stdout to /dev/null",
        source,
    })?;
    dup2_stderr(&dev_null).map_err(|source| DaemonError::Nix {
        context: "redirecting pty-holder stderr to /dev/null",
        source,
    })?;
    Ok(())
}

/// Explicit lifecycle states of the controller PTY descriptor inside `pty-holder`.
enum ControllerPty {
    /// Actively polled for subsidiary output and input writes.
    Active(OwnedFd),
    /// Subsidiary side reached EOF/EIO while the child process remains alive; retained without
    /// `poll(2)` registration so Linux does not trigger premature `tty_vhangup` `SIGHUP` on the child.
    DrainedAwaitingChildExit(OwnedFd),
    /// Closed after child termination or `Shutdown`.
    Closed,
}

impl ControllerPty {
    fn as_live_fd(&self) -> Option<&OwnedFd> {
        match self {
            Self::Active(fd) | Self::DrainedAwaitingChildExit(fd) => Some(fd),
            Self::Closed => None,
        }
    }

    fn transition_to_drained(&mut self) {
        if let Self::Active(fd) = core::mem::replace(self, Self::Closed) {
            *self = Self::DrainedAwaitingChildExit(fd);
        }
    }
}

struct InitializedHolder {
    spec: PtyHolderLaunchSpec,
    holder_pid: i32,
    shell_pid: u32,
    shell_pgid: Pid,
    listener: UnixListener,
    bound_socket_identity: (u64, u64),
    ring_log: RingLog,
    title_scanner: OscTitleScanner,
    pty: ControllerPty,
    input_flow: HolderInputFlow,
    child: Child,
    child_exit_code: Option<i32>,
    coordinator: Option<NonblockingFramedConn>,
}

impl InitializedHolder {
    fn initialize(spec: PtyHolderLaunchSpec) -> Result<Self, DaemonError> {
        if !spec.workspace_dir.is_absolute() || !spec.workspace_dir.is_dir() {
            return Err(DaemonError::InvalidConfig {
                reason: format!(
                    "workspace directory '{}' does not exist or is not an absolute directory",
                    spec.workspace_dir.display()
                ),
            });
        }

        // Detach into a dedicated terminal-exempt POSIX session (`setsid()`).
        match setsid() {
            Ok(_) => {},
            Err(Errno::EPERM) if getsid(None) == Ok(Pid::this()) => {},
            Err(source) => {
                return Err(DaemonError::Nix {
                    context: "creating detached POSIX session via setsid",
                    source,
                });
            },
        }

        let ring_log =
            RingLog::open_with_max_payload(&spec.scrollback_dir, spec.max_segment_payload_len)?;
        let listener = bind_private_unix_listener(&spec.holder_socket_path)?;
        listener
            .set_nonblocking(true)
            .map_err(|source| DaemonError::PathIo {
                context: "setting O_NONBLOCK on pty-holder Unix listener",
                path: spec.holder_socket_path.clone(),
                source,
            })?;
        let sock_meta = fs::symlink_metadata(&spec.holder_socket_path).map_err(|source| {
            DaemonError::PathIo {
                context: "reading bound pty-holder socket inode identity",
                path: spec.holder_socket_path.clone(),
                source,
            }
        })?;
        let bound_socket_identity = (sock_meta.dev(), sock_meta.ino());

        let OpenptyResult { master, slave } = openpty(&spec.initial_size.to_nix_winsize(), None)
            .map_err(|source| {
                cleanup_bound_socket_if_same_inode(&spec.holder_socket_path, bound_socket_identity);
                DaemonError::Nix {
                    context: "allocating pseudo-terminal via openpty",
                    source,
                }
            })?;
        if let Err(err) = set_fd_cloexec(&master).and_then(|()| set_fd_cloexec(&slave)) {
            cleanup_bound_socket_if_same_inode(&spec.holder_socket_path, bound_socket_identity);
            return Err(err);
        }

        let (program, args, attach_ctty) = match &spec.shell {
            HolderShellCommand::LoginShell => {
                (resolve_login_shell_path(), vec!["-l".to_owned()], true)
            },
            HolderShellCommand::Custom {
                program,
                args,
                attach_ctty,
            } => (program.clone(), args.clone(), *attach_ctty),
        };
        let child_exec_json = serde_json::to_string(&PtyChildExecSpec {
            program: program.clone(),
            args,
            attach_ctty,
        })
        .map_err(|source| {
            cleanup_bound_socket_if_same_inode(&spec.holder_socket_path, bound_socket_identity);
            DaemonError::Json {
                context: "serializing PtyChildExecSpec",
                source,
            }
        })?;

        let self_exe = std::env::current_exe().map_err(|source| {
            cleanup_bound_socket_if_same_inode(&spec.holder_socket_path, bound_socket_identity);
            DaemonError::Io {
                context: "resolving current atcd executable for pty-child-exec",
                source,
            }
        })?;

        let slave_in = slave.try_clone().map_err(|source| {
            cleanup_bound_socket_if_same_inode(&spec.holder_socket_path, bound_socket_identity);
            DaemonError::Io {
                context: "duplicating subsidiary PTY fd for stdin",
                source,
            }
        })?;
        let slave_out = slave.try_clone().map_err(|source| {
            cleanup_bound_socket_if_same_inode(&spec.holder_socket_path, bound_socket_identity);
            DaemonError::Io {
                context: "duplicating subsidiary PTY fd for stdout",
                source,
            }
        })?;
        if let Err(err) = set_fd_cloexec(&slave_in).and_then(|()| set_fd_cloexec(&slave_out)) {
            cleanup_bound_socket_if_same_inode(&spec.holder_socket_path, bound_socket_identity);
            return Err(err);
        }

        let term_val = std::env::var("TERM")
            .ok()
            .filter(|val| !val.trim().is_empty())
            .unwrap_or_else(|| "xterm-256color".to_owned());

        let mut cmd = build_child_trampoline_command(&self_exe, &child_exec_json);
        cmd.current_dir(&spec.workspace_dir)
            .env("TERM", term_val)
            .stdin(Stdio::from(slave_in))
            .stdout(Stdio::from(slave_out))
            .stderr(Stdio::from(slave));

        let child = match cmd.spawn() {
            Ok(c) => c,
            Err(source) => {
                cleanup_bound_socket_if_same_inode(&spec.holder_socket_path, bound_socket_identity);
                return Err(DaemonError::PathIo {
                    context: "spawning child shell trampoline in pty-holder",
                    path: program,
                    source,
                });
            },
        };

        let shell_pid = child.id();
        let shell_pid_i32 = i32::try_from(shell_pid).map_err(|_| {
            cleanup_bound_socket_if_same_inode(&spec.holder_socket_path, bound_socket_identity);
            DaemonError::InvalidHolderPid {
                raw: i64::from(shell_pid),
            }
        })?;
        let shell_pgid = Pid::from_raw(shell_pid_i32);

        set_fd_nonblocking(&master)?;

        Ok(Self {
            spec,
            holder_pid: Pid::this().as_raw(),
            shell_pid,
            shell_pgid,
            listener,
            bound_socket_identity,
            ring_log,
            title_scanner: OscTitleScanner::with_initial_title(DEFAULT_TERMINAL_TAB_TITLE),
            pty: ControllerPty::Active(master),
            input_flow: HolderInputFlow::new(MAX_PTY_INPUT_QUEUE_BYTES),
            child,
            child_exit_code: None,
            coordinator: None,
        })
    }

    fn run_event_loop(&mut self) -> Result<(), DaemonError> {
        let mut pty_read_buf = vec![0_u8; PTY_READ_CHUNK_LEN];
        let mut immediate_next_poll = false;

        loop {
            self.poll_once(immediate_next_poll)?;

            let (shutdown_before_accept, mut coord_budget_exhausted) =
                self.process_coordinator_io()?;
            if shutdown_before_accept {
                return self.perform_graceful_shutdown();
            }

            if !coord_budget_exhausted {
                let (shutdown_on_accept, accept_budget_exhausted) =
                    self.accept_incoming_coordinators()?;
                if shutdown_on_accept {
                    return self.perform_graceful_shutdown();
                }
                coord_budget_exhausted = accept_budget_exhausted;
            }

            let pty_budget_exhausted =
                self.drain_pty_output(&mut pty_read_buf, MAX_PTY_READ_CHUNKS_PER_TURN)?;
            self.flush_pty_input();

            if !coord_budget_exhausted && self.coordinator.is_some() {
                let (shutdown_after_pty, post_budget_exhausted) = self.process_coordinator_io()?;
                if shutdown_after_pty {
                    return self.perform_graceful_shutdown();
                }
                coord_budget_exhausted = post_budget_exhausted;
            }

            immediate_next_poll = pty_budget_exhausted || coord_budget_exhausted;
            self.check_spontaneous_child_exit(&mut pty_read_buf)?;
        }
    }

    fn perform_graceful_shutdown(&mut self) -> Result<(), DaemonError> {
        let grace = Duration::from_millis(self.spec.shutdown_grace_ms);
        self.perform_shutdown_with_grace(grace)
    }

    fn perform_shutdown_with_grace(&mut self, grace: Duration) -> Result<(), DaemonError> {
        let code = self.shutdown_child_process_group(grace);
        cleanup_bound_socket_if_same_inode(
            &self.spec.holder_socket_path,
            self.bound_socket_identity,
        );
        if let Some(coord) = &mut self.coordinator
            && !coord.is_write_broken()
        {
            let _ = send_event_to_coordinator(coord, &HolderEvent::ChildExited { exit_code: code });
        }
        self.coordinator = None;
        Ok(())
    }

    fn poll_once(&self, immediate: bool) -> Result<(), DaemonError> {
        let mut poll_fds = Vec::with_capacity(3);
        poll_fds.push(PollFd::new(self.listener.as_fd(), PollFlags::POLLIN));

        if let ControllerPty::Active(master) = &self.pty {
            let mut flags = PollFlags::POLLIN;
            if self.input_flow.has_queued_input() {
                flags |= PollFlags::POLLOUT;
            }
            poll_fds.push(PollFd::new(master.as_fd(), flags));
        }

        if let Some(coord) = &self.coordinator {
            let mut flags = PollFlags::POLLIN;
            if coord.has_pending_writes() {
                flags |= PollFlags::POLLOUT;
            }
            poll_fds.push(PollFd::new(coord.as_fd(), flags));
        }

        let timeout = if immediate {
            PollTimeout::ZERO
        } else {
            PollTimeout::from(EVENT_LOOP_POLL_TIMEOUT_MS)
        };
        match poll(&mut poll_fds, timeout) {
            Ok(_) | Err(Errno::EINTR) => Ok(()),
            Err(source) => Err(DaemonError::Nix {
                context: "polling pty-holder descriptors",
                source,
            }),
        }
    }

    fn accept_incoming_coordinators(&mut self) -> Result<(bool, bool), DaemonError> {
        loop {
            if self.coordinator.is_some() {
                let (shutdown_requested, budget_exhausted) = self.process_coordinator_io()?;
                if shutdown_requested || budget_exhausted {
                    return Ok((shutdown_requested, budget_exhausted));
                }
            }

            match accept_verified_unix_peer(&self.listener) {
                Ok(stream) => {
                    let Ok(mut conn) =
                        NonblockingFramedConn::new(stream, MAX_HOLDER_OUTBOUND_EVENT_BYTES)
                    else {
                        continue;
                    };
                    let (pty_input_closed, input_queue_available) =
                        self.input_flow.on_coordinator_attached();
                    let hello = HolderHello {
                        tab_id: self.spec.tab_id,
                        holder_pid: self.holder_pid,
                        shell_pid: self.shell_pid,
                        ring_start_offset: self.ring_log.start_offset(),
                        ring_end_offset: self.ring_log.end_offset(),
                        current_title: self.title_scanner.current_title().to_owned(),
                        child_exit_code: self.child_exit_code,
                        pty_input_closed,
                        input_queue_capacity: self.input_flow.capacity_u32(),
                        input_queue_available,
                    };
                    // Retain `conn` even if writing `Hello` hits `EPIPE` so any fire-and-forget
                    // command (such as `Shutdown`) sent before disconnect is drained first.
                    let _ = send_event_to_coordinator(&mut conn, &HolderEvent::Hello(hello));
                    self.coordinator = Some(conn);
                },
                Err(DaemonError::Io { source, .. }) if source.kind() == ErrorKind::WouldBlock => {
                    break;
                },
                Err(_) => break,
            }
        }
        self.process_coordinator_io()
    }

    fn drain_pty_output(
        &mut self,
        read_buf: &mut [u8],
        max_chunks: usize,
    ) -> Result<bool, DaemonError> {
        let mut hit_eof = false;
        let mut chunks_read = 0_usize;
        let mut budget_exhausted = false;

        if let ControllerPty::Active(master) = &self.pty {
            while chunks_read < max_chunks {
                match nix::unistd::read(master, read_buf) {
                    Ok(0) => {
                        hit_eof = true;
                        break;
                    },
                    Ok(n) => {
                        chunks_read += 1;
                        let chunk = &read_buf[..n];
                        let (stream_offset, _) = self.ring_log.append(chunk)?;
                        let title_updates = self.title_scanner.push(chunk);

                        // Never discard `self.coordinator` on write errors here: keep its read
                        // half alive until `process_coordinator_io` drains all queued commands.
                        if let Some(coord) = &mut self.coordinator
                            && !coord.is_write_broken()
                            && send_event_to_coordinator(coord, &HolderEvent::Output {
                                stream_offset,
                                data: chunk.to_vec(),
                            })
                        {
                            for title in title_updates {
                                if !send_event_to_coordinator(coord, &HolderEvent::TitleChanged {
                                    title,
                                }) {
                                    break;
                                }
                            }
                        }

                        if chunks_read == max_chunks {
                            budget_exhausted = true;
                        }
                    },
                    Err(Errno::EAGAIN) => break,
                    Err(Errno::EINTR) => continue,
                    Err(Errno::EIO) | Err(_) => {
                        hit_eof = true;
                        break;
                    },
                }
            }
        }

        if hit_eof {
            self.pty.transition_to_drained();
            self.input_flow.close_input_side();
            self.record_child_exit_if_needed();
            if self.child_exit_code.is_some() {
                self.pty = ControllerPty::Closed;
            }
            return Ok(false);
        }
        Ok(budget_exhausted)
    }

    fn flush_pty_input(&mut self) {
        let ControllerPty::Active(master) = &self.pty else {
            return;
        };

        let mut hit_write_error = false;
        while self.input_flow.has_queued_input() {
            let front = self.input_flow.front_queued_slice();
            if front.is_empty() {
                break;
            }
            match nix::unistd::write(master, front) {
                Ok(0) => break,
                Ok(n) => self.input_flow.record_written_to_pty(n),
                Err(Errno::EAGAIN) => break,
                Err(Errno::EINTR) => continue,
                Err(_) => {
                    hit_write_error = true;
                    break;
                },
            }
        }
        if hit_write_error {
            // Mark input closed while keeping `ControllerPty::Active` until `drain_pty_output`
            // finishes reading any buffered subsidiary output.
            self.input_flow.close_input_side();
        }
    }

    fn flush_flow_events_to_coordinator(&mut self, coord: &mut NonblockingFramedConn) {
        if coord.is_write_broken() {
            return;
        }
        let mut flow_events = Vec::new();
        self.input_flow.take_pending_events(&mut flow_events);
        for evt in &flow_events {
            if !send_event_to_coordinator(coord, evt) {
                break;
            }
        }
    }

    fn process_coordinator_io(&mut self) -> Result<(bool, bool), DaemonError> {
        let Some(mut coord) = self.coordinator.take() else {
            return Ok((false, false));
        };

        self.flush_flow_events_to_coordinator(&mut coord);
        if let Err(err) = coord.flush_nonblocking() {
            tracing::debug!(%err, "coordinator socket flush failed before read pass");
        }

        let mut shutdown_requested = false;
        self.drain_decoded_commands(&mut coord, &mut shutdown_requested);

        let mut budget_exhausted = false;
        let mut chunks_read = 0_usize;
        while !shutdown_requested
            && !coord.is_read_closed()
            && !coord.has_protocol_error()
            && chunks_read < MAX_COORD_READ_CHUNKS_PER_TURN
        {
            if !coord.is_write_broken()
                && let Err(err) = coord.flush_nonblocking()
            {
                tracing::debug!(%err, "coordinator socket flush failed during read pass");
            }
            match coord.read_available_chunks(1) {
                Ok(outcome) if outcome.chunks_read == 0 => break,
                Ok(_) => {
                    chunks_read += 1;
                    self.drain_decoded_commands(&mut coord, &mut shutdown_requested);
                    if chunks_read == MAX_COORD_READ_CHUNKS_PER_TURN {
                        budget_exhausted = true;
                    }
                },
                Err(_) => break,
            }
        }

        self.flush_flow_events_to_coordinator(&mut coord);
        if !coord.is_write_broken()
            && let Err(err) = coord.flush_nonblocking()
        {
            tracing::debug!(%err, "coordinator socket flush failed after read pass");
        }

        // Keep the connection's read half alive across read-budget turns even after `EPIPE` on the
        // write half until `read_closed` (EOF) or `protocol_error` is reached; for stalled peers
        // that overflowed the 4-MiB outbound event cap, keep draining while `budget_exhausted` is
        // true and close once all queued incoming commands have been read.
        let retain_coord = !coord.has_protocol_error()
            && !coord.is_read_closed()
            && (!coord.has_outbound_overflow() || budget_exhausted);
        if retain_coord {
            self.coordinator = Some(coord);
        }
        Ok((shutdown_requested, budget_exhausted))
    }

    fn drain_decoded_commands(
        &mut self,
        coord: &mut NonblockingFramedConn,
        shutdown_requested: &mut bool,
    ) {
        while !coord.has_protocol_error() && !*shutdown_requested {
            match coord.next_raw_frame() {
                Ok(Some((tag, payload))) => match decode_holder_command(tag, &payload) {
                    Ok(HolderCommand::Input(data)) => {
                        self.flush_pty_input();
                        if self.input_flow.accept_input(&data).is_err() {
                            coord.mark_protocol_error();
                            break;
                        }
                        self.flush_pty_input();
                        self.flush_flow_events_to_coordinator(coord);
                    },
                    Ok(HolderCommand::Resize(size)) => {
                        if let Some(master) = self.pty.as_live_fd()
                            && let Err(err) = tcsetwinsize(master, size.to_rustix_winsize())
                        {
                            tracing::debug!(%err, "TIOCSWINSZ failed on controller PTY");
                        }
                    },
                    Ok(HolderCommand::Shutdown) => {
                        *shutdown_requested = true;
                    },
                    Err(_) => {
                        coord.mark_protocol_error();
                    },
                },
                Ok(None) => break,
                Err(_) => break,
            }
        }
    }

    fn check_spontaneous_child_exit(&mut self, read_buf: &mut [u8]) -> Result<(), DaemonError> {
        if self.child_exit_code.is_some() {
            return Ok(());
        }

        if let Ok(Some(status)) = self.child.try_wait() {
            let _ = self.drain_pty_output(read_buf, MAX_PTY_READ_CHUNKS_PER_TURN * 4)?;
            match &self.pty {
                ControllerPty::DrainedAwaitingChildExit(_) => {
                    self.pty = ControllerPty::Closed;
                },
                ControllerPty::Active(master) => {
                    let mut check = [PollFd::new(master.as_fd(), PollFlags::POLLIN)];
                    if poll(&mut check, PollTimeout::ZERO).is_ok()
                        && check[0].revents().is_some_and(|r| {
                            r.contains(PollFlags::POLLHUP) && !r.contains(PollFlags::POLLIN)
                        })
                    {
                        self.pty = ControllerPty::Closed;
                        self.input_flow.close_input_side();
                    }
                },
                ControllerPty::Closed => {},
            }
            let code = exit_status_to_code(status);
            self.child_exit_code = Some(code);
            self.emit_child_exited(code);
        }
        Ok(())
    }

    fn record_child_exit_if_needed(&mut self) {
        if self.child_exit_code.is_some() {
            return;
        }
        let deadline = Instant::now() + Duration::from_millis(200);
        while Instant::now() < deadline {
            if let Ok(Some(status)) = self.child.try_wait() {
                let code = exit_status_to_code(status);
                self.child_exit_code = Some(code);
                self.emit_child_exited(code);
                return;
            }
            std::thread::sleep(SHUTDOWN_POLL_INTERVAL);
        }
    }

    fn emit_child_exited(&mut self, exit_code: i32) {
        if let Some(mut coord) = self.coordinator.take() {
            if !coord.is_write_broken() {
                self.flush_flow_events_to_coordinator(&mut coord);
                let _ =
                    send_event_to_coordinator(&mut coord, &HolderEvent::ChildExited { exit_code });
            }
            if !coord.has_protocol_error() && !coord.is_read_closed() {
                self.coordinator = Some(coord);
            }
        }
    }

    fn collect_initial_process_groups(&self) -> Vec<Pid> {
        let mut pgids = Vec::with_capacity(2);
        pgids.push(self.shell_pgid);
        if let Some(master) = self.pty.as_live_fd()
            && let Ok(fg_pgid) = tcgetpgrp(master)
            && fg_pgid.as_raw() > 0
            && !pgids.contains(&fg_pgid)
        {
            pgids.push(fg_pgid);
        }
        pgids
    }

    fn shutdown_child_process_group(&mut self, grace_timeout: Duration) -> i32 {
        let initial_pgids = self.collect_initial_process_groups();

        self.pty = ControllerPty::Closed;
        self.input_flow.close_input_side();

        let shell_pgid = self.shell_pgid;
        let child = &mut self.child;
        let child_exit_code = &mut self.child_exit_code;

        let stage =
            escalate_session_process_groups(shell_pgid, &initial_pgids, grace_timeout, || {
                if child_exit_code.is_none()
                    && let Ok(Some(status)) = child.try_wait()
                {
                    *child_exit_code = Some(exit_status_to_code(status));
                }
                child_exit_code.is_some()
            });

        if self.child_exit_code.is_none()
            && let Ok(status) = self.child.wait()
        {
            self.child_exit_code = Some(exit_status_to_code(status));
        }

        let fallback_code = match stage {
            EscalationStage::Sighup => 0,
            EscalationStage::Sigterm => -15,
            EscalationStage::Sigkill => -9,
        };
        self.child_exit_code.unwrap_or(fallback_code)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EscalationStage {
    Sighup,
    Sigterm,
    Sigkill,
}

/// Terminates every process group belonging to POSIX session `session_id` (plus any pre-collected
/// `initial_pgids`), escalating `SIGHUP` + `SIGCONT`, `SIGTERM` + `SIGCONT`, and `SIGKILL`.
///
/// Used both by `pty-holder`'s graceful shutdown handler and by `atcd serve` as a session-wide
/// fallback over `shell_pid` when a `pty-holder` cannot complete its own `Shutdown` handler.
///
/// Non-positive `session_id` values are ignored safely so `killpg(0, ...)` or `killpg(-1, ...)`
/// can never be issued.
pub fn terminate_session_process_groups(
    session_id: Pid,
    initial_pgids: &[Pid],
    grace_timeout: Duration,
) {
    if session_id.as_raw() <= 0 {
        return;
    }
    let _ = escalate_session_process_groups(session_id, initial_pgids, grace_timeout, || true);
}

fn escalate_session_process_groups(
    session_id: Pid,
    initial_pgids: &[Pid],
    grace_timeout: Duration,
    mut is_direct_child_reaped: impl FnMut() -> bool,
) -> EscalationStage {
    let mut target_pgids = Vec::with_capacity(initial_pgids.len().max(4));
    if session_id.as_raw() > 0 {
        target_pgids.push(session_id);
    }
    for &pgid in initial_pgids {
        if pgid.as_raw() > 0 && !target_pgids.contains(&pgid) {
            target_pgids.push(pgid);
        }
    }

    // Stage 1: SIGHUP + SIGCONT (one session scan at entry, plus one confirmation scan on exit).
    collect_session_process_groups(session_id, &mut target_pgids);
    signal_process_groups(&target_pgids, Signal::SIGHUP);
    signal_process_groups(&target_pgids, Signal::SIGCONT);

    let sighup_deadline = Instant::now() + grace_timeout;
    loop {
        if is_direct_child_reaped() && all_process_groups_exited(&target_pgids) {
            let prev_len = target_pgids.len();
            collect_session_process_groups(session_id, &mut target_pgids);
            if target_pgids.len() == prev_len && all_process_groups_exited(&target_pgids) {
                return EscalationStage::Sighup;
            }
            signal_process_groups(&target_pgids[prev_len..], Signal::SIGHUP);
            signal_process_groups(&target_pgids[prev_len..], Signal::SIGCONT);
        }
        if Instant::now() >= sighup_deadline {
            break;
        }
        std::thread::sleep(SHUTDOWN_POLL_INTERVAL);
    }

    // Stage 2: SIGTERM + SIGCONT (one session scan at entry, plus one confirmation scan on exit).
    collect_session_process_groups(session_id, &mut target_pgids);
    signal_process_groups(&target_pgids, Signal::SIGTERM);
    signal_process_groups(&target_pgids, Signal::SIGCONT);

    let sigterm_deadline = Instant::now() + SIGTERM_ESCALATION_WAIT;
    while Instant::now() < sigterm_deadline {
        if is_direct_child_reaped() && all_process_groups_exited(&target_pgids) {
            let prev_len = target_pgids.len();
            collect_session_process_groups(session_id, &mut target_pgids);
            if target_pgids.len() == prev_len && all_process_groups_exited(&target_pgids) {
                return EscalationStage::Sigterm;
            }
            signal_process_groups(&target_pgids[prev_len..], Signal::SIGTERM);
            signal_process_groups(&target_pgids[prev_len..], Signal::SIGCONT);
        }
        std::thread::sleep(SHUTDOWN_POLL_INTERVAL);
    }

    // Stage 3: SIGKILL (one session scan at entry, cheap `killpg(..., None)` polling inside the
    // 10-millisecond loop, and one final confirmation scan for any straggler process group).
    collect_session_process_groups(session_id, &mut target_pgids);
    signal_process_groups(&target_pgids, Signal::SIGKILL);

    let sigkill_deadline = Instant::now() + SIGTERM_ESCALATION_WAIT;
    while Instant::now() < sigkill_deadline {
        if is_direct_child_reaped() && all_process_groups_exited(&target_pgids) {
            break;
        }
        signal_process_groups(&target_pgids, Signal::SIGKILL);
        std::thread::sleep(SHUTDOWN_POLL_INTERVAL);
    }

    let prev_len = target_pgids.len();
    collect_session_process_groups(session_id, &mut target_pgids);
    if target_pgids.len() > prev_len {
        let newly_found = &target_pgids[prev_len..];
        signal_process_groups(newly_found, Signal::SIGKILL);
        let straggler_deadline = Instant::now() + SIGTERM_ESCALATION_WAIT;
        while Instant::now() < straggler_deadline && !all_process_groups_exited(newly_found) {
            signal_process_groups(newly_found, Signal::SIGKILL);
            std::thread::sleep(SHUTDOWN_POLL_INTERVAL);
        }
    }

    EscalationStage::Sigkill
}

impl Drop for InitializedHolder {
    fn drop(&mut self) {
        cleanup_bound_socket_if_same_inode(
            &self.spec.holder_socket_path,
            self.bound_socket_identity,
        );
    }
}

fn send_event_to_coordinator(coord: &mut NonblockingFramedConn, event: &HolderEvent) -> bool {
    let Ok((tag, payload)) = encode_holder_event_parts(event) else {
        coord.mark_outbound_overflow();
        return false;
    };
    match coord.enqueue_frame(tag, &payload) {
        Ok(true) => coord.flush_nonblocking().is_ok(),
        Ok(false) | Err(_) => {
            coord.mark_outbound_overflow();
            false
        },
    }
}

fn build_child_trampoline_command(self_exe: &Path, child_exec_json: &str) -> Command {
    let mut cmd = Command::new(self_exe);
    cmd.args(["pty-child-exec", SPEC_JSON_FLAG, child_exec_json]);
    cmd
}

fn is_process_group_alive(pgid: Pid) -> bool {
    match killpg(pgid, None) {
        Ok(()) | Err(Errno::EPERM) => true,
        Err(Errno::ESRCH) | Err(_) => false,
    }
}

fn all_process_groups_exited(pgids: &[Pid]) -> bool {
    pgids.iter().all(|&pgid| !is_process_group_alive(pgid))
}

fn signal_process_groups(pgids: &[Pid], signal: Signal) {
    for &pgid in pgids {
        if is_process_group_alive(pgid)
            && let Err(err) = killpg(pgid, signal)
        {
            tracing::debug!(pgid = pgid.as_raw(), ?signal, %err, "killpg delivery failed");
        }
    }
}

#[cfg(target_os = "linux")]
fn collect_session_process_groups(session_id: Pid, out: &mut Vec<Pid>) {
    let target_sid = session_id.as_raw();
    let Ok(entries) = fs::read_dir("/proc") else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if !name_str.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        let stat_path = entry.path().join("stat");
        let Ok(stat_text) = fs::read_to_string(stat_path) else {
            continue;
        };
        let Some(rparen) = stat_text.rfind(')') else {
            continue;
        };
        let fields: Vec<&str> = stat_text[rparen + 1..].split_whitespace().collect();
        if fields.len() >= 4
            && let (Ok(pgrp), Ok(sid)) = (fields[2].parse::<i32>(), fields[3].parse::<i32>())
            && sid == target_sid
            && pgrp > 0
        {
            let pgid = Pid::from_raw(pgrp);
            if !out.contains(&pgid) {
                out.push(pgid);
            }
        }
    }
}

#[cfg(target_os = "macos")]
const MACOS_PID_MAX: i32 = 99_999;

#[cfg(target_os = "macos")]
fn collect_session_process_groups(session_id: Pid, out: &mut Vec<Pid>) {
    // macOS XNU (`bsd/sys/proc_internal.h`) bounds user PIDs to `1..=PID_MAX` (`99_999`), while
    // `/bin/ps` is a setuid-root executable blocked inside macOS Seatbelt sandboxes. Probing
    // `getsid(2)` + `getpgid(2)` discovers all foreground and background job-control groups in
    // `session_id` under `#![forbid(unsafe_code)]`.
    for raw_pid in 1..=MACOS_PID_MAX {
        let pid = Pid::from_raw(raw_pid);
        if getsid(Some(pid)) == Ok(session_id)
            && let Ok(pgid) = nix::unistd::getpgid(Some(pid))
            && pgid.as_raw() > 0
            && !out.contains(&pgid)
            && getsid(Some(pid)) == Ok(session_id)
        {
            out.push(pgid);
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn collect_session_process_groups(_session_id: Pid, _out: &mut Vec<Pid>) {}

fn exit_status_to_code(status: std::process::ExitStatus) -> i32 {
    if let Some(code) = status.code() {
        code
    } else if let Some(sig) = status.signal() {
        -sig
    } else {
        -1
    }
}

fn cleanup_bound_socket_if_same_inode(socket_path: &Path, expected_dev_ino: (u64, u64)) {
    if let Ok(meta) = fs::symlink_metadata(socket_path)
        && (meta.dev(), meta.ino()) == expected_dev_ino
        && let Err(err) = fs::remove_file(socket_path)
    {
        tracing::debug!(%err, path = %socket_path.display(), "failed to unlink pty-holder socket");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn select_shell_path_prefers_env_then_passwd_then_bin_sh() {
        let allow_zsh = |p: &Path| p == Path::new("/run/current-system/sw/bin/zsh");
        assert_eq!(
            select_shell_path(
                Some("/run/current-system/sw/bin/zsh"),
                Some("/bin/bash"),
                allow_zsh,
            ),
            PathBuf::from("/run/current-system/sw/bin/zsh")
        );

        let allow_bash = |p: &Path| p == Path::new("/bin/bash");
        assert_eq!(
            select_shell_path(Some("zsh"), Some("/bin/bash"), allow_bash),
            PathBuf::from("/bin/bash")
        );
        assert_eq!(
            select_shell_path(Some("/missing/zsh"), Some("/missing/bash"), |_| false),
            PathBuf::from("/bin/sh")
        );
    }

    #[test]
    fn terminate_session_process_groups_ignores_non_positive_session_id() {
        // Must be a safe no-op rather than invoking `killpg(0, ...)` or `killpg(-1, ...)`.
        terminate_session_process_groups(Pid::from_raw(0), &[], Duration::ZERO);
        terminate_session_process_groups(Pid::from_raw(-1), &[], Duration::ZERO);
    }
}
