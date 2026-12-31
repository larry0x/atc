use {
    crate::{
        cli::SPEC_JSON_FLAG,
        error::DaemonError,
        holder_ipc::{FrameDecoder, NonblockingFramedConn, poll_fd_until},
        pty_flow::{
            ClientInputFlow, HolderCommand, HolderEvent, HolderHello, HolderInputFlow,
            MAX_HOLDER_OUTBOUND_EVENT_BYTES, MAX_PTY_INPUT_QUEUE_BYTES, TerminalWindowSize,
            decode_holder_command, decode_holder_event, encode_holder_command_parts,
            encode_holder_event_parts,
        },
        ring_log::{MAX_SEGMENT_PAYLOAD_LEN, RingLog},
        store::HolderPid,
        terminal_stream::{DEFAULT_TERMINAL_TAB_TITLE, OscTitleScanner},
        transport::{accept_verified_unix_peer, bind_private_unix_listener, verify_unix_peer_uid},
    },
    atc_protocol::TabId,
    core::time::Duration,
    nix::{
        errno::Errno,
        fcntl::{FcntlArg, FdFlag, OFlag, fcntl},
        poll::{PollFd, PollFlags, PollTimeout, poll},
        pty::{OpenptyResult, openpty},
        sys::{
            signal::{Signal, killpg},
            socket::{
                AddressFamily, SockFlag, SockType, UnixAddr, connect, getsockopt, socket, sockopt,
            },
        },
        unistd::{Pid, Uid, User, dup2_stderr, dup2_stdin, dup2_stdout, getsid, setsid, tcgetpgrp},
    },
    rustix::{process::ioctl_tiocsctty, termios::tcsetwinsize},
    serde::{Deserialize, Serialize},
    std::{
        collections::VecDeque,
        fs::{self, OpenOptions},
        io::{BufRead, BufReader, ErrorKind, Write},
        os::{
            fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd},
            unix::{
                fs::{MetadataExt, PermissionsExt},
                net::{UnixListener, UnixStream},
                process::{CommandExt, ExitStatusExt},
            },
        },
        path::{Path, PathBuf},
        process::{Child, Command, Stdio},
        time::Instant,
    },
};

/// Default `2`-second grace window after `SIGHUP` before escalating to `SIGTERM` / `SIGKILL` (`docs/spec.md` Section `3.4`).
pub const DEFAULT_SHUTDOWN_GRACE_TIMEOUT: Duration = Duration::from_secs(2);

const SIGTERM_ESCALATION_WAIT: Duration = Duration::from_millis(250);
const SHUTDOWN_POLL_INTERVAL: Duration = Duration::from_millis(10);
const EVENT_LOOP_POLL_TIMEOUT_MS: u16 = 50;

const PTY_READ_CHUNK_LEN: usize = 32_768;
const MAX_PTY_READ_CHUNKS_PER_TURN: usize = 8;
const MAX_COORD_READ_CHUNKS_PER_TURN: usize = 64;

const PTY_CLIENT_INPUT_CHUNK_LEN: usize = 4_096;
/// Maximum outbound frame buffer byte capacity (`256` kibibytes) of a coordinator-side holder socket.
pub const HOLDER_CLIENT_OUT_BUF_BYTES: usize = 256 * 1_024;
const MAX_CLIENT_OUT_BUF_BYTES: usize = HOLDER_CLIENT_OUT_BUF_BYTES;
const MAX_CLIENT_PENDING_EVENT_BYTES: usize = 16 * 1_048_576;

#[cfg(test)]
const TEST_TRAMPOLINE_MODE_ENV: &str = "ATCD_TEST_CHILD_TRAMPOLINE_MODE";
#[cfg(test)]
const TEST_CHILD_EXEC_JSON_ENV: &str = "ATCD_TEST_PTY_CHILD_EXEC_JSON";
#[cfg(test)]
const TEST_HOLDER_SPEC_JSON_ENV: &str = "ATCD_TEST_PTY_HOLDER_SPEC_JSON";
#[cfg(all(test, target_os = "macos"))]
const TEST_SKIP_TIOCSCTTY_ENV: &str = "ATCD_TEST_SKIP_TIOCSCTTY";

#[derive(Clone, Debug, Serialize, Deserialize)]
struct PtyChildExecSpec {
    program: PathBuf,
    args: Vec<String>,
}

/// Command executed inside the subsidiary PTY by `atcd pty-holder`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum HolderShellCommand {
    /// Standard production login shell (`$SHELL -l`, falling back to `passwd` shell `-l`, then `/bin/sh -l`).
    LoginShell,
    /// Explicit executable and argument vector (used for deterministic testing).
    Custom { program: PathBuf, args: Vec<String> },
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
                let _ = child.wait();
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
        let _ = child.wait();
        DaemonError::HolderStartupFailed {
            tab_id,
            detail: format!("invalid readiness JSON '{trimmed_json}': {source}"),
        }
    })?;

    if !parsed.ok {
        let _ = child.wait();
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

    #[cfg(all(test, target_os = "macos"))]
    let attach_ctty = std::env::var_os(TEST_SKIP_TIOCSCTTY_ENV).is_none();
    #[cfg(not(all(test, target_os = "macos")))]
    let attach_ctty = true;

    if attach_ctty {
        ioctl_tiocsctty(std::io::stdin()).map_err(|source| DaemonError::Rustix {
            context: "attaching subsidiary PTY as child shell controlling terminal (TIOCSCTTY)",
            source,
        })?;
    }

    let mut cmd = Command::new(&exec_spec.program);
    cmd.args(&exec_spec.args);
    #[cfg(test)]
    {
        cmd.env_remove(TEST_CHILD_EXEC_JSON_ENV)
            .env_remove(TEST_HOLDER_SPEC_JSON_ENV)
            .env_remove(TEST_TRAMPOLINE_MODE_ENV);
        #[cfg(target_os = "macos")]
        cmd.env_remove(TEST_SKIP_TIOCSCTTY_ENV);
    }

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
            write_readiness_and_detach_stdio(&ready)?;
            holder.run_event_loop()
        },
        Err(err) => {
            let failed = StartupReadinessLine {
                ok: false,
                holder_pid: None,
                shell_pid: None,
                error: Some(err.to_string()),
            };
            let _ = write_readiness_line(&failed);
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

        let (program, args) = match &spec.shell {
            HolderShellCommand::LoginShell => (resolve_login_shell_path(), vec!["-l".to_owned()]),
            HolderShellCommand::Custom { program, args } => (program.clone(), args.clone()),
        };
        let child_exec_json = serde_json::to_string(&PtyChildExecSpec {
            program: program.clone(),
            args,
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
        let _ = coord.flush_nonblocking();

        let mut shutdown_requested = false;
        self.drain_decoded_commands(&mut coord, &mut shutdown_requested);

        let mut budget_exhausted = false;
        let mut chunks_read = 0_usize;
        while !shutdown_requested
            && !coord.is_read_closed()
            && !coord.has_protocol_error()
            && chunks_read < MAX_COORD_READ_CHUNKS_PER_TURN
        {
            if !coord.is_write_broken() {
                let _ = coord.flush_nonblocking();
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
        if !coord.is_write_broken() {
            let _ = coord.flush_nonblocking();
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
                        if let Some(master) = self.pty.as_live_fd() {
                            let _ = tcsetwinsize(master, size.to_rustix_winsize());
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

    fn collect_target_process_groups(&self, out: &mut Vec<Pid>) {
        if !out.contains(&self.shell_pgid) {
            out.push(self.shell_pgid);
        }
        if let Some(master) = self.pty.as_live_fd()
            && let Ok(fg_pgid) = tcgetpgrp(master)
            && fg_pgid.as_raw() > 0
            && !out.contains(&fg_pgid)
        {
            out.push(fg_pgid);
        }
        collect_session_process_groups(self.shell_pgid, out);
    }

    fn shutdown_child_process_group(&mut self, grace_timeout: Duration) -> i32 {
        let mut target_pgids = Vec::with_capacity(4);
        self.collect_target_process_groups(&mut target_pgids);

        self.pty = ControllerPty::Closed;
        self.input_flow.close_input_side();

        signal_process_groups(&target_pgids, Signal::SIGHUP);
        signal_process_groups(&target_pgids, Signal::SIGCONT);

        let sighup_deadline = Instant::now() + grace_timeout;
        loop {
            self.try_reap_direct_child();
            if self.child_exit_code.is_some() && all_process_groups_exited(&target_pgids) {
                let prev_len = target_pgids.len();
                collect_session_process_groups(self.shell_pgid, &mut target_pgids);
                if target_pgids.len() == prev_len && all_process_groups_exited(&target_pgids) {
                    return self.child_exit_code.unwrap_or(0);
                }
                signal_process_groups(&target_pgids[prev_len..], Signal::SIGHUP);
                signal_process_groups(&target_pgids[prev_len..], Signal::SIGCONT);
            }
            if Instant::now() >= sighup_deadline {
                break;
            }
            std::thread::sleep(SHUTDOWN_POLL_INTERVAL);
        }

        collect_session_process_groups(self.shell_pgid, &mut target_pgids);
        signal_process_groups(&target_pgids, Signal::SIGTERM);
        signal_process_groups(&target_pgids, Signal::SIGCONT);
        let sigterm_deadline = Instant::now() + SIGTERM_ESCALATION_WAIT;
        while Instant::now() < sigterm_deadline {
            self.try_reap_direct_child();
            if self.child_exit_code.is_some() && all_process_groups_exited(&target_pgids) {
                let prev_len = target_pgids.len();
                collect_session_process_groups(self.shell_pgid, &mut target_pgids);
                if target_pgids.len() == prev_len && all_process_groups_exited(&target_pgids) {
                    return self.child_exit_code.unwrap_or(-15);
                }
                signal_process_groups(&target_pgids[prev_len..], Signal::SIGTERM);
                signal_process_groups(&target_pgids[prev_len..], Signal::SIGCONT);
            }
            std::thread::sleep(SHUTDOWN_POLL_INTERVAL);
        }

        loop {
            let prev_len = target_pgids.len();
            collect_session_process_groups(self.shell_pgid, &mut target_pgids);
            signal_process_groups(&target_pgids, Signal::SIGKILL);
            if target_pgids.len() == prev_len {
                break;
            }
        }
        if self.child_exit_code.is_none()
            && let Ok(status) = self.child.wait()
        {
            self.child_exit_code = Some(exit_status_to_code(status));
        }

        let sigkill_deadline = Instant::now() + SIGTERM_ESCALATION_WAIT;
        while Instant::now() < sigkill_deadline && !all_process_groups_exited(&target_pgids) {
            collect_session_process_groups(self.shell_pgid, &mut target_pgids);
            signal_process_groups(&target_pgids, Signal::SIGKILL);
            std::thread::sleep(SHUTDOWN_POLL_INTERVAL);
        }

        self.child_exit_code.unwrap_or(-9)
    }

    fn try_reap_direct_child(&mut self) {
        if self.child_exit_code.is_none()
            && let Ok(Some(status)) = self.child.try_wait()
        {
            self.child_exit_code = Some(exit_status_to_code(status));
        }
    }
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
    #[cfg(test)]
    if std::env::var_os(TEST_TRAMPOLINE_MODE_ENV).is_some() {
        let mut cmd = Command::new(self_exe);
        cmd.env_remove(TEST_HOLDER_SPEC_JSON_ENV)
            .env(TEST_CHILD_EXEC_JSON_ENV, child_exec_json)
            .args([
                "--quiet",
                "--exact",
                "pty_holder::tests::subprocess_pty_holder_helper_entrypoint",
                "--nocapture",
            ]);
        return cmd;
    }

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
        if is_process_group_alive(pgid) {
            let _ = killpg(pgid, signal);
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

fn set_fd_cloexec<F: AsFd>(fd: F) -> Result<(), DaemonError> {
    let raw_flags = fcntl(&fd, FcntlArg::F_GETFD).map_err(|source| DaemonError::Nix {
        context: "reading descriptor flags via fcntl(F_GETFD)",
        source,
    })?;
    let next_flags = FdFlag::from_bits_retain(raw_flags) | FdFlag::FD_CLOEXEC;
    fcntl(&fd, FcntlArg::F_SETFD(next_flags)).map_err(|source| DaemonError::Nix {
        context: "setting FD_CLOEXEC via fcntl(F_SETFD)",
        source,
    })?;
    Ok(())
}

fn set_fd_nonblocking<F: AsFd>(fd: F) -> Result<(), DaemonError> {
    let raw_flags = fcntl(&fd, FcntlArg::F_GETFL).map_err(|source| DaemonError::Nix {
        context: "reading descriptor flags via fcntl(F_GETFL)",
        source,
    })?;
    let next_flags = OFlag::from_bits_retain(raw_flags) | OFlag::O_NONBLOCK;
    fcntl(&fd, FcntlArg::F_SETFL(next_flags)).map_err(|source| DaemonError::Nix {
        context: "setting O_NONBLOCK via fcntl(F_SETFL)",
        source,
    })?;
    Ok(())
}

fn cleanup_bound_socket_if_same_inode(socket_path: &Path, expected_dev_ino: (u64, u64)) {
    if let Ok(meta) = fs::symlink_metadata(socket_path)
        && (meta.dev(), meta.ino()) == expected_dev_ino
    {
        let _ = fs::remove_file(socket_path);
    }
}

/// Decomposed state of a [`PtyHolderClient`] for handing off to a non-blocking coordinator event loop.
///
/// [`Self::stream`] is configured with `O_NONBLOCK`, and any retained outbound frame bytes in
/// [`Self::out_buf`] must be flushed prior to writing subsequent frames.
#[derive(Debug)]
pub struct PtyHolderClientParts {
    pub stream: UnixStream,
    pub decoder: FrameDecoder,
    pub out_buf: VecDeque<u8>,
    pub pending_events: VecDeque<HolderEvent>,
    pub input_flow: ClientInputFlow,
    pub child_exit_code: Option<i32>,
}

/// Outcome of a non-blocking connection attempt to `holders/<tab_id>.sock`.
pub enum HolderConnectAttempt {
    /// Connected, peer-UID-verified, and initial [`HolderHello`] received.
    Ready {
        client: Box<PtyHolderClient>,
        hello: HolderHello,
    },
    /// Connected and peer-UID-verified (`FD_CLOEXEC` and `O_NONBLOCK` enabled), awaiting [`HolderHello`].
    AwaitingHello(Box<PtyHolderClient>),
}

fn connect_unix_stream_nonblocking(
    socket_path: &Path,
    deadline: Option<Instant>,
    allow_backoff_wait: bool,
) -> Result<UnixStream, DaemonError> {
    let addr = UnixAddr::new(socket_path).map_err(|source| DaemonError::PathIo {
        context: "constructing AF_UNIX socket address",
        path: socket_path.to_path_buf(),
        source: std::io::Error::from_raw_os_error(source as i32),
    })?;

    loop {
        let sock_fd = socket(
            AddressFamily::Unix,
            SockType::Stream,
            SockFlag::empty(),
            None,
        )
        .map_err(|source| DaemonError::Nix {
            context: "creating non-blocking AF_UNIX client socket",
            source,
        })?;
        set_fd_cloexec(&sock_fd)?;
        set_fd_nonblocking(&sock_fd)?;

        match connect(sock_fd.as_raw_fd(), &addr) {
            Ok(()) => {
                let stream = UnixStream::from(sock_fd);
                let _ = verify_unix_peer_uid(&stream)?;
                return Ok(stream);
            },
            Err(Errno::EINTR) => {
                if !allow_backoff_wait || deadline.is_some_and(|dl| Instant::now() >= dl) {
                    return Err(DaemonError::PathIo {
                        context: "connecting to pty-holder Unix domain socket",
                        path: socket_path.to_path_buf(),
                        source: std::io::Error::from(if allow_backoff_wait {
                            ErrorKind::TimedOut
                        } else {
                            ErrorKind::Interrupted
                        }),
                    });
                }
            },
            Err(Errno::EINPROGRESS) => {
                if !allow_backoff_wait {
                    return Err(DaemonError::PathIo {
                        context: "connecting to pty-holder Unix domain socket",
                        path: socket_path.to_path_buf(),
                        source: std::io::Error::from(ErrorKind::WouldBlock),
                    });
                }
                if !poll_fd_until(sock_fd.as_fd(), PollFlags::POLLOUT, deadline)? {
                    return Err(DaemonError::PathIo {
                        context: "connecting to pty-holder Unix domain socket",
                        path: socket_path.to_path_buf(),
                        source: std::io::Error::from(ErrorKind::TimedOut),
                    });
                }
                let so_err = getsockopt(&sock_fd, sockopt::SocketError).map_err(|source| {
                    DaemonError::Nix {
                        context: "reading SO_ERROR after non-blocking AF_UNIX connect",
                        source,
                    }
                })?;
                if so_err != 0 {
                    return Err(DaemonError::PathIo {
                        context: "connecting to pty-holder Unix domain socket",
                        path: socket_path.to_path_buf(),
                        source: std::io::Error::from_raw_os_error(so_err),
                    });
                }
                let stream = UnixStream::from(sock_fd);
                let _ = verify_unix_peer_uid(&stream)?;
                return Ok(stream);
            },
            Err(Errno::EAGAIN) => {
                // Linux `unix_stream_connect` returns `EAGAIN` on an `O_NONBLOCK` socket when the
                // target listener's `SOMAXCONN` backlog is temporarily full (e.g., paused holder).
                if !allow_backoff_wait {
                    return Err(DaemonError::PathIo {
                        context: "connecting to pty-holder Unix domain socket",
                        path: socket_path.to_path_buf(),
                        source: std::io::Error::from_raw_os_error(Errno::EAGAIN as i32),
                    });
                }
                if let Some(dl) = deadline {
                    let now = Instant::now();
                    if now >= dl {
                        return Err(DaemonError::PathIo {
                            context: "connecting to pty-holder Unix domain socket",
                            path: socket_path.to_path_buf(),
                            source: std::io::Error::from(ErrorKind::TimedOut),
                        });
                    }
                    std::thread::sleep(dl.duration_since(now).min(Duration::from_millis(10)));
                } else {
                    std::thread::sleep(Duration::from_millis(10));
                }
            },
            Err(errno) => {
                return Err(DaemonError::PathIo {
                    context: "connecting to pty-holder Unix domain socket",
                    path: socket_path.to_path_buf(),
                    source: std::io::Error::from_raw_os_error(errno as i32),
                });
            },
        }
    }
}

/// Client connection used by `atcd serve` (and integration tests) to control and stream a `pty-holder`.
#[derive(Debug)]
pub struct PtyHolderClient {
    conn: NonblockingFramedConn,
    io_timeout: Option<Duration>,
    pending_events: VecDeque<HolderEvent>,
    pending_event_bytes: usize,
    input_flow: ClientInputFlow,
    child_exit_code: Option<i32>,
}

impl PtyHolderClient {
    fn from_connected_stream(
        stream: UnixStream,
        io_timeout: Option<Duration>,
    ) -> Result<Self, DaemonError> {
        set_fd_cloexec(&stream)?;
        let conn = NonblockingFramedConn::new(stream, MAX_CLIENT_OUT_BUF_BYTES)?;
        let placeholder_hello = HolderHello {
            tab_id: TabId::from_bytes([0; 16]),
            holder_pid: 1,
            shell_pid: 1,
            ring_start_offset: 0,
            ring_end_offset: 0,
            current_title: String::new(),
            child_exit_code: None,
            pty_input_closed: false,
            input_queue_capacity: u32::try_from(MAX_PTY_INPUT_QUEUE_BYTES).unwrap_or(u32::MAX),
            input_queue_available: 0,
        };
        Ok(Self {
            conn,
            io_timeout,
            pending_events: VecDeque::new(),
            pending_event_bytes: 0,
            input_flow: ClientInputFlow::from_hello(&placeholder_hello),
            child_exit_code: None,
        })
    }

    /// Connects to `holders/<tab_id>.sock` non-blockingly without sleeping (`0` blocking calls),
    /// verifies peer effective UID matches `geteuid()`, and checks if [`HolderHello`] is already readable.
    pub fn connect_nonblocking_immediate(
        socket_path: &Path,
    ) -> Result<HolderConnectAttempt, DaemonError> {
        let stream = connect_unix_stream_nonblocking(socket_path, None, false)?;
        let mut client = Self::from_connected_stream(stream, None)?;
        match client.try_poll_initial_hello_nonblocking()? {
            Some(hello) => Ok(HolderConnectAttempt::Ready {
                client: Box::new(client),
                hello,
            }),
            None => Ok(HolderConnectAttempt::AwaitingHello(Box::new(client))),
        }
    }

    /// Connects to `holders/<tab_id>.sock` non-blockingly and waits up to `hello_timeout` for [`HolderHello`],
    /// returning [`HolderConnectAttempt::AwaitingHello`] (retaining the single connected socket!) if the
    /// holder has not yet responded when `hello_timeout` elapses.
    pub fn connect_or_pending(
        socket_path: &Path,
        hello_timeout: Duration,
    ) -> Result<HolderConnectAttempt, DaemonError> {
        let deadline = Instant::now() + hello_timeout;
        let stream = connect_unix_stream_nonblocking(socket_path, Some(deadline), true)?;
        let mut client = Self::from_connected_stream(stream, None)?;
        loop {
            if let Some(hello) = client.try_poll_initial_hello_nonblocking()? {
                return Ok(HolderConnectAttempt::Ready {
                    client: Box::new(client),
                    hello,
                });
            }
            if !client.conn.poll_until(PollFlags::POLLIN, Some(deadline))? {
                if let Some(hello) = client.try_poll_initial_hello_nonblocking()? {
                    return Ok(HolderConnectAttempt::Ready {
                        client: Box::new(client),
                        hello,
                    });
                }
                return Ok(HolderConnectAttempt::AwaitingHello(Box::new(client)));
            }
        }
    }

    /// Connects to `holders/<tab_id>.sock`, verifies peer effective UID matches `geteuid()`,
    /// configures `O_NONBLOCK` and `FD_CLOEXEC`, and reads the initial [`HolderHello`] frame.
    pub fn connect(
        socket_path: &Path,
        io_timeout: Option<Duration>,
    ) -> Result<(Self, HolderHello), DaemonError> {
        let deadline = io_timeout.map(|d| Instant::now() + d);
        let stream = connect_unix_stream_nonblocking(socket_path, deadline, true)?;
        let mut client = Self::from_connected_stream(stream, io_timeout)?;
        match client.read_next_event()? {
            Some(HolderEvent::Hello(hello)) => Ok((client, hello)),
            Some(other) => Err(DaemonError::HolderProtocol {
                context: "reading initial HolderHello",
                detail: format!("expected HolderEvent::Hello, received {other:?}"),
            }),
            None => Err(DaemonError::HolderProtocol {
                context: "reading initial HolderHello",
                detail: "pty-holder closed connection before sending HolderHello".to_owned(),
            }),
        }
    }

    /// Borrows the underlying non-blocking Unix domain socket descriptor for `poll(2)` registration.
    pub fn as_fd(&self) -> BorrowedFd<'_> {
        self.conn.as_fd()
    }

    /// Non-blockingly drains available wire bytes and checks whether the initial [`HolderHello`] has arrived.
    ///
    /// Returns `Ok(None)` if the socket remains open and more bytes are needed.
    pub fn try_poll_initial_hello_nonblocking(
        &mut self,
    ) -> Result<Option<HolderHello>, DaemonError> {
        self.drain_ready_events_nonblocking()?;
        match self.pop_pending_event() {
            Some(HolderEvent::Hello(hello)) => Ok(Some(hello)),
            Some(other) => Err(DaemonError::HolderProtocol {
                context: "reading initial HolderHello",
                detail: format!("expected HolderEvent::Hello, received {other:?}"),
            }),
            None if self.conn.is_read_closed() => Err(DaemonError::HolderProtocol {
                context: "reading initial HolderHello",
                detail: "pty-holder closed connection before sending HolderHello".to_owned(),
            }),
            None => Ok(None),
        }
    }

    pub fn set_io_timeout(&mut self, timeout: Option<Duration>) -> Result<(), DaemonError> {
        self.io_timeout = timeout;
        Ok(())
    }

    pub fn input_queue_capacity(&self) -> usize {
        self.input_flow.capacity()
    }

    pub fn available_input_window(&self) -> usize {
        self.input_flow.available_window()
    }

    pub fn is_pty_input_closed(&self) -> bool {
        self.input_flow.is_closed()
    }

    /// Non-blockingly drains ready flow-control events, flushes any retained outbound frame tail,
    /// and transmits as large a prefix of `bytes` as currently fits in both `pty-holder`'s credit
    /// window and the non-blocking Unix domain socket send buffer.
    pub fn try_send_input(&mut self, bytes: &[u8]) -> Result<usize, DaemonError> {
        self.try_send_input_from_offset(bytes, 0)
    }

    fn try_send_input_from_offset(
        &mut self,
        bytes: &[u8],
        prior_sent: usize,
    ) -> Result<usize, DaemonError> {
        self.drain_ready_events_nonblocking()?;
        self.flush_conn_out_buf()?;

        if self.input_flow.is_closed() && !bytes.is_empty() {
            let latched = self.input_flow.take_closed_undelivered().unwrap_or(0);
            return Err(DaemonError::PtyInputClosed {
                accepted_bytes: prior_sent.saturating_sub(latched),
                undelivered_bytes: latched.saturating_add(bytes.len()),
            });
        }
        if bytes.is_empty() {
            return Ok(0);
        }
        if self.conn.is_read_closed() || self.conn.is_write_broken() {
            return Err(DaemonError::Io {
                context: "writing PTY input to pty-holder socket",
                source: std::io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "pty-holder closed coordinator socket",
                ),
            });
        }
        if self.conn.has_pending_writes() || self.input_flow.available_window() == 0 {
            return Ok(0);
        }

        let mut sent = 0_usize;
        while sent < bytes.len() {
            self.drain_ready_events_nonblocking()?;
            self.flush_conn_out_buf()?;

            if let Some(latched) = self.input_flow.take_closed_undelivered() {
                let total_sent = prior_sent.saturating_add(sent);
                return Err(DaemonError::PtyInputClosed {
                    accepted_bytes: total_sent.saturating_sub(latched),
                    undelivered_bytes: latched.saturating_add(bytes.len() - sent),
                });
            }
            if self.conn.is_read_closed()
                || self.conn.is_write_broken()
                || self.conn.has_pending_writes()
                || self.input_flow.available_window() == 0
                || !self.conn.is_writable_now()?
            {
                break;
            }

            let req = bytes.len() - sent;
            let chunk_len = match self
                .input_flow
                .reserve_chunk(req, PTY_CLIENT_INPUT_CHUNK_LEN)
            {
                Ok(0) => break,
                Ok(n) if self.conn.can_enqueue_payload(n) => n,
                Ok(_) => break,
                Err(latched) => {
                    let total_sent = prior_sent.saturating_add(sent);
                    return Err(DaemonError::PtyInputClosed {
                        accepted_bytes: total_sent.saturating_sub(latched),
                        undelivered_bytes: latched.saturating_add(req),
                    });
                },
            };

            let (tag, payload) = encode_holder_command_parts(&HolderCommand::Input(
                bytes[sent..sent + chunk_len].to_vec(),
            ));
            let enqueued = self.conn.enqueue_frame(tag, &payload)?;
            debug_assert!(enqueued);
            sent += chunk_len;
            self.flush_conn_out_buf()?;
        }

        self.drain_ready_events_nonblocking()?;
        if let Some(latched) = self.input_flow.take_closed_undelivered() {
            let total_sent = prior_sent.saturating_add(sent);
            return Err(DaemonError::PtyInputClosed {
                accepted_bytes: total_sent.saturating_sub(latched),
                undelivered_bytes: latched.saturating_add(bytes.len() - sent),
            });
        }
        Ok(sent)
    }

    /// Sends all of `bytes` to the PTY using credit-based flow control and non-blocking framed
    /// socket writes, delivering pastes larger than `1` MiB losslessly or failing explicitly with
    /// [`DaemonError::PtyInputBackpressure`] / [`DaemonError::PtyInputClosed`].
    pub fn send_input(&mut self, bytes: &[u8]) -> Result<(), DaemonError> {
        if bytes.is_empty() {
            let _ = self.try_send_input(bytes)?;
            return Ok(());
        }

        let deadline = self.io_timeout.map(|d| Instant::now() + d);
        let mut sent_total = 0_usize;
        while sent_total < bytes.len() {
            let accepted = self.try_send_input_from_offset(&bytes[sent_total..], sent_total)?;
            sent_total += accepted;
            if sent_total == bytes.len() {
                self.flush_input_tail_until_deadline(deadline, sent_total)?;
                return Ok(());
            }
            self.wait_for_input_progress(deadline, sent_total, bytes.len() - sent_total)?;
        }
        Ok(())
    }

    pub fn try_send_resize(&mut self, size: TerminalWindowSize) -> Result<bool, DaemonError> {
        self.enqueue_and_try_flush_control(&HolderCommand::Resize(size))
    }

    pub fn send_resize(&mut self, size: TerminalWindowSize) -> Result<(), DaemonError> {
        let deadline = self.io_timeout.map(|d| Instant::now() + d);
        let _ = self.enqueue_and_try_flush_control(&HolderCommand::Resize(size))?;
        self.flush_control_until_deadline(deadline)
    }

    pub fn try_send_shutdown(&mut self) -> Result<bool, DaemonError> {
        self.enqueue_and_try_flush_control(&HolderCommand::Shutdown)
    }

    pub fn send_shutdown(&mut self) -> Result<(), DaemonError> {
        let deadline = self.io_timeout.map(|d| Instant::now() + d);
        let _ = self.enqueue_and_try_flush_control(&HolderCommand::Shutdown)?;
        self.flush_control_until_deadline(deadline)
    }

    pub fn send_command(&mut self, cmd: &HolderCommand) -> Result<(), DaemonError> {
        match cmd {
            HolderCommand::Input(bytes) => self.send_input(bytes),
            HolderCommand::Resize(size) => self.send_resize(*size),
            HolderCommand::Shutdown => self.send_shutdown(),
        }
    }

    /// Reads the next user-visible [`HolderEvent`], returning `Ok(None)` upon clean socket EOF.
    ///
    /// Internal [`HolderEvent::InputConsumed`] and [`HolderEvent::PtyInputClosed`] flow-control
    /// frames are applied automatically to [`Self::available_input_window`] and
    /// [`Self::is_pty_input_closed`].
    pub fn read_next_event(&mut self) -> Result<Option<HolderEvent>, DaemonError> {
        if let Some(event) = self.pop_pending_event() {
            let _ = self.conn.flush_nonblocking();
            return Ok(Some(event));
        }

        let deadline = self.io_timeout.map(|d| Instant::now() + d);
        loop {
            self.flush_conn_out_buf()?;
            self.drain_decoded_wire_events()?;
            if let Some(event) = self.pop_pending_event() {
                return Ok(Some(event));
            }
            if self.conn.is_read_closed() {
                return Ok(None);
            }

            let outcome = self.conn.read_available_chunks(1)?;
            self.drain_decoded_wire_events()?;
            if let Some(event) = self.pop_pending_event() {
                return Ok(Some(event));
            }
            if self.conn.is_read_closed() {
                return Ok(None);
            }

            if outcome.chunks_read == 0 {
                let mut flags = PollFlags::POLLIN;
                if self.conn.has_pending_writes() {
                    flags |= PollFlags::POLLOUT;
                }
                if !self.conn.poll_until(flags, deadline)? {
                    return Err(DaemonError::Io {
                        context: "reading HolderEvent from pty-holder socket",
                        source: std::io::Error::from(ErrorKind::TimedOut),
                    });
                }
            }
        }
    }

    pub fn into_parts(self) -> PtyHolderClientParts {
        let (stream, decoder, out_buf) = self.conn.into_parts();
        PtyHolderClientParts {
            stream,
            decoder,
            out_buf,
            pending_events: self.pending_events,
            input_flow: self.input_flow,
            child_exit_code: self.child_exit_code,
        }
    }

    fn flush_conn_out_buf(&mut self) -> Result<(), DaemonError> {
        self.conn
            .flush_nonblocking()
            .map_err(|source| DaemonError::Io {
                context: "writing HolderCommand to pty-holder socket",
                source,
            })
    }

    fn enqueue_and_try_flush_control(&mut self, cmd: &HolderCommand) -> Result<bool, DaemonError> {
        self.drain_ready_events_nonblocking()?;
        self.flush_conn_out_buf()?;
        if self.conn.is_write_broken() || self.conn.is_read_closed() {
            return Err(DaemonError::Io {
                context: "writing HolderCommand to pty-holder socket",
                source: std::io::Error::new(
                    ErrorKind::BrokenPipe,
                    "pty-holder coordinator socket is closed",
                ),
            });
        }
        let (tag, payload) = encode_holder_command_parts(cmd);
        if !self.conn.enqueue_frame(tag, &payload)? {
            return Err(DaemonError::HolderProtocol {
                context: "queuing HolderCommand control frame",
                detail: format!(
                    "client outbound frame buffer exceeded {MAX_CLIENT_OUT_BUF_BYTES} bytes"
                ),
            });
        }
        self.flush_conn_out_buf()?;
        Ok(!self.conn.has_pending_writes())
    }

    fn flush_control_until_deadline(
        &mut self,
        deadline: Option<Instant>,
    ) -> Result<(), DaemonError> {
        while self.conn.has_pending_writes() {
            self.drain_ready_events_nonblocking()?;
            self.flush_conn_out_buf()?;
            if !self.conn.has_pending_writes() {
                return Ok(());
            }
            let mut flags = PollFlags::POLLOUT;
            if self.pending_event_bytes < MAX_CLIENT_PENDING_EVENT_BYTES {
                flags |= PollFlags::POLLIN;
            }
            if !self.conn.poll_until(flags, deadline)? {
                return Err(DaemonError::Io {
                    context: "flushing HolderCommand to pty-holder socket",
                    source: std::io::Error::new(
                        ErrorKind::TimedOut,
                        "timed out flushing outbound frame buffer to pty-holder socket",
                    ),
                });
            }
        }
        Ok(())
    }

    fn flush_input_tail_until_deadline(
        &mut self,
        deadline: Option<Instant>,
        sent_bytes: usize,
    ) -> Result<(), DaemonError> {
        while self.conn.has_pending_writes() {
            self.drain_ready_events_nonblocking()?;
            self.flush_conn_out_buf()?;
            if let Some(latched) = self.input_flow.take_closed_undelivered() {
                return Err(DaemonError::PtyInputClosed {
                    accepted_bytes: sent_bytes.saturating_sub(latched),
                    undelivered_bytes: latched,
                });
            }
            if !self.conn.has_pending_writes() {
                return Ok(());
            }
            let mut flags = PollFlags::POLLOUT;
            if self.pending_event_bytes < MAX_CLIENT_PENDING_EVENT_BYTES {
                flags |= PollFlags::POLLIN;
            }
            if !self.conn.poll_until(flags, deadline)? {
                return Err(DaemonError::PtyInputBackpressure {
                    sent_bytes,
                    remaining_bytes: 0,
                    detail: "timed out flushing final input frame bytes to pty-holder socket"
                        .to_owned(),
                });
            }
        }
        Ok(())
    }

    fn drain_ready_events_nonblocking(&mut self) -> Result<(), DaemonError> {
        self.drain_decoded_wire_events()?;
        while self.pending_event_bytes < MAX_CLIENT_PENDING_EVENT_BYTES
            && !self.conn.is_read_closed()
        {
            let outcome = self.conn.read_available_chunks(1)?;
            self.drain_decoded_wire_events()?;
            if outcome.chunks_read == 0 {
                break;
            }
        }
        Ok(())
    }

    fn drain_decoded_wire_events(&mut self) -> Result<(), DaemonError> {
        while let Some((tag, payload)) = self.conn.next_raw_frame()? {
            let event = decode_holder_event(tag, &payload)?;
            self.input_flow.observe_event(&event);
            if let HolderEvent::Hello(hello) = &event {
                self.child_exit_code = hello.child_exit_code;
            } else if let HolderEvent::ChildExited { exit_code } = &event {
                self.child_exit_code = Some(*exit_code);
            }

            if !matches!(
                event,
                HolderEvent::InputConsumed { .. } | HolderEvent::PtyInputClosed { .. }
            ) {
                self.pending_event_bytes = self
                    .pending_event_bytes
                    .saturating_add(approx_holder_event_bytes(&event));
                self.pending_events.push_back(event);
            }
        }
        Ok(())
    }

    fn pop_pending_event(&mut self) -> Option<HolderEvent> {
        let event = self.pending_events.pop_front()?;
        self.pending_event_bytes = self
            .pending_event_bytes
            .saturating_sub(approx_holder_event_bytes(&event));
        Some(event)
    }

    fn wait_for_input_progress(
        &mut self,
        deadline: Option<Instant>,
        sent_bytes: usize,
        remaining_bytes: usize,
    ) -> Result<(), DaemonError> {
        loop {
            self.drain_ready_events_nonblocking()?;
            self.flush_conn_out_buf()?;

            if let Some(latched) = self.input_flow.take_closed_undelivered() {
                return Err(DaemonError::PtyInputClosed {
                    accepted_bytes: sent_bytes.saturating_sub(latched),
                    undelivered_bytes: latched.saturating_add(remaining_bytes),
                });
            }
            if self.conn.is_read_closed() || self.conn.is_write_broken() {
                return Err(DaemonError::PtyInputBackpressure {
                    sent_bytes,
                    remaining_bytes,
                    detail: "pty-holder closed socket while waiting for PTY input progress"
                        .to_owned(),
                });
            }

            let need_credit = self.input_flow.available_window() == 0;
            let need_writable = self.conn.has_pending_writes() || !self.conn.is_writable_now()?;
            if !need_credit && !need_writable {
                return Ok(());
            }

            if need_credit && self.pending_event_bytes >= MAX_CLIENT_PENDING_EVENT_BYTES {
                return Err(DaemonError::PtyInputBackpressure {
                    sent_bytes,
                    remaining_bytes,
                    detail: "client buffered event queue reached 16 MiB while waiting for PTY stdin to drain; drain read_next_event() or use try_send_input()".to_owned(),
                });
            }

            let mut flags = PollFlags::empty();
            if self.pending_event_bytes < MAX_CLIENT_PENDING_EVENT_BYTES {
                flags |= PollFlags::POLLIN;
            }
            if need_writable {
                flags |= PollFlags::POLLOUT;
            }

            if !self.conn.poll_until(flags, deadline)? {
                return Err(DaemonError::PtyInputBackpressure {
                    sent_bytes,
                    remaining_bytes,
                    detail: if need_writable {
                        "timed out waiting for pty-holder socket send buffer to drain".to_owned()
                    } else {
                        "timed out waiting for child process to consume PTY stdin".to_owned()
                    },
                });
            }
        }
    }
}

fn approx_holder_event_bytes(event: &HolderEvent) -> usize {
    match event {
        HolderEvent::Hello(hello) => 64 + hello.current_title.len(),
        HolderEvent::Output { data, .. } => 32 + data.len(),
        HolderEvent::TitleChanged { title } => 24 + title.len(),
        HolderEvent::ChildExited { .. } => 16,
        HolderEvent::InputConsumed { .. } => 16,
        HolderEvent::PtyInputClosed { .. } => 16,
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            paths::AtcdPaths, pty_flow::encode_holder_command,
            terminal_stream::sanitize_replay_bytes,
        },
        nix::{sys::signal::kill, unistd::getpgid},
        std::io::Read,
    };

    /// Dedicated subprocess entrypoint invoked when a multi-process integration test spawns the
    /// unit-test executable as a detached `pty-holder` or `pty-child-exec` child process.
    #[test]
    fn subprocess_pty_holder_helper_entrypoint() {
        if let Ok(exec_json) = std::env::var(TEST_CHILD_EXEC_JSON_ENV) {
            let _ = run_pty_child_exec_from_json(&exec_json);
            std::process::exit(127);
        }
        let Ok(spec_json) = std::env::var(TEST_HOLDER_SPEC_JSON_ENV) else {
            return;
        };
        let spec: PtyHolderLaunchSpec =
            serde_json::from_str(&spec_json).expect("valid test PtyHolderLaunchSpec JSON");
        let code = match run_pty_holder_process(spec) {
            Ok(()) => 0,
            Err(_) => 1,
        };
        std::process::exit(code);
    }

    fn spawn_test_pty_holder(
        spec: &PtyHolderLaunchSpec,
    ) -> Result<(HolderPid, Child), DaemonError> {
        spawn_test_pty_holder_with_options(spec, true)
    }

    #[cfg(target_os = "linux")]
    fn wait_for_process_stopped(pid: Pid) {
        let stat_path = format!("/proc/{}/stat", pid.as_raw());
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            if let Ok(stat_text) = fs::read_to_string(&stat_path)
                && let Some(rparen) = stat_text.rfind(')')
                && stat_text[rparen + 1..]
                    .split_whitespace()
                    .next()
                    .is_some_and(|s| s == "T" || s == "t")
            {
                return;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    #[cfg(not(target_os = "linux"))]
    fn wait_for_process_stopped(_pid: Pid) {
        std::thread::sleep(Duration::from_millis(15));
    }

    fn spawn_test_pty_holder_with_options(
        spec: &PtyHolderLaunchSpec,
        attach_ctty: bool,
    ) -> Result<(HolderPid, Child), DaemonError> {
        let _ = attach_ctty;
        let exe = std::env::current_exe().map_err(|source| DaemonError::Io {
            context: "resolving current test executable path",
            source,
        })?;
        let spec_json = serde_json::to_string(spec).map_err(|source| DaemonError::Json {
            context: "serializing test PtyHolderLaunchSpec",
            source,
        })?;
        let mut cmd = Command::new(exe);
        cmd.env(TEST_TRAMPOLINE_MODE_ENV, "1")
            .env(TEST_HOLDER_SPEC_JSON_ENV, spec_json)
            .args([
                "--quiet",
                "--exact",
                "pty_holder::tests::subprocess_pty_holder_helper_entrypoint",
                "--nocapture",
            ]);
        #[cfg(target_os = "macos")]
        if !attach_ctty {
            cmd.env(TEST_SKIP_TIOCSCTTY_ENV, "1");
        }
        spawn_prepared_holder_command(cmd, spec.tab_id)
    }

    fn posix_cksum_crc32(data: &[u8]) -> u32 {
        fn byte_crc(val: u8) -> u32 {
            let mut c = u32::from(val) << 24;
            for _ in 0..8 {
                if (c & 0x8000_0000) != 0 {
                    c = (c << 1) ^ 0x04C1_1DB7;
                } else {
                    c <<= 1;
                }
            }
            c
        }

        let mut crc = 0_u32;
        for &b in data {
            let idx = ((crc >> 24) as u8) ^ b;
            crc = (crc << 8) ^ byte_crc(idx);
        }
        let mut n = data.len();
        while n > 0 {
            let b = (n & 0xFF) as u8;
            let idx = ((crc >> 24) as u8) ^ b;
            crc = (crc << 8) ^ byte_crc(idx);
            n >>= 8;
        }
        !crc
    }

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
    fn detached_pty_holder_survives_disconnect_drains_ringlog_scans_osc_resizes_and_reattaches()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = PathBuf::from(format!("/tmp/atc-rph1-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let ws_dir = root.join("ws");
        fs::create_dir_all(&ws_dir)?;

        let paths = AtcdPaths::from_roots(root.clone(), root.join("cfg"), root.join("st"));
        paths.ensure_state_dirs()?;

        let tab_id = TabId::from_bytes([0x01; 16]);
        let holder_sock = paths.holder_socket_path(tab_id);
        let scrollback_dir = paths.tab_scrollback_dir(tab_id);

        let spec = PtyHolderLaunchSpec {
            tab_id,
            workspace_dir: ws_dir,
            holder_socket_path: holder_sock.clone(),
            scrollback_dir: scrollback_dir.clone(),
            initial_size: TerminalWindowSize {
                cols: 90,
                rows: 30,
                pixel_w: 900,
                pixel_h: 600,
            },
            shell: HolderShellCommand::Custom {
                program: PathBuf::from("/bin/sh"),
                args: Vec::new(),
            },
            max_segment_payload_len: 4096,
            shutdown_grace_ms: 500,
        };

        let (holder_pid, mut holder_child) = spawn_test_pty_holder(&spec)?;
        let (mut client1, hello1) =
            PtyHolderClient::connect(&holder_sock, Some(Duration::from_secs(5)))?;
        assert_eq!(hello1.tab_id, tab_id);
        assert_eq!(hello1.holder_pid, holder_pid.as_raw());
        assert_eq!(hello1.current_title, "Terminal");
        assert!(!hello1.pty_input_closed);

        // 1. Verify `/dev/tty`, initial `stty size` (`30 90`), and `OSC 2` title detection.
        client1.send_input(
            b"printf '\\033]2;Phase2-Shell\\007'; pwd; test -c /dev/tty && printf 'TTY_%s\\n' OK; stty size\n",
        )?;

        let mut saw_title = false;
        let mut live_acc = String::new();
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if let Some(evt) = client1.read_next_event()? {
                match evt {
                    HolderEvent::Output { data, .. } => {
                        live_acc.push_str(&String::from_utf8_lossy(&data));
                    },
                    HolderEvent::TitleChanged { title } if title == "Phase2-Shell" => {
                        saw_title = true;
                    },
                    _ => {},
                }
                if saw_title && live_acc.contains("TTY_OK") && live_acc.contains("30 90") {
                    break;
                }
            }
        }
        assert!(saw_title);
        assert!(live_acc.contains("TTY_OK"));
        assert!(live_acc.contains("30 90"));

        // 2. Resize PTY to `50` rows x `140` cols and verify `TIOCGWINSZ` inside the shell.
        client1.send_resize(TerminalWindowSize {
            cols: 140,
            rows: 50,
            pixel_w: 1400,
            pixel_h: 1000,
        })?;
        client1.send_input(b"stty size\n")?;
        while Instant::now() < deadline && !live_acc.contains("50 140") {
            if let Some(HolderEvent::Output { data, .. }) = client1.read_next_event()? {
                live_acc.push_str(&String::from_utf8_lossy(&data));
            }
        }
        assert!(live_acc.contains("50 140"));

        // 3. Emit output + `OSC 0` title update while zero coordinator is connected.
        client1.send_input(
            b"sleep 0.15; printf '\\033]0;DetachedTitle\\007'; printf 'WHILE_%s\\n' DISCONNECTED_MARKER\n",
        )?;
        drop(client1);

        let wait_deadline = Instant::now() + Duration::from_secs(5);
        let mut ring_has_marker = false;
        while Instant::now() < wait_deadline {
            let snap = RingLog::read_retained_from_dir(&scrollback_dir)?;
            if String::from_utf8_lossy(&snap.bytes).contains("WHILE_DISCONNECTED_MARKER") {
                ring_has_marker = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        assert!(ring_has_marker);

        // 4. Reconnect as `client2` and verify updated title, replay bytes, and live interactivity.
        let (mut client2, hello2) =
            PtyHolderClient::connect(&holder_sock, Some(Duration::from_secs(5)))?;
        assert_eq!(hello2.current_title, "DetachedTitle");
        assert_eq!(hello2.child_exit_code, None);

        let sanitized = sanitize_replay_bytes(
            &RingLog::read_retained_up_to(&scrollback_dir, Some(hello2.ring_end_offset))?.bytes,
            false,
        );
        assert!(String::from_utf8_lossy(&sanitized).contains("WHILE_DISCONNECTED_MARKER"));

        client2.send_input(b"printf 'AFTER_%s\\n' REATTACH_OK\n")?;
        let mut post_reattach = String::new();
        let reattach_deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < reattach_deadline && !post_reattach.contains("AFTER_REATTACH_OK") {
            if let Some(HolderEvent::Output { data, .. }) = client2.read_next_event()? {
                post_reattach.push_str(&String::from_utf8_lossy(&data));
            }
        }
        assert!(post_reattach.contains("AFTER_REATTACH_OK"));

        client2.send_shutdown()?;
        while client2.read_next_event()?.is_some() {}
        drop(client2);

        assert!(holder_child.wait()?.success());
        assert!(!holder_sock.exists());

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn shutdown_escalates_across_shell_and_separate_foreground_job_process_groups()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = PathBuf::from(format!("/tmp/atc-rph2-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let ws_dir = root.join("ws");
        fs::create_dir_all(&ws_dir)?;

        let paths = AtcdPaths::from_roots(root.clone(), root.join("cfg"), root.join("st"));
        paths.ensure_state_dirs()?;

        // Part A: Same-group stubborn background child ignoring `SIGHUP` + `SIGTERM` respects grace timeout.
        let tab_a = TabId::from_bytes([0x02; 16]);
        let sock_a = paths.holder_socket_path(tab_a);
        let spec_a = PtyHolderLaunchSpec {
            tab_id: tab_a,
            workspace_dir: ws_dir.clone(),
            holder_socket_path: sock_a.clone(),
            scrollback_dir: paths.tab_scrollback_dir(tab_a),
            initial_size: TerminalWindowSize::default(),
            shell: HolderShellCommand::Custom {
                program: PathBuf::from("/bin/sh"),
                args: vec![
                    "-c".to_owned(),
                    "trap '' HUP TERM; (trap '' HUP TERM; while :; do sleep 1; done) & printf '\\nBG_PID=%s:READY\\n' \"$!\"; wait".to_owned(),
                ],
            },
            max_segment_payload_len: 4096,
            shutdown_grace_ms: 200,
        };

        let (_, mut holder_a) = spawn_test_pty_holder(&spec_a)?;
        let (mut client_a, hello_a) =
            PtyHolderClient::connect(&sock_a, Some(Duration::from_secs(5)))?;
        let shell_pgid_a = Pid::from_raw(i32::try_from(hello_a.shell_pid)?);

        let mut out_a = String::new();
        let mut bg_pid: Option<Pid> = None;
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline && bg_pid.is_none() {
            if let Some(HolderEvent::Output { data, .. }) = client_a.read_next_event()? {
                out_a.push_str(&String::from_utf8_lossy(&data));
                for line in out_a.lines() {
                    if let Some(idx) = line.find("BG_PID=")
                        && let Some((digits, _)) =
                            line[idx + "BG_PID=".len()..].split_once(":READY")
                        && !digits.is_empty()
                        && digits.chars().all(|ch| ch.is_ascii_digit())
                        && let Ok(parsed) = digits.parse::<i32>()
                    {
                        bg_pid = Some(Pid::from_raw(parsed));
                    }
                }
            }
        }
        let bg_pid = bg_pid.expect("stubborn background child PID should be printed");

        let started_a = Instant::now();
        client_a.send_shutdown()?;
        while client_a.read_next_event()?.is_some() {}
        assert!(started_a.elapsed() >= Duration::from_millis(180));
        assert!(holder_a.wait()?.success());
        assert_eq!(kill(bg_pid, None), Err(Errno::ESRCH));
        assert_eq!(killpg(shell_pgid_a, None), Err(Errno::ESRCH));
        assert!(!sock_a.exists());

        // Part B: Job-control shell (`/bin/sh -m`) placing foreground job in `fg_pgid != shell_pgid`.
        let tab_b = TabId::from_bytes([0x03; 16]);
        let sock_b = paths.holder_socket_path(tab_b);
        let spec_b = PtyHolderLaunchSpec {
            tab_id: tab_b,
            workspace_dir: ws_dir,
            holder_socket_path: sock_b.clone(),
            scrollback_dir: paths.tab_scrollback_dir(tab_b),
            initial_size: TerminalWindowSize::default(),
            shell: HolderShellCommand::Custom {
                program: PathBuf::from("/bin/sh"),
                args: vec!["-m".to_owned()],
            },
            max_segment_payload_len: 4096,
            shutdown_grace_ms: 200,
        };

        let (_, mut holder_b) = spawn_test_pty_holder(&spec_b)?;
        let (mut client_b, hello_b) =
            PtyHolderClient::connect(&sock_b, Some(Duration::from_secs(5)))?;
        let shell_pgid_b = Pid::from_raw(i32::try_from(hello_b.shell_pid)?);

        client_b.send_input(
            b"/bin/sh -c 'trap \"\" HUP TERM; printf \"\\nFG_JOB=%s:READY\\n\" \"$$\"; while :; do sleep 1; done'\n",
        )?;

        let mut out_b = String::new();
        let mut fg_pid: Option<Pid> = None;
        let deadline_b = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline_b && fg_pid.is_none() {
            if let Some(HolderEvent::Output { data, .. }) = client_b.read_next_event()? {
                out_b.push_str(&String::from_utf8_lossy(&data));
                for line in out_b.lines() {
                    if let Some(idx) = line.find("FG_JOB=")
                        && let Some((digits, _)) =
                            line[idx + "FG_JOB=".len()..].split_once(":READY")
                        && !digits.is_empty()
                        && digits.chars().all(|ch| ch.is_ascii_digit())
                        && let Ok(parsed) = digits.parse::<i32>()
                    {
                        fg_pid = Some(Pid::from_raw(parsed));
                    }
                }
            }
        }
        let fg_pid = fg_pid.expect("foreground job PID should be printed");
        let fg_pgid = getpgid(Some(fg_pid))?;
        assert_ne!(fg_pgid, shell_pgid_b);

        client_b.send_shutdown()?;
        while client_b.read_next_event()?.is_some() {}
        assert!(holder_b.wait()?.success());
        assert_eq!(kill(fg_pid, None), Err(Errno::ESRCH));
        assert_eq!(killpg(fg_pgid, None), Err(Errno::ESRCH));
        assert!(!sock_b.exists());

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn large_paste_during_temporary_stdin_pause_delivers_all_bytes_losslessly()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = PathBuf::from(format!("/tmp/atc-rph3-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let ws_dir = root.join("ws");
        fs::create_dir_all(&ws_dir)?;

        let paths = AtcdPaths::from_roots(root.clone(), root.join("cfg"), root.join("st"));
        paths.ensure_state_dirs()?;

        let tab_id = TabId::from_bytes([0x04; 16]);
        let holder_sock = paths.holder_socket_path(tab_id);

        let paste_len = 1_572_864_usize;
        let paste_payload: Vec<u8> = (0..paste_len)
            .map(|i| ((i.wrapping_mul(31).wrapping_add(i >> 7)) % 95) as u8 + 32)
            .collect();
        let expected_crc = posix_cksum_crc32(&paste_payload);

        let script = format!(
            "stty -icanon -echo min 1 time 0; printf '\\nPAUSE_READY\\n'; sleep 0.3; out=$(head -c {paste_len} | cksum); printf '\\nCKSUM=%s:DONE\\n' \"$out\""
        );
        let spec = PtyHolderLaunchSpec {
            tab_id,
            workspace_dir: ws_dir,
            holder_socket_path: holder_sock.clone(),
            scrollback_dir: paths.tab_scrollback_dir(tab_id),
            initial_size: TerminalWindowSize::default(),
            shell: HolderShellCommand::Custom {
                program: PathBuf::from("/bin/sh"),
                args: vec!["-c".to_owned(), script],
            },
            max_segment_payload_len: 65_536,
            shutdown_grace_ms: 100,
        };

        let (_, mut holder_child) = spawn_test_pty_holder(&spec)?;
        let (mut client, hello) =
            PtyHolderClient::connect(&holder_sock, Some(Duration::from_secs(10)))?;
        assert_eq!(
            hello.input_queue_capacity as usize,
            MAX_PTY_INPUT_QUEUE_BYTES
        );
        assert_eq!(
            hello.input_queue_available as usize,
            MAX_PTY_INPUT_QUEUE_BYTES
        );

        let mut out = String::new();
        let ready_deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < ready_deadline && !out.contains("PAUSE_READY") {
            if let Some(HolderEvent::Output { data, .. }) = client.read_next_event()? {
                out.push_str(&String::from_utf8_lossy(&data));
            }
        }
        assert!(out.contains("PAUSE_READY"));

        client.send_input(&paste_payload)?;

        let mut observed_cksum: Option<(u32, usize)> = None;
        let finish_deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < finish_deadline && observed_cksum.is_none() {
            if let Some(HolderEvent::Output { data, .. }) = client.read_next_event()? {
                out.push_str(&String::from_utf8_lossy(&data));
                for line in out.lines() {
                    if let Some(idx) = line.find("CKSUM=")
                        && let Some((raw, _)) = line[idx + "CKSUM=".len()..].split_once(":DONE")
                    {
                        let mut parts = raw.split_whitespace();
                        if let (Some(crc_s), Some(len_s)) = (parts.next(), parts.next())
                            && let (Ok(crc), Ok(len)) =
                                (crc_s.parse::<u32>(), len_s.parse::<usize>())
                        {
                            observed_cksum = Some((crc, len));
                        }
                    }
                }
            }
        }
        assert_eq!(observed_cksum, Some((expected_crc, paste_len)));

        client.send_shutdown()?;
        while client.read_next_event()?.is_some() {}
        drop(client);
        assert!(holder_child.wait()?.success());

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn backpressure_paused_holder_output_flood_and_credit_violations_keep_controls_responsive()
    -> Result<(), Box<dyn core::error::Error>> {
        struct ResumeOnDrop(Pid);
        impl Drop for ResumeOnDrop {
            fn drop(&mut self) {
                let _ = kill(self.0, Signal::SIGCONT);
            }
        }

        let root = PathBuf::from(format!("/tmp/atc-rph4-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let ws_dir = root.join("ws");
        fs::create_dir_all(&ws_dir)?;

        let paths = AtcdPaths::from_roots(root.clone(), root.join("cfg"), root.join("st"));
        paths.ensure_state_dirs()?;

        // 1. Unread stdin + paused holder (`SIGSTOP`/`SIGCONT`): non-blocking paste never blocks,
        //    blocking timeout preserves framing in `out_buf`, and `Resize` + `Shutdown` execute cleanly.
        let tab_1 = TabId::from_bytes([0x05; 16]);
        let sock_1 = paths.holder_socket_path(tab_1);
        let spec_1 = PtyHolderLaunchSpec {
            tab_id: tab_1,
            workspace_dir: ws_dir.clone(),
            holder_socket_path: sock_1.clone(),
            scrollback_dir: paths.tab_scrollback_dir(tab_1),
            initial_size: TerminalWindowSize::default(),
            shell: HolderShellCommand::Custom {
                program: PathBuf::from("/bin/sh"),
                args: vec![
                    "-c".to_owned(),
                    "stty -icanon -echo; printf 'READY_BACKPRESSURE\\n'; sleep 60".to_owned(),
                ],
            },
            max_segment_payload_len: 4096,
            shutdown_grace_ms: 100,
        };

        let (holder_pid_1, mut holder_1) = spawn_test_pty_holder(&spec_1)?;
        let raw_pid_1 = Pid::from_raw(holder_pid_1.as_raw());
        let (mut client_1, _) = PtyHolderClient::connect(&sock_1, Some(Duration::from_secs(5)))?;

        let mut out_1 = String::new();
        let deadline_1 = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline_1 && !out_1.contains("READY_BACKPRESSURE") {
            if let Some(HolderEvent::Output { data, .. }) = client_1.read_next_event()? {
                out_1.push_str(&String::from_utf8_lossy(&data));
            }
        }
        assert!(out_1.contains("READY_BACKPRESSURE"));

        // Pause `pty-holder` (`SIGSTOP`) and wait until the kernel scheduler confirms it has
        // stopped so no concurrent in-flight `read(2)` on another CPU core drains socket bytes
        // during the non-blocking / timeout backpressure assertions below.
        kill(raw_pid_1, Signal::SIGSTOP)?;
        let guard = ResumeOnDrop(raw_pid_1);
        wait_for_process_stopped(raw_pid_1);

        let started_nb = Instant::now();
        let chunk = vec![b'p'; 65_536];
        let mut nb_accepted = 0_usize;
        for _ in 0..24 {
            let n = client_1.try_send_input(&chunk)?;
            nb_accepted += n;
            if n == 0 {
                break;
            }
        }
        assert!(started_nb.elapsed() < Duration::from_millis(250));
        assert!(nb_accepted < MAX_PTY_INPUT_QUEUE_BYTES);
        assert_eq!(client_1.try_send_input(&chunk)?, 0);

        client_1.set_io_timeout(Some(Duration::from_millis(50)))?;
        assert!(matches!(
            client_1.send_input(&chunk),
            Err(DaemonError::PtyInputBackpressure { .. })
        ));

        // Queue `Resize` while holder is still paused, then resume (`SIGCONT`).
        let _ = client_1.try_send_resize(TerminalWindowSize {
            cols: 110,
            rows: 36,
            pixel_w: 1100,
            pixel_h: 720,
        })?;
        kill(raw_pid_1, Signal::SIGCONT)?;
        drop(guard);

        // Now saturate the remaining `1`-MiB holder input queue while `sleep 60` leaves stdin unread.
        let paste = vec![b'x'; 1_572_864];
        client_1.set_io_timeout(Some(Duration::from_millis(200)))?;
        match client_1.send_input(&paste) {
            Err(DaemonError::PtyInputBackpressure {
                sent_bytes,
                remaining_bytes,
                ..
            }) => {
                assert!(nb_accepted + sent_bytes >= MAX_PTY_INPUT_QUEUE_BYTES);
                assert_eq!(sent_bytes + remaining_bytes, paste.len());
            },
            other => panic!("expected PtyInputBackpressure, got {other:?}"),
        }
        assert_eq!(client_1.available_input_window(), 0);
        assert_eq!(client_1.try_send_input(&chunk)?, 0);

        // Raw peer violating the credit window is disconnected cleanly without wedging `pty-holder`.
        let PtyHolderClientParts { mut stream, .. } = client_1.into_parts();
        stream.set_nonblocking(false)?;
        let _ = stream.write_all(&encode_holder_command(&HolderCommand::Input(vec![
            b'z';
            4096
        ]))?);
        let _ = stream.flush();
        let mut eof_buf = [0_u8; 4096];
        let mut hit_disconnect = false;
        let disc_deadline = Instant::now() + Duration::from_secs(3);
        stream.set_read_timeout(Some(Duration::from_millis(500)))?;
        while Instant::now() < disc_deadline {
            match stream.read(&mut eof_buf) {
                Ok(0) | Err(_) => {
                    hit_disconnect = true;
                    break;
                },
                Ok(_) => {},
            }
        }
        assert!(hit_disconnect);
        drop(stream);

        // Reconnect a compliant coordinator: `HolderHello` advertises `input_queue_available == 0`,
        // and `Resize` + `Shutdown` execute immediately!
        let (mut client_1b, hello_1b) =
            PtyHolderClient::connect(&sock_1, Some(Duration::from_secs(5)))?;
        assert_eq!(hello_1b.input_queue_available, 0);
        client_1b.send_resize(TerminalWindowSize {
            cols: 120,
            rows: 40,
            pixel_w: 1200,
            pixel_h: 800,
        })?;
        client_1b.send_shutdown()?;
        while client_1b.read_next_event()?.is_some() {}
        assert!(holder_1.wait()?.success());
        assert!(!sock_1.exists());

        // 2. Continuous PTY output flood never starves coordinator reattachment or shutdown.
        let tab_2 = TabId::from_bytes([0x06; 16]);
        let sock_2 = paths.holder_socket_path(tab_2);
        let spec_2 = PtyHolderLaunchSpec {
            tab_id: tab_2,
            workspace_dir: ws_dir,
            holder_socket_path: sock_2.clone(),
            scrollback_dir: paths.tab_scrollback_dir(tab_2),
            initial_size: TerminalWindowSize::default(),
            shell: HolderShellCommand::Custom {
                program: PathBuf::from("/bin/sh"),
                args: vec![
                    "-c".to_owned(),
                    "while :; do printf 'FLOOD_CHUNK_0123456789ABCDEF_0123456789ABCDEF\\n'; done"
                        .to_owned(),
                ],
            },
            max_segment_payload_len: 65_536,
            shutdown_grace_ms: 100,
        };

        let (_, mut holder_2) = spawn_test_pty_holder(&spec_2)?;
        let (mut flood_c1, _) = PtyHolderClient::connect(&sock_2, Some(Duration::from_secs(5)))?;
        let mut saw_flood = false;
        let flood_deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < flood_deadline && !saw_flood {
            if let Some(HolderEvent::Output { data, .. }) = flood_c1.read_next_event()?
                && String::from_utf8_lossy(&data).contains("FLOOD_CHUNK")
            {
                saw_flood = true;
            }
        }
        assert!(saw_flood);
        drop(flood_c1);

        let (mut flood_c2, _) = PtyHolderClient::connect(&sock_2, Some(Duration::from_secs(5)))?;
        flood_c2.send_shutdown()?;
        while flood_c2.read_next_event()?.is_some() {}
        assert!(holder_2.wait()?.success());
        assert!(!sock_2.exists());

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn reconnect_after_child_closes_tty_streams_while_still_alive_rejects_input_immediately()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = PathBuf::from(format!("/tmp/atc-rph5-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let ws_dir = root.join("ws");
        fs::create_dir_all(&ws_dir)?;

        let paths = AtcdPaths::from_roots(root.clone(), root.join("cfg"), root.join("st"));
        paths.ensure_state_dirs()?;

        let tab_id = TabId::from_bytes([0x07; 16]);
        let holder_sock = paths.holder_socket_path(tab_id);

        let spec = PtyHolderLaunchSpec {
            tab_id,
            workspace_dir: ws_dir,
            holder_socket_path: holder_sock.clone(),
            scrollback_dir: paths.tab_scrollback_dir(tab_id),
            initial_size: TerminalWindowSize::default(),
            shell: HolderShellCommand::Custom {
                program: PathBuf::from("/bin/sh"),
                args: vec![
                    "-c".to_owned(),
                    "printf 'DETACH_TTY_NOW\\n'; exec </dev/null >/dev/null 2>/dev/null; sleep 60"
                        .to_owned(),
                ],
            },
            max_segment_payload_len: 4096,
            shutdown_grace_ms: 100,
        };

        let (_, mut holder_child) = spawn_test_pty_holder_with_options(&spec, false)?;
        let (mut client1, _) =
            PtyHolderClient::connect(&holder_sock, Some(Duration::from_secs(5)))?;

        let mut out = String::new();
        let ready_deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < ready_deadline && !out.contains("DETACH_TTY_NOW") {
            if let Some(HolderEvent::Output { data, .. }) = client1.read_next_event()? {
                out.push_str(&String::from_utf8_lossy(&data));
            }
        }
        assert!(out.contains("DETACH_TTY_NOW"));

        let close_deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < close_deadline {
            match client1.try_send_input(b"x") {
                Err(DaemonError::PtyInputClosed { .. }) => break,
                Ok(_) => std::thread::sleep(Duration::from_millis(15)),
                Err(other) => return Err(Box::new(other)),
            }
        }
        assert!(client1.is_pty_input_closed());
        drop(client1);

        // Reconnect `client2` while `sleep 60` remains alive (`child_exit_code == None`).
        let (mut client2, hello2) =
            PtyHolderClient::connect(&holder_sock, Some(Duration::from_secs(5)))?;
        assert_eq!(hello2.child_exit_code, None);
        assert!(hello2.pty_input_closed);
        assert_eq!(hello2.input_queue_available, 0);
        assert!(client2.is_pty_input_closed());

        let started_reject = Instant::now();
        assert!(matches!(
            client2.try_send_input(b"hello"),
            Err(DaemonError::PtyInputClosed {
                accepted_bytes: 0,
                undelivered_bytes: 5,
            })
        ));
        assert!(matches!(
            client2.send_input(b"hello"),
            Err(DaemonError::PtyInputClosed {
                accepted_bytes: 0,
                undelivered_bytes: 5,
            })
        ));
        assert!(started_reject.elapsed() < Duration::from_millis(250));

        client2.send_shutdown()?;
        while client2.read_next_event()?.is_some() {}
        drop(client2);

        assert!(holder_child.wait()?.success());
        assert!(!holder_sock.exists());

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn shutdown_from_disconnecting_client_succeeds_across_read_budgets_during_output_flood()
    -> Result<(), Box<dyn core::error::Error>> {
        use crate::holder_ipc::encode_raw_frame;

        let root = PathBuf::from(format!("/tmp/atc-rph6-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let ws_dir = root.join("ws");
        fs::create_dir_all(&ws_dir)?;

        let paths = AtcdPaths::from_roots(root.clone(), root.join("cfg"), root.join("st"));
        paths.ensure_state_dirs()?;

        let tab_id = TabId::from_bytes([0x08; 16]);
        let holder_sock = paths.holder_socket_path(tab_id);

        // Child floods stdout continuously without reading stdin so `drain_pty_output` hits
        // `EPIPE` immediately when the client disconnects after queuing `> 64` socket read chunks.
        let spec = PtyHolderLaunchSpec {
            tab_id,
            workspace_dir: ws_dir,
            holder_socket_path: holder_sock.clone(),
            scrollback_dir: paths.tab_scrollback_dir(tab_id),
            initial_size: TerminalWindowSize::default(),
            shell: HolderShellCommand::Custom {
                program: PathBuf::from("/bin/sh"),
                args: vec![
                    "-c".to_owned(),
                    "while :; do printf 'FLOOD_LINE_0123456789ABCDEF_0123456789ABCDEF\\n'; done"
                        .to_owned(),
                ],
            },
            max_segment_payload_len: 65_536,
            shutdown_grace_ms: 100,
        };

        let (_, mut holder_child) = spawn_test_pty_holder(&spec)?;
        let (mut client, _) = PtyHolderClient::connect(&holder_sock, Some(Duration::from_secs(5)))?;

        // Wait until stdout flood is actively streaming.
        let mut saw_flood = false;
        let ready_deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < ready_deadline && !saw_flood {
            if let Some(HolderEvent::Output { data, .. }) = client.read_next_event()?
                && String::from_utf8_lossy(&data).contains("FLOOD_LINE")
            {
                saw_flood = true;
            }
        }
        assert!(saw_flood);

        // Decompose into raw stream, shut down the client's read half first (forcing immediate
        // `EPIPE` on holder writes), then transmit `120,000` `Resize` frames (`1,080,000` wire
        // bytes > `MAX_COORD_READ_CHUNKS_PER_TURN * 16 KiB` = `1,048,576` bytes) followed by
        // `Shutdown`, and drop the socket immediately without reading.
        let parts = client.into_parts();
        let mut raw_stream = parts.stream;
        raw_stream.set_nonblocking(false)?;
        let _ = raw_stream.shutdown(std::net::Shutdown::Read);

        let (resize_tag, resize_payload) =
            encode_holder_command_parts(&HolderCommand::Resize(TerminalWindowSize::default()));
        let resize_frame = encode_raw_frame(resize_tag, &resize_payload)?;
        let (shutdown_tag, shutdown_payload) =
            encode_holder_command_parts(&HolderCommand::Shutdown);
        let shutdown_frame = encode_raw_frame(shutdown_tag, &shutdown_payload)?;

        let mut burst = Vec::with_capacity(resize_frame.len() * 120_000 + shutdown_frame.len());
        for _ in 0..120_000 {
            burst.extend_from_slice(&resize_frame);
        }
        burst.extend_from_slice(&shutdown_frame);
        raw_stream.write_all(&burst)?;
        drop(raw_stream);

        let exit_deadline = Instant::now() + Duration::from_secs(10);
        let mut holder_exited = false;
        while Instant::now() < exit_deadline {
            if let Some(status) = holder_child.try_wait()? {
                assert!(status.success());
                holder_exited = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        if !holder_exited {
            let _ = holder_child.kill();
            let _ = holder_child.wait();
        }
        assert!(
            holder_exited,
            "pty-holder must drain multi-budget queued Shutdown even after write EPIPE"
        );
        assert!(!holder_sock.exists());

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn shutdown_terminates_sighup_ignoring_background_process_group()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = PathBuf::from(format!("/tmp/atc-rph7-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let ws_dir = root.join("ws");
        fs::create_dir_all(&ws_dir)?;

        let paths = AtcdPaths::from_roots(root.clone(), root.join("cfg"), root.join("st"));
        paths.ensure_state_dirs()?;

        let tab_id = TabId::from_bytes([0x09; 16]);
        let holder_sock = paths.holder_socket_path(tab_id);

        // Use POSIX job-control shell (`/bin/sh -m`) so a background job (`... &`) is placed in
        // its own process group (`bg_pgid != shell_pgid`) while `tcgetpgrp` remains `shell_pgid`.
        let spec = PtyHolderLaunchSpec {
            tab_id,
            workspace_dir: ws_dir,
            holder_socket_path: holder_sock.clone(),
            scrollback_dir: paths.tab_scrollback_dir(tab_id),
            initial_size: TerminalWindowSize::default(),
            shell: HolderShellCommand::Custom {
                program: PathBuf::from("/bin/sh"),
                args: vec!["-m".to_owned()],
            },
            max_segment_payload_len: 4096,
            shutdown_grace_ms: 150,
        };

        let (_, mut holder_child) = spawn_test_pty_holder(&spec)?;
        let (mut client, hello) =
            PtyHolderClient::connect(&holder_sock, Some(Duration::from_secs(5)))?;
        let shell_pgid = Pid::from_raw(i32::try_from(hello.shell_pid)?);

        client.send_input(
            b"/bin/sh -c 'trap \"\" HUP; printf \"\\nBG_JOB=%s:READY\\n\" \"$$\"; while :; do sleep 1; done' &\n",
        )?;

        let mut output = String::new();
        let mut bg_pid: Option<Pid> = None;
        let ready_deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < ready_deadline && bg_pid.is_none() {
            if let Some(HolderEvent::Output { data, .. }) = client.read_next_event()? {
                output.push_str(&String::from_utf8_lossy(&data));
                for line in output.lines() {
                    if let Some(idx) = line.find("BG_JOB=")
                        && let Some((digits, _)) =
                            line[idx + "BG_JOB=".len()..].split_once(":READY")
                        && !digits.is_empty()
                        && digits.chars().all(|ch| ch.is_ascii_digit())
                        && let Ok(parsed) = digits.parse::<i32>()
                    {
                        bg_pid = Some(Pid::from_raw(parsed));
                    }
                }
            }
        }
        let bg_pid = bg_pid.expect("background job PID should be printed");
        let bg_pgid = getpgid(Some(bg_pid))?;
        assert_ne!(bg_pgid, shell_pgid);
        assert!(is_process_group_alive(bg_pgid));

        client.send_shutdown()?;
        while client.read_next_event()?.is_some() {}
        drop(client);

        assert!(holder_child.wait()?.success());
        assert_eq!(kill(bg_pid, None), Err(Errno::ESRCH));
        assert!(
            !is_process_group_alive(bg_pgid),
            "SIGHUP-ignoring background job process group in child session must be terminated"
        );

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn send_input_reports_full_request_delivery_counts_when_pty_closes_after_first_window()
    -> Result<(), Box<dyn core::error::Error>> {
        use {crate::holder_ipc::encode_raw_frame, std::sync::Barrier};

        // 1. Deterministic framed-socket test exercising `try_send_input_from_offset` directly
        //    with `prior_sent > 0` when `PtyInputClosed` arrives after an earlier window succeeded.
        let root = PathBuf::from(format!("/tmp/atc-rph8-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let ws_dir = root.join("ws");
        fs::create_dir_all(&ws_dir)?;

        let paths = AtcdPaths::from_roots(root.clone(), root.join("cfg"), root.join("st"));
        paths.ensure_state_dirs()?;

        let mock_sock = paths.holders_dir.join("mock-flow.sock");
        let listener = bind_private_unix_listener(&mock_sock)?;
        listener.set_nonblocking(false)?;

        let iter1_returned = Barrier::new(2);
        let closure_written = Barrier::new(2);

        std::thread::scope(|scope| -> Result<(), Box<dyn core::error::Error>> {
            let server = scope.spawn(|| -> Result<(), DaemonError> {
                let (mut peer, _) = listener.accept().map_err(|source| DaemonError::Io {
                    context: "accepting mock holder peer",
                    source,
                })?;
                let hello = HolderHello {
                    tab_id: TabId::from_bytes([0x0b; 16]),
                    holder_pid: 100,
                    shell_pid: 101,
                    ring_start_offset: 0,
                    ring_end_offset: 0,
                    current_title: DEFAULT_TERMINAL_TAB_TITLE.to_owned(),
                    child_exit_code: None,
                    pty_input_closed: false,
                    input_queue_capacity: 8_192,
                    input_queue_available: 4_096,
                };
                let (h_tag, h_payload) = encode_holder_event_parts(&HolderEvent::Hello(hello))?;
                peer.write_all(&encode_raw_frame(h_tag, &h_payload)?)
                    .map_err(|source| DaemonError::Io {
                        context: "writing mock HolderHello",
                        source,
                    })?;

                // Read iteration 1's 4,096-byte Input frame (5-byte header + 4,096-byte payload),
                // then wait until iteration 1 has returned `Ok(4_096)` on the client thread before
                // emitting `PtyInputClosed`.
                let mut first_frame = vec![0_u8; 5 + 4_096];
                peer.read_exact(&mut first_frame)
                    .map_err(|source| DaemonError::Io {
                        context: "reading iteration-1 Input frame",
                        source,
                    })?;
                iter1_returned.wait();

                // Queue `PtyInputClosed { undelivered_bytes: 1_000 }` before iteration 2 calls
                // `try_send_input_from_offset(&bytes[4096..], 4096)`.
                let (c_tag, c_payload) = encode_holder_event_parts(&HolderEvent::PtyInputClosed {
                    undelivered_bytes: 1_000,
                })?;
                peer.write_all(&encode_raw_frame(c_tag, &c_payload)?)
                    .map_err(|source| DaemonError::Io {
                        context: "writing mock PtyInputClosed",
                        source,
                    })?;
                closure_written.wait();
                Ok(())
            });

            let (mut mock_client, _) =
                PtyHolderClient::connect(&mock_sock, Some(Duration::from_secs(5)))?;
            let full_req = vec![b'X'; 12_288];
            let first_sent = mock_client.try_send_input_from_offset(&full_req, 0)?;
            assert_eq!(first_sent, 4_096);
            iter1_returned.wait();
            closure_written.wait();

            match mock_client.try_send_input_from_offset(&full_req[first_sent..], first_sent) {
                Err(DaemonError::PtyInputClosed {
                    accepted_bytes,
                    undelivered_bytes,
                }) => {
                    assert_eq!(accepted_bytes, 3_096);
                    assert_eq!(undelivered_bytes, 9_192);
                    assert_eq!(accepted_bytes + undelivered_bytes, full_req.len());
                },
                other => panic!("expected PtyInputClosed with accepted=3096, got {other:?}"),
            }
            server.join().expect("mock server thread panicked")?;
            Ok(())
        })?;
        let _ = fs::remove_file(&mock_sock);

        // 2. Live multi-process 3-MB paste test (`3,000,000` bytes > `1,100,000` consumed +
        //    `1,048,576` holder queue capacity) where the child consumes `1,100,000` bytes and
        //    then closes all TTY descriptors while `> 850,000` paste bytes still remain unsent.
        let tab_id = TabId::from_bytes([0x0a; 16]);
        let holder_sock = paths.holder_socket_path(tab_id);

        let spec = PtyHolderLaunchSpec {
            tab_id,
            workspace_dir: ws_dir,
            holder_socket_path: holder_sock.clone(),
            scrollback_dir: paths.tab_scrollback_dir(tab_id),
            initial_size: TerminalWindowSize::default(),
            shell: HolderShellCommand::Custom {
                program: PathBuf::from("/bin/sh"),
                args: vec![
                    "-c".to_owned(),
                    "stty -icanon -echo min 1 time 0; \
                     printf 'READY_PARTIAL_PASTE\\n'; \
                     head -c 1100000 >/dev/null; \
                     exec </dev/null >/dev/null 2>/dev/null; \
                     sleep 60"
                        .to_owned(),
                ],
            },
            max_segment_payload_len: 65_536,
            shutdown_grace_ms: 100,
        };

        let (_, mut holder_child) = spawn_test_pty_holder_with_options(&spec, false)?;
        let (mut client, _) =
            PtyHolderClient::connect(&holder_sock, Some(Duration::from_secs(10)))?;

        let mut out = String::new();
        let ready_deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < ready_deadline && !out.contains("READY_PARTIAL_PASTE") {
            if let Some(HolderEvent::Output { data, .. }) = client.read_next_event()? {
                out.push_str(&String::from_utf8_lossy(&data));
            }
        }
        assert!(out.contains("READY_PARTIAL_PASTE"));

        let total_paste_len = 3_000_000_usize;
        let paste = vec![b'A'; total_paste_len];
        match client.send_input(&paste) {
            Err(DaemonError::PtyInputClosed {
                accepted_bytes,
                undelivered_bytes,
            }) => {
                assert!(
                    accepted_bytes >= 1_100_000,
                    "expected accepted_bytes ({accepted_bytes}) >= 1,100,000 consumed by child"
                );
                assert_eq!(
                    accepted_bytes + undelivered_bytes,
                    total_paste_len,
                    "accepted_bytes ({accepted_bytes}) + undelivered_bytes ({undelivered_bytes}) must equal whole paste length ({total_paste_len})"
                );
            },
            other => {
                panic!("expected PtyInputClosed for 3-MB paste interrupted mid-way, got {other:?}")
            },
        }

        client.send_shutdown()?;
        while client.read_next_event()?.is_some() {}
        drop(client);

        assert!(holder_child.wait()?.success());
        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn nonblocking_connect_never_hangs_on_saturated_unaccepted_unix_listener_backlog()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = PathBuf::from(format!("/tmp/atc-nb-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root)?;
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700))?;

        let sock_path = root.join("paused.sock");
        let listener = bind_private_unix_listener(&sock_path)?;

        // Saturate the kernel `AF_UNIX` listen backlog without calling `accept()` (up to `8,192`
        // queued client sockets so both macOS XNU `so_qlimit` and Linux `SOMAXCONN` saturate).
        let mut queued = Vec::new();
        for _ in 0..8_192 {
            match connect_unix_stream_nonblocking(&sock_path, None, false) {
                Ok(stream) => queued.push(stream),
                Err(_) => break,
            }
        }
        assert!(
            !queued.is_empty(),
            "expected at least one connection before backlog saturation"
        );

        let started = Instant::now();
        let res = PtyHolderClient::connect(&sock_path, Some(Duration::from_millis(40)));
        assert!(
            res.is_err(),
            "connect against unaccepted saturated listener must fail within deadline"
        );
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "non-blocking connect must return promptly instead of hanging in unix_wait_for_peer"
        );

        drop(queued);
        drop(listener);
        fs::remove_dir_all(&root)?;
        Ok(())
    }
}
