use {
    crate::{
        error::DaemonError,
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
        pty::{OpenptyResult, Winsize as NixWinsize, openpty},
        sys::signal::{Signal, killpg},
        unistd::{Pid, Uid, User, dup2_stderr, dup2_stdin, dup2_stdout, getsid, setsid, tcgetpgrp},
    },
    rustix::{
        process::ioctl_tiocsctty,
        termios::{Winsize as RustixWinsize, tcsetwinsize},
    },
    serde::{Deserialize, Serialize},
    std::{
        collections::VecDeque,
        fs::{self, OpenOptions},
        io::{BufRead, BufReader, ErrorKind, Read, Write},
        os::{
            fd::{AsFd, OwnedFd},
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

/// Fixed 5-byte frame header (`4`-byte big-endian payload length + `1`-byte frame tag) on `holders/<tab_id>.sock`.
pub const HOLDER_FRAME_HEADER_LEN: usize = 5;

/// Maximum payload length (`1` mebibyte) of a single control or output frame over `holders/<tab_id>.sock`.
pub const MAX_HOLDER_FRAME_PAYLOAD_LEN: usize = 1_048_576;

const MAX_COORDINATOR_OUTBOUND_QUEUE_BYTES: usize = 4 * 1_048_576;
const MAX_PTY_INPUT_QUEUE_BYTES: usize = 1_048_576;
const PTY_READ_CHUNK_LEN: usize = 32_768;
const MAX_PTY_READ_CHUNKS_PER_TURN: usize = 8;
const PTY_CLIENT_INPUT_CHUNK_LEN: usize = 4_096;
const MAX_CLIENT_OUT_BUF_BYTES: usize = 256 * 1_024;
const MAX_CLIENT_PENDING_EVENT_BYTES: usize = 16 * 1_048_576;
const MAX_POLL_SLICE_MS: u128 = 30_000;

const CMD_TAG_INPUT: u8 = 0x01;
const CMD_TAG_RESIZE: u8 = 0x02;
const CMD_TAG_SHUTDOWN: u8 = 0x03;

const EVT_TAG_HELLO: u8 = 0x10;
const EVT_TAG_OUTPUT: u8 = 0x11;
const EVT_TAG_TITLE_CHANGED: u8 = 0x12;
const EVT_TAG_CHILD_EXITED: u8 = 0x13;
const EVT_TAG_INPUT_CONSUMED: u8 = 0x14;
const EVT_TAG_INPUT_REJECTED: u8 = 0x15;
const EVT_TAG_PTY_INPUT_CLOSED: u8 = 0x16;

const INPUT_REJECT_REASON_QUEUE_FULL: u8 = 0x01;
const INPUT_REJECT_REASON_PTY_CLOSED: u8 = 0x02;

/// CLI flag carrying the serialized [`PtyHolderLaunchSpec`] JSON passed to `atcd pty-holder`.
pub const SPEC_JSON_FLAG: &str = "--spec-json";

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

/// Character-cell and pixel dimensions applied to a POSIX PTY via `TIOCSWINSZ`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TerminalWindowSize {
    pub cols: u16,
    pub rows: u16,
    pub pixel_w: u16,
    pub pixel_h: u16,
}

impl Default for TerminalWindowSize {
    fn default() -> Self {
        Self {
            cols: 80,
            rows: 24,
            pixel_w: 0,
            pixel_h: 0,
        }
    }
}

impl TerminalWindowSize {
    pub fn to_nix_winsize(self) -> NixWinsize {
        NixWinsize {
            ws_row: self.rows.max(1),
            ws_col: self.cols.max(1),
            ws_xpixel: self.pixel_w,
            ws_ypixel: self.pixel_h,
        }
    }

    pub fn to_rustix_winsize(self) -> RustixWinsize {
        RustixWinsize {
            ws_row: self.rows.max(1),
            ws_col: self.cols.max(1),
            ws_xpixel: self.pixel_w,
            ws_ypixel: self.pixel_h,
        }
    }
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

/// Initial handshake metadata sent immediately by `atcd pty-holder` whenever `atcd serve` connects or reattaches.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HolderHello {
    pub tab_id: TabId,
    pub holder_pid: i32,
    pub shell_pid: u32,
    pub ring_start_offset: u64,
    pub ring_end_offset: u64,
    pub current_title: String,
    pub child_exit_code: Option<i32>,
    pub pty_input_closed: bool,
    pub input_queue_capacity: u32,
    pub input_queue_available: u32,
}

/// Reason why `atcd pty-holder` rejected trailing bytes of a [`HolderCommand::Input`] frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum InputRejectReason {
    /// `pty_input_buf` reached its bounded capacity because the peer exceeded its advertised flow-control window.
    QueueFull,
    /// The controller PTY descriptor is closed (child exited or subsidiary side closed).
    PtyClosed,
}

/// Commands sent from `atcd serve` to `atcd pty-holder` over `holders/<tab_id>.sock`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HolderCommand {
    Input(Vec<u8>),
    Resize(TerminalWindowSize),
    Shutdown,
}

/// Events streamed from `atcd pty-holder` to `atcd serve` over `holders/<tab_id>.sock`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HolderEvent {
    Hello(HolderHello),
    Output {
        stream_offset: u64,
        data: Vec<u8>,
    },
    TitleChanged {
        title: String,
    },
    ChildExited {
        exit_code: i32,
    },
    /// Flow-control credit replenishment emitted whenever bytes drain from `pty-holder`'s input queue into the PTY.
    InputConsumed {
        bytes: u32,
    },
    /// Explicit overflow or closed-PTY rejection emitted when input bytes cannot be queued or delivered.
    InputRejected {
        accepted_bytes: u32,
        rejected_bytes: u32,
        reason: InputRejectReason,
    },
    /// Notification emitted once when the subsidiary PTY input side closes (even if the child process remains alive).
    PtyInputClosed,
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

/// Pure frame encoder for [`HolderCommand`].
pub fn encode_holder_command(cmd: &HolderCommand) -> Result<Vec<u8>, DaemonError> {
    match cmd {
        HolderCommand::Input(bytes) => encode_raw_holder_frame(CMD_TAG_INPUT, bytes),
        HolderCommand::Resize(size) => {
            let mut payload = [0_u8; 8];
            payload[0..2].copy_from_slice(&size.cols.to_be_bytes());
            payload[2..4].copy_from_slice(&size.rows.to_be_bytes());
            payload[4..6].copy_from_slice(&size.pixel_w.to_be_bytes());
            payload[6..8].copy_from_slice(&size.pixel_h.to_be_bytes());
            encode_raw_holder_frame(CMD_TAG_RESIZE, &payload)
        },
        HolderCommand::Shutdown => encode_raw_holder_frame(CMD_TAG_SHUTDOWN, &[]),
    }
}

/// Pure frame decoder for a single `(tag, payload)` [`HolderCommand`].
pub fn decode_holder_command(tag: u8, payload: &[u8]) -> Result<HolderCommand, DaemonError> {
    match tag {
        CMD_TAG_INPUT => Ok(HolderCommand::Input(payload.to_vec())),
        CMD_TAG_RESIZE => {
            if payload.len() != 8 {
                return Err(DaemonError::HolderProtocol {
                    context: "decoding HolderCommand::Resize",
                    detail: format!("expected 8-byte payload, got {} bytes", payload.len()),
                });
            }
            let cols = u16::from_be_bytes([payload[0], payload[1]]);
            let rows = u16::from_be_bytes([payload[2], payload[3]]);
            let pixel_w = u16::from_be_bytes([payload[4], payload[5]]);
            let pixel_h = u16::from_be_bytes([payload[6], payload[7]]);
            Ok(HolderCommand::Resize(TerminalWindowSize {
                cols,
                rows,
                pixel_w,
                pixel_h,
            }))
        },
        CMD_TAG_SHUTDOWN => {
            if !payload.is_empty() {
                return Err(DaemonError::HolderProtocol {
                    context: "decoding HolderCommand::Shutdown",
                    detail: format!("expected empty payload, got {} bytes", payload.len()),
                });
            }
            Ok(HolderCommand::Shutdown)
        },
        other => Err(DaemonError::HolderProtocol {
            context: "decoding HolderCommand tag",
            detail: format!("unknown command tag 0x{other:02x}"),
        }),
    }
}

/// Pure frame encoder for [`HolderEvent`].
pub fn encode_holder_event(event: &HolderEvent) -> Result<Vec<u8>, DaemonError> {
    match event {
        HolderEvent::Hello(hello) => {
            let json = serde_json::to_vec(hello).map_err(|source| DaemonError::Json {
                context: "serializing HolderHello",
                source,
            })?;
            encode_raw_holder_frame(EVT_TAG_HELLO, &json)
        },
        HolderEvent::Output {
            stream_offset,
            data,
        } => {
            let mut payload = Vec::with_capacity(8 + data.len());
            payload.extend_from_slice(&stream_offset.to_be_bytes());
            payload.extend_from_slice(data);
            encode_raw_holder_frame(EVT_TAG_OUTPUT, &payload)
        },
        HolderEvent::TitleChanged { title } => {
            encode_raw_holder_frame(EVT_TAG_TITLE_CHANGED, title.as_bytes())
        },
        HolderEvent::ChildExited { exit_code } => {
            encode_raw_holder_frame(EVT_TAG_CHILD_EXITED, &exit_code.to_be_bytes())
        },
        HolderEvent::InputConsumed { bytes } => {
            encode_raw_holder_frame(EVT_TAG_INPUT_CONSUMED, &bytes.to_be_bytes())
        },
        HolderEvent::InputRejected {
            accepted_bytes,
            rejected_bytes,
            reason,
        } => {
            let reason_byte = match reason {
                InputRejectReason::QueueFull => INPUT_REJECT_REASON_QUEUE_FULL,
                InputRejectReason::PtyClosed => INPUT_REJECT_REASON_PTY_CLOSED,
            };
            let mut payload = [0_u8; 9];
            payload[0..4].copy_from_slice(&accepted_bytes.to_be_bytes());
            payload[4..8].copy_from_slice(&rejected_bytes.to_be_bytes());
            payload[8] = reason_byte;
            encode_raw_holder_frame(EVT_TAG_INPUT_REJECTED, &payload)
        },
        HolderEvent::PtyInputClosed => encode_raw_holder_frame(EVT_TAG_PTY_INPUT_CLOSED, &[]),
    }
}

/// Pure frame decoder for a single `(tag, payload)` [`HolderEvent`].
pub fn decode_holder_event(tag: u8, payload: &[u8]) -> Result<HolderEvent, DaemonError> {
    match tag {
        EVT_TAG_HELLO => {
            let hello: HolderHello =
                serde_json::from_slice(payload).map_err(|source| DaemonError::Json {
                    context: "deserializing HolderHello",
                    source,
                })?;
            Ok(HolderEvent::Hello(hello))
        },
        EVT_TAG_OUTPUT => {
            if payload.len() < 8 {
                return Err(DaemonError::HolderProtocol {
                    context: "decoding HolderEvent::Output",
                    detail: format!("expected at least 8 bytes, got {}", payload.len()),
                });
            }
            let mut off_bytes = [0_u8; 8];
            off_bytes.copy_from_slice(&payload[..8]);
            let stream_offset = u64::from_be_bytes(off_bytes);
            Ok(HolderEvent::Output {
                stream_offset,
                data: payload[8..].to_vec(),
            })
        },
        EVT_TAG_TITLE_CHANGED => {
            let title = core::str::from_utf8(payload)
                .map_err(|err| DaemonError::HolderProtocol {
                    context: "decoding HolderEvent::TitleChanged UTF-8",
                    detail: err.to_string(),
                })?
                .to_owned();
            Ok(HolderEvent::TitleChanged { title })
        },
        EVT_TAG_CHILD_EXITED => {
            if payload.len() != 4 {
                return Err(DaemonError::HolderProtocol {
                    context: "decoding HolderEvent::ChildExited",
                    detail: format!("expected 4-byte payload, got {} bytes", payload.len()),
                });
            }
            let exit_code = i32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
            Ok(HolderEvent::ChildExited { exit_code })
        },
        EVT_TAG_INPUT_CONSUMED => {
            if payload.len() != 4 {
                return Err(DaemonError::HolderProtocol {
                    context: "decoding HolderEvent::InputConsumed",
                    detail: format!("expected 4-byte payload, got {} bytes", payload.len()),
                });
            }
            let bytes = u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
            if bytes == 0 {
                return Err(DaemonError::HolderProtocol {
                    context: "decoding HolderEvent::InputConsumed",
                    detail: "consumed byte count must be non-zero".to_owned(),
                });
            }
            Ok(HolderEvent::InputConsumed { bytes })
        },
        EVT_TAG_INPUT_REJECTED => {
            if payload.len() != 9 {
                return Err(DaemonError::HolderProtocol {
                    context: "decoding HolderEvent::InputRejected",
                    detail: format!("expected 9-byte payload, got {} bytes", payload.len()),
                });
            }
            let accepted_bytes =
                u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
            let rejected_bytes =
                u32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]);
            if rejected_bytes == 0 {
                return Err(DaemonError::HolderProtocol {
                    context: "decoding HolderEvent::InputRejected",
                    detail: "rejected byte count must be non-zero".to_owned(),
                });
            }
            let reason = match payload[8] {
                INPUT_REJECT_REASON_QUEUE_FULL => InputRejectReason::QueueFull,
                INPUT_REJECT_REASON_PTY_CLOSED => InputRejectReason::PtyClosed,
                other => {
                    return Err(DaemonError::HolderProtocol {
                        context: "decoding HolderEvent::InputRejected reason",
                        detail: format!("unknown InputRejectReason tag 0x{other:02x}"),
                    });
                },
            };
            Ok(HolderEvent::InputRejected {
                accepted_bytes,
                rejected_bytes,
                reason,
            })
        },
        EVT_TAG_PTY_INPUT_CLOSED => {
            if !payload.is_empty() {
                return Err(DaemonError::HolderProtocol {
                    context: "decoding HolderEvent::PtyInputClosed",
                    detail: format!("expected empty payload, got {} bytes", payload.len()),
                });
            }
            Ok(HolderEvent::PtyInputClosed)
        },
        other => Err(DaemonError::HolderProtocol {
            context: "decoding HolderEvent tag",
            detail: format!("unknown event tag 0x{other:02x}"),
        }),
    }
}

fn encode_raw_holder_frame(tag: u8, payload: &[u8]) -> Result<Vec<u8>, DaemonError> {
    if payload.len() > MAX_HOLDER_FRAME_PAYLOAD_LEN {
        return Err(DaemonError::HolderProtocol {
            context: "encoding holder frame",
            detail: format!(
                "payload length {} exceeds limit {MAX_HOLDER_FRAME_PAYLOAD_LEN}",
                payload.len()
            ),
        });
    }
    let len_u32 = u32::try_from(payload.len()).map_err(|_| DaemonError::HolderProtocol {
        context: "encoding holder frame length",
        detail: "payload length overflowed u32".to_owned(),
    })?;
    let mut frame = Vec::with_capacity(HOLDER_FRAME_HEADER_LEN + payload.len());
    frame.extend_from_slice(&len_u32.to_be_bytes());
    frame.push(tag);
    frame.extend_from_slice(payload);
    Ok(frame)
}

/// Incremental length-prefixed frame decoder for `holders/<tab_id>.sock` streams.
#[derive(Debug, Default)]
pub struct HolderFrameDecoder {
    buf: Vec<u8>,
    read_pos: usize,
}

impl HolderFrameDecoder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push_bytes(&mut self, chunk: &[u8]) -> Result<(), DaemonError> {
        if self.read_pos > 0 && self.read_pos == self.buf.len() {
            self.buf.clear();
            self.read_pos = 0;
        }
        let unread = self.buf.len() - self.read_pos;
        if unread.saturating_add(chunk.len())
            > MAX_HOLDER_FRAME_PAYLOAD_LEN + HOLDER_FRAME_HEADER_LEN + 65_536
        {
            return Err(DaemonError::HolderProtocol {
                context: "buffering incoming holder frame bytes",
                detail: "incoming buffer exceeded maximum frame limit".to_owned(),
            });
        }
        self.buf.extend_from_slice(chunk);
        Ok(())
    }

    pub fn next_raw_frame(&mut self) -> Result<Option<(u8, Vec<u8>)>, DaemonError> {
        let unread = &self.buf[self.read_pos..];
        if unread.len() < HOLDER_FRAME_HEADER_LEN {
            return Ok(None);
        }
        let declared_len =
            u32::from_be_bytes([unread[0], unread[1], unread[2], unread[3]]) as usize;
        if declared_len > MAX_HOLDER_FRAME_PAYLOAD_LEN {
            return Err(DaemonError::HolderProtocol {
                context: "decoding holder frame header",
                detail: format!(
                    "declared payload length {declared_len} exceeds {MAX_HOLDER_FRAME_PAYLOAD_LEN}"
                ),
            });
        }
        let total = HOLDER_FRAME_HEADER_LEN + declared_len;
        if unread.len() < total {
            return Ok(None);
        }

        let tag = unread[4];
        let payload = unread[HOLDER_FRAME_HEADER_LEN..total].to_vec();
        self.read_pos += total;
        if self.read_pos == self.buf.len() {
            self.buf.clear();
            self.read_pos = 0;
        } else if self.read_pos >= 65_536 {
            self.buf.drain(..self.read_pos);
            self.read_pos = 0;
        }
        Ok(Some((tag, payload)))
    }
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

struct CoordinatorConn {
    stream: UnixStream,
    decoder: HolderFrameDecoder,
    out_queue: VecDeque<Vec<u8>>,
    out_front_offset: usize,
    queued_bytes: usize,
}

impl CoordinatorConn {
    fn new(stream: UnixStream) -> Self {
        Self {
            stream,
            decoder: HolderFrameDecoder::new(),
            out_queue: VecDeque::new(),
            out_front_offset: 0,
            queued_bytes: 0,
        }
    }

    fn has_pending_writes(&self) -> bool {
        !self.out_queue.is_empty()
    }

    fn enqueue_event(&mut self, event: &HolderEvent) -> Result<bool, DaemonError> {
        let frame = encode_holder_event(event)?;
        if self.queued_bytes.saturating_add(frame.len()) > MAX_COORDINATOR_OUTBOUND_QUEUE_BYTES {
            // Stalled coordinator peer: signal caller to drop connection rather than stalling PTY draining.
            return Ok(false);
        }
        self.queued_bytes += frame.len();
        self.out_queue.push_back(frame);
        Ok(true)
    }

    fn flush_nonblocking(&mut self) -> bool {
        while let Some(front) = self.out_queue.front() {
            let remaining = &front[self.out_front_offset..];
            match self.stream.write(remaining) {
                Ok(0) => return false,
                Ok(n) => {
                    self.out_front_offset += n;
                    self.queued_bytes = self.queued_bytes.saturating_sub(n);
                    if self.out_front_offset == front.len() {
                        self.out_queue.pop_front();
                        self.out_front_offset = 0;
                    }
                },
                Err(err) if err.kind() == ErrorKind::WouldBlock => return true,
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(_) => return false,
            }
        }
        true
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
    pty_master: Option<OwnedFd>,
    pty_output_closed: bool,
    pty_input_closed: bool,
    pty_input_buf: VecDeque<u8>,
    unflushed_input_consumed: usize,
    unflushed_pty_closed_rejected: usize,
    unflushed_pty_input_closed: bool,
    child: Child,
    child_exit_code: Option<i32>,
    coordinator: Option<CoordinatorConn>,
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

        // Detach into a dedicated POSIX session (`setsid()`). If already a session leader, continue.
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

        let holder_pid = Pid::this().as_raw();
        Ok(Self {
            spec,
            holder_pid,
            shell_pid,
            shell_pgid,
            listener,
            bound_socket_identity,
            ring_log,
            title_scanner: OscTitleScanner::with_initial_title(DEFAULT_TERMINAL_TAB_TITLE),
            pty_master: Some(master),
            pty_output_closed: false,
            pty_input_closed: false,
            pty_input_buf: VecDeque::new(),
            unflushed_input_consumed: 0,
            unflushed_pty_closed_rejected: 0,
            unflushed_pty_input_closed: false,
            child,
            child_exit_code: None,
            coordinator: None,
        })
    }

    fn run_event_loop(&mut self) -> Result<(), DaemonError> {
        let mut pty_read_buf = vec![0_u8; PTY_READ_CHUNK_LEN];
        let mut sock_read_buf = vec![0_u8; 16_384];
        let mut immediate_next_poll = false;

        loop {
            self.poll_once(immediate_next_poll)?;
            self.accept_incoming_coordinators();
            let pty_budget_exhausted =
                self.drain_pty_output(&mut pty_read_buf, MAX_PTY_READ_CHUNKS_PER_TURN)?;
            self.flush_pty_input();

            let (shutdown_requested, coord_budget_exhausted) =
                self.process_coordinator_io(&mut sock_read_buf)?;
            immediate_next_poll = pty_budget_exhausted || coord_budget_exhausted;
            if shutdown_requested {
                // `HolderCommand::Shutdown` received: terminate child process group, unlink socket
                // inode before closing the client stream, flush final exit event, and exit cleanly.
                let grace = Duration::from_millis(self.spec.shutdown_grace_ms);
                let code = self.shutdown_child_process_group(grace);
                cleanup_bound_socket_if_same_inode(
                    &self.spec.holder_socket_path,
                    self.bound_socket_identity,
                );
                if let Some(coord) = &mut self.coordinator {
                    let _ = coord.enqueue_event(&HolderEvent::ChildExited { exit_code: code });
                    let _ = coord.flush_nonblocking();
                }
                self.coordinator = None;
                return Ok(());
            }

            self.check_spontaneous_child_exit(&mut pty_read_buf)?;
        }
    }

    fn poll_once(&self, immediate: bool) -> Result<(), DaemonError> {
        let mut poll_fds = Vec::with_capacity(3);
        poll_fds.push(PollFd::new(self.listener.as_fd(), PollFlags::POLLIN));

        if !self.pty_output_closed
            && let Some(master) = &self.pty_master
        {
            let mut flags = PollFlags::POLLIN;
            if !self.pty_input_buf.is_empty() {
                flags |= PollFlags::POLLOUT;
            }
            poll_fds.push(PollFd::new(master.as_fd(), flags));
        }

        if let Some(coord) = &self.coordinator {
            let mut flags = PollFlags::POLLIN;
            if coord.has_pending_writes() {
                flags |= PollFlags::POLLOUT;
            }
            poll_fds.push(PollFd::new(coord.stream.as_fd(), flags));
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

    fn accept_incoming_coordinators(&mut self) {
        loop {
            match accept_verified_unix_peer(&self.listener) {
                Ok(stream) => {
                    if stream.set_nonblocking(true).is_err() {
                        continue;
                    }
                    let mut conn = CoordinatorConn::new(stream);
                    let pty_input_closed = self.pty_master.is_none() || self.pty_input_closed;
                    let input_queue_capacity =
                        u32::try_from(MAX_PTY_INPUT_QUEUE_BYTES).unwrap_or(u32::MAX);
                    let input_queue_available = if pty_input_closed {
                        0
                    } else {
                        u32::try_from(
                            MAX_PTY_INPUT_QUEUE_BYTES.saturating_sub(self.pty_input_buf.len()),
                        )
                        .unwrap_or(u32::MAX)
                    };
                    let hello = HolderHello {
                        tab_id: self.spec.tab_id,
                        holder_pid: self.holder_pid,
                        shell_pid: self.shell_pid,
                        ring_start_offset: self.ring_log.start_offset(),
                        ring_end_offset: self.ring_log.end_offset(),
                        current_title: self.title_scanner.current_title().to_owned(),
                        child_exit_code: self.child_exit_code,
                        pty_input_closed,
                        input_queue_capacity,
                        input_queue_available,
                    };
                    if conn.enqueue_event(&HolderEvent::Hello(hello)).ok() == Some(true) {
                        let _ = conn.flush_nonblocking();
                        self.unflushed_input_consumed = 0;
                        self.unflushed_pty_closed_rejected = 0;
                        self.unflushed_pty_input_closed = false;
                        self.coordinator = Some(conn);
                    }
                },
                Err(DaemonError::Io { source, .. }) if source.kind() == ErrorKind::WouldBlock => {
                    break;
                },
                Err(_) => {
                    // Reject unauthorized (`PeerUidMismatch`) or transient broken peers and keep serving.
                    break;
                },
            }
        }
    }

    /// Reads at most `max_chunks` slices from `pty_master` in one event-loop turn so continuous
    /// high-volume output never starves control commands (`Input`, `Resize`, `Shutdown`) or reattachment.
    ///
    /// Returns `Ok(true)` when `max_chunks` was reached without hitting `EAGAIN` or `EOF`.
    fn drain_pty_output(
        &mut self,
        read_buf: &mut [u8],
        max_chunks: usize,
    ) -> Result<bool, DaemonError> {
        if self.pty_output_closed {
            return Ok(false);
        }
        let mut hit_eof = false;
        let mut chunks_read = 0_usize;
        let mut budget_exhausted = false;

        if let Some(master) = &self.pty_master {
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

                        if let Some(coord) = &mut self.coordinator {
                            let mut keep = coord
                                .enqueue_event(&HolderEvent::Output {
                                    stream_offset,
                                    data: chunk.to_vec(),
                                })
                                .unwrap_or(false);
                            if keep {
                                for title in title_updates {
                                    if !coord
                                        .enqueue_event(&HolderEvent::TitleChanged { title })
                                        .unwrap_or(false)
                                    {
                                        keep = false;
                                        break;
                                    }
                                }
                            }
                            if keep {
                                keep = coord.flush_nonblocking();
                            }
                            if !keep {
                                self.coordinator = None;
                            }
                        }

                        if chunks_read == max_chunks {
                            budget_exhausted = true;
                        }
                    },
                    Err(Errno::EAGAIN) => break,
                    Err(Errno::EINTR) => continue,
                    Err(Errno::EIO) => {
                        // Linux returns `EIO` on `read(master_fd)` when all subsidiary PTY fds close.
                        hit_eof = true;
                        break;
                    },
                    Err(_) => {
                        hit_eof = true;
                        break;
                    },
                }
            }
        }

        if hit_eof {
            self.pty_output_closed = true;
            // Retain `pty_master` while `self.child` remains alive so Linux does not trigger
            // `tty_vhangup` `SIGHUP` on a running child that merely redirected its stdio streams.
            let drop_master_now = self.child_exit_code.is_some();
            self.mark_pty_closed_and_clear_input_buf(drop_master_now);
            self.record_child_exit_if_needed();
            if self.child_exit_code.is_some() {
                self.pty_master = None;
            }
            return Ok(false);
        }
        Ok(budget_exhausted)
    }

    fn mark_pty_closed_and_clear_input_buf(&mut self, drop_master_fd: bool) {
        if drop_master_fd {
            self.pty_master = None;
        }
        if !self.pty_input_closed {
            self.pty_input_closed = true;
            self.unflushed_pty_input_closed = true;
        }
        if !self.pty_input_buf.is_empty() {
            let cleared = self.pty_input_buf.len();
            self.pty_input_buf.clear();
            self.unflushed_pty_closed_rejected =
                self.unflushed_pty_closed_rejected.saturating_add(cleared);
        }
    }

    fn enqueue_input_rejected(
        coord: &mut CoordinatorConn,
        accepted: usize,
        rejected: usize,
        reason: InputRejectReason,
    ) -> bool {
        let mut remaining_rejected = rejected;
        let mut first_accepted = u32::try_from(accepted).unwrap_or(u32::MAX);
        while remaining_rejected > 0 {
            let chunk = u32::try_from(remaining_rejected).unwrap_or(u32::MAX);
            remaining_rejected -= chunk as usize;
            if !coord
                .enqueue_event(&HolderEvent::InputRejected {
                    accepted_bytes: first_accepted,
                    rejected_bytes: chunk,
                    reason,
                })
                .unwrap_or(false)
            {
                return false;
            }
            first_accepted = 0;
        }
        true
    }

    fn flush_pending_input_events_to_coord(&mut self, coord: &mut CoordinatorConn) -> bool {
        while self.unflushed_input_consumed > 0 {
            let chunk = u32::try_from(self.unflushed_input_consumed).unwrap_or(u32::MAX);
            self.unflushed_input_consumed -= chunk as usize;
            if !coord
                .enqueue_event(&HolderEvent::InputConsumed { bytes: chunk })
                .unwrap_or(false)
            {
                return false;
            }
        }
        if self.unflushed_pty_closed_rejected > 0 {
            let rejected = self.unflushed_pty_closed_rejected;
            self.unflushed_pty_closed_rejected = 0;
            if !Self::enqueue_input_rejected(coord, 0, rejected, InputRejectReason::PtyClosed) {
                return false;
            }
        }
        if self.unflushed_pty_input_closed {
            self.unflushed_pty_input_closed = false;
            if !coord
                .enqueue_event(&HolderEvent::PtyInputClosed)
                .unwrap_or(false)
            {
                return false;
            }
        }
        coord.flush_nonblocking()
    }

    fn flush_pty_input(&mut self) {
        if self.pty_input_closed {
            self.mark_pty_closed_and_clear_input_buf(false);
            return;
        }
        let Some(master) = &self.pty_master else {
            self.mark_pty_closed_and_clear_input_buf(false);
            return;
        };

        let mut hit_write_error = false;
        while !self.pty_input_buf.is_empty() {
            let (front, _) = self.pty_input_buf.as_slices();
            if front.is_empty() {
                break;
            }
            match nix::unistd::write(master, front) {
                Ok(0) => break,
                Ok(n) => {
                    self.pty_input_buf.drain(..n);
                    self.unflushed_input_consumed = self.unflushed_input_consumed.saturating_add(n);
                },
                Err(Errno::EAGAIN) => break,
                Err(Errno::EINTR) => continue,
                Err(_) => {
                    hit_write_error = true;
                    break;
                },
            }
        }
        if hit_write_error {
            // Keep `pty_master` open so `drain_pty_output` finishes draining any remaining
            // subsidiary output bytes before closing the controller descriptor, while marking
            // the input side closed and reporting any unwritten input bytes as rejected.
            self.mark_pty_closed_and_clear_input_buf(false);
        }
    }

    fn process_coordinator_io(
        &mut self,
        sock_read_buf: &mut [u8],
    ) -> Result<(bool, bool), DaemonError> {
        const MAX_COORD_READ_CHUNKS_PER_TURN: usize = 64;

        let Some(mut coord) = self.coordinator.take() else {
            return Ok((false, false));
        };

        // Do not return early if outbound flushing hits `EPIPE` (`write_broken = true`): a
        // disconnecting coordinator may have sent final `Input`, `Resize`, or `Shutdown` frames
        // right before closing its socket, so always drain readable commands first.
        let mut write_broken = !self.flush_pending_input_events_to_coord(&mut coord);
        let mut read_closed = false;
        let mut protocol_error = false;
        let mut shutdown_requested = false;
        let mut budget_exhausted = false;

        self.drain_decoded_coordinator_commands(
            &mut coord,
            &mut write_broken,
            &mut protocol_error,
            &mut shutdown_requested,
        );

        let mut read_chunks = 0_usize;
        while !read_closed
            && !protocol_error
            && !shutdown_requested
            && read_chunks < MAX_COORD_READ_CHUNKS_PER_TURN
        {
            if !write_broken && !coord.flush_nonblocking() {
                write_broken = true;
            }
            match coord.stream.read(sock_read_buf) {
                Ok(0) => {
                    read_closed = true;
                    break;
                },
                Ok(n) => {
                    read_chunks += 1;
                    if coord.decoder.push_bytes(&sock_read_buf[..n]).is_err() {
                        protocol_error = true;
                        break;
                    }
                    self.drain_decoded_coordinator_commands(
                        &mut coord,
                        &mut write_broken,
                        &mut protocol_error,
                        &mut shutdown_requested,
                    );
                    if read_chunks == MAX_COORD_READ_CHUNKS_PER_TURN {
                        budget_exhausted = true;
                    }
                },
                Err(err) if err.kind() == ErrorKind::WouldBlock => break,
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(_) => {
                    read_closed = true;
                    break;
                },
            }
        }

        if !write_broken && !self.flush_pending_input_events_to_coord(&mut coord) {
            write_broken = true;
        }

        if !write_broken && !read_closed && !protocol_error {
            self.coordinator = Some(coord);
        }
        Ok((shutdown_requested, budget_exhausted))
    }

    fn drain_decoded_coordinator_commands(
        &mut self,
        coord: &mut CoordinatorConn,
        write_broken: &mut bool,
        protocol_error: &mut bool,
        shutdown_requested: &mut bool,
    ) {
        while !*protocol_error && !*shutdown_requested {
            match coord.decoder.next_raw_frame() {
                Ok(Some((tag, payload))) => match decode_holder_command(tag, &payload) {
                    Ok(HolderCommand::Input(data)) => {
                        if data.is_empty() {
                            continue;
                        }
                        if self.pty_master.is_none() || self.pty_input_closed {
                            self.unflushed_pty_closed_rejected = self
                                .unflushed_pty_closed_rejected
                                .saturating_add(data.len());
                            if !*write_broken && !self.flush_pending_input_events_to_coord(coord) {
                                *write_broken = true;
                            }
                            continue;
                        }

                        self.flush_pty_input();
                        if self.pty_input_closed {
                            self.unflushed_pty_closed_rejected = self
                                .unflushed_pty_closed_rejected
                                .saturating_add(data.len());
                            if !*write_broken && !self.flush_pending_input_events_to_coord(coord) {
                                *write_broken = true;
                            }
                            continue;
                        }

                        let avail =
                            MAX_PTY_INPUT_QUEUE_BYTES.saturating_sub(self.pty_input_buf.len());
                        let keep = data.len().min(avail);
                        let rejected = data.len() - keep;
                        if keep > 0 {
                            self.pty_input_buf.extend(&data[..keep]);
                        }
                        self.flush_pty_input();
                        if !*write_broken && !self.flush_pending_input_events_to_coord(coord) {
                            *write_broken = true;
                        }
                        if !*write_broken
                            && rejected > 0
                            && (!Self::enqueue_input_rejected(
                                coord,
                                keep,
                                rejected,
                                InputRejectReason::QueueFull,
                            ) || !coord.flush_nonblocking())
                        {
                            *write_broken = true;
                        }
                    },
                    Ok(HolderCommand::Resize(size)) => {
                        if let Some(master) = &self.pty_master {
                            let _ = tcsetwinsize(master, size.to_rustix_winsize());
                        }
                    },
                    Ok(HolderCommand::Shutdown) => {
                        *shutdown_requested = true;
                    },
                    Err(_) => {
                        *protocol_error = true;
                    },
                },
                Ok(None) => break,
                Err(_) => {
                    *protocol_error = true;
                },
            }
        }
    }

    fn check_spontaneous_child_exit(&mut self, read_buf: &mut [u8]) -> Result<(), DaemonError> {
        if self.child_exit_code.is_some() {
            return Ok(());
        }

        if let Ok(Some(status)) = self.child.try_wait() {
            // Drain buffered PTY output (bounded so a surviving background writer cannot monopolize
            // this turn) before closing `pty_master` and reporting exit.
            let _ = self.drain_pty_output(read_buf, MAX_PTY_READ_CHUNKS_PER_TURN * 4)?;
            if self.pty_output_closed {
                self.pty_master = None;
            } else if let Some(master) = &self.pty_master {
                // If a background grandchild still holds the subsidiary fd open, keep `pty_master` open
                // unless `poll` reported `POLLHUP` on `pty_master`.
                let mut check = [PollFd::new(master.as_fd(), PollFlags::POLLIN)];
                if poll(&mut check, PollTimeout::ZERO).is_ok()
                    && check[0].revents().is_some_and(|r| {
                        r.contains(PollFlags::POLLHUP) && !r.contains(PollFlags::POLLIN)
                    })
                {
                    self.pty_output_closed = true;
                    self.mark_pty_closed_and_clear_input_buf(true);
                }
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
            let keep = self.flush_pending_input_events_to_coord(&mut coord)
                && coord
                    .enqueue_event(&HolderEvent::ChildExited { exit_code })
                    .unwrap_or(false)
                && coord.flush_nonblocking();
            if keep {
                self.coordinator = Some(coord);
            }
        }
    }

    fn collect_target_process_groups(&self, out: &mut Vec<Pid>) {
        if !out.contains(&self.shell_pgid) {
            out.push(self.shell_pgid);
        }
        if let Some(master) = &self.pty_master
            && let Ok(fg_pgid) = tcgetpgrp(master)
            && fg_pgid.as_raw() > 0
            && !out.contains(&fg_pgid)
        {
            out.push(fg_pgid);
        }
        #[cfg(target_os = "linux")]
        collect_linux_session_pgids(self.shell_pgid, out);
    }

    fn shutdown_child_process_group(&mut self, grace_timeout: Duration) -> i32 {
        // 1. Capture both `shell_pgid` and the PTY's active foreground job process group (`TIOCGPGRP`)
        //    BEFORE closing the controller PTY descriptor so foreground commands placed into their own
        //    process group by an interactive job-control shell receive escalation and are waited on.
        let mut target_pgids = Vec::with_capacity(4);
        self.collect_target_process_groups(&mut target_pgids);

        self.pty_master = None;
        self.pty_input_buf.clear();

        signal_process_groups(&target_pgids, Signal::SIGHUP);
        signal_process_groups(&target_pgids, Signal::SIGCONT);

        let sighup_deadline = Instant::now() + grace_timeout;
        loop {
            self.try_reap_direct_child();
            #[cfg(target_os = "linux")]
            collect_linux_session_pgids(self.shell_pgid, &mut target_pgids);
            if self.child_exit_code.is_some() && all_process_groups_exited(&target_pgids) {
                return self.child_exit_code.unwrap_or(0);
            }
            if Instant::now() >= sighup_deadline {
                break;
            }
            std::thread::sleep(SHUTDOWN_POLL_INTERVAL);
        }

        // 2. Grace timeout elapsed: escalate to `SIGTERM`, then `SIGKILL` across all target groups.
        #[cfg(target_os = "linux")]
        collect_linux_session_pgids(self.shell_pgid, &mut target_pgids);
        signal_process_groups(&target_pgids, Signal::SIGTERM);
        signal_process_groups(&target_pgids, Signal::SIGCONT);
        let sigterm_deadline = Instant::now() + SIGTERM_ESCALATION_WAIT;
        while Instant::now() < sigterm_deadline {
            self.try_reap_direct_child();
            if self.child_exit_code.is_some() && all_process_groups_exited(&target_pgids) {
                return self.child_exit_code.unwrap_or(-15);
            }
            std::thread::sleep(SHUTDOWN_POLL_INTERVAL);
        }

        #[cfg(target_os = "linux")]
        collect_linux_session_pgids(self.shell_pgid, &mut target_pgids);
        signal_process_groups(&target_pgids, Signal::SIGKILL);
        if self.child_exit_code.is_none()
            && let Ok(status) = self.child.wait()
        {
            self.child_exit_code = Some(exit_status_to_code(status));
        }

        let sigkill_deadline = Instant::now() + SIGTERM_ESCALATION_WAIT;
        while Instant::now() < sigkill_deadline && !all_process_groups_exited(&target_pgids) {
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
fn collect_linux_session_pgids(session_id: Pid, out: &mut Vec<Pid>) {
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
        // Fields after `(comm)`: `[0]=state`, `[1]=ppid`, `[2]=pgrp`, `[3]=session`.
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
/// Note that [`Self::stream`] is configured with `O_NONBLOCK` enabled, and any partially written
/// outbound frame bytes in [`Self::out_buf`] must be flushed before writing subsequent frames.
#[derive(Debug)]
pub struct PtyHolderClientParts {
    pub stream: UnixStream,
    pub decoder: HolderFrameDecoder,
    pub out_buf: VecDeque<u8>,
    pub pending_events: VecDeque<HolderEvent>,
    pub input_queue_capacity: usize,
    pub input_window_available: usize,
    pub pty_input_closed: bool,
    pub child_exit_code: Option<i32>,
}

/// Client connection used by `atcd serve` (and integration tests) to control and stream a `pty-holder`.
///
/// Operates over a non-blocking `UnixStream` with an explicit outbound frame queue (`out_buf`) so
/// partial writes or timeouts never corrupt length-prefixed framing and non-blocking paste attempts
/// never block control commands (`Resize`, `Shutdown`).
pub struct PtyHolderClient {
    stream: UnixStream,
    io_timeout: Option<Duration>,
    decoder: HolderFrameDecoder,
    out_buf: VecDeque<u8>,
    pending_events: VecDeque<HolderEvent>,
    pending_event_bytes: usize,
    input_queue_capacity: usize,
    input_window_available: usize,
    child_exit_code: Option<i32>,
    pty_closed: bool,
    socket_closed: bool,
    latched_rejection: Option<(u32, u32, InputRejectReason)>,
}

impl PtyHolderClient {
    /// Connects to `holders/<tab_id>.sock`, verifies peer effective UID matches `geteuid()`,
    /// configures `O_NONBLOCK`, and reads the initial [`HolderHello`] frame.
    pub fn connect(
        socket_path: &Path,
        io_timeout: Option<Duration>,
    ) -> Result<(Self, HolderHello), DaemonError> {
        let stream = UnixStream::connect(socket_path).map_err(|source| DaemonError::PathIo {
            context: "connecting to pty-holder Unix domain socket",
            path: socket_path.to_path_buf(),
            source,
        })?;
        let _ = verify_unix_peer_uid(&stream)?;
        stream
            .set_nonblocking(true)
            .map_err(|source| DaemonError::PathIo {
                context: "setting O_NONBLOCK on pty-holder client socket",
                path: socket_path.to_path_buf(),
                source,
            })?;

        let mut client = Self {
            stream,
            io_timeout,
            decoder: HolderFrameDecoder::new(),
            out_buf: VecDeque::new(),
            pending_events: VecDeque::new(),
            pending_event_bytes: 0,
            input_queue_capacity: MAX_PTY_INPUT_QUEUE_BYTES,
            input_window_available: 0,
            child_exit_code: None,
            pty_closed: false,
            socket_closed: false,
            latched_rejection: None,
        };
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

    /// Updates the poll timeout applied to blocking client operations (`send_input`, `send_resize`,
    /// `send_shutdown`, `read_next_event`).
    pub fn set_io_timeout(&mut self, timeout: Option<Duration>) -> Result<(), DaemonError> {
        self.io_timeout = timeout;
        Ok(())
    }

    /// Total capacity in bytes of `pty-holder`'s bounded input queue advertised in [`HolderHello`].
    pub fn input_queue_capacity(&self) -> usize {
        self.input_queue_capacity
    }

    /// Currently available flow-control window in bytes before `pty-holder`'s input queue fills.
    pub fn available_input_window(&self) -> usize {
        self.input_window_available
    }

    /// Whether the subsidiary PTY input side is known to be closed.
    pub fn is_pty_input_closed(&self) -> bool {
        self.pty_closed
    }

    /// Non-blockingly drains ready flow-control credits, flushes any retained outbound frame tail,
    /// and sends as large a prefix of `bytes` as currently fits in both `pty-holder`'s advertised
    /// input window and the non-blocking Unix domain socket send buffer.
    ///
    /// Returns the exact number of bytes accepted (`0..=bytes.len()`). Never blocks on socket
    /// writes, never silently drops trailing bytes, and retains any partially written frame in
    /// `out_buf` so subsequent `Resize` or `Shutdown` commands remain frame-aligned.
    pub fn try_send_input(&mut self, bytes: &[u8]) -> Result<usize, DaemonError> {
        self.drain_ready_events_nonblocking()?;
        self.flush_out_buf_nonblocking()?;
        if let Some((accepted_bytes, rejected_bytes, reason)) = self.latched_rejection.take() {
            return Err(DaemonError::PtyInputRejected {
                accepted_bytes,
                rejected_bytes,
                reason,
            });
        }
        if self.pty_closed && !bytes.is_empty() {
            return Err(DaemonError::PtyInputRejected {
                accepted_bytes: 0,
                rejected_bytes: u32::try_from(bytes.len()).unwrap_or(u32::MAX),
                reason: InputRejectReason::PtyClosed,
            });
        }
        if bytes.is_empty() {
            return Ok(0);
        }
        if self.socket_closed {
            return Err(DaemonError::Io {
                context: "writing PTY input to pty-holder socket",
                source: std::io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "pty-holder closed coordinator socket",
                ),
            });
        }
        if !self.out_buf.is_empty() || self.input_window_available == 0 {
            return Ok(0);
        }

        let mut sent = 0_usize;
        while sent < bytes.len() {
            self.drain_ready_events_nonblocking()?;
            self.flush_out_buf_nonblocking()?;
            if let Some((_, rejected_bytes, reason)) = self.latched_rejection.take() {
                let actual_accepted = sent.saturating_sub(rejected_bytes as usize);
                let total_rejected = (rejected_bytes as usize).saturating_add(bytes.len() - sent);
                return Err(DaemonError::PtyInputRejected {
                    accepted_bytes: u32::try_from(actual_accepted).unwrap_or(u32::MAX),
                    rejected_bytes: u32::try_from(total_rejected).unwrap_or(u32::MAX),
                    reason,
                });
            }
            if self.pty_closed
                || self.socket_closed
                || !self.out_buf.is_empty()
                || self.input_window_available == 0
                || !self.is_socket_writable_nonblocking()?
            {
                break;
            }

            let chunk_len = (bytes.len() - sent)
                .min(self.input_window_available)
                .min(PTY_CLIENT_INPUT_CHUNK_LEN);
            let frame = encode_holder_command(&HolderCommand::Input(
                bytes[sent..sent + chunk_len].to_vec(),
            ))?;
            if self.out_buf.len().saturating_add(frame.len()) > MAX_CLIENT_OUT_BUF_BYTES {
                break;
            }
            self.out_buf.extend(&frame);
            self.input_window_available -= chunk_len;
            sent += chunk_len;
            self.flush_out_buf_nonblocking()?;
        }

        self.drain_ready_events_nonblocking()?;
        if let Some((_, rejected_bytes, reason)) = self.latched_rejection.take() {
            let actual_accepted = sent.saturating_sub(rejected_bytes as usize);
            let total_rejected = (rejected_bytes as usize).saturating_add(bytes.len() - sent);
            return Err(DaemonError::PtyInputRejected {
                accepted_bytes: u32::try_from(actual_accepted).unwrap_or(u32::MAX),
                rejected_bytes: u32::try_from(total_rejected).unwrap_or(u32::MAX),
                reason,
            });
        }
        Ok(sent)
    }

    /// Sends all of `bytes` to the PTY using credit-based flow control and non-blocking framed
    /// socket writes so pastes larger than `pty-holder`'s `1`-MiB input buffer are delivered
    /// losslessly whenever the child drains stdin, or fail with
    /// [`DaemonError::PtyInputBackpressure`] / [`DaemonError::PtyInputRejected`] on timeout or PTY
    /// closure without ever truncating a wire frame.
    pub fn send_input(&mut self, bytes: &[u8]) -> Result<(), DaemonError> {
        if bytes.is_empty() {
            let _ = self.try_send_input(bytes)?;
            return Ok(());
        }

        let deadline = self.io_timeout.map(|d| Instant::now() + d);
        let mut sent_total = 0_usize;
        while sent_total < bytes.len() {
            let accepted = self.try_send_input(&bytes[sent_total..])?;
            sent_total += accepted;
            if sent_total == bytes.len() {
                // Also ensure any trailing partial frame in `out_buf` flushes to the socket within `deadline`.
                self.flush_out_buf_for_input_until_deadline(deadline, sent_total)?;
                return Ok(());
            }
            self.wait_for_input_progress(deadline, sent_total, bytes.len() - sent_total)?;
        }
        Ok(())
    }

    /// Non-blockingly queues a [`HolderCommand::Resize`] frame and attempts to flush `out_buf`.
    ///
    /// Returns `Ok(true)` if the entire outbound queue flushed immediately to the OS socket, or
    /// `Ok(false)` if the complete frame remains buffered in `out_buf` behind an unfinished write.
    pub fn try_send_resize(&mut self, size: TerminalWindowSize) -> Result<bool, DaemonError> {
        self.enqueue_and_try_flush_control(&HolderCommand::Resize(size))
    }

    pub fn send_resize(&mut self, size: TerminalWindowSize) -> Result<(), DaemonError> {
        let deadline = self.io_timeout.map(|d| Instant::now() + d);
        let _ = self.enqueue_and_try_flush_control(&HolderCommand::Resize(size))?;
        self.flush_out_buf_until_deadline(deadline)
    }

    /// Non-blockingly queues a [`HolderCommand::Shutdown`] frame and attempts to flush `out_buf`.
    ///
    /// Returns `Ok(true)` if the entire outbound queue flushed immediately to the OS socket, or
    /// `Ok(false)` if the complete frame remains buffered in `out_buf` behind an unfinished write.
    pub fn try_send_shutdown(&mut self) -> Result<bool, DaemonError> {
        self.enqueue_and_try_flush_control(&HolderCommand::Shutdown)
    }

    pub fn send_shutdown(&mut self) -> Result<(), DaemonError> {
        let deadline = self.io_timeout.map(|d| Instant::now() + d);
        let _ = self.enqueue_and_try_flush_control(&HolderCommand::Shutdown)?;
        self.flush_out_buf_until_deadline(deadline)
    }

    pub fn send_command(&mut self, cmd: &HolderCommand) -> Result<(), DaemonError> {
        match cmd {
            HolderCommand::Input(bytes) => self.send_input(bytes),
            HolderCommand::Resize(size) => self.send_resize(*size),
            HolderCommand::Shutdown => self.send_shutdown(),
        }
    }

    fn enqueue_and_try_flush_control(&mut self, cmd: &HolderCommand) -> Result<bool, DaemonError> {
        self.drain_ready_events_nonblocking()?;
        self.flush_out_buf_nonblocking()?;
        if self.socket_closed {
            return Err(DaemonError::Io {
                context: "writing HolderCommand to pty-holder socket",
                source: std::io::Error::new(
                    ErrorKind::BrokenPipe,
                    "pty-holder coordinator socket is closed",
                ),
            });
        }
        let frame = encode_holder_command(cmd)?;
        if self.out_buf.len().saturating_add(frame.len()) > MAX_CLIENT_OUT_BUF_BYTES {
            return Err(DaemonError::HolderProtocol {
                context: "queuing HolderCommand control frame",
                detail: format!(
                    "client outbound frame buffer exceeded {MAX_CLIENT_OUT_BUF_BYTES} bytes"
                ),
            });
        }
        self.out_buf.extend(&frame);
        self.flush_out_buf_nonblocking()?;
        Ok(self.out_buf.is_empty())
    }

    fn flush_out_buf_nonblocking(&mut self) -> Result<(), DaemonError> {
        while !self.out_buf.is_empty() {
            let (front, _) = self.out_buf.as_slices();
            if front.is_empty() {
                break;
            }
            match self.stream.write(front) {
                Ok(0) => {
                    self.socket_closed = true;
                    self.input_window_available = 0;
                    self.out_buf.clear();
                    return Err(DaemonError::Io {
                        context: "writing HolderCommand to pty-holder socket",
                        source: std::io::Error::new(
                            ErrorKind::WriteZero,
                            "write to pty-holder socket returned 0 bytes",
                        ),
                    });
                },
                Ok(n) => {
                    self.out_buf.drain(..n);
                },
                Err(err) if err.kind() == ErrorKind::WouldBlock => break,
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(source) => {
                    self.socket_closed = true;
                    self.input_window_available = 0;
                    self.out_buf.clear();
                    return Err(DaemonError::Io {
                        context: "writing HolderCommand to pty-holder socket",
                        source,
                    });
                },
            }
        }
        Ok(())
    }

    fn flush_out_buf_until_deadline(
        &mut self,
        deadline: Option<Instant>,
    ) -> Result<(), DaemonError> {
        while !self.out_buf.is_empty() {
            self.drain_ready_events_nonblocking()?;
            self.flush_out_buf_nonblocking()?;
            if self.out_buf.is_empty() {
                return Ok(());
            }

            let mut flags = PollFlags::POLLOUT;
            if self.pending_event_bytes < MAX_CLIENT_PENDING_EVENT_BYTES {
                flags |= PollFlags::POLLIN;
            }
            if !self.poll_stream_until(flags, deadline)? {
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

    fn flush_out_buf_for_input_until_deadline(
        &mut self,
        deadline: Option<Instant>,
        sent_bytes: usize,
    ) -> Result<(), DaemonError> {
        while !self.out_buf.is_empty() {
            self.drain_ready_events_nonblocking()?;
            self.flush_out_buf_nonblocking()?;
            if let Some((_, rejected_bytes, reason)) = self.latched_rejection.take() {
                let actual_accepted = sent_bytes.saturating_sub(rejected_bytes as usize);
                return Err(DaemonError::PtyInputRejected {
                    accepted_bytes: u32::try_from(actual_accepted).unwrap_or(u32::MAX),
                    rejected_bytes,
                    reason,
                });
            }
            if self.out_buf.is_empty() {
                return Ok(());
            }

            let mut flags = PollFlags::POLLOUT;
            if self.pending_event_bytes < MAX_CLIENT_PENDING_EVENT_BYTES {
                flags |= PollFlags::POLLIN;
            }
            if !self.poll_stream_until(flags, deadline)? {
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

    /// Reads the next [`HolderEvent`] frame, returning `Ok(None)` upon clean socket EOF.
    ///
    /// Internal [`HolderEvent::InputConsumed`] and [`HolderEvent::PtyInputClosed`] flow-control
    /// frames are applied automatically to [`Self::available_input_window`] and
    /// [`Self::is_pty_input_closed`].
    pub fn read_next_event(&mut self) -> Result<Option<HolderEvent>, DaemonError> {
        if let Some(event) = self.pop_pending_event() {
            let _ = self.flush_out_buf_nonblocking();
            return Ok(Some(event));
        }

        let deadline = self.io_timeout.map(|d| Instant::now() + d);
        let mut scratch = [0_u8; 16_384];
        loop {
            self.flush_out_buf_nonblocking()?;
            self.drain_decoded_wire_events()?;
            if let Some(event) = self.pop_pending_event() {
                return Ok(Some(event));
            }
            if self.socket_closed {
                return Ok(None);
            }

            match self.stream.read(&mut scratch) {
                Ok(0) => {
                    self.socket_closed = true;
                    self.input_window_available = 0;
                    return Ok(None);
                },
                Ok(n) => {
                    self.decoder.push_bytes(&scratch[..n])?;
                },
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(err) if err.kind() == ErrorKind::WouldBlock => {
                    let mut flags = PollFlags::POLLIN;
                    if !self.out_buf.is_empty() {
                        flags |= PollFlags::POLLOUT;
                    }
                    if !self.poll_stream_until(flags, deadline)? {
                        return Err(DaemonError::Io {
                            context: "reading HolderEvent from pty-holder socket",
                            source: std::io::Error::from(ErrorKind::TimedOut),
                        });
                    }
                },
                Err(source) => {
                    return Err(DaemonError::Io {
                        context: "reading HolderEvent from pty-holder socket",
                        source,
                    });
                },
            }
        }
    }

    fn observe_wire_event(&mut self, event: &HolderEvent) {
        match event {
            HolderEvent::Hello(hello) => {
                self.input_queue_capacity = usize::try_from(hello.input_queue_capacity)
                    .unwrap_or(MAX_PTY_INPUT_QUEUE_BYTES);
                self.child_exit_code = hello.child_exit_code;
                self.pty_closed = hello.pty_input_closed || hello.child_exit_code.is_some();
                self.input_window_available = if self.pty_closed {
                    0
                } else {
                    usize::try_from(hello.input_queue_available).unwrap_or(0)
                };
            },
            HolderEvent::InputConsumed { bytes } => {
                if !self.pty_closed && !self.socket_closed {
                    self.input_window_available = self
                        .input_window_available
                        .saturating_add(*bytes as usize)
                        .min(self.input_queue_capacity);
                }
            },
            HolderEvent::InputRejected {
                accepted_bytes,
                rejected_bytes,
                reason,
            } => {
                if *reason == InputRejectReason::PtyClosed {
                    self.pty_closed = true;
                    self.input_window_available = 0;
                }
                match &mut self.latched_rejection {
                    Some((acc, rej, existing_reason)) => {
                        *acc = acc.saturating_add(*accepted_bytes);
                        *rej = rej.saturating_add(*rejected_bytes);
                        if *reason == InputRejectReason::PtyClosed {
                            *existing_reason = InputRejectReason::PtyClosed;
                        }
                    },
                    None => {
                        self.latched_rejection = Some((*accepted_bytes, *rejected_bytes, *reason));
                    },
                }
            },
            HolderEvent::PtyInputClosed => {
                self.pty_closed = true;
                self.input_window_available = 0;
            },
            HolderEvent::ChildExited { exit_code } => {
                self.child_exit_code = Some(*exit_code);
                self.pty_closed = true;
                self.input_window_available = 0;
            },
            HolderEvent::Output { .. } | HolderEvent::TitleChanged { .. } => {},
        }
    }

    fn enqueue_pending_event(&mut self, event: HolderEvent) {
        self.pending_event_bytes = self
            .pending_event_bytes
            .saturating_add(approx_holder_event_bytes(&event));
        self.pending_events.push_back(event);
    }

    fn pop_pending_event(&mut self) -> Option<HolderEvent> {
        let event = self.pending_events.pop_front()?;
        self.pending_event_bytes = self
            .pending_event_bytes
            .saturating_sub(approx_holder_event_bytes(&event));
        Some(event)
    }

    fn drain_decoded_wire_events(&mut self) -> Result<(), DaemonError> {
        while let Some((tag, payload)) = self.decoder.next_raw_frame()? {
            let event = decode_holder_event(tag, &payload)?;
            self.observe_wire_event(&event);
            if !matches!(
                event,
                HolderEvent::InputConsumed { .. } | HolderEvent::PtyInputClosed
            ) {
                self.enqueue_pending_event(event);
            }
        }
        Ok(())
    }

    fn is_socket_writable_nonblocking(&self) -> Result<bool, DaemonError> {
        loop {
            let mut pfd = [PollFd::new(self.stream.as_fd(), PollFlags::POLLOUT)];
            match poll(&mut pfd, PollTimeout::ZERO) {
                Ok(0) => return Ok(false),
                Ok(_) => {
                    let revents = pfd[0].revents().unwrap_or(PollFlags::empty());
                    return Ok(revents
                        .intersects(PollFlags::POLLOUT | PollFlags::POLLHUP | PollFlags::POLLERR));
                },
                Err(Errno::EINTR) => continue,
                Err(source) => {
                    return Err(DaemonError::Nix {
                        context: "polling pty-holder client socket writability",
                        source,
                    });
                },
            }
        }
    }

    fn poll_stream_until(
        &self,
        flags: PollFlags,
        deadline: Option<Instant>,
    ) -> Result<bool, DaemonError> {
        loop {
            let timeout = match deadline {
                None => PollTimeout::NONE,
                Some(dl) => {
                    let now = Instant::now();
                    if now >= dl {
                        return Ok(false);
                    }
                    let rem = dl.duration_since(now);
                    let ms = rem.as_millis().clamp(1, MAX_POLL_SLICE_MS) as u16;
                    PollTimeout::from(ms)
                },
            };
            let mut pfd = [PollFd::new(self.stream.as_fd(), flags)];
            match poll(&mut pfd, timeout) {
                Ok(0) => {
                    if deadline.is_some_and(|dl| Instant::now() >= dl) {
                        return Ok(false);
                    }
                },
                Ok(_) => return Ok(true),
                Err(Errno::EINTR) => continue,
                Err(source) => {
                    return Err(DaemonError::Nix {
                        context: "polling pty-holder client socket",
                        source,
                    });
                },
            }
        }
    }

    fn drain_ready_events_nonblocking(&mut self) -> Result<(), DaemonError> {
        self.drain_decoded_wire_events()?;
        if self.socket_closed {
            return Ok(());
        }
        let mut scratch = [0_u8; 16_384];
        while self.pending_event_bytes < MAX_CLIENT_PENDING_EVENT_BYTES {
            match self.stream.read(&mut scratch) {
                Ok(0) => {
                    self.socket_closed = true;
                    self.input_window_available = 0;
                    break;
                },
                Ok(n) => {
                    self.decoder.push_bytes(&scratch[..n])?;
                    self.drain_decoded_wire_events()?;
                },
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(err) if err.kind() == ErrorKind::WouldBlock => break,
                Err(source) => {
                    return Err(DaemonError::Io {
                        context: "draining ready HolderEvents from pty-holder socket",
                        source,
                    });
                },
            }
        }
        Ok(())
    }

    fn wait_for_input_progress(
        &mut self,
        deadline: Option<Instant>,
        sent_bytes: usize,
        remaining_bytes: usize,
    ) -> Result<(), DaemonError> {
        loop {
            self.drain_ready_events_nonblocking()?;
            self.flush_out_buf_nonblocking()?;

            if let Some((_, rejected_bytes, reason)) = self.latched_rejection.take() {
                let actual_accepted = sent_bytes.saturating_sub(rejected_bytes as usize);
                let total_rejected = (rejected_bytes as usize).saturating_add(remaining_bytes);
                return Err(DaemonError::PtyInputRejected {
                    accepted_bytes: u32::try_from(actual_accepted).unwrap_or(u32::MAX),
                    rejected_bytes: u32::try_from(total_rejected).unwrap_or(u32::MAX),
                    reason,
                });
            }
            if self.pty_closed {
                return Err(DaemonError::PtyInputRejected {
                    accepted_bytes: u32::try_from(sent_bytes).unwrap_or(u32::MAX),
                    rejected_bytes: u32::try_from(remaining_bytes).unwrap_or(u32::MAX),
                    reason: InputRejectReason::PtyClosed,
                });
            }
            if self.socket_closed {
                return Err(DaemonError::PtyInputBackpressure {
                    sent_bytes,
                    remaining_bytes,
                    detail: "pty-holder closed socket while waiting for PTY input progress"
                        .to_owned(),
                });
            }

            let need_credit = self.input_window_available == 0;
            let need_writable =
                !self.out_buf.is_empty() || !self.is_socket_writable_nonblocking()?;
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

            if !self.poll_stream_until(flags, deadline)? {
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

    /// Unwraps the underlying verified non-blocking [`UnixStream`], retained outbound frame bytes,
    /// and flow-control state.
    pub fn into_parts(self) -> PtyHolderClientParts {
        PtyHolderClientParts {
            stream: self.stream,
            decoder: self.decoder,
            out_buf: self.out_buf,
            pending_events: self.pending_events,
            input_queue_capacity: self.input_queue_capacity,
            input_window_available: self.input_window_available,
            pty_input_closed: self.pty_closed,
            child_exit_code: self.child_exit_code,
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
        HolderEvent::InputRejected { .. } => 24,
        HolderEvent::PtyInputClosed => 16,
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{paths::AtcdPaths, terminal_stream::sanitize_replay_bytes},
        nix::sys::signal::kill,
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

        // Relative, empty, NUL, or non-executable `$SHELL` falls back to `passwd` shell, then `/bin/sh`.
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
    fn holder_protocol_frames_round_trip_across_fragmented_reads() -> Result<(), DaemonError> {
        let cmds = [
            HolderCommand::Input(b"ls -la\n".to_vec()),
            HolderCommand::Resize(TerminalWindowSize {
                cols: 132,
                rows: 43,
                pixel_w: 1056,
                pixel_h: 688,
            }),
            HolderCommand::Shutdown,
        ];

        let mut wire = Vec::new();
        for cmd in &cmds {
            wire.extend_from_slice(&encode_holder_command(cmd)?);
        }

        let mut decoder = HolderFrameDecoder::new();
        let mut decoded_cmds = Vec::new();
        for chunk in wire.chunks(3) {
            decoder.push_bytes(chunk)?;
            while let Some((tag, payload)) = decoder.next_raw_frame()? {
                decoded_cmds.push(decode_holder_command(tag, &payload)?);
            }
        }
        assert_eq!(decoded_cmds, cmds);

        let evts = [
            HolderEvent::Hello(HolderHello {
                tab_id: TabId::from_bytes([0x55; 16]),
                holder_pid: 9001,
                shell_pid: 9002,
                ring_start_offset: 0,
                ring_end_offset: 128,
                current_title: "zsh".to_owned(),
                child_exit_code: None,
                pty_input_closed: false,
                input_queue_capacity: 1_048_576,
                input_queue_available: 1_048_576,
            }),
            HolderEvent::Output {
                stream_offset: 128,
                data: b"hello\r\n".to_vec(),
            },
            HolderEvent::TitleChanged {
                title: "cargo test".to_owned(),
            },
            HolderEvent::InputConsumed { bytes: 65_536 },
            HolderEvent::InputRejected {
                accepted_bytes: 1_024,
                rejected_bytes: 4_096,
                reason: InputRejectReason::QueueFull,
            },
            HolderEvent::InputRejected {
                accepted_bytes: 0,
                rejected_bytes: 512,
                reason: InputRejectReason::PtyClosed,
            },
            HolderEvent::PtyInputClosed,
            HolderEvent::ChildExited { exit_code: 0 },
        ];

        let mut evt_wire = Vec::new();
        for evt in &evts {
            evt_wire.extend_from_slice(&encode_holder_event(evt)?);
        }
        let mut evt_decoder = HolderFrameDecoder::new();
        let mut decoded_evts = Vec::new();
        for chunk in evt_wire.chunks(7) {
            evt_decoder.push_bytes(chunk)?;
            while let Some((tag, payload)) = evt_decoder.next_raw_frame()? {
                decoded_evts.push(decode_holder_event(tag, &payload)?);
            }
        }
        assert_eq!(decoded_evts, evts);
        Ok(())
    }

    #[test]
    fn detached_pty_holder_survives_disconnect_drains_ringlog_scans_osc_resizes_and_reattaches()
    -> Result<(), Box<dyn core::error::Error>> {
        // Short `/tmp` path keeps Unix domain socket path well within macOS 104-byte `sun_path`.
        let root = PathBuf::from(format!("/tmp/atc-ph1-{}", std::process::id()));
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
            workspace_dir: ws_dir.clone(),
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

        // 1. Verify working directory, controlling terminal (`/dev/tty`), initial `stty size` (`30 90`),
        //    and `OSC 2` window-title detection!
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
        assert!(saw_title, "expected OSC 2 TitleChanged('Phase2-Shell')");
        assert!(
            live_acc.contains("TTY_OK"),
            "expected /dev/tty controlling terminal, got: {live_acc}"
        );
        assert!(
            live_acc.contains("30 90"),
            "expected initial winsize '30 90', got: {live_acc}"
        );

        // 2. Resize PTY to `50` rows x `140` cols and verify `TIOCGWINSZ` inside the shell!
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
        assert!(
            live_acc.contains("50 140"),
            "expected resized winsize '50 140', got: {live_acc}"
        );

        // 3. Start a command that emits output + OSC title update AFTER `client1` disconnects
        //    (simulating `atcd serve` crashing/restarting mid-command)!
        client1.send_input(
            b"sleep 0.15; printf '\\033]0;DetachedTitle\\007'; printf 'WHILE_%s\\n' DISCONNECTED_MARKER\n",
        )?;
        drop(client1);

        // Wait while ZERO coordinator is connected so `pty-holder` drains directly into `RingLog`.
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
        assert!(
            ring_has_marker,
            "pty-holder must continue draining PTY output to RingLog while disconnected"
        );

        // 4. Reconnect as `client2`: `HolderHello` must report updated `DetachedTitle`, and shell is still interactive!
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

        // 5. Graceful `Shutdown` terminates child process group, removes `holders/<tab_id>.sock`, and exits `pty-holder`.
        client2.send_shutdown()?;
        while client2.read_next_event()?.is_some() {}
        drop(client2);

        let holder_exit = holder_child.wait()?;
        assert!(holder_exit.success());
        assert!(
            !holder_sock.exists(),
            "pty-holder must unlink its socket on shutdown"
        );

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn shutdown_escalates_from_sighup_to_sigterm_sigkill_across_entire_process_group()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = PathBuf::from(format!("/tmp/atc-ph2-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let ws_dir = root.join("ws");
        fs::create_dir_all(&ws_dir)?;

        let paths = AtcdPaths::from_roots(root.clone(), root.join("cfg"), root.join("st"));
        paths.ensure_state_dirs()?;

        let tab_id = TabId::from_bytes([0x02; 16]);
        let holder_sock = paths.holder_socket_path(tab_id);
        let scrollback_dir = paths.tab_scrollback_dir(tab_id);

        // Spawn a shell that traps/ignores `SIGHUP` (`trap '' HUP`) AND spawns a background child
        // in the same process group ignoring both `SIGHUP` and `SIGTERM`, printing its PID so we can
        // verify the entire process group is terminated after the grace window!
        let script = "trap '' HUP TERM; (trap '' HUP TERM; while :; do sleep 1; done) & printf '\\nBG_PID=%s:READY\\n' \"$!\"; wait";
        let spec = PtyHolderLaunchSpec {
            tab_id,
            workspace_dir: ws_dir,
            holder_socket_path: holder_sock.clone(),
            scrollback_dir,
            initial_size: TerminalWindowSize::default(),
            shell: HolderShellCommand::Custom {
                program: PathBuf::from("/bin/sh"),
                args: vec!["-c".to_owned(), script.to_owned()],
            },
            max_segment_payload_len: 4096,
            shutdown_grace_ms: 200,
        };

        let (holder_pid, mut holder_child) = spawn_test_pty_holder(&spec)?;
        let (mut client, hello) =
            PtyHolderClient::connect(&holder_sock, Some(Duration::from_secs(5)))?;
        let shell_pgid = Pid::from_raw(i32::try_from(hello.shell_pid)?);

        let mut output = String::new();
        let mut bg_pid: Option<Pid> = None;
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline && bg_pid.is_none() {
            if let Some(HolderEvent::Output { data, .. }) = client.read_next_event()? {
                output.push_str(&String::from_utf8_lossy(&data));
                for line in output.lines() {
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
        assert!(
            kill(bg_pid, None).is_ok(),
            "background child should be running"
        );

        let started_shutdown = Instant::now();
        client.send_shutdown()?;
        while client.read_next_event()?.is_some() {}
        let elapsed = started_shutdown.elapsed();

        // Must have respected the `200`-ms `SIGHUP` grace timeout before escalating to `SIGTERM` / `SIGKILL`.
        assert!(
            elapsed >= Duration::from_millis(180),
            "shutdown escalated before SIGHUP grace window ({elapsed:?})"
        );

        let holder_exit = holder_child.wait()?;
        assert!(holder_exit.success());

        let wait_dead = Instant::now() + Duration::from_secs(3);
        while Instant::now() < wait_dead {
            if kill(bg_pid, None) == Err(Errno::ESRCH)
                && killpg(shell_pgid, None) == Err(Errno::ESRCH)
                && kill(Pid::from_raw(holder_pid.as_raw()), None) == Err(Errno::ESRCH)
            {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }

        assert_eq!(kill(bg_pid, None), Err(Errno::ESRCH));
        assert_eq!(killpg(shell_pgid, None), Err(Errno::ESRCH));
        assert_eq!(
            kill(Pid::from_raw(holder_pid.as_raw()), None),
            Err(Errno::ESRCH)
        );
        assert!(!holder_sock.exists());

        fs::remove_dir_all(&root)?;
        Ok(())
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
    fn large_paste_during_temporary_stdin_pause_delivers_all_bytes_losslessly()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = PathBuf::from(format!("/tmp/atc-ph6-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let ws_dir = root.join("ws");
        fs::create_dir_all(&ws_dir)?;

        let paths = AtcdPaths::from_roots(root.clone(), root.join("cfg"), root.join("st"));
        paths.ensure_state_dirs()?;

        let tab_id = TabId::from_bytes([0x06; 16]);
        let holder_sock = paths.holder_socket_path(tab_id);
        let scrollback_dir = paths.tab_scrollback_dir(tab_id);

        // `1.5` MiB (`> MAX_PTY_INPUT_QUEUE_BYTES = 1` MiB) of varied printable ASCII bytes so any
        // truncation, dropped slice, reordering, or duplication alters both byte count and CRC-32.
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
            scrollback_dir,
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

        // Send all `1.5` MiB while the child is paused inside `sleep 0.3`; flow control must pace
        // frames against `InputConsumed` credits and deliver every single byte losslessly.
        for chunk in paste_payload.chunks(65_536) {
            client.send_input(chunk)?;
        }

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

        assert_eq!(
            observed_cksum,
            Some((expected_crc, paste_len)),
            "expected lossless delivery of all {paste_len} bytes, output was: {out}"
        );

        client.send_shutdown()?;
        while client.read_next_event()?.is_some() {}
        drop(client);
        assert!(holder_child.wait()?.success());

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn large_paste_with_unread_stdin_does_not_block_resize_or_shutdown()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = PathBuf::from(format!("/tmp/atc-ph3-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let ws_dir = root.join("ws");
        fs::create_dir_all(&ws_dir)?;

        let paths = AtcdPaths::from_roots(root.clone(), root.join("cfg"), root.join("st"));
        paths.ensure_state_dirs()?;

        let tab_id = TabId::from_bytes([0x03; 16]);
        let holder_sock = paths.holder_socket_path(tab_id);
        let scrollback_dir = paths.tab_scrollback_dir(tab_id);

        let spec = PtyHolderLaunchSpec {
            tab_id,
            workspace_dir: ws_dir,
            holder_socket_path: holder_sock.clone(),
            scrollback_dir,
            initial_size: TerminalWindowSize::default(),
            shell: HolderShellCommand::Custom {
                program: PathBuf::from("/bin/sh"),
                args: vec![
                    "-c".to_owned(),
                    "stty -icanon -echo; printf 'READY_%s\\n' UNREAD_STDIN; sleep 60".to_owned(),
                ],
            },
            max_segment_payload_len: 4096,
            shutdown_grace_ms: 100,
        };

        let (_, mut holder_child) = spawn_test_pty_holder(&spec)?;
        let (mut client, _) = PtyHolderClient::connect(&holder_sock, Some(Duration::from_secs(5)))?;

        let mut out = String::new();
        let ready_deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < ready_deadline && !out.contains("READY_UNREAD_STDIN") {
            if let Some(HolderEvent::Output { data, .. }) = client.read_next_event()? {
                out.push_str(&String::from_utf8_lossy(&data));
            }
        }
        assert!(out.contains("READY_UNREAD_STDIN"));

        // 1. Attempting to send `1.5` MiB (`> MAX_PTY_INPUT_QUEUE_BYTES`) while `sleep 60` is not
        //    reading stdin fills the `1`-MiB holder input queue and then surfaces explicit
        //    `DaemonError::PtyInputBackpressure` rather than silently truncating and returning `Ok(())`.
        let paste = vec![b'x'; 1_572_864];
        client.set_io_timeout(Some(Duration::from_millis(200)))?;
        let err = client
            .send_input(&paste)
            .expect_err("send_input must report backpressure when stdin remains unread");
        match err {
            DaemonError::PtyInputBackpressure {
                sent_bytes,
                remaining_bytes,
                ..
            } => {
                assert!(
                    sent_bytes >= MAX_PTY_INPUT_QUEUE_BYTES,
                    "expected at least 1 MiB accepted before backpressure, got {sent_bytes}"
                );
                assert_eq!(sent_bytes + remaining_bytes, paste.len());
            },
            other => panic!("unexpected error variant: {other:?}"),
        }

        // 2. Non-blocking `try_send_input` immediately reports `0` accepted bytes without blocking
        //    or clogging `holders/<tab_id>.sock` once the holder's input window is full.
        assert_eq!(client.available_input_window(), 0);
        assert_eq!(client.try_send_input(&paste[..65_536])?, 0);
        client.set_io_timeout(Some(Duration::from_secs(5)))?;

        // 3. Control commands (`Resize` and `Shutdown`) remain immediately readable and execute promptly.
        client.send_resize(TerminalWindowSize {
            cols: 120,
            rows: 40,
            pixel_w: 1200,
            pixel_h: 800,
        })?;
        client.send_shutdown()?;
        while client.read_next_event()?.is_some() {}
        drop(client);

        let exit_status = holder_child.wait()?;
        assert!(exit_status.success());
        assert!(!holder_sock.exists());

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn raw_unpaced_input_flood_emits_input_rejected_and_keeps_shutdown_responsive()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = PathBuf::from(format!("/tmp/atc-ph7-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let ws_dir = root.join("ws");
        fs::create_dir_all(&ws_dir)?;

        let paths = AtcdPaths::from_roots(root.clone(), root.join("cfg"), root.join("st"));
        paths.ensure_state_dirs()?;

        let tab_id = TabId::from_bytes([0x07; 16]);
        let holder_sock = paths.holder_socket_path(tab_id);
        let scrollback_dir = paths.tab_scrollback_dir(tab_id);

        let spec = PtyHolderLaunchSpec {
            tab_id,
            workspace_dir: ws_dir,
            holder_socket_path: holder_sock.clone(),
            scrollback_dir,
            initial_size: TerminalWindowSize::default(),
            shell: HolderShellCommand::Custom {
                program: PathBuf::from("/bin/sh"),
                args: vec![
                    "-c".to_owned(),
                    "stty -icanon -echo; printf 'RAW_FLOOD_READY\\n'; sleep 60".to_owned(),
                ],
            },
            max_segment_payload_len: 4096,
            shutdown_grace_ms: 100,
        };

        let (_, mut holder_child) = spawn_test_pty_holder(&spec)?;
        let (mut client, _) = PtyHolderClient::connect(&holder_sock, Some(Duration::from_secs(5)))?;

        let mut out = String::new();
        let ready_deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < ready_deadline && !out.contains("RAW_FLOOD_READY") {
            if let Some(HolderEvent::Output { data, .. }) = client.read_next_event()? {
                out.push_str(&String::from_utf8_lossy(&data));
            }
        }
        assert!(out.contains("RAW_FLOOD_READY"));

        // Unwrap raw `UnixStream`, restore blocking mode for this raw test harness, and
        // intentionally bypass `PtyHolderClient`'s credit window.
        let PtyHolderClientParts {
            mut stream,
            mut decoder,
            ..
        } = client.into_parts();
        stream.set_nonblocking(false)?;
        stream.set_read_timeout(Some(Duration::from_secs(5)))?;
        stream.set_write_timeout(Some(Duration::from_secs(5)))?;

        let raw_input_frame = encode_holder_command(&HolderCommand::Input(vec![b'z'; 65_536]))?;
        for _ in 0..24 {
            stream.write_all(&raw_input_frame)?;
        }
        stream.write_all(&encode_holder_command(&HolderCommand::Shutdown)?)?;
        stream.flush()?;

        let mut total_rejected = 0_u64;
        let mut saw_child_exited = false;
        let mut scratch = [0_u8; 16_384];
        loop {
            while let Some((tag, payload)) = decoder.next_raw_frame()? {
                match decode_holder_event(tag, &payload)? {
                    HolderEvent::InputRejected {
                        rejected_bytes,
                        reason: InputRejectReason::QueueFull,
                        ..
                    } => {
                        total_rejected += u64::from(rejected_bytes);
                    },
                    HolderEvent::ChildExited { .. } => {
                        saw_child_exited = true;
                    },
                    _ => {},
                }
            }
            match stream.read(&mut scratch) {
                Ok(0) => break,
                Ok(n) => decoder.push_bytes(&scratch[..n])?,
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(err) => return Err(Box::new(err)),
            }
        }

        assert!(
            total_rejected > 0,
            "expected explicit HolderEvent::InputRejected(QueueFull) when peer bypasses flow-control window"
        );
        assert!(
            saw_child_exited,
            "Shutdown behind raw input flood must still execute"
        );
        assert!(holder_child.wait()?.success());
        assert!(!holder_sock.exists());

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn shutdown_terminates_foreground_job_in_separate_job_control_process_group()
    -> Result<(), Box<dyn core::error::Error>> {
        use nix::unistd::getpgid;

        let root = PathBuf::from(format!("/tmp/atc-ph4-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let ws_dir = root.join("ws");
        fs::create_dir_all(&ws_dir)?;

        let paths = AtcdPaths::from_roots(root.clone(), root.join("cfg"), root.join("st"));
        paths.ensure_state_dirs()?;

        let tab_id = TabId::from_bytes([0x04; 16]);
        let holder_sock = paths.holder_socket_path(tab_id);
        let scrollback_dir = paths.tab_scrollback_dir(tab_id);

        // Launch `/bin/sh -m` (job control enabled) so foreground commands run in their own process group!
        let spec = PtyHolderLaunchSpec {
            tab_id,
            workspace_dir: ws_dir,
            holder_socket_path: holder_sock.clone(),
            scrollback_dir,
            initial_size: TerminalWindowSize::default(),
            shell: HolderShellCommand::Custom {
                program: PathBuf::from("/bin/sh"),
                args: vec!["-m".to_owned()],
            },
            max_segment_payload_len: 4096,
            shutdown_grace_ms: 200,
        };

        let (_, mut holder_child) = spawn_test_pty_holder(&spec)?;
        let (mut client, hello) =
            PtyHolderClient::connect(&holder_sock, Some(Duration::from_secs(5)))?;
        let shell_pgid = Pid::from_raw(i32::try_from(hello.shell_pid)?);

        // Run a foreground job in its own process group (`fg_pgid != shell_pgid`) that ignores `HUP` and `TERM`,
        // while the parent `sh -m` (`shell_pgid`) does NOT ignore `HUP`.
        // Note: emit a leading `\n` and scan via `find("FG_JOB=")` because shells such as `dash -m`
        // may print their `$ ` prompt onto the same line immediately before `FG_JOB=<pid>`.
        client.send_input(
            b"/bin/sh -c 'trap \"\" HUP TERM; printf \"\\nFG_JOB=%s:READY\\n\" \"$$\"; while :; do sleep 1; done'\n",
        )?;

        let mut output = String::new();
        let mut fg_pid: Option<Pid> = None;
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline && fg_pid.is_none() {
            if let Some(HolderEvent::Output { data, .. }) = client.read_next_event()? {
                output.push_str(&String::from_utf8_lossy(&data));
                for line in output.lines() {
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
        assert_ne!(
            fg_pgid, shell_pgid,
            "job-control shell `sh -m` must place foreground command in its own process group"
        );

        client.send_shutdown()?;
        while client.read_next_event()?.is_some() {}
        drop(client);

        let holder_exit = holder_child.wait()?;
        assert!(holder_exit.success());

        // Foreground job process group MUST be dead immediately upon shutdown completion!
        assert_eq!(kill(fg_pid, None), Err(Errno::ESRCH));
        assert_eq!(killpg(fg_pgid, None), Err(Errno::ESRCH));
        assert!(!holder_sock.exists());

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn continuous_pty_output_flood_does_not_starve_reconnect_or_shutdown()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = PathBuf::from(format!("/tmp/atc-ph5-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let ws_dir = root.join("ws");
        fs::create_dir_all(&ws_dir)?;

        let paths = AtcdPaths::from_roots(root.clone(), root.join("cfg"), root.join("st"));
        paths.ensure_state_dirs()?;

        let tab_id = TabId::from_bytes([0x05; 16]);
        let holder_sock = paths.holder_socket_path(tab_id);
        let scrollback_dir = paths.tab_scrollback_dir(tab_id);

        let spec = PtyHolderLaunchSpec {
            tab_id,
            workspace_dir: ws_dir,
            holder_socket_path: holder_sock.clone(),
            scrollback_dir,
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

        let (_, mut holder_child) = spawn_test_pty_holder(&spec)?;
        let (mut client1, _) =
            PtyHolderClient::connect(&holder_sock, Some(Duration::from_secs(5)))?;

        // Observe active flood output on `client1`, then disconnect while flood runs unabated.
        let mut saw_flood = false;
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline && !saw_flood {
            if let Some(HolderEvent::Output { data, .. }) = client1.read_next_event()?
                && String::from_utf8_lossy(&data).contains("FLOOD_CHUNK")
            {
                saw_flood = true;
            }
        }
        assert!(saw_flood);
        drop(client1);

        // Reconnect `client2`, issue `Resize` and `Shutdown` amidst continuous output, and assert prompt exit.
        let (mut client2, _) =
            PtyHolderClient::connect(&holder_sock, Some(Duration::from_secs(5)))?;
        client2.send_resize(TerminalWindowSize {
            cols: 100,
            rows: 32,
            pixel_w: 1000,
            pixel_h: 640,
        })?;
        client2.send_shutdown()?;
        while client2.read_next_event()?.is_some() {}
        drop(client2);

        let holder_exit = holder_child.wait()?;
        assert!(holder_exit.success());
        assert!(!holder_sock.exists());

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn paused_holder_does_not_block_nonblocking_paste_or_corrupt_framing_on_timeout()
    -> Result<(), Box<dyn core::error::Error>> {
        struct ResumeOnDrop(Pid);
        impl Drop for ResumeOnDrop {
            fn drop(&mut self) {
                let _ = kill(self.0, Signal::SIGCONT);
            }
        }

        let root = PathBuf::from(format!("/tmp/atc-ph8-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let ws_dir = root.join("ws");
        fs::create_dir_all(&ws_dir)?;

        let paths = AtcdPaths::from_roots(root.clone(), root.join("cfg"), root.join("st"));
        paths.ensure_state_dirs()?;

        let tab_id = TabId::from_bytes([0x08; 16]);
        let holder_sock = paths.holder_socket_path(tab_id);
        let scrollback_dir = paths.tab_scrollback_dir(tab_id);

        let spec = PtyHolderLaunchSpec {
            tab_id,
            workspace_dir: ws_dir,
            holder_socket_path: holder_sock.clone(),
            scrollback_dir,
            initial_size: TerminalWindowSize::default(),
            shell: HolderShellCommand::Custom {
                program: PathBuf::from("/bin/sh"),
                args: vec![
                    "-c".to_owned(),
                    "stty -icanon -echo; printf 'PAUSE_HOLDER_READY\\n'; sleep 60".to_owned(),
                ],
            },
            max_segment_payload_len: 4096,
            shutdown_grace_ms: 100,
        };

        let (holder_pid, mut holder_child) = spawn_test_pty_holder(&spec)?;
        let raw_holder_pid = Pid::from_raw(holder_pid.as_raw());
        let (mut client, _) = PtyHolderClient::connect(&holder_sock, Some(Duration::from_secs(5)))?;

        let mut out = String::new();
        let ready_deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < ready_deadline && !out.contains("PAUSE_HOLDER_READY") {
            if let Some(HolderEvent::Output { data, .. }) = client.read_next_event()? {
                out.push_str(&String::from_utf8_lossy(&data));
            }
        }
        assert!(out.contains("PAUSE_HOLDER_READY"));

        // Pause `pty-holder` itself (`SIGSTOP`) to simulate the holder stalling on disk I/O
        // while `available_input_window()` is still `1` MiB (> OS `AF_UNIX` `SO_SNDBUF`).
        kill(raw_holder_pid, Signal::SIGSTOP)?;
        let resume_guard = ResumeOnDrop(raw_holder_pid);

        let started_nonblocking = Instant::now();
        let chunk = vec![b'p'; 65_536];
        let mut socket_accepted = 0_usize;
        for _ in 0..24 {
            let n = client.try_send_input(&chunk)?;
            socket_accepted += n;
            if n == 0 {
                break;
            }
        }
        assert!(
            started_nonblocking.elapsed() < Duration::from_millis(250),
            "try_send_input must never block when pty-holder pauses"
        );
        assert!(
            socket_accepted < MAX_PTY_INPUT_QUEUE_BYTES,
            "non-blocking socket backpressure must stop queuing once OS socket buffer fills (accepted {socket_accepted})"
        );
        assert_eq!(client.try_send_input(&chunk)?, 0);

        // Even if blocking `send_input` times out while `pty-holder` is paused, any partially
        // written frame must remain retained in `out_buf` so subsequent `Resize` and `Shutdown`
        // frames never splice into the unfinished frame's payload.
        client.set_io_timeout(Some(Duration::from_millis(50)))?;
        let err = client
            .send_input(&chunk)
            .expect_err("send_input must report timeout backpressure while holder is paused");
        assert!(matches!(err, DaemonError::PtyInputBackpressure { .. }));

        // Queue non-blocking `Resize` and `Shutdown` while holder is STILL paused!
        let _ = client.try_send_resize(TerminalWindowSize {
            cols: 110,
            rows: 36,
            pixel_w: 1100,
            pixel_h: 720,
        })?;
        let _ = client.try_send_shutdown()?;

        // Resume `pty-holder` and verify that the retained partial `Input` frame, `Resize` frame,
        // and `Shutdown` frame all decode cleanly with zero framing corruption (`ChildExited` + exit `0`).
        client.set_io_timeout(Some(Duration::from_secs(5)))?;
        kill(raw_holder_pid, Signal::SIGCONT)?;
        drop(resume_guard);

        let mut saw_child_exited = false;
        while let Some(evt) = client.read_next_event()? {
            if matches!(evt, HolderEvent::ChildExited { .. }) {
                saw_child_exited = true;
            }
        }
        assert!(
            saw_child_exited,
            "pty-holder must decode queued Shutdown without frame corruption after resuming"
        );
        assert!(holder_child.wait()?.success());
        assert!(!holder_sock.exists());

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn reconnect_after_child_closes_tty_streams_while_still_alive_rejects_input_immediately()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = PathBuf::from(format!("/tmp/atc-ph9-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let ws_dir = root.join("ws");
        fs::create_dir_all(&ws_dir)?;

        let paths = AtcdPaths::from_roots(root.clone(), root.join("cfg"), root.join("st"));
        paths.ensure_state_dirs()?;

        let tab_id = TabId::from_bytes([0x09; 16]);
        let holder_sock = paths.holder_socket_path(tab_id);
        let scrollback_dir = paths.tab_scrollback_dir(tab_id);

        // Redirect stdin/stdout/stderr away from the subsidiary PTY so the PTY closes while the
        // child process itself (`sleep 60`) remains alive (`child_exit_code == None`).
        // (On Linux, redirecting fds 0/1/2 releases the subsidiary PTY even with `TIOCSCTTY`;
        // on macOS XNU, `s_ttyvp` holds an extra vnode open count when `TIOCSCTTY` is attached,
        // so `attach_ctty = false` exercises the identical live-child closed-PTY state locally.)
        let spec = PtyHolderLaunchSpec {
            tab_id,
            workspace_dir: ws_dir,
            holder_socket_path: holder_sock.clone(),
            scrollback_dir,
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

        // Wait until `pty-holder` observes subsidiary PTY EOF (`PtyInputClosed`).
        let close_deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < close_deadline {
            match client1.try_send_input(b"x") {
                Err(DaemonError::PtyInputRejected {
                    reason: InputRejectReason::PtyClosed,
                    ..
                }) => break,
                Ok(_) => std::thread::sleep(Duration::from_millis(15)),
                Err(other) => return Err(Box::new(other)),
            }
        }
        assert!(client1.is_pty_input_closed());
        drop(client1);

        // Reconnect `client2` while `sleep 60` is STILL alive (`child_exit_code == None`).
        let (mut client2, hello2) =
            PtyHolderClient::connect(&holder_sock, Some(Duration::from_secs(5)))?;
        assert_eq!(hello2.child_exit_code, None);
        assert!(hello2.pty_input_closed);
        assert_eq!(hello2.input_queue_available, 0);
        assert!(client2.is_pty_input_closed());

        // Both `try_send_input` and `send_input` must reject immediately with `PtyClosed`
        // (zero waiting on the `5`-second `io_timeout`).
        let started_reject = Instant::now();
        assert!(matches!(
            client2.try_send_input(b"hello"),
            Err(DaemonError::PtyInputRejected {
                accepted_bytes: 0,
                rejected_bytes: 5,
                reason: InputRejectReason::PtyClosed,
            })
        ));
        assert!(matches!(
            client2.send_input(b"hello"),
            Err(DaemonError::PtyInputRejected {
                accepted_bytes: 0,
                rejected_bytes: 5,
                reason: InputRejectReason::PtyClosed,
            })
        ));
        assert!(
            started_reject.elapsed() < Duration::from_millis(250),
            "reconnected send_input must reject closed PTY immediately without waiting for timeout"
        );

        // `Shutdown` must still terminate the live `sleep 60` child cleanly.
        client2.send_shutdown()?;
        while client2.read_next_event()?.is_some() {}
        drop(client2);

        assert!(holder_child.wait()?.success());
        assert!(!holder_sock.exists());

        fs::remove_dir_all(&root)?;
        Ok(())
    }
}
