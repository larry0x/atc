use {
    crate::{error::DaemonError, store::HolderPid},
    core::time::Duration,
    nix::{
        errno::Errno,
        sys::signal::{Signal, kill, killpg},
        unistd::{Pid, dup2_stderr, dup2_stdin, dup2_stdout},
    },
    std::{
        fs::{self, OpenOptions},
        io::ErrorKind,
        os::unix::fs::MetadataExt,
        path::{Path, PathBuf},
        time::Instant,
    },
    tokio::process::Child as TokioChild,
};

const SIGTERM_ESCALATION_WAIT: Duration = Duration::from_millis(250);
const SIGKILL_CONFIRM_WAIT: Duration = Duration::from_millis(250);
const SHUTDOWN_POLL_INTERVAL: Duration = Duration::from_millis(10);

/// Failure returned by asynchronous holder spawners preserving ownership of any still-live spawned
/// [`tokio::process::Child`] and its PID so callers can resume, terminate, and reap it safely
/// across readiness timeouts or daemon shutdown.
#[derive(Debug)]
pub struct AsyncHolderSpawnError {
    pub error: DaemonError,
    pub spawned_pid: Option<HolderPid>,
    pub child: Option<TokioChild>,
}

/// Final signal escalation stage reached while terminating a child POSIX session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EscalationStage {
    Sighup,
    Sigterm,
    Sigkill,
}

/// Redirects the current detached holder process's `stdin`, `stdout`, and `stderr` to `/dev/null`
/// so coordinator readiness pipes observe EOF immediately and zero coordinator descriptors remain open.
pub fn detach_stdio_to_dev_null() -> Result<(), DaemonError> {
    let dev_null = OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/null")
        .map_err(|source| DaemonError::PathIo {
            context: "opening /dev/null to detach holder stdio",
            path: PathBuf::from("/dev/null"),
            source,
        })?;
    dup2_stdin(&dev_null).map_err(|source| DaemonError::Nix {
        context: "redirecting holder stdin to /dev/null",
        source,
    })?;
    dup2_stdout(&dev_null).map_err(|source| DaemonError::Nix {
        context: "redirecting holder stdout to /dev/null",
        source,
    })?;
    dup2_stderr(&dev_null).map_err(|source| DaemonError::Nix {
        context: "redirecting holder stderr to /dev/null",
        source,
    })?;
    Ok(())
}

/// Unlinks `socket_path` strictly when its current `(dev, ino)` identity still matches
/// `expected_dev_ino`, preventing a dying holder from removing a replacement holder's socket.
pub fn cleanup_bound_socket_if_same_inode(socket_path: &Path, expected_dev_ino: (u64, u64)) {
    if let Ok(meta) = fs::symlink_metadata(socket_path)
        && (meta.dev(), meta.ino()) == expected_dev_ino
        && let Err(err) = fs::remove_file(socket_path)
    {
        tracing::debug!(%err, path = %socket_path.display(), "failed to unlink holder socket");
    }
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

/// Escalates `SIGHUP` + `SIGCONT` (waiting up to `grace_timeout`), then `SIGTERM` + `SIGCONT`,
/// then `SIGKILL` across every process group discovered in POSIX session `session_id`, polling
/// `is_direct_child_reaped` so the caller can reap its direct child alongside session teardown.
pub fn escalate_session_process_groups(
    session_id: Pid,
    initial_pgids: &[Pid],
    grace_timeout: Duration,
    mut is_direct_child_reaped: impl FnMut() -> bool,
) -> EscalationStage {
    let mut target_pgids = seed_target_pgids(session_id, initial_pgids);
    if target_pgids.is_empty() {
        return EscalationStage::Sighup;
    }

    if run_signal_stage(
        session_id,
        &mut target_pgids,
        Signal::SIGHUP,
        grace_timeout,
        &mut is_direct_child_reaped,
    ) {
        return EscalationStage::Sighup;
    }

    if run_signal_stage(
        session_id,
        &mut target_pgids,
        Signal::SIGTERM,
        SIGTERM_ESCALATION_WAIT,
        &mut is_direct_child_reaped,
    ) {
        return EscalationStage::Sigterm;
    }

    run_sigkill_stage(session_id, &mut target_pgids, &mut is_direct_child_reaped);
    EscalationStage::Sigkill
}

/// Terminates every process group belonging to POSIX session `session_id`, sending `SIGTERM` +
/// `SIGCONT` and escalating to `SIGKILL` after `grace_timeout` (`2` seconds in production per
/// `docs/spec.md` Section `3.4`).
///
/// Used both by `acp-holder`'s graceful shutdown handler and by `atcd serve` as a session-wide
/// fallback over `harness_pid`. Non-positive `session_id` values are ignored safely.
pub fn terminate_session_sigterm_then_sigkill(session_id: Pid, grace_timeout: Duration) {
    if session_id.as_raw() <= 0 {
        return;
    }
    let _ = escalate_session_sigterm_then_sigkill(session_id, &[], grace_timeout, || true);
}

/// Escalates `SIGTERM` + `SIGCONT` (waiting up to `grace_timeout`) and then `SIGKILL` across
/// every process group discovered in POSIX session `session_id`, polling `is_direct_child_reaped`.
pub fn escalate_session_sigterm_then_sigkill(
    session_id: Pid,
    initial_pgids: &[Pid],
    grace_timeout: Duration,
    mut is_direct_child_reaped: impl FnMut() -> bool,
) -> EscalationStage {
    let mut target_pgids = seed_target_pgids(session_id, initial_pgids);
    if target_pgids.is_empty() {
        return EscalationStage::Sigterm;
    }

    if run_signal_stage(
        session_id,
        &mut target_pgids,
        Signal::SIGTERM,
        grace_timeout,
        &mut is_direct_child_reaped,
    ) {
        return EscalationStage::Sigterm;
    }

    run_sigkill_stage(session_id, &mut target_pgids, &mut is_direct_child_reaped);
    EscalationStage::Sigkill
}

fn seed_target_pgids(session_id: Pid, initial_pgids: &[Pid]) -> Vec<Pid> {
    let mut target_pgids = Vec::with_capacity(initial_pgids.len().max(4));
    if session_id.as_raw() > 0 {
        target_pgids.push(session_id);
    }
    for &pgid in initial_pgids {
        if pgid.as_raw() > 0 && !target_pgids.contains(&pgid) {
            target_pgids.push(pgid);
        }
    }
    target_pgids
}

fn run_signal_stage(
    session_id: Pid,
    target_pgids: &mut Vec<Pid>,
    signal: Signal,
    wait_duration: Duration,
    is_direct_child_reaped: &mut impl FnMut() -> bool,
) -> bool {
    collect_session_process_groups(session_id, target_pgids);
    signal_process_groups(target_pgids, signal);
    signal_process_groups(target_pgids, Signal::SIGCONT);

    let deadline = Instant::now() + wait_duration;
    loop {
        if is_direct_child_reaped() && all_process_groups_exited(target_pgids) {
            let prev_len = target_pgids.len();
            collect_session_process_groups(session_id, target_pgids);
            if target_pgids.len() == prev_len && all_process_groups_exited(target_pgids) {
                return true;
            }
            signal_process_groups(&target_pgids[prev_len..], signal);
            signal_process_groups(&target_pgids[prev_len..], Signal::SIGCONT);
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(SHUTDOWN_POLL_INTERVAL);
    }
}

fn run_sigkill_stage(
    session_id: Pid,
    target_pgids: &mut Vec<Pid>,
    is_direct_child_reaped: &mut impl FnMut() -> bool,
) {
    collect_session_process_groups(session_id, target_pgids);
    signal_process_groups(target_pgids, Signal::SIGKILL);

    let sigkill_deadline = Instant::now() + SIGKILL_CONFIRM_WAIT;
    while Instant::now() < sigkill_deadline {
        if is_direct_child_reaped() && all_process_groups_exited(target_pgids) {
            break;
        }
        signal_process_groups(target_pgids, Signal::SIGKILL);
        std::thread::sleep(SHUTDOWN_POLL_INTERVAL);
    }

    let prev_len = target_pgids.len();
    collect_session_process_groups(session_id, target_pgids);
    if target_pgids.len() > prev_len {
        let newly_found = &target_pgids[prev_len..];
        signal_process_groups(newly_found, Signal::SIGKILL);
        let straggler_deadline = Instant::now() + SIGKILL_CONFIRM_WAIT;
        while Instant::now() < straggler_deadline && !all_process_groups_exited(newly_found) {
            signal_process_groups(newly_found, Signal::SIGKILL);
            std::thread::sleep(SHUTDOWN_POLL_INTERVAL);
        }
    }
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
        if nix::unistd::getsid(Some(pid)) == Ok(session_id)
            && let Ok(pgid) = nix::unistd::getpgid(Some(pid))
            && pgid.as_raw() > 0
            && !out.contains(&pgid)
            && nix::unistd::getsid(Some(pid)) == Ok(session_id)
        {
            out.push(pgid);
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn collect_session_process_groups(_session_id: Pid, _out: &mut Vec<Pid>) {}

/// Sends `signal` to a detached holder process, silently ignoring `ESRCH` if it already exited.
pub fn send_signal_ignore_esrch(pid: HolderPid, signal: Signal) {
    if let Err(err) = kill(Pid::from_raw(pid.as_raw()), signal)
        && err != Errno::ESRCH
    {
        tracing::debug!(
            pid = pid.as_raw(),
            ?signal,
            %err,
            "signal to detached holder failed"
        );
    }
}

/// Returns `true` strictly when a non-blocking `UnixStream::connect` failed with `ENOENT` or
/// `ECONNREFUSED`, proving no live detached holder listener is bound to `holders/<tab_id>.sock`.
pub fn is_confirmed_dead_connect_error(err: &DaemonError) -> bool {
    match err {
        DaemonError::PathIo { source, .. } | DaemonError::Io { source, .. } => {
            matches!(
                source.kind(),
                ErrorKind::NotFound | ErrorKind::ConnectionRefused
            )
        },
        _ => false,
    }
}

/// Returns `true` strictly when OS process inspection proves `pid` has exited (`ESRCH`, or Linux
/// `/proc/<pid>/stat` state `'Z'`/`'X'`/`'x'`). Never treats `SIGSTOP` (`'T'`/`'t'`) as dead.
pub fn is_pid_confirmed_dead(pid: HolderPid) -> bool {
    match kill(Pid::from_raw(pid.as_raw()), None) {
        Err(Errno::ESRCH) => true,
        Err(_) => false,
        Ok(()) => is_proc_zombie_or_dead(pid.as_raw()),
    }
}

#[cfg(target_os = "linux")]
fn is_proc_zombie_or_dead(pid: i32) -> bool {
    let path = format!("/proc/{pid}/stat");
    match fs::read_to_string(path) {
        Ok(contents) => parse_linux_proc_stat_state(&contents)
            .is_some_and(|state| matches!(state, 'Z' | 'X' | 'x')),
        Err(err) => err.kind() == ErrorKind::NotFound,
    }
}

#[cfg(not(target_os = "linux"))]
const fn is_proc_zombie_or_dead(_pid: i32) -> bool {
    false
}

/// Pure parser extracting the single-character process state from Linux `/proc/<pid>/stat`
/// (tolerating arbitrary spaces or `')'` characters inside the parenthesized `comm` field).
pub fn parse_linux_proc_stat_state(stat_line: &str) -> Option<char> {
    let close_paren = stat_line.rfind(')')?;
    stat_line[close_paren + 1..].trim_start().chars().next()
}

/// Removes a regular file or Unix domain socket at `path` while refusing to unlink symlinks.
pub fn remove_file_if_not_symlink(path: &Path) {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => {
            tracing::warn!(
                path = %path.display(),
                "refusing to unlink symlink during tab cleanup"
            );
        },
        Ok(_) => {
            if let Err(err) = fs::remove_file(path)
                && err.kind() != ErrorKind::NotFound
            {
                tracing::debug!(
                    path = %path.display(),
                    %err,
                    "failed to remove tab artifact file"
                );
            }
        },
        Err(_) => {},
    }
}

/// Recursively removes a real directory at `path` while refusing to follow or remove symlinks.
pub fn remove_dir_all_if_not_symlink(path: &Path) {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => {
            tracing::warn!(
                path = %path.display(),
                "refusing to remove symlink directory during tab cleanup"
            );
        },
        Ok(meta) if meta.file_type().is_dir() => {
            if let Err(err) = fs::remove_dir_all(path)
                && err.kind() != ErrorKind::NotFound
            {
                tracing::debug!(
                    path = %path.display(),
                    %err,
                    "failed to remove tab artifact directory"
                );
            }
        },
        _ => {},
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        std::{
            os::unix::fs::symlink,
            path::PathBuf,
            sync::atomic::{AtomicU64, Ordering},
        },
    };

    static TEMP_DIR_COUNTER: AtomicU64 = AtomicU64::new(0);

    struct TempDirGuard {
        path: PathBuf,
    }

    impl TempDirGuard {
        fn new(label: &str) -> Result<Self, std::io::Error> {
            let seq = TEMP_DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "atc-holder-lifecycle-{label}-{}-{seq}",
                std::process::id()
            ));
            fs::create_dir_all(&path)?;
            Ok(Self { path })
        }

        fn path(&self) -> &Path {
            &self.path
        }
    }

    impl Drop for TempDirGuard {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    #[test]
    fn parse_linux_proc_stat_handles_stopped_zombie_dead_and_parens_in_comm() {
        assert_eq!(
            parse_linux_proc_stat_state("1234 (atcd) T 1 1234 1234 0 -1"),
            Some('T')
        );
        assert_eq!(
            parse_linux_proc_stat_state("1234 (atcd) t 1 1234 1234 0 -1"),
            Some('t')
        );
        assert_eq!(
            parse_linux_proc_stat_state("1234 (atcd (worker) 1) Z 1 1234 1234 0 -1"),
            Some('Z')
        );
        assert_eq!(
            parse_linux_proc_stat_state("1234 (atcd) X 1 1234 1234 0 -1"),
            Some('X')
        );
        assert_eq!(
            parse_linux_proc_stat_state("1234 (atcd) x 1 1234 1234 0 -1"),
            Some('x')
        );
        assert_eq!(
            parse_linux_proc_stat_state("1234 (atcd) S 1 1234 1234 0 -1"),
            Some('S')
        );
        assert_eq!(parse_linux_proc_stat_state("malformed"), None);
        assert_eq!(parse_linux_proc_stat_state("1234 (atcd)   "), None);
    }

    #[test]
    fn confirmed_dead_connect_error_classifies_enoent_and_econnrefused_only() {
        let enoent = DaemonError::PathIo {
            context: "connect",
            path: PathBuf::from("/tmp/missing.sock"),
            source: std::io::Error::new(ErrorKind::NotFound, "not found"),
        };
        let refused = DaemonError::PathIo {
            context: "connect",
            path: PathBuf::from("/tmp/dead.sock"),
            source: std::io::Error::new(ErrorKind::ConnectionRefused, "refused"),
        };
        let would_block = DaemonError::PathIo {
            context: "connect",
            path: PathBuf::from("/tmp/paused.sock"),
            source: std::io::Error::new(ErrorKind::WouldBlock, "would block"),
        };
        let timed_out = DaemonError::Io {
            context: "connect",
            source: std::io::Error::new(ErrorKind::TimedOut, "timed out"),
        };
        let protocol = DaemonError::HolderProtocol {
            context: "handshake",
            detail: "bad tag".to_owned(),
        };

        assert!(is_confirmed_dead_connect_error(&enoent));
        assert!(is_confirmed_dead_connect_error(&refused));
        assert!(!is_confirmed_dead_connect_error(&would_block));
        assert!(!is_confirmed_dead_connect_error(&timed_out));
        assert!(!is_confirmed_dead_connect_error(&protocol));
    }

    #[test]
    fn current_process_pid_is_not_confirmed_dead() -> Result<(), DaemonError> {
        let self_pid =
            HolderPid::try_new(i32::try_from(std::process::id()).expect("pid fits i32"))?;
        assert!(!is_pid_confirmed_dead(self_pid));
        Ok(())
    }

    #[test]
    fn remove_file_if_not_symlink_removes_regular_file_and_preserves_symlink_and_target()
    -> Result<(), std::io::Error> {
        let root = TempDirGuard::new("file")?;

        let regular = root.path().join("tab.sock");
        fs::write(&regular, b"stale")?;
        remove_file_if_not_symlink(&regular);
        assert!(!regular.exists());

        // Missing path is a clean no-op.
        remove_file_if_not_symlink(&root.path().join("nonexistent.sock"));

        // Symlink and its target must both remain completely untouched.
        let victim = root.path().join("victim.txt");
        fs::write(&victim, b"precious")?;
        let link = root.path().join("link.sock");
        symlink(&victim, &link)?;

        remove_file_if_not_symlink(&link);
        assert!(fs::symlink_metadata(&link)?.file_type().is_symlink());
        assert_eq!(fs::read(&victim)?, b"precious");
        Ok(())
    }

    #[test]
    fn remove_dir_all_if_not_symlink_removes_regular_dir_and_preserves_symlink_and_target()
    -> Result<(), std::io::Error> {
        let root = TempDirGuard::new("dir")?;

        let real_dir = root.path().join("scrollback");
        fs::create_dir_all(real_dir.join("nested"))?;
        fs::write(real_dir.join("nested/a.log"), b"ring")?;
        remove_dir_all_if_not_symlink(&real_dir);
        assert!(!real_dir.exists());

        // Missing path is a clean no-op.
        remove_dir_all_if_not_symlink(&root.path().join("missing-dir"));

        // Regular file is untouched because `remove_dir_all_if_not_symlink` only removes dirs.
        let regular_file = root.path().join("keep.txt");
        fs::write(&regular_file, b"keep")?;
        remove_dir_all_if_not_symlink(&regular_file);
        assert_eq!(fs::read(&regular_file)?, b"keep");

        // Directory symlink and its target directory + contents must remain untouched.
        let victim_dir = root.path().join("victim-dir");
        fs::create_dir_all(&victim_dir)?;
        let victim_file = victim_dir.join("important.txt");
        fs::write(&victim_file, b"do-not-delete")?;
        let link_dir = root.path().join("link-dir");
        symlink(&victim_dir, &link_dir)?;

        remove_dir_all_if_not_symlink(&link_dir);
        assert!(fs::symlink_metadata(&link_dir)?.file_type().is_symlink());
        assert!(victim_dir.is_dir());
        assert_eq!(fs::read(&victim_file)?, b"do-not-delete");
        Ok(())
    }

    #[test]
    fn terminate_session_sigterm_then_sigkill_ignores_non_positive_session_id() {
        terminate_session_sigterm_then_sigkill(Pid::from_raw(0), Duration::ZERO);
        terminate_session_sigterm_then_sigkill(Pid::from_raw(-1), Duration::ZERO);
    }
}
