use {
    crate::{error::DaemonError, store::HolderPid},
    nix::{
        errno::Errno,
        sys::signal::{Signal, kill},
        unistd::Pid,
    },
    std::{fs, io::ErrorKind, path::Path},
};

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
}
