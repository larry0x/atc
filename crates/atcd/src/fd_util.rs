use {
    crate::error::DaemonError,
    core::time::Duration,
    nix::{
        errno::Errno,
        fcntl::{FcntlArg, FdFlag, OFlag, fcntl},
        sys::signal::{Signal, killpg},
        unistd::Pid,
    },
    std::{os::fd::AsFd, process::ExitStatus},
    tokio::process::{Child, Command},
};

/// Enables `FD_CLOEXEC` on `fd` via `fcntl(F_SETFD)` so child subprocesses never inherit it across `execve`.
pub fn set_fd_cloexec<F: AsFd>(fd: F) -> Result<(), DaemonError> {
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

/// Enables `O_NONBLOCK` on `fd` via `fcntl(F_SETFL)`.
pub fn set_fd_nonblocking<F: AsFd>(fd: F) -> Result<(), DaemonError> {
    let raw_flags = fcntl(&fd, FcntlArg::F_GETFL).map_err(|source| DaemonError::Nix {
        context: "reading descriptor status flags via fcntl(F_GETFL)",
        source,
    })?;
    let next_flags = OFlag::from_bits_retain(raw_flags) | OFlag::O_NONBLOCK;
    fcntl(&fd, FcntlArg::F_SETFL(next_flags)).map_err(|source| DaemonError::Nix {
        context: "setting O_NONBLOCK via fcntl(F_SETFL)",
        source,
    })?;
    Ok(())
}

/// Enables both `FD_CLOEXEC` and `O_NONBLOCK` on `fd`.
pub fn set_cloexec_and_nonblocking<F: AsFd>(fd: F) -> Result<(), DaemonError> {
    set_fd_cloexec(&fd)?;
    set_fd_nonblocking(&fd)
}

/// RAII wrapper spawning a child subprocess in its own POSIX process group (`setpgid(0, 0)`) and
/// terminating the entire process group via `killpg(..., Signal::SIGKILL)` upon timeout or drop.
///
/// Prevents shell wrappers (such as `<harness> --version` probes or helper commands) from leaking
/// background grandchildren when timed out or cancelled.
#[derive(Debug)]
pub struct ProcessGroupChild {
    child: Child,
    pgid: Option<Pid>,
}

impl ProcessGroupChild {
    /// Configures `process_group(0)` on `cmd` and spawns the child process.
    pub fn spawn(mut cmd: Command) -> std::io::Result<Self> {
        cmd.process_group(0);
        let child = cmd.spawn()?;
        let pgid = child
            .id()
            .and_then(|raw| i32::try_from(raw).ok())
            .filter(|&raw| raw > 0)
            .map(Pid::from_raw);
        Ok(Self { child, pgid })
    }

    /// Returns the dedicated process group identifier (`pgid == child_pid`) while still live.
    pub const fn pgid(&self) -> Option<Pid> {
        self.pgid
    }

    /// Borrows the underlying [`tokio::process::Child`] (for taking `stdout`/`stderr` pipes).
    pub fn child_mut(&mut self) -> &mut Child {
        &mut self.child
    }

    /// Waits for the child process to exit within `timeout`.
    ///
    /// Returns `Ok(Some(status))` if the child exited before `timeout`, or kills the entire process
    /// group, reaps the direct child, and returns `Ok(None)` if `timeout` elapsed.
    pub async fn wait_with_timeout(
        &mut self,
        timeout: Duration,
    ) -> std::io::Result<Option<ExitStatus>> {
        match tokio::time::timeout(timeout, self.child.wait()).await {
            Ok(Ok(status)) => {
                // Ensure any detached background helpers inside the process group are also stopped.
                self.kill_process_group_only();
                Ok(Some(status))
            },
            Ok(Err(err)) => {
                self.kill_process_group_and_reap().await;
                Err(err)
            },
            Err(_elapsed) => {
                self.kill_process_group_and_reap().await;
                Ok(None)
            },
        }
    }

    /// Sends `SIGKILL` to the entire process group and reaps the direct child process.
    pub async fn kill_process_group_and_reap(&mut self) {
        self.kill_process_group_only();
        if let Err(err) = self.child.wait().await {
            tracing::debug!(%err, "failed to reap direct child after process-group SIGKILL");
        }
    }

    fn kill_process_group_only(&mut self) {
        if let Some(pgid) = self.pgid.take() {
            match killpg(pgid, Signal::SIGKILL) {
                Ok(()) | Err(Errno::ESRCH) => {},
                Err(err) => {
                    tracing::debug!(pgid = pgid.as_raw(), %err, "killpg(SIGKILL) failed");
                },
            }
        }
    }
}

impl Drop for ProcessGroupChild {
    fn drop(&mut self) {
        self.kill_process_group_only();
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        nix::sys::signal::kill,
        std::process::Stdio,
        tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader},
    };

    /// Confirms that a spawned wrapper and its background `sleep 30` helper both terminate by
    /// observing `EOF` on the inherited `stdout` pipe (closed by the kernel immediately upon
    /// process exit even in containers where PID `1` does not promptly reap zombies).
    async fn assert_helper_pipe_reaches_eof(
        reader: &mut BufReader<tokio::process::ChildStdout>,
        context: &str,
    ) -> Result<(), Box<dyn core::error::Error>> {
        let mut buf = [0_u8; 16];
        let eof = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                match reader.read(&mut buf).await? {
                    0 => return Ok::<(), std::io::Error>(()),
                    _ => continue,
                }
            }
        })
        .await;
        assert!(
            matches!(eof, Ok(Ok(()))),
            "background helper kept stdout pipe open after {context}: {eof:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn timeout_and_drop_kill_entire_process_group_including_background_helpers()
    -> Result<(), Box<dyn core::error::Error>> {
        // 1. Timeout path: shell wrapper spawns a background `sleep 30` helper inheriting `stdout` and waits.
        let mut cmd = Command::new("/bin/sh");
        cmd.args(["-c", "sleep 30 & echo $!; wait"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());

        let mut pg_child = ProcessGroupChild::spawn(cmd)?;
        let stdout = pg_child
            .child_mut()
            .stdout
            .take()
            .expect("piped stdout must exist");
        let mut reader = BufReader::new(stdout);
        let mut pid_line = String::new();
        reader.read_line(&mut pid_line).await?;
        let helper_pid = Pid::from_raw(pid_line.trim().parse::<i32>()?);
        assert!(kill(helper_pid, None).is_ok(), "helper must be running");

        let wait_res = pg_child
            .wait_with_timeout(Duration::from_millis(80))
            .await?;
        assert_eq!(wait_res, None, "wrapper must time out");
        assert_helper_pipe_reaches_eof(&mut reader, "ProcessGroupChild timeout").await?;

        // 2. Drop/cancellation path: dropping `ProcessGroupChild` without awaiting kills helper too.
        let mut cmd2 = Command::new("/bin/sh");
        cmd2.args(["-c", "sleep 30 & echo $!; wait"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());

        let mut pg_child2 = ProcessGroupChild::spawn(cmd2)?;
        let stdout2 = pg_child2
            .child_mut()
            .stdout
            .take()
            .expect("piped stdout must exist");
        let mut reader2 = BufReader::new(stdout2);
        let mut pid_line2 = String::new();
        reader2.read_line(&mut pid_line2).await?;
        let helper_pid2 = Pid::from_raw(pid_line2.trim().parse::<i32>()?);
        assert!(kill(helper_pid2, None).is_ok(), "helper2 must be running");

        drop(pg_child2);
        assert_helper_pipe_reaches_eof(&mut reader2, "ProcessGroupChild drop").await?;
        Ok(())
    }
}
