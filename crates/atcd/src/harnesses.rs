use {
    crate::{client_conn::set_cloexec, config::HarnessesConfig},
    atc_protocol::{HarnessAvailability, HarnessKind},
    core::time::Duration,
    nix::{
        errno::Errno,
        fcntl::{FcntlArg, OFlag, fcntl},
        poll::{PollFd, PollFlags, PollTimeout, poll},
    },
    std::{
        ffi::OsStr,
        fs,
        io::{ErrorKind, Read},
        os::{fd::AsFd, unix::fs::PermissionsExt},
        path::{Path, PathBuf},
        process::{Command, Stdio},
        time::Instant,
    },
};

/// Default `--version` subprocess timeout (`500` milliseconds, per `docs/spec.md` Section `5.4.3`).
pub const DEFAULT_VERSION_PROBE_TIMEOUT: Duration = Duration::from_millis(500);
const MAX_VERSION_OUTPUT_BYTES: usize = 4_096;
const MAX_VERSION_CHARS: usize = 256;

/// Evaluates `ListHarnesses` availability for `[HarnessKind::Agy, HarnessKind::Opencode]`
/// against `harnesses` and the daemon process's `PATH` (`docs/spec.md` Section `5.4.3`).
pub fn list_harness_availability(
    harnesses: &HarnessesConfig,
    probe_timeout: Duration,
) -> Vec<HarnessAvailability> {
    let path_env = std::env::var_os("PATH");
    let cwd = std::env::current_dir().ok();

    [HarnessKind::Agy, HarnessKind::Opencode]
        .into_iter()
        .map(|harness| match harnesses.executable_for(harness) {
            None => HarnessAvailability {
                harness,
                configured: false,
                resolved_executable: None,
                version: None,
            },
            Some(raw_exe) => {
                let resolved = resolve_executable_in_path(
                    raw_exe,
                    path_env.as_deref(),
                    cwd.as_deref(),
                    is_executable_regular_file,
                );
                let version = resolved
                    .as_deref()
                    .and_then(|exe_path| probe_executable_version(exe_path, probe_timeout));
                let resolved_executable = resolved.and_then(|p| {
                    fs::canonicalize(&p)
                        .unwrap_or(p)
                        .into_os_string()
                        .into_string()
                        .ok()
                });
                HarnessAvailability {
                    harness,
                    configured: true,
                    resolved_executable,
                    version,
                }
            },
        })
        .collect()
}

/// Pure executable resolver matching POSIX `execvp` rules:
/// - If `configured` contains `'/'`, resolves directly (joining relative paths onto `cwd`).
/// - Otherwise searches each `':'`-separated entry in `path_env` in order, resolving empty `PATH`
///   segments (`""`, leading `":"`, trailing `":"`, or `"::"`) and relative segments against `cwd`.
pub fn resolve_executable_in_path(
    configured: &str,
    path_env: Option<&OsStr>,
    cwd: Option<&Path>,
    is_executable_file: impl Fn(&Path) -> bool,
) -> Option<PathBuf> {
    if configured.is_empty() || configured.contains('\0') {
        return None;
    }

    if configured.contains('/') {
        let raw_path = Path::new(configured);
        let candidate = if raw_path.is_absolute() {
            raw_path.to_path_buf()
        } else {
            cwd?.join(raw_path)
        };
        return is_executable_file(&candidate).then_some(candidate);
    }

    let path_os = path_env?;
    for dir in std::env::split_paths(path_os) {
        let base_dir = if dir.as_os_str().is_empty() {
            cwd?.to_path_buf()
        } else if dir.is_relative() {
            cwd?.join(dir)
        } else {
            dir
        };
        let candidate = base_dir.join(configured);
        if is_executable_file(&candidate) {
            return Some(candidate);
        }
    }
    None
}

/// Pure single-line version extractor over raw `--version` `stdout` / `stderr` bytes.
pub fn parse_first_version_line(stdout: &[u8], stderr: &[u8]) -> Option<String> {
    for source in [stdout, stderr] {
        let lossy = String::from_utf8_lossy(source);
        for line in lossy.lines() {
            let cleaned: String = line
                .chars()
                .filter(|ch| !ch.is_control() || ch.is_whitespace())
                .collect();
            let collapsed = cleaned.split_whitespace().collect::<Vec<_>>().join(" ");
            if !collapsed.is_empty() {
                let truncated: String = collapsed.chars().take(MAX_VERSION_CHARS).collect();
                return Some(truncated);
            }
        }
    }
    None
}

fn is_executable_regular_file(path: &Path) -> bool {
    fs::metadata(path)
        .map(|meta| meta.is_file() && (meta.permissions().mode() & 0o111) != 0)
        .unwrap_or(false)
}

fn set_pipe_nonblocking<F: AsFd>(fd: F) -> bool {
    let Ok(raw_flags) = fcntl(&fd, FcntlArg::F_GETFL) else {
        return false;
    };
    let next_flags = OFlag::from_bits_retain(raw_flags) | OFlag::O_NONBLOCK;
    fcntl(&fd, FcntlArg::F_SETFL(next_flags)).is_ok()
}

fn probe_executable_version(exe_path: &Path, timeout: Duration) -> Option<String> {
    let mut child = Command::new(exe_path)
        .arg("--version")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .ok()?;

    let mut stdout = child.stdout.take()?;
    let mut stderr = child.stderr.take()?;
    let _ = set_cloexec(&stdout);
    let _ = set_cloexec(&stderr);
    if !set_pipe_nonblocking(&stdout) || !set_pipe_nonblocking(&stderr) {
        let _ = child.kill();
        let _ = child.wait();
        return None;
    }

    let deadline = Instant::now() + timeout;
    let mut out_buf = Vec::new();
    let mut err_buf = Vec::new();
    let mut out_open = true;
    let mut err_open = true;
    let mut scratch = [0_u8; 1_024];

    while out_open || err_open {
        let now = Instant::now();
        if now >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return None;
        }

        {
            let mut fds = Vec::with_capacity(2);
            if out_open {
                fds.push(PollFd::new(stdout.as_fd(), PollFlags::POLLIN));
            }
            if err_open {
                fds.push(PollFd::new(stderr.as_fd(), PollFlags::POLLIN));
            }
            let rem_ms = deadline.duration_since(now).as_millis().clamp(1, 500) as u16;
            match poll(&mut fds, PollTimeout::from(rem_ms)) {
                Ok(_) | Err(Errno::EINTR) => {},
                Err(_) => {
                    let _ = child.kill();
                    let _ = child.wait();
                    return None;
                },
            }
        }

        if out_open {
            drain_nonblocking_pipe(&mut stdout, &mut scratch, &mut out_buf, &mut out_open);
        }
        if err_open {
            drain_nonblocking_pipe(&mut stderr, &mut scratch, &mut err_buf, &mut err_open);
        }
    }

    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                if !status.success() {
                    return None;
                }
                return parse_first_version_line(&out_buf, &err_buf);
            },
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return None;
                }
                std::thread::sleep(Duration::from_millis(5));
            },
            Err(_) => return None,
        }
    }
}

fn drain_nonblocking_pipe<R: Read>(
    pipe: &mut R,
    scratch: &mut [u8],
    dest: &mut Vec<u8>,
    is_open: &mut bool,
) {
    loop {
        match pipe.read(scratch) {
            Ok(0) => {
                *is_open = false;
                break;
            },
            Ok(n) => {
                let avail = MAX_VERSION_OUTPUT_BYTES.saturating_sub(dest.len());
                if avail > 0 {
                    dest.extend_from_slice(&scratch[..n.min(avail)]);
                }
                if dest.len() >= MAX_VERSION_OUTPUT_BYTES {
                    *is_open = false;
                    break;
                }
            },
            Err(err) if err.kind() == ErrorKind::WouldBlock => break,
            Err(err) if err.kind() == ErrorKind::Interrupted => continue,
            Err(_) => {
                *is_open = false;
                break;
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_executables_in_path_and_parses_single_line_versions() {
        let allow = |p: &Path| {
            p == Path::new("/opt/tools/agy") || p == Path::new("/work/local/bin/opencode")
        };
        let path_env = std::env::join_paths([Path::new("/usr/bin"), Path::new("/opt/tools")])
            .expect("join_paths");

        assert_eq!(
            resolve_executable_in_path("agy", Some(&path_env), None, allow),
            Some(PathBuf::from("/opt/tools/agy"))
        );
        assert_eq!(
            resolve_executable_in_path("missing", Some(&path_env), None, allow),
            None
        );
        assert_eq!(
            resolve_executable_in_path(
                "local/bin/opencode",
                Some(&path_env),
                Some(Path::new("/work")),
                allow
            ),
            Some(PathBuf::from("/work/local/bin/opencode"))
        );

        // POSIX empty `PATH` segments (`""`, `":/usr/bin"`, `"/usr/bin:"`, `"/usr/bin::/bin"`)
        // and relative `PATH` segments (`"local/bin"`) resolve against `cwd`.
        let allow_cwd_tool = |p: &Path| p == Path::new("/work/agy");
        for raw_path in ["", ":/usr/bin", "/usr/bin:", "/usr/bin::/bin"] {
            assert_eq!(
                resolve_executable_in_path(
                    "agy",
                    Some(OsStr::new(raw_path)),
                    Some(Path::new("/work")),
                    allow_cwd_tool,
                ),
                Some(PathBuf::from("/work/agy")),
                "failed POSIX empty PATH segment resolution for PATH={raw_path:?}"
            );
        }
        assert_eq!(
            resolve_executable_in_path(
                "opencode",
                Some(OsStr::new("local/bin:/usr/bin")),
                Some(Path::new("/work")),
                allow,
            ),
            Some(PathBuf::from("/work/local/bin/opencode"))
        );

        assert_eq!(
            parse_first_version_line(b"\n  agy   0.4.2-nix \r\nextra\n", b"ignored"),
            Some("agy 0.4.2-nix".to_owned())
        );
        assert_eq!(
            parse_first_version_line(b"   \n", b"opencode 1.2.0\n"),
            Some("opencode 1.2.0".to_owned())
        );
        assert_eq!(parse_first_version_line(b"", b"   "), None);
    }

    #[test]
    fn bounded_version_probe_handles_fast_scripts_and_kills_hanging_processes()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = PathBuf::from(format!("/tmp/atc-harn-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root)?;

        let fast_script = root.join("mock-agy");
        fs::write(&fast_script, "#!/bin/sh\nprintf 'agy 0.1.0-test\\n'\n")?;
        fs::set_permissions(&fast_script, fs::Permissions::from_mode(0o755))?;

        let hang_script = root.join("mock-hang");
        fs::write(&hang_script, "#!/bin/sh\nsleep 30\n")?;
        fs::set_permissions(&hang_script, fs::Permissions::from_mode(0o755))?;

        assert_eq!(
            probe_executable_version(&fast_script, Duration::from_millis(500)),
            Some("agy 0.1.0-test".to_owned())
        );
        assert_eq!(
            probe_executable_version(&hang_script, Duration::from_millis(60)),
            None
        );

        let cfg = HarnessesConfig {
            agy: Some(fast_script.to_string_lossy().into_owned()),
            opencode: None,
        };
        let list = list_harness_availability(&cfg, DEFAULT_VERSION_PROBE_TIMEOUT);
        assert_eq!(list.len(), 2);
        assert_eq!(list[0].harness, HarnessKind::Agy);
        assert!(list[0].configured);
        assert!(list[0].resolved_executable.is_some());
        assert_eq!(list[0].version.as_deref(), Some("agy 0.1.0-test"));

        assert_eq!(list[1].harness, HarnessKind::Opencode);
        assert!(!list[1].configured);
        assert_eq!(list[1].resolved_executable, None);
        assert_eq!(list[1].version, None);

        fs::remove_dir_all(&root)?;
        Ok(())
    }
}
