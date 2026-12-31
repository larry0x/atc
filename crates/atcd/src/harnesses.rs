use {
    crate::{config::HarnessesConfig, fd_util::ProcessGroupChild},
    atc_protocol::{HarnessAvailability, HarnessKind},
    core::time::Duration,
    nix::unistd::{AccessFlags, access},
    std::{
        ffi::OsStr,
        fs,
        path::{Path, PathBuf},
        process::Stdio,
    },
    tokio::{
        io::{AsyncRead, AsyncReadExt},
        process::Command,
    },
};

/// Canonical ordering of supported ACP harnesses returned by `ListHarnesses` (`docs/spec.md` Section `5.4.3`).
pub const CANONICAL_HARNESSES: [HarnessKind; 2] = [HarnessKind::Agy, HarnessKind::Opencode];

/// Default per-harness wall-clock deadline when probing `<executable> --version`.
pub const DEFAULT_VERSION_PROBE_TIMEOUT: Duration = Duration::from_secs(2);

/// Maximum raw bytes retained from each of `stdout` and `stderr` during a `--version` probe.
pub const MAX_VERSION_CAPTURE_BYTES: usize = 4_096;

/// Maximum Unicode scalar values retained in a reported version string.
pub const MAX_VERSION_LINE_CHARS: usize = 256;

const PIPE_DRAIN_GRACE: Duration = Duration::from_millis(100);

/// Pure POSIX executable path resolver against `path_env` and `cwd`.
///
/// - If `configured` contains `/`: resolves directly (or relative to `cwd`) without searching `PATH`.
/// - Otherwise (bare command name): splits `path_env` on `:`, treating any empty segment
///   (leading `:`, trailing `:`, or consecutive `::`) as `cwd` and resolving relative segments
///   against `cwd`, returning the first entry accepted by `is_executable`.
/// - An unset (`None`) or explicitly empty (`""`) `PATH` yields `None` for bare command names.
pub fn resolve_executable_with_probe(
    configured: &str,
    path_env: Option<&OsStr>,
    cwd: &Path,
    is_executable: impl Fn(&Path) -> bool,
) -> Option<PathBuf> {
    if configured.is_empty() || configured.contains('\0') {
        return None;
    }

    if configured.contains('/') {
        let raw = Path::new(configured);
        let candidate = if raw.is_absolute() {
            raw.to_path_buf()
        } else {
            cwd.join(raw)
        };
        return is_executable(&candidate).then_some(candidate);
    }

    let raw_path = path_env?;
    if raw_path.is_empty() {
        return None;
    }

    for entry in std::env::split_paths(raw_path) {
        let dir = if entry.as_os_str().is_empty() {
            cwd.to_path_buf()
        } else if entry.is_absolute() {
            entry
        } else {
            cwd.join(entry)
        };
        let candidate = dir.join(configured);
        if is_executable(&candidate) {
            return Some(candidate);
        }
    }
    None
}

/// Resolves a configured harness executable string using POSIX `PATH` rules on the host filesystem.
pub fn resolve_executable_in_path(
    configured: &str,
    path_env: Option<&OsStr>,
    cwd: &Path,
) -> Option<PathBuf> {
    resolve_executable_with_probe(configured, path_env, cwd, is_executable_regular_file)
}

fn is_executable_regular_file(path: &Path) -> bool {
    fs::metadata(path).is_ok_and(|meta| meta.is_file()) && access(path, AccessFlags::X_OK).is_ok()
}

/// Pure extractor normalizing `<executable> --version` output to a single sanitized line.
///
/// Prefers the first non-empty line on `stdout`, falling back to `stderr` when `stdout` yields
/// no non-empty line. Strips Unicode control characters, trims whitespace, and caps output at
/// [`MAX_VERSION_LINE_CHARS`].
pub fn parse_version_output(stdout: &[u8], stderr: &[u8]) -> Option<String> {
    extract_first_non_empty_line(stdout).or_else(|| extract_first_non_empty_line(stderr))
}

fn extract_first_non_empty_line(bytes: &[u8]) -> Option<String> {
    let text = String::from_utf8_lossy(bytes);
    for raw_line in text.lines() {
        let cleaned: String = raw_line.chars().filter(|ch| !ch.is_control()).collect();
        let trimmed = cleaned.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.chars().take(MAX_VERSION_LINE_CHARS).collect());
        }
    }
    None
}

/// Probes `executable --version` inside an isolated process group ([`ProcessGroupChild`]) with
/// bounded `stdout`/`stderr` capture and a strict wall-clock deadline.
///
/// Always kills the full process group and reaps the direct child on completion, timeout, error,
/// or future cancellation so wrapper scripts never leak background helpers.
pub async fn probe_executable_version(executable: &Path, timeout: Duration) -> Option<String> {
    let mut cmd = Command::new(executable);
    cmd.arg("--version")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let mut pg_child = match ProcessGroupChild::spawn(cmd) {
        Ok(child) => child,
        Err(err) => {
            tracing::debug!(
                path = %executable.display(),
                %err,
                "failed to spawn harness --version probe"
            );
            return None;
        },
    };

    let stdout = pg_child.child_mut().stdout.take()?;
    let stderr = pg_child.child_mut().stderr.take()?;
    let drain_deadline = timeout.saturating_add(PIPE_DRAIN_GRACE);

    let (status_res, stdout_res, stderr_res) = tokio::join!(
        pg_child.wait_with_timeout(timeout),
        tokio::time::timeout(
            drain_deadline,
            read_pipe_bounded(stdout, MAX_VERSION_CAPTURE_BYTES),
        ),
        tokio::time::timeout(
            drain_deadline,
            read_pipe_bounded(stderr, MAX_VERSION_CAPTURE_BYTES),
        ),
    );

    match status_res {
        Ok(Some(status)) if status.success() => {},
        Ok(Some(status)) => {
            tracing::debug!(
                path = %executable.display(),
                ?status,
                "harness --version probe exited unsuccessfully"
            );
            return None;
        },
        Ok(None) => {
            tracing::debug!(
                path = %executable.display(),
                "harness --version probe timed out"
            );
            return None;
        },
        Err(err) => {
            tracing::debug!(
                path = %executable.display(),
                %err,
                "harness --version probe wait failed"
            );
            return None;
        },
    }

    let stdout_bytes = stdout_res.unwrap_or_default();
    let stderr_bytes = stderr_res.unwrap_or_default();
    parse_version_output(&stdout_bytes, &stderr_bytes)
}

async fn read_pipe_bounded<R: AsyncRead + Unpin>(mut reader: R, max_bytes: usize) -> Vec<u8> {
    let mut captured = Vec::new();
    let mut scratch = [0_u8; 1_024];
    loop {
        if captured.len() < max_bytes {
            let remaining = max_bytes - captured.len();
            let slice_len = remaining.min(scratch.len());
            match reader.read(&mut scratch[..slice_len]).await {
                Ok(0) | Err(_) => break,
                Ok(n) => captured.extend_from_slice(&scratch[..n]),
            }
        } else {
            // Drain excess output without allocating so verbose `--version` outputs never deadlock
            // waiting on a full kernel pipe buffer.
            match reader.read(&mut scratch).await {
                Ok(0) | Err(_) => break,
                Ok(_) => {},
            }
        }
    }
    captured
}

/// Evaluates `[HarnessKind::Agy, HarnessKind::Opencode]` in canonical order against `config`,
/// resolving configured executables via the current process's `PATH` and working directory and
/// probing `--version` concurrently.
pub async fn list_harnesses(
    config: &HarnessesConfig,
    probe_timeout: Duration,
) -> Vec<HarnessAvailability> {
    let path_env = std::env::var_os("PATH");
    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("/"));
    list_harnesses_with_env(config, path_env.as_deref(), &cwd, probe_timeout).await
}

/// Evaluates `[HarnessKind::Agy, HarnessKind::Opencode]` in canonical order using explicit
/// `path_env` and `cwd` (allowing deterministic testing without mutating process-global state).
pub async fn list_harnesses_with_env(
    config: &HarnessesConfig,
    path_env: Option<&OsStr>,
    cwd: &Path,
    probe_timeout: Duration,
) -> Vec<HarnessAvailability> {
    let (agy, opencode) = tokio::join!(
        evaluate_single_harness(HarnessKind::Agy, config, path_env, cwd, probe_timeout),
        evaluate_single_harness(HarnessKind::Opencode, config, path_env, cwd, probe_timeout),
    );
    vec![agy, opencode]
}

async fn evaluate_single_harness(
    harness: HarnessKind,
    config: &HarnessesConfig,
    path_env: Option<&OsStr>,
    cwd: &Path,
    probe_timeout: Duration,
) -> HarnessAvailability {
    let Some(configured_exec) = config.executable_for(harness) else {
        return HarnessAvailability {
            harness,
            configured: false,
            resolved_executable: None,
            version: None,
        };
    };

    let Some(resolved_path) = resolve_executable_in_path(configured_exec, path_env, cwd) else {
        return HarnessAvailability {
            harness,
            configured: true,
            resolved_executable: None,
            version: None,
        };
    };

    let version = probe_executable_version(&resolved_path, probe_timeout).await;
    HarnessAvailability {
        harness,
        configured: true,
        resolved_executable: Some(resolved_path.to_string_lossy().into_owned()),
        version,
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        std::{
            os::unix::fs::PermissionsExt,
            sync::atomic::{AtomicU64, Ordering},
        },
    };

    static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

    fn make_test_root(label: &str) -> Result<PathBuf, Box<dyn core::error::Error>> {
        let id = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
        let root = PathBuf::from(format!("/tmp/atc-harn-{label}-{}-{id}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root)?;
        Ok(root)
    }

    fn write_executable_script(path: &Path, body: &str) -> Result<(), Box<dyn core::error::Error>> {
        fs::write(path, body)?;
        fs::set_permissions(path, fs::Permissions::from_mode(0o755))?;
        Ok(())
    }

    #[test]
    fn posix_path_resolution_handles_empty_segments_relative_dirs_and_explicit_paths() {
        let cwd = Path::new("/work/app");

        // Leading `:` treats empty prefix as `cwd`.
        let found_leading =
            resolve_executable_with_probe("agy", Some(OsStr::new(":/usr/bin")), cwd, |p| {
                p == Path::new("/work/app/agy")
            });
        assert_eq!(found_leading, Some(PathBuf::from("/work/app/agy")));

        // Consecutive `::` checks `cwd` between entries.
        let found_middle = resolve_executable_with_probe(
            "agy",
            Some(OsStr::new("/missing::/usr/bin")),
            cwd,
            |p| p == Path::new("/work/app/agy"),
        );
        assert_eq!(found_middle, Some(PathBuf::from("/work/app/agy")));

        // Trailing `:` checks `cwd` last.
        let found_trailing =
            resolve_executable_with_probe("agy", Some(OsStr::new("/missing:")), cwd, |p| {
                p == Path::new("/work/app/agy")
            });
        assert_eq!(found_trailing, Some(PathBuf::from("/work/app/agy")));

        // Relative PATH segment joins onto `cwd`.
        let found_relative_path =
            resolve_executable_with_probe("opencode", Some(OsStr::new("bin:/usr/bin")), cwd, |p| {
                p == Path::new("/work/app/bin/opencode")
            });
        assert_eq!(
            found_relative_path,
            Some(PathBuf::from("/work/app/bin/opencode"))
        );

        // Explicit relative path with `/` resolves against `cwd` and ignores `PATH`.
        let found_rel_slash = resolve_executable_with_probe("./tools/agy", None, cwd, |p| {
            p == Path::new("/work/app/./tools/agy")
        });
        assert_eq!(
            found_rel_slash,
            Some(PathBuf::from("/work/app/./tools/agy"))
        );

        // Explicit absolute path ignores `PATH`.
        let found_abs =
            resolve_executable_with_probe("/opt/agy", None, cwd, |p| p == Path::new("/opt/agy"));
        assert_eq!(found_abs, Some(PathBuf::from("/opt/agy")));

        // Unset or empty `PATH=""` resolves nothing for bare names.
        assert_eq!(
            resolve_executable_with_probe("agy", None, cwd, |_| true),
            None
        );
        assert_eq!(
            resolve_executable_with_probe("agy", Some(OsStr::new("")), cwd, |_| true),
            None
        );
        assert_eq!(
            resolve_executable_with_probe("", Some(OsStr::new("/usr/bin")), cwd, |_| true),
            None
        );
    }

    #[test]
    fn parse_version_output_prefers_stdout_falls_back_to_stderr_and_sanitizes() {
        assert_eq!(
            parse_version_output(b"\n  agy 1.2.3\x07 \nmore info\n", b"ignored\n"),
            Some("agy 1.2.3".to_owned())
        );
        assert_eq!(
            parse_version_output(b"  \n\t\n", b"opencode 0.9.4\n"),
            Some("opencode 0.9.4".to_owned())
        );
        assert_eq!(parse_version_output(b"\x07\n  ", b" \r\n"), None);

        let long = "é".repeat(400);
        let parsed = parse_version_output(long.as_bytes(), b"").expect("non-empty version");
        assert_eq!(parsed.chars().count(), MAX_VERSION_LINE_CHARS);
    }

    #[tokio::test]
    async fn list_harnesses_returns_canonical_order_and_handles_verbose_and_failing_probes()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = make_test_root("list")?;
        let cwd = root.join("cwd");
        let rel_bin = cwd.join("relbin");
        fs::create_dir_all(&rel_bin)?;

        // Non-executable file with the same name earlier in PATH must be skipped.
        let non_exec = cwd.join("agy");
        fs::write(&non_exec, "#!/bin/sh\necho wrong\n")?;
        fs::set_permissions(&non_exec, fs::Permissions::from_mode(0o644))?;

        // Directory with the same name in PATH must also be skipped despite `+x`.
        fs::create_dir_all(cwd.join("opencode"))?;

        // Verbose `agy` script outputting > 64 KiB (tests bounded capture without pipe deadlock).
        let agy_bin = rel_bin.join("agy");
        write_executable_script(
            &agy_bin,
            "#!/bin/sh\nprintf 'agy 2.4.0\\n'\ni=0\nwhile [ $i -lt 2000 ]; do printf '0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\\n'; i=$((i + 1)); done\n",
        )?;

        // Failing `opencode` script exiting non-zero.
        let opencode_bin = rel_bin.join("opencode");
        write_executable_script(&opencode_bin, "#!/bin/sh\necho 'broken' >&2\nexit 2\n")?;

        let config = HarnessesConfig {
            agy: Some("agy".to_owned()),
            opencode: Some("opencode".to_owned()),
        };
        let path_env = OsStr::new(":relbin");
        let result =
            list_harnesses_with_env(&config, Some(path_env), &cwd, Duration::from_secs(3)).await;

        assert_eq!(result.len(), 2);
        assert_eq!(result[0], HarnessAvailability {
            harness: HarnessKind::Agy,
            configured: true,
            resolved_executable: Some(agy_bin.to_string_lossy().into_owned()),
            version: Some("agy 2.4.0".to_owned()),
        });
        assert_eq!(result[1], HarnessAvailability {
            harness: HarnessKind::Opencode,
            configured: true,
            resolved_executable: Some(opencode_bin.to_string_lossy().into_owned()),
            version: None,
        });

        // Unconfigured `opencode` and missing `agy` still return canonical `[Agy, Opencode]`.
        let partial_cfg = HarnessesConfig {
            agy: Some("nonexistent-agy-bin".to_owned()),
            opencode: None,
        };
        let partial =
            list_harnesses_with_env(&partial_cfg, Some(path_env), &cwd, Duration::from_secs(1))
                .await;
        assert_eq!(partial, vec![
            HarnessAvailability {
                harness: HarnessKind::Agy,
                configured: true,
                resolved_executable: None,
                version: None,
            },
            HarnessAvailability {
                harness: HarnessKind::Opencode,
                configured: false,
                resolved_executable: None,
                version: None,
            },
        ]);

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[tokio::test]
    async fn version_probe_timeout_kills_background_helpers_without_leaking_processes()
    -> Result<(), Box<dyn core::error::Error>> {
        use {
            nix::{
                errno::Errno,
                fcntl::{OFlag, open},
                poll::{PollFd, PollFlags, PollTimeout, poll},
                sys::stat::Mode,
            },
            std::os::fd::AsFd,
        };

        let root = make_test_root("timeout")?;
        let fifo_path = root.join("helper.fifo");
        nix::unistd::mkfifo(&fifo_path, Mode::S_IRWXU)?;
        let slow_bin = root.join("slow-harness");

        // The background helper writes `READY\n` and then holds the FIFO write end open via
        // `exec sleep 30`. Opening the FIFO `O_RDONLY | O_NONBLOCK` never blocks if the probe
        // times out before the helper starts: we poll with a strict wall-clock deadline for
        // `READY\n`, then poll for `EOF` (`read == 0`) once `SIGKILL` closes the write end.
        let script = format!(
            "#!/bin/sh\n(printf 'READY\\n'; exec sleep 30) > '{}' &\nwait\n",
            fifo_path.display()
        );
        write_executable_script(&slow_bin, &script)?;

        let fifo_fd = open(
            &fifo_path,
            OFlag::O_RDONLY | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC,
            Mode::empty(),
        )?;

        let fifo_task = tokio::task::spawn_blocking(move || -> Result<(), String> {
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            let mut received = Vec::new();
            let mut saw_ready = false;
            let mut buf = [0_u8; 64];

            while std::time::Instant::now() < deadline {
                match nix::unistd::read(&fifo_fd, &mut buf) {
                    Ok(0) => {
                        if saw_ready {
                            return Ok(());
                        }
                        // No writer has opened the FIFO yet; yield briefly without busy-spinning.
                        std::thread::sleep(Duration::from_millis(5));
                    },
                    Ok(n) => {
                        received.extend_from_slice(&buf[..n]);
                        if received.windows(b"READY\n".len()).any(|w| w == b"READY\n") {
                            saw_ready = true;
                        }
                    },
                    Err(Errno::EAGAIN) => {
                        let rem_ms = deadline
                            .saturating_duration_since(std::time::Instant::now())
                            .as_millis()
                            .clamp(1, 50) as u16;
                        let mut pfd = [PollFd::new(fifo_fd.as_fd(), PollFlags::POLLIN)];
                        let _ = poll(&mut pfd, PollTimeout::from(rem_ms));
                    },
                    Err(Errno::EINTR) => continue,
                    Err(err) => return Err(format!("reading FIFO failed: {err}")),
                }
            }

            if !saw_ready {
                Err("timed out waiting for background helper to write READY to FIFO".to_owned())
            } else {
                Err("background helper kept FIFO open after probe timeout".to_owned())
            }
        });

        let started = std::time::Instant::now();
        let version = probe_executable_version(&slow_bin, Duration::from_millis(350)).await;
        assert_eq!(version, None);

        let fifo_res = fifo_task.await?;
        fifo_res.map_err(std::io::Error::other)?;
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "timed-out version probe must not hang on background helper"
        );

        fs::remove_dir_all(&root)?;
        Ok(())
    }
}
