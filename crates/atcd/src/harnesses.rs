use {
    crate::config::HarnessesConfig,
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
        os::{
            fd::AsFd,
            unix::{ffi::OsStrExt, fs::PermissionsExt},
        },
        path::{Path, PathBuf},
        process::{Command, Stdio},
        time::Instant,
    },
};

/// Default production timeout (`500` milliseconds) applied to each `<harness> --version` probe.
pub const DEFAULT_VERSION_PROBE_TIMEOUT: Duration = Duration::from_millis(500);

const MAX_PROBE_CAPTURE_BYTES: usize = 4_096;
const MAX_VERSION_CHARS: usize = 256;
const PROBE_POLL_SLICE_MS: u128 = 20;

/// Evaluates [`HarnessAvailability`] for `[HarnessKind::Agy, HarnessKind::Opencode]` using the
/// process environment `PATH` and current working directory (`docs/spec.md` Section `5.4.3`).
pub fn list_harness_availability(
    config: &HarnessesConfig,
    probe_timeout: Duration,
) -> Vec<HarnessAvailability> {
    let path_env = std::env::var_os("PATH");
    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("/"));
    list_harness_availability_with_env(config, path_env.as_deref(), &cwd, probe_timeout)
}

/// Pure-environment entrypoint resolving harnesses against explicit `path_env` and `cwd`.
pub fn list_harness_availability_with_env(
    config: &HarnessesConfig,
    path_env: Option<&OsStr>,
    cwd: &Path,
    probe_timeout: Duration,
) -> Vec<HarnessAvailability> {
    [HarnessKind::Agy, HarnessKind::Opencode]
        .into_iter()
        .map(|harness| {
            let Some(configured_spec) = config.executable_for(harness) else {
                return HarnessAvailability {
                    harness,
                    configured: false,
                    resolved_executable: None,
                    version: None,
                };
            };

            let resolved_path = resolve_harness_executable(configured_spec, path_env, cwd);
            let version = resolved_path
                .as_deref()
                .and_then(|exe| probe_executable_version(exe, probe_timeout));
            let resolved_executable =
                resolved_path.and_then(|p| p.into_os_string().into_string().ok());

            HarnessAvailability {
                harness,
                configured: true,
                resolved_executable,
                version,
            }
        })
        .collect()
}

/// Resolves a configured harness executable path or binary name using POSIX `PATH` rules.
///
/// Empty `':'`-delimited `PATH` segments (`""`, `":/usr/bin"`, `"/usr/bin:"`, `"/usr/bin::/bin"`)
/// and relative `PATH` directories resolve against `cwd`.
pub fn resolve_harness_executable(
    spec: &str,
    path_env: Option<&OsStr>,
    cwd: &Path,
) -> Option<PathBuf> {
    if spec.is_empty() || spec.contains('\0') {
        return None;
    }

    if spec.contains('/') {
        let candidate = Path::new(spec);
        let joined = if candidate.is_absolute() {
            candidate.to_path_buf()
        } else {
            cwd.join(candidate)
        };
        if is_executable_regular_file(&joined) {
            return Some(fs::canonicalize(&joined).unwrap_or(joined));
        }
        return None;
    }

    let path_os = path_env?;
    for raw_segment in path_os.as_bytes().split(|&b| b == b':') {
        let dir = if raw_segment.is_empty() {
            cwd.to_path_buf()
        } else {
            let seg_path = Path::new(OsStr::from_bytes(raw_segment));
            if seg_path.is_absolute() {
                seg_path.to_path_buf()
            } else {
                cwd.join(seg_path)
            }
        };
        let candidate = dir.join(spec);
        if is_executable_regular_file(&candidate) {
            return Some(fs::canonicalize(&candidate).unwrap_or(candidate));
        }
    }
    None
}

/// Executes `<executable> --version` with non-blocking pipe draining bounded by `timeout`,
/// killing and reaping the subprocess on timeout and capping captured output to `256` characters.
pub fn probe_executable_version(executable: &Path, timeout: Duration) -> Option<String> {
    let mut child = Command::new(executable)
        .arg("--version")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .ok()?;

    let mut stdout = child.stdout.take()?;
    let mut stderr = child.stderr.take()?;
    let _ = set_nonblocking(&stdout);
    let _ = set_nonblocking(&stderr);

    let deadline = Instant::now() + timeout;
    let mut out_buf = Vec::with_capacity(256);
    let mut err_buf = Vec::with_capacity(256);
    let mut out_eof = false;
    let mut err_eof = false;

    loop {
        drain_pipe_bounded(&mut stdout, &mut out_buf, &mut out_eof);
        drain_pipe_bounded(&mut stderr, &mut err_buf, &mut err_eof);

        match child.try_wait() {
            Ok(Some(status)) => {
                drain_pipe_bounded(&mut stdout, &mut out_buf, &mut out_eof);
                drain_pipe_bounded(&mut stderr, &mut err_buf, &mut err_eof);
                if !status.success() {
                    return None;
                }
                return extract_clean_version_line(&out_buf)
                    .or_else(|| extract_clean_version_line(&err_buf));
            },
            Ok(None) => {},
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            },
        }

        let now = Instant::now();
        if now >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return None;
        }

        let rem_ms = deadline
            .duration_since(now)
            .as_millis()
            .clamp(1, PROBE_POLL_SLICE_MS) as u16;
        let mut poll_fds = Vec::with_capacity(2);
        if !out_eof && out_buf.len() < MAX_PROBE_CAPTURE_BYTES {
            poll_fds.push(PollFd::new(stdout.as_fd(), PollFlags::POLLIN));
        }
        if !err_eof && err_buf.len() < MAX_PROBE_CAPTURE_BYTES {
            poll_fds.push(PollFd::new(stderr.as_fd(), PollFlags::POLLIN));
        }

        if poll_fds.is_empty() {
            std::thread::sleep(Duration::from_millis(u64::from(rem_ms).min(5)));
        } else {
            match poll(&mut poll_fds, PollTimeout::from(rem_ms)) {
                Ok(_) | Err(Errno::EINTR) => {},
                Err(_) => std::thread::sleep(Duration::from_millis(2)),
            }
        }
    }
}

fn set_nonblocking<F: AsFd>(fd: F) -> Result<(), Errno> {
    let raw = fcntl(&fd, FcntlArg::F_GETFL)?;
    let next = OFlag::from_bits_retain(raw) | OFlag::O_NONBLOCK;
    let _ = fcntl(&fd, FcntlArg::F_SETFL(next))?;
    Ok(())
}

fn drain_pipe_bounded<R: Read>(pipe: &mut R, dst: &mut Vec<u8>, hit_eof: &mut bool) {
    if *hit_eof {
        return;
    }
    let mut scratch = [0_u8; 1024];
    loop {
        match pipe.read(&mut scratch) {
            Ok(0) => {
                *hit_eof = true;
                break;
            },
            Ok(n) => {
                let room = MAX_PROBE_CAPTURE_BYTES.saturating_sub(dst.len());
                if room > 0 {
                    let keep = n.min(room);
                    dst.extend_from_slice(&scratch[..keep]);
                }
            },
            Err(err) if err.kind() == ErrorKind::WouldBlock => break,
            Err(err) if err.kind() == ErrorKind::Interrupted => continue,
            Err(_) => {
                *hit_eof = true;
                break;
            },
        }
    }
}

fn extract_clean_version_line(raw: &[u8]) -> Option<String> {
    let lossy = String::from_utf8_lossy(raw);
    for line in lossy.lines() {
        let cleaned: String = line.chars().filter(|ch| !ch.is_control()).collect();
        let trimmed = cleaned.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.chars().take(MAX_VERSION_CHARS).collect());
        }
    }
    None
}

fn is_executable_regular_file(path: &Path) -> bool {
    fs::metadata(path)
        .map(|meta| meta.is_file() && (meta.permissions().mode() & 0o111) != 0)
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write_executable_script(path: &Path, body: &str) -> Result<(), std::io::Error> {
        fs::write(path, body)?;
        fs::set_permissions(path, fs::Permissions::from_mode(0o755))
    }

    #[test]
    fn posix_empty_and_relative_path_segments_resolve_against_cwd_and_version_probes_bound_timeouts()
    -> Result<(), Box<dyn core::error::Error>> {
        let unique = format!(
            "atc-harnesses-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        );
        let root = std::env::temp_dir().join(unique);
        let cwd = root.join("cwd");
        let rel_bin = cwd.join("rel-bin");
        let other_dir = root.join("other");
        fs::create_dir_all(&rel_bin)?;
        fs::create_dir_all(&other_dir)?;

        let agy_in_cwd = cwd.join("agy");
        write_executable_script(&agy_in_cwd, "#!/bin/sh\nprintf 'agy 1.2.3\\n'\n")?;
        let canon_agy = fs::canonicalize(&agy_in_cwd)?;

        // Every POSIX empty-segment form (`""`, `":..."`, `"...:"`, `"...::..."`) resolves against `cwd`.
        for raw_path in [
            "".to_owned(),
            format!(":{}", other_dir.display()),
            format!("{}:", other_dir.display()),
            format!("{}::{}", other_dir.display(), other_dir.display()),
        ] {
            assert_eq!(
                resolve_harness_executable("agy", Some(OsStr::new(&raw_path)), &cwd),
                Some(canon_agy.clone()),
                "failed to resolve empty PATH segment in {raw_path:?}"
            );
        }

        // Relative PATH segment (`"rel-bin"`) and relative explicit spec (`"rel-bin/opencode"`).
        let oc_in_rel = rel_bin.join("opencode");
        write_executable_script(
            &oc_in_rel,
            "#!/bin/sh\nsleep 10\nprintf 'never-reached\\n'\n",
        )?;
        let canon_oc = fs::canonicalize(&oc_in_rel)?;
        assert_eq!(
            resolve_harness_executable("opencode", Some(OsStr::new("rel-bin")), &cwd),
            Some(canon_oc.clone())
        );
        assert_eq!(
            resolve_harness_executable("rel-bin/opencode", None, &cwd),
            Some(canon_oc.clone())
        );

        // Fast-succeeding probe gets a generous 5-second timeout so parallel test `fork()` load
        // never flakes, while the hanging `sleep 10` probe is tested directly with an 80-ms cap.
        let fast_cfg = HarnessesConfig {
            agy: Some("agy".to_owned()),
            opencode: None,
        };
        let list = list_harness_availability_with_env(
            &fast_cfg,
            Some(OsStr::new("")),
            &cwd,
            Duration::from_secs(5),
        );
        assert_eq!(list, vec![
            HarnessAvailability {
                harness: HarnessKind::Agy,
                configured: true,
                resolved_executable: Some(canon_agy.to_string_lossy().into_owned()),
                version: Some("agy 1.2.3".to_owned()),
            },
            HarnessAvailability {
                harness: HarnessKind::Opencode,
                configured: false,
                resolved_executable: None,
                version: None,
            },
        ]);

        let started = Instant::now();
        assert_eq!(
            probe_executable_version(&canon_oc, Duration::from_millis(80)),
            None
        );
        assert!(started.elapsed() < Duration::from_secs(3));

        // Unconfigured harnesses omit path and version.
        let unconfigured = list_harness_availability_with_env(
            &HarnessesConfig::default(),
            Some(OsStr::new("")),
            &cwd,
            Duration::from_millis(80),
        );
        assert_eq!(unconfigured, vec![
            HarnessAvailability {
                harness: HarnessKind::Agy,
                configured: false,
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
}
