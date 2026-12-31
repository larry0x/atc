use {
    crate::{
        fd_util::ProcessGroupChild,
        git_parse::{
            FALLBACK_BASE_REFS, GitParseError, LocalBaseRefCandidates,
            parse_rev_list_left_right_count, select_default_base_ref,
        },
        store::CanonicalWorkspacePath,
    },
    atc_protocol::WorkspaceGitSummary,
    core::time::Duration,
    std::{
        fs,
        io::ErrorKind,
        path::{Path, PathBuf},
        process::{ExitStatus, Stdio},
    },
    thiserror::Error,
    tokio::{
        io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
        process::Command,
    },
};

/// Default timeout for a single local `git` CLI invocation.
pub const DEFAULT_GIT_COMMAND_TIMEOUT: Duration = Duration::from_secs(10);

/// Default maximum stdout byte length captured for small metadata `git` commands (`1` mebibyte).
pub const DEFAULT_GIT_META_STDOUT_LIMIT: usize = 1_048_576;

const MAX_GIT_STDERR_BYTES: usize = 16 * 1024;

/// Git environment overrides that must be stripped from every `git` subprocess so an inherited
/// hook or shell environment (such as `GIT_DIR` inside `git commit` pre-commit hooks) never
/// redirects inspection away from the target workspace directory.
const STRIPPED_GIT_ENV_VARS: [&str; 7] = [
    "GIT_DIR",
    "GIT_WORK_TREE",
    "GIT_INDEX_FILE",
    "GIT_COMMON_DIR",
    "GIT_OBJECT_DIRECTORY",
    "GIT_ALTERNATE_OBJECT_DIRECTORIES",
    "GIT_PREFIX",
];

/// Optional environment overrides for `git` CLI invocations (used in tests to isolate global
/// gitignore and configuration without mutating process-global environment variables).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GitEnv {
    pub git_config_global: Option<PathBuf>,
    pub xdg_config_home: Option<PathBuf>,
    pub home: Option<PathBuf>,
    pub disable_system_config: bool,
}

/// Captured result of running a bounded headless `git` subprocess.
#[derive(Clone, Debug)]
pub struct GitCommandOutput {
    pub status: ExitStatus,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}

/// Failure executing or interpreting a local `git` CLI subprocess.
#[derive(Debug, Error)]
pub enum GitExecError {
    #[error("git executable not found in PATH")]
    GitNotFound,

    #[error("git command timed out after {timeout_ms} ms")]
    TimedOut { timeout_ms: u64 },

    #[error("git stdout exceeded maximum capture limit of {limit} bytes")]
    OutputTooLarge { limit: usize },

    #[error("git I/O failure while {context}: {source}")]
    Io {
        context: &'static str,
        #[source]
        source: std::io::Error,
    },

    #[error("failed to parse git output: {0}")]
    Parse(#[from] GitParseError),
}

/// Resolved local Git repository context for an open workspace directory.
///
/// Supports standard repositories, Git worktrees (where `.git` is a file pointing to
/// `<common>/worktrees/<name>`), and subdirectory workspaces (`show_prefix` non-empty).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkspaceGitContext {
    /// Repository-relative prefix of the workspace (`""` at repo root, or `"sub/dir/"`).
    pub show_prefix: String,
    /// Canonical `.git` directory for this working tree (`HEAD`, `index`).
    pub git_dir: PathBuf,
    /// Canonical shared Git common directory (`refs/`, `packed-refs`, `info/exclude`).
    pub git_common_dir: PathBuf,
}

/// Runs a headless `git` subprocess inside `cwd` using [`ProcessGroupChild`] so timeouts or task
/// cancellation terminate the entire process group via `SIGKILL`.
///
/// Unconditionally sets `GIT_OPTIONAL_LOCKS=0`, `GIT_TERMINAL_PROMPT=0`, and `LC_ALL=C`, strips
/// inherited `GIT_DIR`/`GIT_WORK_TREE`/`GIT_INDEX_FILE` overrides, and drives stdin writing and
/// bounded stdout/stderr reading concurrently to eliminate pipe deadlocks.
pub async fn run_git_command(
    cwd: &Path,
    args: &[&str],
    stdin_bytes: Option<&[u8]>,
    git_env: &GitEnv,
    timeout: Duration,
    max_stdout_bytes: usize,
) -> Result<GitCommandOutput, GitExecError> {
    let mut cmd = Command::new("git");
    cmd.current_dir(cwd)
        .args(args)
        .stdin(if stdin_bytes.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .env("GIT_OPTIONAL_LOCKS", "0")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("LC_ALL", "C");

    for var in STRIPPED_GIT_ENV_VARS {
        cmd.env_remove(var);
    }
    if let Some(cfg) = &git_env.git_config_global {
        cmd.env("GIT_CONFIG_GLOBAL", cfg);
    }
    if let Some(xdg) = &git_env.xdg_config_home {
        cmd.env("XDG_CONFIG_HOME", xdg);
    }
    if let Some(home) = &git_env.home {
        cmd.env("HOME", home);
    }
    if git_env.disable_system_config {
        cmd.env("GIT_CONFIG_NOSYSTEM", "1");
    }

    let mut pg_child = ProcessGroupChild::spawn(cmd).map_err(|source| {
        if source.kind() == ErrorKind::NotFound {
            GitExecError::GitNotFound
        } else {
            GitExecError::Io {
                context: "spawning git subprocess",
                source,
            }
        }
    })?;

    let mut child_stdin = pg_child.child_mut().stdin.take();
    let child_stdout = pg_child.child_mut().stdout.take();
    let child_stderr = pg_child.child_mut().stderr.take();

    let io_and_wait = async {
        let write_fut = async {
            if let (Some(mut stdin), Some(payload)) = (child_stdin.take(), stdin_bytes) {
                if let Err(err) = stdin.write_all(payload).await
                    && err.kind() != ErrorKind::BrokenPipe
                {
                    return Err(GitExecError::Io {
                        context: "writing git stdin",
                        source: err,
                    });
                }
                if let Err(err) = stdin.shutdown().await
                    && err.kind() != ErrorKind::BrokenPipe
                {
                    return Err(GitExecError::Io {
                        context: "closing git stdin",
                        source: err,
                    });
                }
            }
            Ok::<(), GitExecError>(())
        };

        let stdout_fut = async {
            match child_stdout {
                Some(pipe) => read_bounded(pipe, max_stdout_bytes, "reading git stdout").await,
                None => Ok((Vec::new(), false)),
            }
        };

        let stderr_fut = async {
            match child_stderr {
                Some(pipe) => read_bounded(pipe, MAX_GIT_STDERR_BYTES, "reading git stderr").await,
                None => Ok((Vec::new(), false)),
            }
        };

        let (write_res, stdout_res, stderr_res) = tokio::join!(write_fut, stdout_fut, stderr_fut);
        let (stdout, stdout_truncated) = stdout_res?;
        let (stderr, _stderr_truncated) = stderr_res?;

        if stdout_truncated {
            pg_child.kill_process_group_and_reap().await;
            return Err(GitExecError::OutputTooLarge {
                limit: max_stdout_bytes,
            });
        }

        write_res?;
        let status = pg_child
            .child_mut()
            .wait()
            .await
            .map_err(|source| GitExecError::Io {
                context: "waiting for git subprocess exit",
                source,
            })?;
        Ok(GitCommandOutput {
            status,
            stdout,
            stderr,
        })
    };

    match tokio::time::timeout(timeout, io_and_wait).await {
        Ok(res) => res,
        Err(_elapsed) => {
            pg_child.kill_process_group_and_reap().await;
            Err(GitExecError::TimedOut {
                timeout_ms: u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX),
            })
        },
    }
}

async fn read_bounded<R: AsyncRead + Unpin>(
    pipe: R,
    max_bytes: usize,
    context: &'static str,
) -> Result<(Vec<u8>, bool), GitExecError> {
    let cap = u64::try_from(max_bytes)
        .unwrap_or(u64::MAX)
        .saturating_add(1);
    let mut buf = Vec::new();
    let mut reader = pipe.take(cap);
    reader
        .read_to_end(&mut buf)
        .await
        .map_err(|source| GitExecError::Io { context, source })?;
    let truncated = buf.len() > max_bytes;
    if truncated {
        buf.truncate(max_bytes);
    }
    Ok((buf, truncated))
}

/// Probes whether `workspace_canon` resides inside a Git working tree and resolves its
/// `show_prefix`, `git_dir`, and `git_common_dir` offline in one `git rev-parse` invocation.
pub async fn probe_git_context(
    workspace_canon: &CanonicalWorkspacePath,
    git_env: &GitEnv,
    timeout: Duration,
) -> Result<Option<WorkspaceGitContext>, GitExecError> {
    let output = run_git_command(
        workspace_canon.as_path(),
        &[
            "rev-parse",
            "--is-inside-work-tree",
            "--show-prefix",
            "--git-dir",
            "--git-common-dir",
        ],
        None,
        git_env,
        timeout,
        DEFAULT_GIT_META_STDOUT_LIMIT,
    )
    .await?;

    if !output.status.success() {
        return Ok(None);
    }

    let text = core::str::from_utf8(&output.stdout).map_err(|_| GitParseError::InvalidUtf8 {
        context: "parsing git rev-parse context",
    })?;
    let mut lines = text.lines();
    let (Some(inside), Some(show_prefix), Some(raw_git_dir), Some(raw_common_dir)) =
        (lines.next(), lines.next(), lines.next(), lines.next())
    else {
        return Ok(None);
    };
    if inside.trim() != "true" {
        return Ok(None);
    }

    let git_dir = resolve_git_path(workspace_canon.as_path(), raw_git_dir);
    let git_common_dir = resolve_git_path(workspace_canon.as_path(), raw_common_dir);
    Ok(Some(WorkspaceGitContext {
        show_prefix: show_prefix.to_owned(),
        git_dir,
        git_common_dir,
    }))
}

fn resolve_git_path(workspace_root: &Path, raw: &str) -> PathBuf {
    let path = Path::new(raw);
    let joined = if path.is_absolute() {
        path.to_path_buf()
    } else {
        workspace_root.join(path)
    };
    fs::canonicalize(&joined).unwrap_or(joined)
}

/// Computes the offline local [`WorkspaceGitSummary`] for `workspace_canon` (`docs/spec.md`
/// Section `5.4.1`), performing zero network calls.
///
/// Returns `None` when `workspace_canon` is not inside a Git working tree (or if `git` is
/// unavailable). Returns `Some(WorkspaceGitSummary { head_branch, ahead_of_default,
/// behind_default })` inside a Git working tree, including unborn branches (`ahead_of_default:
/// None, behind_default: None`) and detached `HEAD` (`head_branch: None`).
pub async fn compute_workspace_git_summary(
    workspace_canon: &CanonicalWorkspacePath,
    git_env: &GitEnv,
    timeout: Duration,
) -> Option<WorkspaceGitSummary> {
    let ctx = match probe_git_context(workspace_canon, git_env, timeout).await {
        Ok(Some(ctx)) => ctx,
        Ok(None) => return None,
        Err(err) => {
            tracing::debug!(
                workspace = %workspace_canon,
                %err,
                "skipping WorkspaceGitSummary after git probe error"
            );
            return None;
        },
    };
    let _ = ctx;

    let head_branch = match run_git_command(
        workspace_canon.as_path(),
        &["symbolic-ref", "--quiet", "--short", "HEAD"],
        None,
        git_env,
        timeout,
        DEFAULT_GIT_META_STDOUT_LIMIT,
    )
    .await
    {
        Ok(out) if out.status.success() => core::str::from_utf8(&out.stdout)
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty()),
        Ok(_) => None,
        Err(err) => {
            tracing::debug!(
                workspace = %workspace_canon,
                %err,
                "failed to query symbolic HEAD branch"
            );
            None
        },
    };

    let base_ref = resolve_offline_base_ref(workspace_canon.as_path(), git_env, timeout).await;
    let (ahead_of_default, behind_default) = match base_ref {
        Some(base) => {
            let range = format!("{base}...HEAD");
            match run_git_command(
                workspace_canon.as_path(),
                &["rev-list", "--left-right", "--count", &range],
                None,
                git_env,
                timeout,
                DEFAULT_GIT_META_STDOUT_LIMIT,
            )
            .await
            {
                Ok(out) if out.status.success() => core::str::from_utf8(&out.stdout)
                    .ok()
                    .and_then(|s| parse_rev_list_left_right_count(s).ok())
                    .map_or((None, None), |counts| {
                        (Some(counts.ahead_of_default), Some(counts.behind_default))
                    }),
                Ok(_) => (None, None),
                Err(err) => {
                    tracing::debug!(
                        workspace = %workspace_canon,
                        %err,
                        "failed to compute rev-list ahead/behind counts"
                    );
                    (None, None)
                },
            }
        },
        None => (None, None),
    };

    Some(WorkspaceGitSummary {
        head_branch,
        ahead_of_default,
        behind_default,
    })
}

async fn resolve_offline_base_ref(
    workspace_dir: &Path,
    git_env: &GitEnv,
    timeout: Duration,
) -> Option<String> {
    let out = run_git_command(
        workspace_dir,
        &[
            "for-each-ref",
            "--format=%(refname)\t%(symref)",
            "refs/remotes/origin/HEAD",
            FALLBACK_BASE_REFS[0],
            FALLBACK_BASE_REFS[1],
            FALLBACK_BASE_REFS[2],
            FALLBACK_BASE_REFS[3],
        ],
        None,
        git_env,
        timeout,
        DEFAULT_GIT_META_STDOUT_LIMIT,
    )
    .await
    .ok()?;
    if !out.status.success() {
        return None;
    }

    let text = core::str::from_utf8(&out.stdout).ok()?;
    let mut origin_head_symref: Option<String> = None;
    let mut has_origin_main = false;
    let mut has_origin_master = false;
    let mut has_heads_main = false;
    let mut has_heads_master = false;

    for line in text.lines() {
        let Some((refname, symref)) = line.split_once('\t') else {
            continue;
        };
        if refname == "refs/remotes/origin/HEAD" {
            let target = symref.trim();
            if !target.is_empty() {
                origin_head_symref = Some(target.to_owned());
            }
        } else if refname == FALLBACK_BASE_REFS[0] {
            has_origin_main = true;
        } else if refname == FALLBACK_BASE_REFS[1] {
            has_origin_master = true;
        } else if refname == FALLBACK_BASE_REFS[2] {
            has_heads_main = true;
        } else if refname == FALLBACK_BASE_REFS[3] {
            has_heads_master = true;
        }
    }

    // Verify `refs/remotes/origin/HEAD`'s symbolic target actually points to an existing local
    // commit so a dangling remote HEAD symref falls through cleanly to priorities 2..=5.
    let valid_origin_head = match origin_head_symref {
        Some(target) => {
            let commit_spec = format!("{target}^{{commit}}");
            match run_git_command(
                workspace_dir,
                &["rev-parse", "--verify", "--quiet", &commit_spec],
                None,
                git_env,
                timeout,
                DEFAULT_GIT_META_STDOUT_LIMIT,
            )
            .await
            {
                Ok(verify) if verify.status.success() => Some(target),
                _ => None,
            }
        },
        None => None,
    };

    let candidates = LocalBaseRefCandidates {
        origin_head_target: valid_origin_head.as_deref(),
        has_origin_main,
        has_origin_master,
        has_heads_main,
        has_heads_master,
    };
    select_default_base_ref(&candidates).map(str::to_owned)
}
