use {
    crate::{
        fd_util::ProcessGroupChild,
        git::{
            diff::{DiffBlob, build_file_diff, diff_labels},
            parse::{
                FALLBACK_BASE_REFS, GitParseError, LocalBaseRefCandidates,
                parse_rev_list_left_right_count, parse_staged_raw_diff_z,
                parse_status_porcelain_v2_z, select_default_base_ref,
            },
        },
        store::CanonicalWorkspacePath,
        workspace::files::{
            read_workspace_file_diff_blob, verify_workspace_path_no_escaping_symlink,
        },
    },
    atc_protocol::{
        DiffSection, FileDiff, GitChanges, MAX_EDITABLE_FILE_LEN, MAX_FRAME_PAYLOAD_LEN,
        RelFilePath, RequestId, ResponseBody, RpcError, RpcErrorCode, ServerControl,
        WorkspaceGitSummary,
    },
    core::{future::Future, time::Duration},
    std::{
        fs,
        io::{self, ErrorKind},
        path::{Path, PathBuf},
        process::{ExitStatus, Stdio},
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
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
/// gitignore, configuration, and executable path without mutating process-global environment
/// variables).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GitEnv {
    pub git_executable: Option<PathBuf>,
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
    let program = git_env
        .git_executable
        .as_deref()
        .unwrap_or_else(|| Path::new("git"));
    let mut cmd = Command::new(program);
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

/// Result of probing a workspace for its local Git context and offline [`WorkspaceGitSummary`],
/// keeping transient subprocess failures distinct from a confirmed non-Git directory so callers
/// never tear down working external Git watches or clear valid summaries on temporary timeouts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GitSummaryProbeOutcome {
    /// Confirmed Git working tree with resolved context and offline summary.
    GitRepo {
        context: WorkspaceGitContext,
        summary: WorkspaceGitSummary,
    },
    /// Confirmed non-Git directory (or `git` executable unavailable in `PATH`).
    NotAGitRepo,
    /// Transient `git` failure (timeout, I/O error, or parse failure): preserve prior summary and
    /// existing watches.
    ProbeFailed,
}

/// Computes both the resolved local [`WorkspaceGitContext`] and offline [`WorkspaceGitSummary`]
/// for `workspace_canon` in one pass, performing zero network calls.
///
/// Distinguishes [`GitSummaryProbeOutcome::NotAGitRepo`] from
/// [`GitSummaryProbeOutcome::ProbeFailed`] (for example `git` timeout or I/O failure) so callers
/// preserve working external watches and the last known summary across transient errors.
pub async fn compute_workspace_git_summary_and_context(
    workspace_canon: &CanonicalWorkspacePath,
    git_env: &GitEnv,
    timeout: Duration,
) -> GitSummaryProbeOutcome {
    let ctx = match probe_git_context(workspace_canon, git_env, timeout).await {
        Ok(Some(ctx)) => ctx,
        Ok(None) => return GitSummaryProbeOutcome::NotAGitRepo,
        Err(GitExecError::GitNotFound) => {
            tracing::debug!(
                workspace = %workspace_canon,
                "git executable unavailable; treating workspace as non-Git"
            );
            return GitSummaryProbeOutcome::NotAGitRepo;
        },
        Err(err) => {
            tracing::debug!(
                workspace = %workspace_canon,
                %err,
                "preserving existing Git summary/watches after transient git probe error"
            );
            return GitSummaryProbeOutcome::ProbeFailed;
        },
    };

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
                "transient failure querying symbolic HEAD branch"
            );
            return GitSummaryProbeOutcome::ProbeFailed;
        },
    };

    let base_ref = match resolve_offline_base_ref(workspace_canon.as_path(), git_env, timeout).await
    {
        Ok(base) => base,
        Err(err) => {
            tracing::debug!(
                workspace = %workspace_canon,
                %err,
                "transient failure resolving offline base ref"
            );
            return GitSummaryProbeOutcome::ProbeFailed;
        },
    };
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
                        "transient failure computing rev-list ahead/behind counts"
                    );
                    return GitSummaryProbeOutcome::ProbeFailed;
                },
            }
        },
        None => (None, None),
    };

    GitSummaryProbeOutcome::GitRepo {
        context: ctx,
        summary: WorkspaceGitSummary {
            head_branch,
            ahead_of_default,
            behind_default,
        },
    }
}

/// Computes the offline local [`WorkspaceGitSummary`] for `workspace_canon` (`docs/spec.md`
/// Section `5.4.1`), performing zero network calls.
///
/// Returns `None` when `workspace_canon` is not inside a Git working tree (or if `git` is
/// unavailable or fails). Returns `Some(WorkspaceGitSummary { head_branch, ahead_of_default,
/// behind_default })` inside a Git working tree, including unborn branches (`ahead_of_default:
/// None, behind_default: None`) and detached `HEAD` (`head_branch: None`).
pub async fn compute_workspace_git_summary(
    workspace_canon: &CanonicalWorkspacePath,
    git_env: &GitEnv,
    timeout: Duration,
) -> Option<WorkspaceGitSummary> {
    match compute_workspace_git_summary_and_context(workspace_canon, git_env, timeout).await {
        GitSummaryProbeOutcome::GitRepo { summary, .. } => Some(summary),
        GitSummaryProbeOutcome::NotAGitRepo | GitSummaryProbeOutcome::ProbeFailed => None,
    }
}

async fn resolve_offline_base_ref(
    workspace_dir: &Path,
    git_env: &GitEnv,
    timeout: Duration,
) -> Result<Option<String>, GitExecError> {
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
    .await?;
    if !out.status.success() {
        return Ok(None);
    }

    let text = core::str::from_utf8(&out.stdout).map_err(|_| GitParseError::InvalidUtf8 {
        context: "parsing git for-each-ref output",
    })?;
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
            let verify = run_git_command(
                workspace_dir,
                &["rev-parse", "--verify", "--quiet", &commit_spec],
                None,
                git_env,
                timeout,
                DEFAULT_GIT_META_STDOUT_LIMIT,
            )
            .await?;
            if verify.status.success() {
                Some(target)
            } else {
                None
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
    Ok(select_default_base_ref(&candidates).map(str::to_owned))
}

/// Computes staged and unstaged Git changes for `workspace_canon` (`docs/spec.md` Section `5.4.4`).
///
/// Returns `GitChanges { is_git_repo: false, head_branch: None, staged: [], unstaged: [] }` when
/// `workspace_canon` is outside a Git working tree (or if `git` is unavailable). Otherwise invokes
/// `git -c diff.renames=true status --porcelain=v2 -z --branch --untracked-files=all --renames`
/// and parses staged (`M`, `A`, `D`, `R`) and unstaged (`M`, `D`, plus untracked normalized to
/// `A`) entries scoped to `show_prefix`, verifying the serialized response fits within
/// [`MAX_FRAME_PAYLOAD_LEN`].
pub async fn read_git_changes(
    workspace_canon: &CanonicalWorkspacePath,
    git_env: &GitEnv,
    timeout: Duration,
) -> Result<GitChanges, RpcError> {
    read_git_changes_with_max_payload(workspace_canon, git_env, timeout, MAX_FRAME_PAYLOAD_LEN)
        .await
}

async fn read_git_changes_with_max_payload(
    workspace_canon: &CanonicalWorkspacePath,
    git_env: &GitEnv,
    timeout: Duration,
    max_payload_bytes: usize,
) -> Result<GitChanges, RpcError> {
    let ctx = match probe_git_context(workspace_canon, git_env, timeout).await {
        Ok(Some(ctx)) => ctx,
        Ok(None) => {
            return Ok(GitChanges {
                is_git_repo: false,
                head_branch: None,
                staged: Vec::new(),
                unstaged: Vec::new(),
            });
        },
        Err(GitExecError::GitNotFound) => {
            tracing::debug!(
                workspace = %workspace_canon,
                "git executable unavailable; returning is_git_repo = false for ReadGitChanges"
            );
            return Ok(GitChanges {
                is_git_repo: false,
                head_branch: None,
                staged: Vec::new(),
                unstaged: Vec::new(),
            });
        },
        Err(err) => {
            return Err(RpcError::new(
                RpcErrorCode::IoError,
                &format!("failed to probe Git repository context: {err}"),
            ));
        },
    };

    let output = run_git_command(
        workspace_canon.as_path(),
        &[
            "-c",
            "diff.renames=true",
            "status",
            "--porcelain=v2",
            "-z",
            "--branch",
            "--untracked-files=all",
            "--renames",
        ],
        None,
        git_env,
        timeout,
        max_payload_bytes,
    )
    .await
    .map_err(|err| {
        RpcError::new(
            RpcErrorCode::IoError,
            &format!("running git status failed: {err}"),
        )
    })?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(RpcError::new(
            RpcErrorCode::IoError,
            &format!(
                "git status exited with status {:?}: {}",
                output.status.code(),
                stderr.trim()
            ),
        ));
    }

    let changes = parse_status_porcelain_v2_z(&output.stdout, &ctx.show_prefix).map_err(|err| {
        RpcError::new(
            RpcErrorCode::IoError,
            &format!("parsing git status output failed: {err}"),
        )
    })?;

    ensure_git_changes_fits_frame(changes, max_payload_bytes)
}

/// Computes a unified [`FileDiff`] for `rel_path` in either [`DiffSection::Staged`] (`HEAD` vs.
/// Git index) or [`DiffSection::Unstaged`] (Git index vs. working tree) (`docs/spec.md` Section
/// `5.4.4`).
pub async fn read_git_diff(
    workspace_canon: &CanonicalWorkspacePath,
    section: DiffSection,
    rel_path: &RelFilePath,
    git_env: &GitEnv,
    timeout: Duration,
) -> Result<FileDiff, RpcError> {
    match read_git_diff_cancellable(
        workspace_canon,
        section,
        rel_path,
        git_env,
        timeout,
        core::future::pending(),
    )
    .await?
    {
        Some(diff) => Ok(diff),
        None => Err(RpcError::new(
            RpcErrorCode::IoError,
            "ReadGitDiff cancelled unexpectedly",
        )),
    }
}

struct CancelOnDrop(Arc<AtomicBool>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

/// Cancellable variant of [`read_git_diff`] returning `Ok(None)` when `abort` resolves.
///
/// Guarantees any in-flight `spawn_blocking` filesystem check/read or `imara-diff` computation
/// finishes before this future resolves to `Ok(None)`, so caller concurrency permits remain held
/// until blocking threads exit, while any active `git` subprocess group is terminated immediately
/// via `ProcessGroupChild::drop`.
pub async fn read_git_diff_cancellable(
    workspace_canon: &CanonicalWorkspacePath,
    section: DiffSection,
    rel_path: &RelFilePath,
    git_env: &GitEnv,
    timeout: Duration,
    abort: impl Future<Output = ()>,
) -> Result<Option<FileDiff>, RpcError> {
    read_git_diff_cancellable_with_max_payload(
        workspace_canon,
        section,
        rel_path,
        git_env,
        timeout,
        MAX_FRAME_PAYLOAD_LEN,
        abort,
    )
    .await
}

async fn read_git_diff_cancellable_with_max_payload(
    workspace_canon: &CanonicalWorkspacePath,
    section: DiffSection,
    rel_path: &RelFilePath,
    git_env: &GitEnv,
    timeout: Duration,
    max_payload_bytes: usize,
    abort: impl Future<Output = ()>,
) -> Result<Option<FileDiff>, RpcError> {
    let mut abort = std::pin::pin!(abort);
    let cancelled = Arc::new(AtomicBool::new(false));
    let _cancel_on_drop = CancelOnDrop(Arc::clone(&cancelled));

    // Step 1: Probe Git context (purely async `ProcessGroupChild`).
    let ctx = tokio::select! {
        biased;
        () = &mut abort => return Ok(None),
        res = probe_git_context(workspace_canon, git_env, timeout) => match res {
            Ok(Some(ctx)) => ctx,
            Ok(None) | Err(GitExecError::GitNotFound) => {
                return Err(RpcError::new(
                    RpcErrorCode::IoError,
                    "workspace is not inside a Git repository",
                ));
            },
            Err(err) => {
                return Err(RpcError::new(
                    RpcErrorCode::IoError,
                    &format!("failed to probe Git repository context: {err}"),
                ));
            },
        },
    };

    // Step 2: Validate workspace containment on disk (and read bounded working-tree bytes for
    // `DiffSection::Unstaged`) inside `spawn_blocking`, awaiting exit on abort so concurrency
    // permits stay held until blocking work stops.
    let wt_blob = match section {
        DiffSection::Staged => {
            let root = workspace_canon.clone();
            let rel = rel_path.clone();
            let mut handle = tokio::task::spawn_blocking(move || {
                verify_workspace_path_no_escaping_symlink(&root, &rel)
            });
            tokio::select! {
                biased;
                () = &mut abort => {
                    cancelled.store(true, Ordering::Release);
                    handle.abort();
                    if let Err(err) = handle.await {
                        tracing::debug!(%err, "aborted ReadGitDiff symlink check exited");
                    }
                    return Ok(None);
                },
                join_res = &mut handle => {
                    join_res.map_err(|err| {
                        RpcError::new(
                            RpcErrorCode::IoError,
                            &format!("ReadGitDiff path validation task failed: {err}"),
                        )
                    })??;
                },
            }
            None
        },
        DiffSection::Unstaged => {
            let root = workspace_canon.clone();
            let rel = rel_path.clone();
            let cancel_flag = Arc::clone(&cancelled);
            let mut handle = tokio::task::spawn_blocking(move || {
                read_workspace_file_diff_blob(&root, &rel, &cancel_flag)
            });
            let blob = tokio::select! {
                biased;
                () = &mut abort => {
                    cancelled.store(true, Ordering::Release);
                    handle.abort();
                    if let Err(err) = handle.await {
                        tracing::debug!(%err, "aborted ReadGitDiff working-tree read exited");
                    }
                    return Ok(None);
                },
                join_res = &mut handle => {
                    let read_res = join_res.map_err(|err| {
                        RpcError::new(
                            RpcErrorCode::IoError,
                            &format!("ReadGitDiff working-tree read task failed: {err}"),
                        )
                    })??;
                    match read_res {
                        Some(blob) => blob,
                        None => return Ok(None),
                    }
                },
            };
            Some(blob)
        },
    };

    // Step 3: Load Git object blobs with `cat-file -s` pre-size checks (capped at `F_max`).
    let git_phase = async {
        let workspace_dir = workspace_canon.as_path();
        let repo_path = join_repo_path(&ctx.show_prefix, rel_path);

        match section {
            DiffSection::Staged => {
                resolve_staged_diff_sides(
                    workspace_dir,
                    &ctx.show_prefix,
                    &repo_path,
                    rel_path,
                    git_env,
                    timeout,
                    max_payload_bytes,
                )
                .await
            },
            DiffSection::Unstaged => {
                let new_blob = wt_blob.unwrap_or(DiffBlob::Missing);
                let index_spec = format!(":0:{repo_path}");
                let old_blob =
                    match read_git_blob_by_spec(workspace_dir, &index_spec, git_env, timeout)
                        .await?
                    {
                        DiffBlob::Missing => {
                            // Unmerged paths during merge/rebase conflicts have stage 2 (`ours`)
                            // instead of stage 0; untracked files have neither and remain `Missing`.
                            let stage2_spec = format!(":2:{repo_path}");
                            read_git_blob_by_spec(workspace_dir, &stage2_spec, git_env, timeout)
                                .await?
                        },
                        found => found,
                    };
                let (old_label, new_label) = labels_for_sides(rel_path, &old_blob, &new_blob);
                Ok((old_label, new_label, old_blob, new_blob))
            },
        }
    };

    let (old_label, new_label, old_blob, new_blob) = tokio::select! {
        biased;
        () = &mut abort => return Ok(None),
        res = git_phase => res?,
    };

    // Step 4: Run Histogram diffing and wire-frame budget check off the async executor.
    let mut diff_handle = tokio::task::spawn_blocking(move || {
        let diff = build_file_diff(&old_label, &new_label, &old_blob, &new_blob);
        ensure_file_diff_fits_frame(diff, max_payload_bytes)
    });

    tokio::select! {
        biased;
        () = &mut abort => {
            diff_handle.abort();
            if let Err(err) = diff_handle.await {
                tracing::debug!(%err, "aborted ReadGitDiff build task exited");
            }
            Ok(None)
        },
        join_res = &mut diff_handle => {
            let diff = join_res.map_err(|err| {
                RpcError::new(
                    RpcErrorCode::IoError,
                    &format!("ReadGitDiff compute task failed: {err}"),
                )
            })??;
            Ok(Some(diff))
        },
    }
}

async fn resolve_staged_diff_sides(
    workspace_dir: &Path,
    show_prefix: &str,
    repo_path: &str,
    rel_path: &RelFilePath,
    git_env: &GitEnv,
    timeout: Duration,
    max_raw_diff_bytes: usize,
) -> Result<(String, String, DiffBlob, DiffBlob), RpcError> {
    let raw_diff = run_git_command(
        workspace_dir,
        &[
            "-c",
            "diff.renames=true",
            "-c",
            "diff.relative=false",
            "diff",
            "--cached",
            "-M",
            "--no-relative",
            "--no-abbrev",
            "--raw",
            "-z",
        ],
        None,
        git_env,
        timeout,
        max_raw_diff_bytes,
    )
    .await
    .map_err(|err| {
        RpcError::new(
            RpcErrorCode::IoError,
            &format!("running git diff --cached failed: {err}"),
        )
    })?;

    if !raw_diff.status.success() {
        let stderr = String::from_utf8_lossy(&raw_diff.stderr);
        return Err(RpcError::new(
            RpcErrorCode::IoError,
            &format!(
                "git diff --cached exited with status {:?}: {}",
                raw_diff.status.code(),
                stderr.trim()
            ),
        ));
    }

    let staged_entries = parse_staged_raw_diff_z(&raw_diff.stdout, show_prefix).map_err(|err| {
        RpcError::new(
            RpcErrorCode::IoError,
            &format!("parsing git diff --cached output failed: {err}"),
        )
    })?;

    if let Some(entry) = staged_entries
        .into_iter()
        .find(|entry| entry.rel_path == *rel_path)
    {
        let old_blob =
            read_git_blob_by_spec(workspace_dir, &entry.old_oid, git_env, timeout).await?;
        let new_blob =
            read_git_blob_by_spec(workspace_dir, &entry.new_oid, git_env, timeout).await?;

        let (old_label, new_label) = if entry.status_code == 'A' || is_null_oid(&entry.old_oid) {
            diff_labels(None, Some(rel_path))
        } else if entry.status_code == 'D' || is_null_oid(&entry.new_oid) {
            diff_labels(Some(rel_path), None)
        } else if matches!(entry.status_code, 'R' | 'C') {
            if let Some(orig_rel) = &entry.orig_rel_path {
                diff_labels(Some(orig_rel), Some(rel_path))
            } else if let Some(orig_repo) = &entry.orig_repo_path {
                (format!("a/{orig_repo}"), format!("b/{rel_path}"))
            } else {
                diff_labels(Some(rel_path), Some(rel_path))
            }
        } else {
            diff_labels(Some(rel_path), Some(rel_path))
        };

        return Ok((old_label, new_label, old_blob, new_blob));
    }

    // No staged diff record for `rel_path`: fall back to direct `HEAD` vs. index lookup (yields
    // empty hunks when unchanged or missing from both).
    let head_spec = format!("HEAD:{repo_path}");
    let index_spec = format!(":0:{repo_path}");
    let old_blob = read_git_blob_by_spec(workspace_dir, &head_spec, git_env, timeout).await?;
    let new_blob = read_git_blob_by_spec(workspace_dir, &index_spec, git_env, timeout).await?;
    let (old_label, new_label) = labels_for_sides(rel_path, &old_blob, &new_blob);
    Ok((old_label, new_label, old_blob, new_blob))
}

fn labels_for_sides(
    rel_path: &RelFilePath,
    old_blob: &DiffBlob,
    new_blob: &DiffBlob,
) -> (String, String) {
    match (old_blob, new_blob) {
        (DiffBlob::Missing, DiffBlob::Missing) => diff_labels(Some(rel_path), Some(rel_path)),
        (DiffBlob::Missing, _) => diff_labels(None, Some(rel_path)),
        (_, DiffBlob::Missing) => diff_labels(Some(rel_path), None),
        _ => diff_labels(Some(rel_path), Some(rel_path)),
    }
}

/// Probes `spec`'s Git object size via `git cat-file -s` prior to reading at most `F_max + 1`
/// bytes via `git cat-file blob`, preventing unbounded memory allocation on large blobs.
async fn read_git_blob_by_spec(
    workspace_dir: &Path,
    spec: &str,
    git_env: &GitEnv,
    timeout: Duration,
) -> Result<DiffBlob, RpcError> {
    if is_null_oid(spec) {
        return Ok(DiffBlob::Missing);
    }

    let size_out = run_git_command(
        workspace_dir,
        &["cat-file", "-s", spec],
        None,
        git_env,
        timeout,
        DEFAULT_GIT_META_STDOUT_LIMIT,
    )
    .await
    .map_err(|err| {
        RpcError::new(
            RpcErrorCode::IoError,
            &format!("probing git object size for '{spec}' failed: {err}"),
        )
    })?;

    if !size_out.status.success() {
        return Ok(DiffBlob::Missing);
    }

    let size_text = core::str::from_utf8(&size_out.stdout).map_err(|_| {
        RpcError::new(
            RpcErrorCode::IoError,
            &format!("non-UTF-8 git cat-file -s output for '{spec}'"),
        )
    })?;
    let byte_len = size_text.trim().parse::<u64>().map_err(|err| {
        RpcError::new(
            RpcErrorCode::IoError,
            &format!(
                "invalid git cat-file -s byte length {:?}: {err}",
                size_text.trim()
            ),
        )
    })?;

    if byte_len > MAX_EDITABLE_FILE_LEN {
        return Ok(DiffBlob::TooLarge { byte_len });
    }

    let max_blob_capture = usize::try_from(MAX_EDITABLE_FILE_LEN)
        .unwrap_or(usize::MAX)
        .saturating_add(1);
    match run_git_command(
        workspace_dir,
        &["cat-file", "blob", spec],
        None,
        git_env,
        timeout,
        max_blob_capture,
    )
    .await
    {
        Ok(out) if out.status.success() => {
            let actual_len = u64::try_from(out.stdout.len()).unwrap_or(u64::MAX);
            if actual_len > MAX_EDITABLE_FILE_LEN {
                Ok(DiffBlob::TooLarge {
                    byte_len: actual_len,
                })
            } else {
                Ok(DiffBlob::Bytes(out.stdout))
            }
        },
        Ok(out) => {
            let stderr = String::from_utf8_lossy(&out.stderr);
            Err(RpcError::new(
                RpcErrorCode::IoError,
                &format!(
                    "git cat-file blob '{spec}' exited with status {:?}: {}",
                    out.status.code(),
                    stderr.trim()
                ),
            ))
        },
        Err(GitExecError::OutputTooLarge { .. }) => Ok(DiffBlob::TooLarge {
            byte_len: MAX_EDITABLE_FILE_LEN.saturating_add(1),
        }),
        Err(err) => Err(RpcError::new(
            RpcErrorCode::IoError,
            &format!("reading git blob '{spec}' failed: {err}"),
        )),
    }
}

fn is_null_oid(spec: &str) -> bool {
    !spec.is_empty() && spec.bytes().all(|b| b == b'0')
}

fn join_repo_path(show_prefix: &str, rel_path: &RelFilePath) -> String {
    let trimmed = show_prefix.trim_matches('/');
    if trimmed.is_empty() {
        rel_path.as_str().to_owned()
    } else {
        format!("{trimmed}/{}", rel_path.as_str())
    }
}

struct ByteCounter(usize);

impl io::Write for ByteCounter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0 = self.0.saturating_add(buf.len());
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn ensure_git_changes_fits_frame(
    changes: GitChanges,
    max_payload_bytes: usize,
) -> Result<GitChanges, RpcError> {
    let envelope = ServerControl::Response {
        id: RequestId::new(u64::MAX),
        result: Ok(ResponseBody::GitChanges(changes)),
    };
    let mut counter = ByteCounter(0);
    serde_json::to_writer(&mut counter, &envelope).map_err(|err| {
        RpcError::new(
            RpcErrorCode::IoError,
            &format!("failed to measure ReadGitChanges response size: {err}"),
        )
    })?;
    if counter.0 > max_payload_bytes {
        return Err(RpcError::new(
            RpcErrorCode::IoError,
            &format!(
                "ReadGitChanges response ({} bytes) exceeds maximum frame payload length ({max_payload_bytes} bytes)",
                counter.0
            ),
        ));
    }
    match envelope {
        ServerControl::Response {
            result: Ok(ResponseBody::GitChanges(changes)),
            ..
        } => Ok(changes),
        _ => Err(RpcError::new(
            RpcErrorCode::IoError,
            "unexpected response envelope variant",
        )),
    }
}

fn ensure_file_diff_fits_frame(
    diff: FileDiff,
    max_payload_bytes: usize,
) -> Result<FileDiff, RpcError> {
    let envelope = ServerControl::Response {
        id: RequestId::new(u64::MAX),
        result: Ok(ResponseBody::FileDiff(diff)),
    };
    let mut counter = ByteCounter(0);
    serde_json::to_writer(&mut counter, &envelope).map_err(|err| {
        RpcError::new(
            RpcErrorCode::IoError,
            &format!("failed to measure ReadGitDiff response size: {err}"),
        )
    })?;
    if counter.0 > max_payload_bytes {
        return Err(RpcError::new(
            RpcErrorCode::IoError,
            &format!(
                "ReadGitDiff response ({} bytes) exceeds maximum frame payload length ({max_payload_bytes} bytes)",
                counter.0
            ),
        ));
    }
    match envelope {
        ServerControl::Response {
            result: Ok(ResponseBody::FileDiff(diff)),
            ..
        } => Ok(diff),
        _ => Err(RpcError::new(
            RpcErrorCode::IoError,
            "unexpected response envelope variant",
        )),
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        std::{os::unix::fs::PermissionsExt, time::Instant},
        uuid::Uuid,
    };

    struct TempDirGuard {
        path: PathBuf,
    }

    impl TempDirGuard {
        fn create(prefix: &str) -> io::Result<Self> {
            let path = PathBuf::from(format!(
                "/tmp/{prefix}-{}-{}",
                std::process::id(),
                Uuid::new_v4()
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
    fn join_repo_path_and_null_oid_helpers_handle_root_subdir_and_sha_lengths()
    -> Result<(), Box<dyn core::error::Error>> {
        let rel = RelFilePath::try_new("src/main.rs")?;
        assert_eq!(join_repo_path("", &rel), "src/main.rs");
        assert_eq!(
            join_repo_path("crates/atcd/", &rel),
            "crates/atcd/src/main.rs"
        );
        assert_eq!(
            join_repo_path("/crates/atcd/", &rel),
            "crates/atcd/src/main.rs"
        );

        assert!(!is_null_oid(""));
        assert!(is_null_oid("0000000"));
        assert!(is_null_oid(&"0".repeat(40)));
        assert!(is_null_oid(&"0".repeat(64)));
        assert!(!is_null_oid("000000000000000000000000000000000000000a"));
        assert!(!is_null_oid("HEAD:src/main.rs"));
        Ok(())
    }

    #[tokio::test]
    async fn compute_workspace_git_summary_and_context_distinguishes_timeout_from_non_git()
    -> Result<(), Box<dyn core::error::Error>> {
        let temp = TempDirGuard::create("atc-git-timeout")?;
        let workspace_dir = temp.path().join("workspace");
        fs::create_dir_all(&workspace_dir)?;
        let canon = CanonicalWorkspacePath::try_new(
            fs::canonicalize(&workspace_dir)?.to_str().ok_or("utf8")?,
        )?;

        let mock_git = temp.path().join("mock-git.sh");
        fs::write(&mock_git, "#!/bin/sh\nexec sleep 30\n")?;
        fs::set_permissions(&mock_git, fs::Permissions::from_mode(0o755))?;

        // Deterministic sleeping mock `git` guarantees the subprocess outlives the short timeout,
        // triggering `ProbeFailed` (not `NotAGitRepo`) and terminating the process group promptly.
        let timeout_env = GitEnv {
            git_executable: Some(mock_git),
            disable_system_config: true,
            ..GitEnv::default()
        };
        let started = Instant::now();
        let timed_out = compute_workspace_git_summary_and_context(
            &canon,
            &timeout_env,
            Duration::from_millis(100),
        )
        .await;
        assert_eq!(timed_out, GitSummaryProbeOutcome::ProbeFailed);
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "timed-out git probe must terminate the sleeping process group promptly"
        );

        // Normal timeout with real `git` on a plain directory confirms `NotAGitRepo`.
        let real_env = GitEnv {
            disable_system_config: true,
            ..GitEnv::default()
        };
        let confirmed =
            compute_workspace_git_summary_and_context(&canon, &real_env, Duration::from_secs(5))
                .await;
        assert_eq!(confirmed, GitSummaryProbeOutcome::NotAGitRepo);

        Ok(())
    }

    #[tokio::test]
    async fn run_git_command_maps_missing_git_executable_override_to_git_not_found()
    -> Result<(), Box<dyn core::error::Error>> {
        let temp = TempDirGuard::create("atc-git-not-found")?;
        let missing_git = temp.path().join("nonexistent-git");
        let env = GitEnv {
            git_executable: Some(missing_git),
            disable_system_config: true,
            ..GitEnv::default()
        };
        let err = run_git_command(
            temp.path(),
            &["--version"],
            None,
            &env,
            Duration::from_secs(5),
            DEFAULT_GIT_META_STDOUT_LIMIT,
        )
        .await
        .expect_err("missing git executable override must fail");
        assert!(
            matches!(err, GitExecError::GitNotFound),
            "expected GitExecError::GitNotFound, got {err:?}"
        );
        Ok(())
    }
}
