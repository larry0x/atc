use {
    crate::{
        git::{
            ops::{GitEnv, GitExecError, probe_git_context, run_git_command},
            parse::parse_check_ignore_z,
        },
        store::CanonicalWorkspacePath,
        workspace::ops::DIR_NOFOLLOW_FLAGS,
    },
    atc_protocol::{
        MAX_FRAME_PAYLOAD_LEN, RelFilePath, RequestId, ResponseBody, RpcError, RpcErrorCode,
        ServerControl, TreeEntry, TreeEntryKind, WorkspaceTree,
    },
    core::{future::Future, time::Duration},
    nix::{
        dir::{Dir, Type as DirEntryType},
        errno::Errno,
        fcntl::{AtFlags, OFlag, open, openat},
        sys::stat::{Mode, SFlag, fstatat},
    },
    std::{
        collections::BTreeSet,
        fs,
        io::{self, ErrorKind},
        os::fd::{AsFd, OwnedFd},
        path::Path,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
    },
};

/// Minimum serialized JSON byte length of one [`TreeEntry`] excluding `rel_path` bytes:
/// `{"rel_path":"","kind":"file","is_gitignored":true}` (`50` bytes).
const MIN_TREE_ENTRY_JSON_BYTES: usize = 50;

/// Maximum stdout bytes captured from `git check-ignore --stdin -z` (`16` mebibytes).
const MAX_CHECK_IGNORE_STDOUT_BYTES: usize = MAX_FRAME_PAYLOAD_LEN;

/// Maximum open ancestor [`Dir`] handles retained simultaneously on the DFS stack per walk.
///
/// Combined with the pinned workspace root descriptor (`1`) and at most `2` transient descriptors
/// during segment-by-segment `openat(..., O_NOFOLLOW)` re-anchoring of an evicted ancestor, each
/// `ReadWorkspaceTree` walk uses at most `6` file descriptors regardless of directory tree depth.
const MAX_OPEN_WALK_DIRS: usize = 4;

/// Directory open flags guaranteeing every traversed directory is a real directory opened without
/// following symbolic links and without leaking descriptors across `exec`.
const WALK_DIR_FLAGS: OFlag = OFlag::O_RDONLY
    .union(OFlag::O_DIRECTORY)
    .union(OFlag::O_NOFOLLOW)
    .union(OFlag::O_CLOEXEC);

/// Walks `workspace_canon`, omitting `.git`, never following directory symbolic links (emitting
/// symlinks as [`TreeEntryKind::Symlink`]), and marking entries matched by `.gitignore`,
/// `.git/info/exclude`, worktree common excludes, and global gitignore with
/// `is_gitignored: true` without hiding any gitignored entries (`docs/spec.md` Section `5.4.4`).
pub async fn read_workspace_tree(
    workspace_canon: &CanonicalWorkspacePath,
    git_env: &GitEnv,
    git_timeout: Duration,
) -> Result<WorkspaceTree, RpcError> {
    match read_workspace_tree_cancellable(
        workspace_canon,
        git_env,
        git_timeout,
        core::future::pending(),
    )
    .await?
    {
        Some(tree) => Ok(tree),
        None => Err(RpcError::new(
            RpcErrorCode::IoError,
            "ReadWorkspaceTree cancelled unexpectedly",
        )),
    }
}

/// Cancellable variant of [`read_workspace_tree`] returning `Ok(None)` when `abort` resolves.
///
/// Guarantees that any in-flight `spawn_blocking` directory walk observes the cooperative
/// cancellation flag and exits **before** this future resolves to `Ok(None)`, so caller
/// concurrency permits remain held until blocking filesystem work has stopped.
pub async fn read_workspace_tree_cancellable(
    workspace_canon: &CanonicalWorkspacePath,
    git_env: &GitEnv,
    git_timeout: Duration,
    abort: impl Future<Output = ()>,
) -> Result<Option<WorkspaceTree>, RpcError> {
    read_workspace_tree_cancellable_with_options(
        workspace_canon,
        git_env,
        git_timeout,
        MAX_FRAME_PAYLOAD_LEN,
        MAX_OPEN_WALK_DIRS,
        abort,
        |_, _| {},
    )
    .await
}

struct CancelOnDrop(Arc<AtomicBool>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

async fn read_workspace_tree_cancellable_with_options<F>(
    workspace_canon: &CanonicalWorkspacePath,
    git_env: &GitEnv,
    git_timeout: Duration,
    max_payload_bytes: usize,
    max_open_dirs: usize,
    abort: impl Future<Output = ()>,
    before_open_child_hook: F,
) -> Result<Option<WorkspaceTree>, RpcError>
where
    F: FnMut(&RelFilePath, &AtomicBool) + Send + 'static,
{
    let mut abort = std::pin::pin!(abort);
    let cancelled = Arc::new(AtomicBool::new(false));
    let _cancel_on_drop = CancelOnDrop(Arc::clone(&cancelled));

    let root_for_walk = workspace_canon.clone();
    let cancel_for_walk = Arc::clone(&cancelled);
    let mut walk_handle = tokio::task::spawn_blocking(move || {
        walk_workspace_entries_with_options(
            &root_for_walk,
            max_payload_bytes,
            max_open_dirs,
            &cancel_for_walk,
            before_open_child_hook,
        )
    });

    let mut entries = tokio::select! {
        biased;
        () = &mut abort => {
            cancelled.store(true, Ordering::Release);
            walk_handle.abort();
            // Wait for the blocking task to observe `cancelled` and exit before returning so the
            // caller does not release its async RPC concurrency permit while the walk still runs.
            if let Err(err) = walk_handle.await {
                tracing::debug!(%err, "aborted ReadWorkspaceTree blocking walk exited");
            }
            return Ok(None);
        },
        join_res = &mut walk_handle => {
            let walk_res = join_res.map_err(|err| {
                RpcError::new(
                    RpcErrorCode::IoError,
                    &format!("ReadWorkspaceTree walk task failed: {err}"),
                )
            })?;
            match walk_res? {
                WalkOutcome::Entries { entries, .. } => entries,
                WalkOutcome::Cancelled => return Ok(None),
            }
        },
    };

    if !entries.is_empty() {
        let git_phase = async {
            let is_git_repo = match probe_git_context(workspace_canon, git_env, git_timeout).await {
                Ok(Some(_)) => true,
                Ok(None) => false,
                Err(GitExecError::GitNotFound) => {
                    tracing::debug!(
                        workspace = %workspace_canon,
                        "git executable unavailable; returning WorkspaceTree with is_gitignored = false"
                    );
                    false
                },
                Err(err) => {
                    return Err(RpcError::new(
                        RpcErrorCode::IoError,
                        &format!("failed to probe Git repository context: {err}"),
                    ));
                },
            };

            if is_git_repo {
                let ignored = query_git_ignored_paths(
                    workspace_canon.as_path(),
                    &entries,
                    git_env,
                    git_timeout,
                )
                .await?;
                mark_gitignored_entries(&mut entries, &ignored);
            }

            Ok(())
        };

        tokio::select! {
            biased;
            () = &mut abort => {
                // Dropping `git_phase` drops any active `ProcessGroupChild`, killing the `git`
                // process group immediately.
                return Ok(None);
            },
            res = git_phase => res?,
        }
    }

    ensure_tree_response_fits_frame(WorkspaceTree { entries }, max_payload_bytes).map(Some)
}

/// Pure helper marking every entry in `entries` whose path was reported by `git check-ignore`
/// as `is_gitignored = true` (preserving `is_gitignored = false` for force-tracked files inside
/// ignored directories, matching Git index semantics).
pub fn mark_gitignored_entries(entries: &mut [TreeEntry], ignored: &BTreeSet<RelFilePath>) {
    if ignored.is_empty() {
        return;
    }
    for entry in entries.iter_mut() {
        if ignored.contains(&entry.rel_path) {
            entry.is_gitignored = true;
        }
    }
}

enum WalkOutcome {
    Entries {
        entries: Vec<TreeEntry>,
        #[cfg(test)]
        peak_open_dirs: usize,
    },
    Cancelled,
}

struct DirFrame {
    /// Cached open directory descriptor (`None` if evicted to stay within `max_open_dirs` and
    /// reopened lazily from the pinned workspace root descriptor with `O_NOFOLLOW` if needed).
    dir: Option<Dir>,
    /// Relative path of this directory from workspace root (`None` at root).
    rel_path: Option<RelFilePath>,
    /// Pending child subdirectories `(bare_name, child_rel_path, index_in_entries)` to be opened
    /// lazily via `Dir::openat(&parent_dir, bare_name, WALK_DIR_FLAGS, ...)`.
    pending_subdirs: Vec<(String, RelFilePath, usize)>,
}

fn walk_workspace_entries_with_options<F>(
    workspace_canon: &CanonicalWorkspacePath,
    max_payload_bytes: usize,
    max_open_dirs: usize,
    cancelled: &AtomicBool,
    mut before_open_child_hook: F,
) -> Result<WalkOutcome, RpcError>
where
    F: FnMut(&RelFilePath, &AtomicBool),
{
    let max_open_dirs = max_open_dirs.max(1);
    if cancelled.load(Ordering::Acquire) {
        return Ok(WalkOutcome::Cancelled);
    }

    let root_canon = fs::canonicalize(workspace_canon.as_path()).map_err(|err| {
        let code = match err.kind() {
            ErrorKind::NotFound => RpcErrorCode::NotFound,
            ErrorKind::PermissionDenied => RpcErrorCode::PermissionDenied,
            ErrorKind::NotADirectory => RpcErrorCode::NotADirectory,
            _ => RpcErrorCode::IoError,
        };
        RpcError::new(code, &format!("resolving workspace root: {err}"))
    })?;
    let root_fd = open(&root_canon, DIR_NOFOLLOW_FLAGS, Mode::empty())
        .map_err(|err| map_root_errno(err, "opening workspace root directory"))?;
    let root_dir = Dir::openat(&root_fd, ".", WALK_DIR_FLAGS, Mode::empty())
        .map_err(|err| map_root_errno(err, "opening workspace root directory"))?;

    let mut entries: Vec<TreeEntry> = Vec::new();
    let mut lower_bound_json_bytes: usize = 0;

    let Some(root_frame) = scan_dir_frame(
        root_dir,
        None,
        &mut entries,
        &mut lower_bound_json_bytes,
        max_payload_bytes,
        cancelled,
    )?
    else {
        return Ok(WalkOutcome::Cancelled);
    };

    let mut stack: Vec<DirFrame> = Vec::new();
    let mut open_dirs: usize = 0;
    let mut peak_open_dirs: usize = 1;
    if !root_frame.pending_subdirs.is_empty() {
        stack.push(root_frame);
        open_dirs = 1;
    }

    while let Some(top_idx) = stack.len().checked_sub(1) {
        if cancelled.load(Ordering::Acquire) {
            return Ok(WalkOutcome::Cancelled);
        }

        let Some((child_name, child_rel, entry_idx)) = stack[top_idx].pending_subdirs.pop() else {
            if let Some(popped) = stack.pop()
                && popped.dir.is_some()
            {
                open_dirs = open_dirs.saturating_sub(1);
            }
            continue;
        };

        before_open_child_hook(&child_rel, cancelled);
        if cancelled.load(Ordering::Acquire) {
            return Ok(WalkOutcome::Cancelled);
        }

        let parent_is_exhausted = stack[top_idx].pending_subdirs.is_empty();
        let opened_child = if parent_is_exhausted {
            // Tail-pop exhausted ancestors immediately so single-branch deep trees hold O(1)
            // descriptors without evicting any ancestor frame.
            let Some(mut frame) = stack.pop() else {
                continue;
            };
            let parent_dir = match frame.dir.take() {
                Some(dir) => {
                    open_dirs = open_dirs.saturating_sub(1);
                    dir
                },
                None => {
                    evict_oldest_open_dirs(
                        &mut stack,
                        &mut open_dirs,
                        usize::MAX,
                        max_open_dirs.saturating_sub(1),
                    );
                    match reopen_dir_from_root(&root_fd, frame.rel_path.as_ref()) {
                        Ok(dir) => dir,
                        Err(err) if is_fd_exhaustion(err) => {
                            return Err(map_fd_exhaustion_error(err, &child_rel));
                        },
                        Err(err) => {
                            tracing::debug!(
                                path = ?frame.rel_path,
                                %err,
                                "skipping child of inaccessible or swapped ancestor directory during ReadWorkspaceTree"
                            );
                            continue;
                        },
                    }
                },
            };
            open_child_dir_from_parent(
                &parent_dir,
                &child_name,
                &child_rel,
                entry_idx,
                &mut entries,
            )?
            // `parent_dir` drops here immediately after `openat`, freeing its descriptor.
        } else {
            if stack[top_idx].dir.is_none() {
                evict_oldest_open_dirs(
                    &mut stack,
                    &mut open_dirs,
                    top_idx,
                    max_open_dirs.saturating_sub(1),
                );
                match reopen_dir_from_root(&root_fd, stack[top_idx].rel_path.as_ref()) {
                    Ok(reopened) => {
                        stack[top_idx].dir = Some(reopened);
                        open_dirs += 1;
                        peak_open_dirs = peak_open_dirs.max(open_dirs);
                    },
                    Err(err) if is_fd_exhaustion(err) => {
                        return Err(map_fd_exhaustion_error(err, &child_rel));
                    },
                    Err(err) => {
                        tracing::debug!(
                            path = ?stack[top_idx].rel_path,
                            %err,
                            "skipping remaining children of inaccessible or swapped ancestor directory during ReadWorkspaceTree"
                        );
                        stack.pop();
                        continue;
                    },
                }
            }

            evict_oldest_open_dirs(
                &mut stack,
                &mut open_dirs,
                top_idx,
                max_open_dirs.saturating_sub(1),
            );
            let Some(parent_dir) = stack[top_idx].dir.as_ref() else {
                continue;
            };
            open_child_dir_from_parent(
                parent_dir,
                &child_name,
                &child_rel,
                entry_idx,
                &mut entries,
            )?
        };

        let Some(child_dir) = opened_child else {
            continue;
        };

        // Ensure adding `child_dir` respects `max_open_dirs` even when `max_open_dirs == 1`.
        evict_oldest_open_dirs(
            &mut stack,
            &mut open_dirs,
            usize::MAX,
            max_open_dirs.saturating_sub(1),
        );
        peak_open_dirs = peak_open_dirs.max(open_dirs.saturating_add(1));

        match scan_dir_frame(
            child_dir,
            Some(&child_rel),
            &mut entries,
            &mut lower_bound_json_bytes,
            max_payload_bytes,
            cancelled,
        )? {
            Some(child_frame) => {
                if !child_frame.pending_subdirs.is_empty() {
                    stack.push(child_frame);
                    open_dirs += 1;
                    peak_open_dirs = peak_open_dirs.max(open_dirs);
                }
                // Leaf directories have empty `pending_subdirs` and close immediately on drop.
            },
            None => return Ok(WalkOutcome::Cancelled),
        }
    }

    if cancelled.load(Ordering::Acquire) {
        return Ok(WalkOutcome::Cancelled);
    }

    entries.sort_by(|lhs, rhs| lhs.rel_path.cmp(&rhs.rel_path));
    let _ = peak_open_dirs;
    Ok(WalkOutcome::Entries {
        entries,
        #[cfg(test)]
        peak_open_dirs,
    })
}

fn open_child_dir_from_parent(
    parent_dir: &Dir,
    child_name: &str,
    child_rel: &RelFilePath,
    entry_idx: usize,
    entries: &mut [TreeEntry],
) -> Result<Option<Dir>, RpcError> {
    match Dir::openat(parent_dir, child_name, WALK_DIR_FLAGS, Mode::empty()) {
        Ok(child_dir) => Ok(Some(child_dir)),
        Err(err) if is_fd_exhaustion(err) => Err(map_fd_exhaustion_error(err, child_rel)),
        Err(Errno::ELOOP | Errno::EMLINK | Errno::ENOTDIR) => {
            // A queued directory entry was concurrently swapped for a symbolic link or
            // non-directory before `openat(..., O_NOFOLLOW | O_DIRECTORY)`. Never descend;
            // refresh its reported kind via `fstatat(..., AT_SYMLINK_NOFOLLOW)` if still present.
            if let Some(updated_kind) = classify_entry_via_fstatat(parent_dir, child_name) {
                entries[entry_idx].kind = updated_kind;
            }
            tracing::debug!(
                path = %child_rel,
                "refusing to descend into concurrently swapped directory entry during ReadWorkspaceTree"
            );
            Ok(None)
        },
        Err(err) => {
            tracing::debug!(
                path = %child_rel,
                %err,
                "skipping unreadable subdirectory during ReadWorkspaceTree"
            );
            Ok(None)
        },
    }
}

/// Closes the shallowest cached [`Dir`] handles in `stack` (excluding `protected_idx`) until
/// `*open_dirs <= target_open_dirs`.
fn evict_oldest_open_dirs(
    stack: &mut [DirFrame],
    open_dirs: &mut usize,
    protected_idx: usize,
    target_open_dirs: usize,
) {
    if *open_dirs <= target_open_dirs {
        return;
    }
    for (idx, frame) in stack.iter_mut().enumerate() {
        if idx == protected_idx {
            continue;
        }
        if frame.dir.take().is_some() {
            *open_dirs = open_dirs.saturating_sub(1);
            if *open_dirs <= target_open_dirs {
                break;
            }
        }
    }
}

/// Reopens an evicted ancestor directory strictly from the pinned `root_fd` by walking each
/// segment with `O_NOFOLLOW | O_DIRECTORY`, holding at most two transient stepping descriptors.
fn reopen_dir_from_root(root_fd: &OwnedFd, rel_path: Option<&RelFilePath>) -> nix::Result<Dir> {
    let Some(rel_path) = rel_path else {
        return Dir::openat(root_fd, ".", WALK_DIR_FLAGS, Mode::empty());
    };

    let mut segments = rel_path.segments().peekable();
    let mut cur_fd: Option<OwnedFd> = None;
    while let Some(seg) = segments.next() {
        let parent_fd = cur_fd.as_ref().map_or(root_fd.as_fd(), AsFd::as_fd);
        if segments.peek().is_some() {
            let next_fd = openat(parent_fd, seg, DIR_NOFOLLOW_FLAGS, Mode::empty())?;
            cur_fd = Some(next_fd);
        } else {
            return Dir::openat(parent_fd, seg, WALK_DIR_FLAGS, Mode::empty());
        }
    }
    Dir::openat(root_fd, ".", WALK_DIR_FLAGS, Mode::empty())
}

const fn is_fd_exhaustion(err: Errno) -> bool {
    matches!(err, Errno::EMFILE | Errno::ENFILE)
}

fn map_fd_exhaustion_error(err: Errno, child_rel: &RelFilePath) -> RpcError {
    RpcError::new(
        RpcErrorCode::IoError,
        &format!("ReadWorkspaceTree exhausted file descriptors while opening '{child_rel}': {err}"),
    )
}

fn scan_dir_frame(
    mut dir: Dir,
    dir_rel: Option<&RelFilePath>,
    entries: &mut Vec<TreeEntry>,
    lower_bound_json_bytes: &mut usize,
    max_payload_bytes: usize,
    cancelled: &AtomicBool,
) -> Result<Option<DirFrame>, RpcError> {
    let mut pending_subdirs: Vec<(String, RelFilePath, usize)> = Vec::new();
    let mut unknown_names: Vec<String> = Vec::new();
    let mut unknown_lower_bound: usize = 0;

    for entry_res in dir.iter() {
        if cancelled.load(Ordering::Acquire) {
            return Ok(None);
        }

        let entry = match entry_res {
            Ok(entry) => entry,
            Err(err) => {
                if dir_rel.is_none() {
                    return Err(map_root_errno(err, "reading workspace root directory"));
                }
                tracing::debug!(
                    path = ?dir_rel,
                    %err,
                    "stopping read of unreadable subdirectory during ReadWorkspaceTree"
                );
                break;
            },
        };

        let Ok(name) = entry.file_name().to_str() else {
            tracing::debug!(
                parent = ?dir_rel,
                "skipping non-UTF-8 filename during ReadWorkspaceTree"
            );
            continue;
        };

        // Skip `.` / `..` directory links and omit `.git` directories and worktree `.git` files
        // everywhere in the workspace tree.
        if name == "." || name == ".." || name == ".git" {
            continue;
        }

        let kind = match entry.file_type() {
            Some(DirEntryType::Symlink) => Some(TreeEntryKind::Symlink),
            Some(DirEntryType::Directory) => Some(TreeEntryKind::Directory),
            Some(_) => Some(TreeEntryKind::File),
            None => None,
        };

        match kind {
            Some(kind) => {
                record_dir_entry(
                    dir_rel,
                    name,
                    kind,
                    entries,
                    &mut pending_subdirs,
                    lower_bound_json_bytes,
                    max_payload_bytes,
                )?;
            },
            None => {
                // `d_type == DT_UNKNOWN`: defer `fstatat` until `dir.iter()` releases `&mut dir`,
                // while still bounding deferred names against `max_payload_bytes`.
                unknown_lower_bound = unknown_lower_bound
                    .saturating_add(MIN_TREE_ENTRY_JSON_BYTES.saturating_add(name.len()));
                if lower_bound_json_bytes.saturating_add(unknown_lower_bound) > max_payload_bytes {
                    return Err(RpcError::new(
                        RpcErrorCode::IoError,
                        &format!(
                            "ReadWorkspaceTree response exceeds maximum frame payload length ({max_payload_bytes} bytes)"
                        ),
                    ));
                }
                unknown_names.push(name.to_owned());
            },
        }
    }

    for name in unknown_names {
        if cancelled.load(Ordering::Acquire) {
            return Ok(None);
        }
        let Some(kind) = classify_entry_via_fstatat(&dir, &name) else {
            continue;
        };
        record_dir_entry(
            dir_rel,
            &name,
            kind,
            entries,
            &mut pending_subdirs,
            lower_bound_json_bytes,
            max_payload_bytes,
        )?;
    }

    Ok(Some(DirFrame {
        dir: Some(dir),
        rel_path: dir_rel.cloned(),
        pending_subdirs,
    }))
}

fn record_dir_entry(
    dir_rel: Option<&RelFilePath>,
    name: &str,
    kind: TreeEntryKind,
    entries: &mut Vec<TreeEntry>,
    pending_subdirs: &mut Vec<(String, RelFilePath, usize)>,
    lower_bound_json_bytes: &mut usize,
    max_payload_bytes: usize,
) -> Result<(), RpcError> {
    let child_rel_raw = match dir_rel {
        Some(parent) => format!("{parent}/{name}"),
        None => name.to_owned(),
    };
    let Ok(rel_path) = RelFilePath::try_new(&child_rel_raw) else {
        return Ok(());
    };

    let entry_min_bytes = MIN_TREE_ENTRY_JSON_BYTES
        .saturating_add(rel_path.as_str().len())
        .saturating_add(usize::from(!entries.is_empty()));
    *lower_bound_json_bytes = lower_bound_json_bytes.saturating_add(entry_min_bytes);
    if *lower_bound_json_bytes > max_payload_bytes {
        return Err(RpcError::new(
            RpcErrorCode::IoError,
            &format!(
                "ReadWorkspaceTree response exceeds maximum frame payload length ({max_payload_bytes} bytes)"
            ),
        ));
    }

    let entry_idx = entries.len();
    if kind == TreeEntryKind::Directory {
        pending_subdirs.push((name.to_owned(), rel_path.clone(), entry_idx));
    }

    entries.push(TreeEntry {
        rel_path,
        kind,
        is_gitignored: false,
    });
    Ok(())
}

fn classify_entry_via_fstatat(dir: &Dir, name: &str) -> Option<TreeEntryKind> {
    let st = fstatat(dir, name, AtFlags::AT_SYMLINK_NOFOLLOW).ok()?;
    let file_type = SFlag::from_bits_truncate(st.st_mode) & SFlag::S_IFMT;
    if file_type == SFlag::S_IFLNK {
        Some(TreeEntryKind::Symlink)
    } else if file_type == SFlag::S_IFDIR {
        Some(TreeEntryKind::Directory)
    } else {
        Some(TreeEntryKind::File)
    }
}

fn map_root_errno(err: Errno, action: &str) -> RpcError {
    let code = match err {
        Errno::ENOENT => RpcErrorCode::NotFound,
        Errno::EACCES | Errno::EPERM => RpcErrorCode::PermissionDenied,
        Errno::ENOTDIR => RpcErrorCode::NotADirectory,
        Errno::ELOOP | Errno::EMLINK => RpcErrorCode::InvalidPath,
        _ => RpcErrorCode::IoError,
    };
    RpcError::new(code, &format!("{action}: {err}"))
}

async fn query_git_ignored_paths(
    workspace_dir: &Path,
    entries: &[TreeEntry],
    git_env: &GitEnv,
    timeout: Duration,
) -> Result<BTreeSet<RelFilePath>, RpcError> {
    let mut stdin_buf = Vec::new();
    for entry in entries {
        stdin_buf.extend_from_slice(entry.rel_path.as_str().as_bytes());
        stdin_buf.push(0);
    }

    let output = run_git_command(
        workspace_dir,
        &["check-ignore", "--stdin", "-z"],
        Some(&stdin_buf),
        git_env,
        timeout,
        MAX_CHECK_IGNORE_STDOUT_BYTES,
    )
    .await
    .map_err(|err| {
        RpcError::new(
            RpcErrorCode::IoError,
            &format!("running git check-ignore failed: {err}"),
        )
    })?;

    // `git check-ignore` exits `0` when >= 1 path is ignored, `1` when zero paths are ignored,
    // and `128` on fatal errors.
    match output.status.code() {
        Some(0 | 1) => parse_check_ignore_z(&output.stdout).map_err(|err| {
            RpcError::new(
                RpcErrorCode::IoError,
                &format!("parsing git check-ignore output failed: {err}"),
            )
        }),
        _ => {
            let stderr = String::from_utf8_lossy(&output.stderr);
            Err(RpcError::new(
                RpcErrorCode::IoError,
                &format!(
                    "git check-ignore exited with status {:?}: {}",
                    output.status.code(),
                    stderr.trim()
                ),
            ))
        },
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

fn ensure_tree_response_fits_frame(
    tree: WorkspaceTree,
    max_payload_bytes: usize,
) -> Result<WorkspaceTree, RpcError> {
    let envelope = ServerControl::Response {
        id: RequestId::new(u64::MAX),
        result: Ok(ResponseBody::WorkspaceTree(tree)),
    };
    let mut counter = ByteCounter(0);
    serde_json::to_writer(&mut counter, &envelope).map_err(|err| {
        RpcError::new(
            RpcErrorCode::IoError,
            &format!("failed to measure ReadWorkspaceTree response size: {err}"),
        )
    })?;
    if counter.0 > max_payload_bytes {
        return Err(RpcError::new(
            RpcErrorCode::IoError,
            &format!(
                "ReadWorkspaceTree response ({} bytes) exceeds maximum frame payload length ({max_payload_bytes} bytes)",
                counter.0
            ),
        ));
    }
    match envelope {
        ServerControl::Response {
            result: Ok(ResponseBody::WorkspaceTree(tree)),
            ..
        } => Ok(tree),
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
        std::{
            os::unix::fs::symlink,
            path::PathBuf,
            sync::atomic::{AtomicU64, AtomicUsize, Ordering},
        },
        tokio::sync::oneshot,
    };

    static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

    fn make_test_root(label: &str) -> Result<PathBuf, Box<dyn core::error::Error>> {
        let id = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
        let root = PathBuf::from(format!(
            "/tmp/atc-treeops-{label}-{}-{id}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root)?;
        Ok(root)
    }

    #[test]
    fn mark_gitignored_entries_marks_exact_ignored_paths_without_clobbering_tracked_children()
    -> Result<(), Box<dyn core::error::Error>> {
        let mut entries = vec![
            TreeEntry {
                rel_path: RelFilePath::try_new("dist")?,
                kind: TreeEntryKind::Directory,
                is_gitignored: false,
            },
            TreeEntry {
                rel_path: RelFilePath::try_new("dist/nested/app.js")?,
                kind: TreeEntryKind::File,
                is_gitignored: false,
            },
            TreeEntry {
                rel_path: RelFilePath::try_new("dist/tracked_keep.txt")?,
                kind: TreeEntryKind::File,
                is_gitignored: false,
            },
            TreeEntry {
                rel_path: RelFilePath::try_new("src/lib.rs")?,
                kind: TreeEntryKind::File,
                is_gitignored: false,
            },
        ];
        let ignored = BTreeSet::from([
            RelFilePath::try_new("dist")?,
            RelFilePath::try_new("dist/nested/app.js")?,
        ]);
        mark_gitignored_entries(&mut entries, &ignored);
        assert!(entries[0].is_gitignored);
        assert!(entries[1].is_gitignored);
        assert!(!entries[2].is_gitignored);
        assert!(!entries[3].is_gitignored);
        Ok(())
    }

    #[tokio::test]
    async fn read_workspace_tree_handles_symlink_loops_omits_dot_git_and_enforces_budget()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = make_test_root("walk")?;
        let ws_dir = root.join("ws");
        fs::create_dir_all(ws_dir.join("src"))?;
        fs::create_dir_all(ws_dir.join(".git/objects"))?;
        fs::write(ws_dir.join(".git/HEAD"), "ref: refs/heads/main\n")?;
        fs::write(ws_dir.join("src/main.rs"), "fn main() {}\n")?;
        // Directory symlink loop must NOT cause infinite recursion.
        symlink(&ws_dir, ws_dir.join("src/loop_to_root"))?;

        let ws_canon =
            CanonicalWorkspacePath::try_new(fs::canonicalize(&ws_dir)?.to_str().ok_or("utf8")?)?;
        let env = GitEnv {
            disable_system_config: true,
            ..GitEnv::default()
        };

        let tree = read_workspace_tree(&ws_canon, &env, Duration::from_secs(5))
            .await
            .map_err(|err| format!("read_workspace_tree failed: {err:?}"))?;
        assert_eq!(tree.entries, vec![
            TreeEntry {
                rel_path: RelFilePath::try_new("src")?,
                kind: TreeEntryKind::Directory,
                is_gitignored: false,
            },
            TreeEntry {
                rel_path: RelFilePath::try_new("src/loop_to_root")?,
                kind: TreeEntryKind::Symlink,
                is_gitignored: false,
            },
            TreeEntry {
                rel_path: RelFilePath::try_new("src/main.rs")?,
                kind: TreeEntryKind::File,
                is_gitignored: false,
            },
        ]);

        // Tight payload budget fails cleanly with `IoError`.
        let err = read_workspace_tree_cancellable_with_options(
            &ws_canon,
            &env,
            Duration::from_secs(5),
            64,
            MAX_OPEN_WALK_DIRS,
            core::future::pending(),
            |_, _| {},
        )
        .await
        .expect_err("tight payload budget must reject");
        assert_eq!(err.code, RpcErrorCode::IoError);

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[tokio::test]
    async fn read_workspace_tree_refuses_concurrent_directory_to_symlink_swap()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = make_test_root("swap")?;
        let outside_dir = root.join("outside");
        let ws_dir = root.join("ws");
        fs::create_dir_all(&outside_dir)?;
        fs::write(outside_dir.join("secret.txt"), "top secret\n")?;
        fs::create_dir_all(ws_dir.join("sub"))?;
        fs::write(ws_dir.join("sub/inside.txt"), "workspace file\n")?;
        fs::write(ws_dir.join("keep.txt"), "keep\n")?;

        let ws_canon =
            CanonicalWorkspacePath::try_new(fs::canonicalize(&ws_dir)?.to_str().ok_or("utf8")?)?;
        let ws_dir_for_hook = fs::canonicalize(&ws_dir)?;
        let outside_for_hook = fs::canonicalize(&outside_dir)?;
        let env = GitEnv {
            disable_system_config: true,
            ..GitEnv::default()
        };

        let swapped = Arc::new(AtomicBool::new(false));
        let swapped_for_hook = Arc::clone(&swapped);

        let tree = read_workspace_tree_cancellable_with_options(
            &ws_canon,
            &env,
            Duration::from_secs(5),
            MAX_FRAME_PAYLOAD_LEN,
            MAX_OPEN_WALK_DIRS,
            core::future::pending(),
            move |child_rel, _| {
                if child_rel.as_str() == "sub" {
                    let sub_path = ws_dir_for_hook.join("sub");
                    fs::remove_dir_all(&sub_path).expect("remove queued sub dir");
                    symlink(&outside_for_hook, &sub_path).expect("replace sub with outside link");
                    swapped_for_hook.store(true, Ordering::Release);
                }
            },
        )
        .await
        .map_err(|err| format!("read_workspace_tree failed: {err:?}"))?
        .ok_or("expected non-cancelled tree")?;

        assert!(swapped.load(Ordering::Acquire));
        assert!(
            !tree
                .entries
                .iter()
                .any(|entry| entry.rel_path.as_str().contains("secret.txt")),
            "outside filename leaked through concurrently swapped symlink: {:?}",
            tree.entries
        );
        assert_eq!(tree.entries, vec![
            TreeEntry {
                rel_path: RelFilePath::try_new("keep.txt")?,
                kind: TreeEntryKind::File,
                is_gitignored: false,
            },
            TreeEntry {
                rel_path: RelFilePath::try_new("sub")?,
                kind: TreeEntryKind::Symlink,
                is_gitignored: false,
            },
        ]);

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn walk_bounds_open_dirs_across_deep_branching_tree_without_dropping_entries()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = make_test_root("deep")?;
        let ws_dir = root.join("ws");
        fs::create_dir_all(&ws_dir)?;

        // Build a 32-level branching tree where every level has both a nested chain (`d`) and a
        // sibling directory (`s/leaf.txt`), forcing repeated ancestor FD eviction and reopen when
        // `max_open_dirs = 2`.
        let depth: usize = 32;
        let mut cursor = ws_dir.clone();
        let mut expected_paths = BTreeSet::new();
        let mut rel_prefix = String::new();
        for _ in 0..depth {
            let sibling_dir = cursor.join("s");
            fs::create_dir_all(&sibling_dir)?;
            fs::write(sibling_dir.join("leaf.txt"), "ok\n")?;
            let next_dir = cursor.join("d");
            fs::create_dir_all(&next_dir)?;

            let s_rel = if rel_prefix.is_empty() {
                "s".to_owned()
            } else {
                format!("{rel_prefix}/s")
            };
            let leaf_rel = format!("{s_rel}/leaf.txt");
            let d_rel = if rel_prefix.is_empty() {
                "d".to_owned()
            } else {
                format!("{rel_prefix}/d")
            };
            expected_paths.insert(s_rel);
            expected_paths.insert(leaf_rel);
            expected_paths.insert(d_rel.clone());

            rel_prefix = d_rel;
            cursor = next_dir;
        }
        fs::write(cursor.join("bottom.txt"), "bottom\n")?;
        expected_paths.insert(format!("{rel_prefix}/bottom.txt"));

        let ws_canon =
            CanonicalWorkspacePath::try_new(fs::canonicalize(&ws_dir)?.to_str().ok_or("utf8")?)?;
        let cancelled = AtomicBool::new(false);
        let WalkOutcome::Entries {
            entries,
            peak_open_dirs,
        } = walk_workspace_entries_with_options(
            &ws_canon,
            MAX_FRAME_PAYLOAD_LEN,
            2,
            &cancelled,
            |_, _| {},
        )
        .map_err(|err| format!("deep walk failed: {err:?}"))?
        else {
            return Err("unexpected cancellation".into());
        };

        assert!(
            peak_open_dirs <= 2,
            "expected peak_open_dirs <= 2, observed {peak_open_dirs}"
        );
        let actual_paths: BTreeSet<String> = entries
            .iter()
            .map(|entry| entry.rel_path.as_str().to_owned())
            .collect();
        assert_eq!(actual_paths, expected_paths);

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn walk_refuses_evicted_ancestor_swapped_to_symlink_on_reopen()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = make_test_root("evict-swap")?;
        let outside_dir = root.join("outside");
        let ws_dir = root.join("ws");
        fs::create_dir_all(outside_dir.join("branch1/inner"))?;
        fs::create_dir_all(outside_dir.join("branch2/inner"))?;
        fs::write(outside_dir.join("branch1/inner/secret.txt"), "secret1\n")?;
        fs::write(outside_dir.join("branch2/inner/secret.txt"), "secret2\n")?;
        fs::write(outside_dir.join("secret.txt"), "secret\n")?;

        fs::create_dir_all(ws_dir.join("a/branch1/inner"))?;
        fs::create_dir_all(ws_dir.join("a/branch2/inner"))?;
        fs::write(ws_dir.join("a/branch1/inner/ok1.txt"), "ok1\n")?;
        fs::write(ws_dir.join("a/branch2/inner/ok2.txt"), "ok2\n")?;

        let ws_canon =
            CanonicalWorkspacePath::try_new(fs::canonicalize(&ws_dir)?.to_str().ok_or("utf8")?)?;
        let ws_dir_canon = fs::canonicalize(&ws_dir)?;
        let outside_canon = fs::canonicalize(&outside_dir)?;
        let swapped = AtomicBool::new(false);
        let cancelled = AtomicBool::new(false);

        let WalkOutcome::Entries {
            entries,
            peak_open_dirs,
        } = walk_workspace_entries_with_options(
            &ws_canon,
            MAX_FRAME_PAYLOAD_LEN,
            1,
            &cancelled,
            |child_rel, _| {
                // While descending into the first branch's `inner` directory, `a`'s descriptor has
                // been evicted (`max_open_dirs = 1`). Swap `a` with a symlink to `outside` so that
                // backtracking to reopen `a` for the sibling branch must reject the symlink.
                if child_rel.as_str().ends_with("/inner") && !swapped.swap(true, Ordering::AcqRel) {
                    let a_path = ws_dir_canon.join("a");
                    fs::remove_dir_all(&a_path).expect("remove a");
                    symlink(&outside_canon, &a_path).expect("replace a with outside link");
                }
            },
        )
        .map_err(|err| format!("evict-swap walk failed: {err:?}"))?
        else {
            return Err("unexpected cancellation".into());
        };

        assert!(swapped.load(Ordering::Acquire));
        assert!(peak_open_dirs <= 1);
        assert!(
            !entries
                .iter()
                .any(|entry| entry.rel_path.as_str().contains("secret")),
            "outside filename leaked when reopening evicted ancestor: {entries:?}"
        );

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn fd_exhaustion_errnos_map_to_io_error() -> Result<(), Box<dyn core::error::Error>> {
        let rel = RelFilePath::try_new("a/b")?;
        assert!(is_fd_exhaustion(Errno::EMFILE));
        assert!(is_fd_exhaustion(Errno::ENFILE));
        assert!(!is_fd_exhaustion(Errno::EACCES));
        assert!(!is_fd_exhaustion(Errno::ENOENT));
        assert_eq!(
            map_fd_exhaustion_error(Errno::EMFILE, &rel).code,
            RpcErrorCode::IoError
        );
        assert_eq!(
            map_fd_exhaustion_error(Errno::ENFILE, &rel).code,
            RpcErrorCode::IoError
        );
        Ok(())
    }

    #[tokio::test]
    async fn read_workspace_tree_cancellable_waits_for_blocking_walk_exit_on_abort()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = make_test_root("cancel")?;
        let ws_dir = root.join("ws");
        fs::create_dir_all(ws_dir.join("dir_a"))?;
        fs::create_dir_all(ws_dir.join("dir_b"))?;
        fs::write(ws_dir.join("dir_a/a.txt"), "a\n")?;
        fs::write(ws_dir.join("dir_b/b.txt"), "b\n")?;

        let ws_canon =
            CanonicalWorkspacePath::try_new(fs::canonicalize(&ws_dir)?.to_str().ok_or("utf8")?)?;
        let env = GitEnv {
            disable_system_config: true,
            ..GitEnv::default()
        };

        let (entered_tx, entered_rx) = oneshot::channel::<()>();
        let mut entered_tx = Some(entered_tx);
        let (abort_tx, abort_rx) = oneshot::channel::<()>();
        let walk_exited = Arc::new(AtomicBool::new(false));
        let walk_exited_for_hook = Arc::clone(&walk_exited);
        let hook_calls = Arc::new(AtomicUsize::new(0));
        let hook_calls_for_hook = Arc::clone(&hook_calls);

        let tree_task = tokio::spawn(async move {
            read_workspace_tree_cancellable_with_options(
                &ws_canon,
                &env,
                Duration::from_secs(5),
                MAX_FRAME_PAYLOAD_LEN,
                MAX_OPEN_WALK_DIRS,
                async move {
                    let _ = abort_rx.await;
                },
                move |_, cancelled| {
                    hook_calls_for_hook.fetch_add(1, Ordering::Relaxed);
                    if let Some(tx) = entered_tx.take() {
                        let _ = tx.send(());
                    }
                    // Wait until cooperative cancellation is signaled, then sleep briefly before
                    // marking exit so we prove the async caller waits for the blocking thread.
                    let deadline = std::time::Instant::now() + Duration::from_secs(5);
                    while !cancelled.load(Ordering::Acquire) && std::time::Instant::now() < deadline
                    {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    assert!(
                        cancelled.load(Ordering::Acquire),
                        "expected cooperative cancellation flag to be set"
                    );
                    std::thread::sleep(Duration::from_millis(25));
                    walk_exited_for_hook.store(true, Ordering::Release);
                },
            )
            .await
        });

        entered_rx.await?;
        let _ = abort_tx.send(());
        let outcome = tree_task
            .await?
            .map_err(|err| format!("read_workspace_tree_cancellable failed: {err:?}"))?;
        assert!(outcome.is_none(), "expected Ok(None) on abort");
        assert!(
            walk_exited.load(Ordering::Acquire),
            "read_workspace_tree_cancellable returned before blocking walk exited"
        );
        assert_eq!(
            hook_calls.load(Ordering::Relaxed),
            1,
            "walk must stop without descending into remaining subdirectories after cancellation"
        );

        fs::remove_dir_all(&root)?;
        Ok(())
    }
}
