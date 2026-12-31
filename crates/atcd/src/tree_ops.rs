use {
    crate::{
        git_ops::{GitEnv, GitExecError, probe_git_context, run_git_command},
        git_parse::parse_check_ignore_z,
        store::CanonicalWorkspacePath,
    },
    atc_protocol::{
        MAX_FRAME_PAYLOAD_LEN, RelFilePath, RequestId, ResponseBody, RpcError, RpcErrorCode,
        ServerControl, TreeEntry, TreeEntryKind, WorkspaceTree,
    },
    core::time::Duration,
    std::{
        collections::BTreeSet,
        fs,
        io::{self, ErrorKind},
        path::{Path, PathBuf},
    },
};

/// Minimum serialized JSON byte length of one [`TreeEntry`] excluding `rel_path` bytes:
/// `{"rel_path":"","kind":"file","is_gitignored":true}` (`50` bytes).
const MIN_TREE_ENTRY_JSON_BYTES: usize = 50;

/// Maximum stdout bytes captured from `git check-ignore --stdin -z` (`16` mebibytes).
const MAX_CHECK_IGNORE_STDOUT_BYTES: usize = MAX_FRAME_PAYLOAD_LEN;

/// Walks `workspace_canon`, omitting `.git`, never following directory symbolic links (emitting
/// symlinks as [`TreeEntryKind::Symlink`]), and marking entries matched by `.gitignore`,
/// `.git/info/exclude`, worktree common excludes, and global gitignore with
/// `is_gitignored: true` without hiding any gitignored entries (`docs/spec.md` Section `5.4.4`).
pub async fn read_workspace_tree(
    workspace_canon: &CanonicalWorkspacePath,
    git_env: &GitEnv,
    git_timeout: Duration,
) -> Result<WorkspaceTree, RpcError> {
    read_workspace_tree_with_max_payload(
        workspace_canon,
        git_env,
        git_timeout,
        MAX_FRAME_PAYLOAD_LEN,
    )
    .await
}

async fn read_workspace_tree_with_max_payload(
    workspace_canon: &CanonicalWorkspacePath,
    git_env: &GitEnv,
    git_timeout: Duration,
    max_payload_bytes: usize,
) -> Result<WorkspaceTree, RpcError> {
    let root_for_walk = workspace_canon.clone();
    let mut entries = tokio::task::spawn_blocking(move || {
        walk_workspace_entries(&root_for_walk, max_payload_bytes)
    })
    .await
    .map_err(|err| {
        RpcError::new(
            RpcErrorCode::IoError,
            &format!("ReadWorkspaceTree walk task failed: {err}"),
        )
    })??;

    if !entries.is_empty() {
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
            let ignored =
                query_git_ignored_paths(workspace_canon.as_path(), &entries, git_env, git_timeout)
                    .await?;
            mark_gitignored_entries(&mut entries, &ignored);
        }
    }

    ensure_tree_response_fits_frame(WorkspaceTree { entries }, max_payload_bytes)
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

fn walk_workspace_entries(
    workspace_canon: &CanonicalWorkspacePath,
    max_payload_bytes: usize,
) -> Result<Vec<TreeEntry>, RpcError> {
    let root_canon = fs::canonicalize(workspace_canon.as_path()).map_err(|err| {
        let code = match err.kind() {
            ErrorKind::NotFound => RpcErrorCode::NotFound,
            ErrorKind::PermissionDenied => RpcErrorCode::PermissionDenied,
            ErrorKind::NotADirectory => RpcErrorCode::NotADirectory,
            _ => RpcErrorCode::IoError,
        };
        RpcError::new(code, &format!("resolving workspace root: {err}"))
    })?;
    if !root_canon.is_dir() {
        return Err(RpcError::new(
            RpcErrorCode::NotADirectory,
            "workspace root is not a directory",
        ));
    }

    let mut entries: Vec<TreeEntry> = Vec::new();
    let mut lower_bound_json_bytes: usize = 0;
    let mut stack: Vec<(PathBuf, Option<RelFilePath>)> = vec![(root_canon, None)];

    while let Some((dir_path, dir_rel)) = stack.pop() {
        let read_dir = match fs::read_dir(&dir_path) {
            Ok(rd) => rd,
            Err(err) => {
                if dir_rel.is_none() {
                    let code = if err.kind() == ErrorKind::PermissionDenied {
                        RpcErrorCode::PermissionDenied
                    } else {
                        RpcErrorCode::IoError
                    };
                    return Err(RpcError::new(
                        code,
                        &format!("reading workspace root directory: {err}"),
                    ));
                }
                tracing::debug!(
                    path = %dir_path.display(),
                    %err,
                    "skipping unreadable subdirectory during ReadWorkspaceTree"
                );
                continue;
            },
        };

        for entry_res in read_dir {
            let Ok(dir_entry) = entry_res else {
                continue;
            };
            let os_name = dir_entry.file_name();
            let Some(name) = os_name.to_str() else {
                tracing::debug!(
                    parent = %dir_path.display(),
                    "skipping non-UTF-8 filename during ReadWorkspaceTree"
                );
                continue;
            };

            // Omit `.git` directories and worktree `.git` files everywhere in the workspace tree.
            if name == ".git" {
                continue;
            }

            let Ok(file_type) = dir_entry.file_type() else {
                continue;
            };
            let kind = if file_type.is_symlink() {
                TreeEntryKind::Symlink
            } else if file_type.is_dir() {
                TreeEntryKind::Directory
            } else {
                TreeEntryKind::File
            };

            let child_rel_raw = match &dir_rel {
                Some(parent) => format!("{parent}/{name}"),
                None => name.to_owned(),
            };
            let Ok(rel_path) = RelFilePath::try_new(&child_rel_raw) else {
                continue;
            };

            let entry_min_bytes = MIN_TREE_ENTRY_JSON_BYTES
                .saturating_add(rel_path.as_str().len())
                .saturating_add(usize::from(!entries.is_empty()));
            lower_bound_json_bytes = lower_bound_json_bytes.saturating_add(entry_min_bytes);
            if lower_bound_json_bytes > max_payload_bytes {
                return Err(RpcError::new(
                    RpcErrorCode::IoError,
                    &format!(
                        "ReadWorkspaceTree response exceeds maximum frame payload length ({max_payload_bytes} bytes)"
                    ),
                ));
            }

            if kind == TreeEntryKind::Directory {
                stack.push((dir_path.join(name), Some(rel_path.clone())));
            }

            entries.push(TreeEntry {
                rel_path,
                kind,
                is_gitignored: false,
            });
        }
    }

    entries.sort_by(|lhs, rhs| lhs.rel_path.cmp(&rhs.rel_path));
    Ok(entries)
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
            sync::atomic::{AtomicU64, Ordering},
        },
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
        let err = read_workspace_tree_with_max_payload(&ws_canon, &env, Duration::from_secs(5), 64)
            .await
            .expect_err("tight payload budget must reject");
        assert_eq!(err.code, RpcErrorCode::IoError);

        fs::remove_dir_all(&root)?;
        Ok(())
    }
}
