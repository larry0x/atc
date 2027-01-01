use {
    atc_protocol::RelFilePath,
    core::time::Duration,
    std::{
        collections::BTreeSet,
        path::{Component, Path, PathBuf},
        time::Instant,
    },
};

/// Default trailing debounce window for coalescing filesystem event bursts (`100` milliseconds,
/// `docs/spec.md` Section `5.4.4`).
pub const DEFAULT_DEBOUNCE_WINDOW: Duration = Duration::from_millis(100);

/// Default maximum latency ceiling preventing starvation under sustained write storms (`500`
/// milliseconds).
pub const DEFAULT_MAX_LATENCY: Duration = Duration::from_millis(500);

/// Default maximum distinct [`RelFilePath`] entries retained in one coalesced batch.
pub const DEFAULT_MAX_BATCH_PATHS: usize = 4_096;

/// Default maximum summed UTF-8 byte length of [`RelFilePath`] entries retained in one coalesced
/// batch (`1` mebibyte), keeping serialized `WorkspaceFilesChanged` control frames well within
/// `MAX_FRAME_PAYLOAD_LEN`.
pub const DEFAULT_MAX_BATCH_PATH_BYTES: usize = 1_048_576;

/// Canonical directory targets watched for one open workspace.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WatchTargets {
    /// Canonical workspace root directory.
    pub workspace_root: PathBuf,
    /// Optional canonical `.git` directory for this working tree (`HEAD`, `index`), whether
    /// located at `<workspace_root>/.git` or externally (linked Git worktrees and subdirectory
    /// workspaces).
    pub git_dir: Option<PathBuf>,
    /// Optional canonical shared Git common directory (`refs/`, `packed-refs`, `info/exclude`).
    pub git_common_dir: Option<PathBuf>,
}

impl WatchTargets {
    pub fn new(
        workspace_root: PathBuf,
        git_dir: Option<PathBuf>,
        git_common_dir: Option<PathBuf>,
    ) -> Self {
        Self {
            workspace_root,
            git_dir,
            git_common_dir,
        }
    }
}

/// Platform-neutral classification of a raw filesystem watcher event kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RawWatchEventKind {
    /// File or directory created, modified, renamed, or removed.
    Mutation,
    /// Read-only access event (for example `IN_ACCESS`, `IN_OPEN`, `IN_CLOSE_NOWRITE`).
    Access,
    /// Catch-all or metadata event that may reflect a mutation.
    Other,
}

/// One raw filesystem watcher notification fed into [`WorkspaceWatchCoalescer`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RawWatchEvent {
    /// Path-level notification carrying zero or more OS paths and an optional rescan hint.
    Paths {
        kind: RawWatchEventKind,
        paths: Vec<PathBuf>,
        need_rescan: bool,
    },
    /// Watcher queue overflow or backend rescan signal (`IN_Q_OVERFLOW`, FSEvents drop flag, or
    /// bounded callback-channel overflow).
    Overflow,
}

/// Classification of one filesystem path relative to [`WatchTargets`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PathClassification {
    /// Normal workspace file or directory path strictly outside any `.git` directory.
    WorkspacePath(RelFilePath),
    /// Relevant Git metadata mutation (`.git`, `index`, `HEAD`, `refs/**`, `packed-refs`,
    /// `info/exclude`, `config`, merge/rebase state heads).
    GitMetadata,
    /// Ignored path (outside watched roots, workspace root itself, noisy `.git/objects/**` /
    /// `.git/logs/**` / `*.lock`, or invalid relative path).
    Ignored,
}

/// Coalesced output batch ready to emit as `DaemonEvent::WorkspaceFilesChanged`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoalescedWorkspaceBatch {
    /// Sorted, deduplicated workspace-relative paths mutated in this batch (never containing `.git`
    /// segments and bounded by [`WatchCoalescerConfig`]).
    pub changed_paths: Vec<RelFilePath>,
    /// `true` whenever relevant Git metadata changed, a watcher rescan/overflow occurred, or the
    /// per-batch path cap was exceeded.
    pub git_changed: bool,
}

/// Tuning parameters for [`WorkspaceWatchCoalescer`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WatchCoalescerConfig {
    pub debounce_window: Duration,
    pub max_latency: Duration,
    pub max_batch_paths: usize,
    pub max_batch_path_bytes: usize,
}

impl Default for WatchCoalescerConfig {
    fn default() -> Self {
        Self {
            debounce_window: DEFAULT_DEBOUNCE_WINDOW,
            max_latency: DEFAULT_MAX_LATENCY,
            max_batch_paths: DEFAULT_MAX_BATCH_PATHS,
            max_batch_path_bytes: DEFAULT_MAX_BATCH_PATH_BYTES,
        }
    }
}

/// Pure classifier mapping a raw OS filesystem path against `targets` into
/// [`PathClassification::WorkspacePath`], [`PathClassification::GitMetadata`], or
/// [`PathClassification::Ignored`].
///
/// Invariants:
/// - Never performs filesystem I/O.
/// - No path equal to `.git` or containing a `.git` component ever returns
///   [`PathClassification::WorkspacePath`].
/// - External `git_dir` and `git_common_dir` paths (for linked Git worktrees and subdirectory
///   workspaces) classify relevant metadata mutations as [`PathClassification::GitMetadata`] while
///   ignoring noisy `objects/**`, `logs/**`, `hooks/**`, sibling `worktrees/**`, and `*.lock`
///   files.
pub fn classify_watch_path(targets: &WatchTargets, raw_path: &Path) -> PathClassification {
    // 1. Check working-tree `git_dir` first (e.g., `/repo/.git`, `/repo/meta` for
    //    `--separate-git-dir` inside a workspace, or `/repo/.git/worktrees/<name>` for linked
    //    worktrees). A prefix match here is authoritative for both relevant (`GitMetadata`) and
    //    noisy (`Ignored`) Git internals so paths under an in-workspace separate `git_dir` never
    //    fall through into `WorkspacePath`.
    if let Some(git_dir) = &targets.git_dir
        && let Ok(rel) = raw_path.strip_prefix(git_dir)
    {
        return match collect_normal_utf8_segments(rel) {
            Some(segments) if is_relevant_git_subpath(&segments) => PathClassification::GitMetadata,
            _ => PathClassification::Ignored,
        };
    }

    // 2. Check shared `git_common_dir` (e.g., `/repo/.git` for linked worktrees sharing `refs/`,
    //    `packed-refs`, `info/exclude`, `config`, `shallow`). Checked after `git_dir` so
    //    per-worktree `index`/`HEAD` match step 1 even when `git_dir` resides inside
    //    `git_common_dir`, while main-worktree private `index`/`HEAD`, sibling `worktrees/**`,
    //    and noisy `objects/**` / `logs/**` return `Ignored` authoritatively without falling
    //    through into `WorkspacePath`.
    if let Some(common_dir) = &targets.git_common_dir
        && let Ok(rel) = raw_path.strip_prefix(common_dir)
    {
        return match collect_normal_utf8_segments(rel) {
            Some(segments) if is_relevant_git_common_subpath(&segments) => {
                PathClassification::GitMetadata
            },
            _ => PathClassification::Ignored,
        };
    }

    // 3. Check workspace-relative path (handles normal workspace files, `.git` creation/removal
    //    during `git init` before `targets.git_dir` is populated, and nested `.git` directories).
    if let Ok(rel) = raw_path.strip_prefix(&targets.workspace_root) {
        let Some(segments) = collect_normal_utf8_segments(rel) else {
            return PathClassification::Ignored;
        };
        if segments.is_empty() {
            // Event on workspace root directory itself cannot be represented as a `RelFilePath`.
            return PathClassification::Ignored;
        }
        if let Some(git_idx) = segments.iter().position(|seg| *seg == ".git") {
            let tail = &segments[git_idx + 1..];
            return if is_relevant_git_subpath(tail) {
                PathClassification::GitMetadata
            } else {
                PathClassification::Ignored
            };
        }

        let joined = segments.join("/");
        return match RelFilePath::try_new(&joined) {
            Ok(rel_path) => PathClassification::WorkspacePath(rel_path),
            Err(_) => PathClassification::Ignored,
        };
    }

    PathClassification::Ignored
}

fn collect_normal_utf8_segments(rel: &Path) -> Option<Vec<&str>> {
    let mut segments = Vec::new();
    for comp in rel.components() {
        match comp {
            Component::CurDir => continue,
            Component::Normal(os_seg) => {
                segments.push(os_seg.to_str()?);
            },
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => return None,
        }
    }
    Some(segments)
}

/// Returns `true` when `segments` inside a `.git` / `git_dir` / `git_common_dir` root identifies
/// relevant Git metadata rather than noisy internal storage or transient lock files.
fn is_relevant_git_subpath(segments: &[&str]) -> bool {
    // Creation or removal of `.git` itself (`git init` or `rm -rf .git`).
    if segments.is_empty() {
        return true;
    }

    // Ignore transient Git lock files (`index.lock`, `HEAD.lock`, `refs/heads/main.lock`, etc.).
    // Git forbids ref names ending in `.lock`.
    if segments.last().is_some_and(|leaf| leaf.ends_with(".lock")) {
        return false;
    }

    match segments {
        ["index"]
        | ["HEAD"]
        | ["packed-refs"]
        | ["config"]
        | ["shallow"]
        | ["commondir"]
        | ["MERGE_HEAD"]
        | ["REBASE_HEAD"]
        | ["CHERRY_PICK_HEAD"]
        | ["REVERT_HEAD"]
        | ["BISECT_LOG"] => true,
        ["refs", ..] => true,
        ["info", "exclude"] => true,
        ["rebase-merge", ..] | ["rebase-apply", ..] => true,
        // Explicitly ignore high-churn internals (`objects/**`, `logs/**`, `hooks/**`,
        // `worktrees/**`, `modules/**`, `rr-cache/**`, etc.).
        _ => false,
    }
}

/// Returns `true` when `segments` inside a shared `git_common_dir` identifies repository-wide
/// shared metadata affecting linked worktrees (`refs/**`, `packed-refs`, `info/exclude`, `config`,
/// `shallow`, or removal of the common directory itself), excluding main-worktree-only `index` /
/// `HEAD` and sibling `worktrees/<other>/**`.
fn is_relevant_git_common_subpath(segments: &[&str]) -> bool {
    if segments.is_empty() {
        return true;
    }
    if segments.last().is_some_and(|leaf| leaf.ends_with(".lock")) {
        return false;
    }
    matches!(
        segments,
        ["packed-refs"] | ["config"] | ["shallow"] | ["refs", ..] | ["info", "exclude"]
    )
}

#[derive(Debug)]
struct PendingBatch {
    first_event_at: Instant,
    last_event_at: Instant,
    changed_paths: BTreeSet<RelFilePath>,
    total_path_bytes: usize,
    git_changed: bool,
}

/// Pure per-workspace filesystem event debouncer and coalescer state machine.
///
/// Coalesces bursts over `debounce_window` (default `100` ms) while enforcing a hard
/// `max_latency` ceiling (default `500` ms) from the first event in each pending batch:
///
/// $$t_{\text{flush}} = \min\!\big(t_{\text{last}} + W_{\text{debounce}},\; t_{\text{first}} + W_{\text{max}}\big).$$
#[derive(Debug)]
pub struct WorkspaceWatchCoalescer {
    targets: WatchTargets,
    config: WatchCoalescerConfig,
    pending: Option<PendingBatch>,
}

impl WorkspaceWatchCoalescer {
    pub fn new(targets: WatchTargets, config: WatchCoalescerConfig) -> Self {
        Self {
            targets,
            config,
            pending: None,
        }
    }

    pub fn targets(&self) -> &WatchTargets {
        &self.targets
    }

    /// Updates watched targets (for example, attaching `git_dir` / `git_common_dir` after
    /// `git init` runs inside an already-open workspace) without disturbing any pending batch.
    pub fn set_targets(&mut self, targets: WatchTargets) {
        self.targets = targets;
    }

    pub fn has_pending(&self) -> bool {
        self.pending.is_some()
    }

    /// Returns the next deadline at which [`Self::flush_if_ready`] will emit the pending batch, or
    /// `None` when idle.
    pub fn next_deadline(&self) -> Option<Instant> {
        self.pending.as_ref().map(|batch| {
            let trailing = batch.last_event_at + self.config.debounce_window;
            let ceiling = batch.first_event_at + self.config.max_latency;
            trailing.min(ceiling)
        })
    }

    /// Ingests one raw filesystem watcher event observed at `now`.
    ///
    /// Returns `true` if the event modified or initiated a pending batch, or `false` if it was
    /// completely ignored (for example read-only access or `.git/objects/**`).
    pub fn ingest(&mut self, event: &RawWatchEvent, now: Instant) -> bool {
        match event {
            RawWatchEvent::Overflow => {
                self.record_git_changed(now);
                true
            },
            RawWatchEvent::Paths {
                kind,
                paths,
                need_rescan,
            } => {
                let mut mutated = false;
                if *need_rescan {
                    self.record_git_changed(now);
                    mutated = true;
                }
                if *kind == RawWatchEventKind::Access {
                    return mutated;
                }

                for path in paths {
                    match classify_watch_path(&self.targets, path) {
                        PathClassification::WorkspacePath(rel_path) => {
                            self.record_workspace_path(rel_path, now);
                            mutated = true;
                        },
                        PathClassification::GitMetadata => {
                            self.record_git_changed(now);
                            mutated = true;
                        },
                        PathClassification::Ignored => {},
                    }
                }
                mutated
            },
        }
    }

    /// Emits the pending batch if `now >= next_deadline()`, resetting the coalescer to idle.
    pub fn flush_if_ready(&mut self, now: Instant) -> Option<CoalescedWorkspaceBatch> {
        let deadline = self.next_deadline()?;
        if now < deadline {
            return None;
        }
        self.flush_now()
    }

    /// Immediately emits and clears any pending batch regardless of deadline.
    pub fn flush_now(&mut self) -> Option<CoalescedWorkspaceBatch> {
        let batch = self.pending.take()?;
        Some(CoalescedWorkspaceBatch {
            changed_paths: batch.changed_paths.into_iter().collect(),
            git_changed: batch.git_changed,
        })
    }

    fn ensure_pending(&mut self, now: Instant) -> &mut PendingBatch {
        let batch = self.pending.get_or_insert_with(|| PendingBatch {
            first_event_at: now,
            last_event_at: now,
            changed_paths: BTreeSet::new(),
            total_path_bytes: 0,
            git_changed: false,
        });
        if now > batch.last_event_at {
            batch.last_event_at = now;
        }
        batch
    }

    fn record_git_changed(&mut self, now: Instant) {
        let batch = self.ensure_pending(now);
        batch.git_changed = true;
    }

    fn record_workspace_path(&mut self, rel_path: RelFilePath, now: Instant) {
        let max_paths = self.config.max_batch_paths;
        let max_bytes = self.config.max_batch_path_bytes;
        let batch = self.ensure_pending(now);

        if batch.changed_paths.contains(&rel_path) {
            return;
        }

        let path_bytes = rel_path.as_str().len();
        if batch.changed_paths.len() < max_paths
            && batch.total_path_bytes.saturating_add(path_bytes) <= max_bytes
        {
            batch.total_path_bytes = batch.total_path_bytes.saturating_add(path_bytes);
            batch.changed_paths.insert(rel_path);
        } else {
            // Bounded cap reached: avoid unbounded memory or oversized wire frames and signal
            // `git_changed = true` so consumers perform a full refresh.
            batch.git_changed = true;
        }
    }
}

#[cfg(test)]
mod tests {
    use {super::*, proptest::prelude::*};

    fn std_targets() -> WatchTargets {
        WatchTargets::new(
            PathBuf::from("/home/alice/repo"),
            Some(PathBuf::from("/home/alice/repo/.git")),
            Some(PathBuf::from("/home/alice/repo/.git")),
        )
    }

    #[test]
    fn classify_watch_path_isolates_git_metadata_noisy_internals_and_workspace_files()
    -> Result<(), Box<dyn core::error::Error>> {
        let targets = std_targets();

        // Normal workspace paths (including `.gitignore` and Unicode/spaces).
        assert_eq!(
            classify_watch_path(&targets, Path::new("/home/alice/repo/src/main.rs")),
            PathClassification::WorkspacePath(RelFilePath::try_new("src/main.rs")?)
        );
        assert_eq!(
            classify_watch_path(&targets, Path::new("/home/alice/repo/.gitignore")),
            PathClassification::WorkspacePath(RelFilePath::try_new(".gitignore")?)
        );
        assert_eq!(
            classify_watch_path(&targets, Path::new("/home/alice/repo/docs/café notes.md")),
            PathClassification::WorkspacePath(RelFilePath::try_new("docs/café notes.md")?)
        );

        // Workspace root itself and sibling directories sharing a string prefix are ignored.
        assert_eq!(
            classify_watch_path(&targets, Path::new("/home/alice/repo")),
            PathClassification::Ignored
        );
        assert_eq!(
            classify_watch_path(&targets, Path::new("/home/alice/repo2/file.rs")),
            PathClassification::Ignored
        );

        // Relevant `.git` metadata triggers `GitMetadata` and NEVER `WorkspacePath`.
        for meta in [
            "/home/alice/repo/.git",
            "/home/alice/repo/.git/index",
            "/home/alice/repo/.git/HEAD",
            "/home/alice/repo/.git/packed-refs",
            "/home/alice/repo/.git/refs",
            "/home/alice/repo/.git/refs/heads/main",
            "/home/alice/repo/.git/refs/heads/tmp_feature",
            "/home/alice/repo/.git/refs/remotes/origin/HEAD",
            "/home/alice/repo/.git/info/exclude",
            "/home/alice/repo/.git/config",
            "/home/alice/repo/.git/MERGE_HEAD",
            "/home/alice/repo/.git/REBASE_HEAD",
            "/home/alice/repo/.git/rebase-merge/msgnum",
        ] {
            assert_eq!(
                classify_watch_path(&targets, Path::new(meta)),
                PathClassification::GitMetadata,
                "expected GitMetadata for {meta}"
            );
        }

        // Noisy `.git` internals and transient lock files are ignored.
        for noisy in [
            "/home/alice/repo/.git/objects/ab/1234567890",
            "/home/alice/repo/.git/objects/pack/pack-1.idx",
            "/home/alice/repo/.git/logs/HEAD",
            "/home/alice/repo/.git/logs/refs/heads/main",
            "/home/alice/repo/.git/hooks/pre-commit",
            "/home/alice/repo/.git/index.lock",
            "/home/alice/repo/.git/HEAD.lock",
            "/home/alice/repo/.git/refs/heads/main.lock",
            "/home/alice/repo/.git/packed-refs.lock",
            "/home/alice/repo/.git/objects/tmp_obj_xyz",
        ] {
            assert_eq!(
                classify_watch_path(&targets, Path::new(noisy)),
                PathClassification::Ignored,
                "expected Ignored for {noisy}"
            );
        }

        // Nested `.git` (e.g., submodule) NEVER leaks into `WorkspacePath`.
        assert_eq!(
            classify_watch_path(&targets, Path::new("/home/alice/repo/vendor/sub/.git/HEAD")),
            PathClassification::GitMetadata
        );
        assert_eq!(
            classify_watch_path(
                &targets,
                Path::new("/home/alice/repo/vendor/sub/.git/objects/aa/bb")
            ),
            PathClassification::Ignored
        );

        // Non-Git workspace still classifies `git init` creating `.git/HEAD` as `GitMetadata`.
        let non_git = WatchTargets::new(PathBuf::from("/home/alice/plain"), None, None);
        assert_eq!(
            classify_watch_path(&non_git, Path::new("/home/alice/plain/.git")),
            PathClassification::GitMetadata
        );
        assert_eq!(
            classify_watch_path(&non_git, Path::new("/home/alice/plain/.git/HEAD")),
            PathClassification::GitMetadata
        );
        assert_eq!(
            classify_watch_path(&non_git, Path::new("/home/alice/plain/.git/objects/ab/cd")),
            PathClassification::Ignored
        );
        Ok(())
    }

    #[test]
    fn classify_watch_path_supports_linked_worktrees_and_subdirectory_workspaces()
    -> Result<(), Box<dyn core::error::Error>> {
        // 1. Linked Git worktree: `git_dir` sits inside `git_common_dir/worktrees/wt1`.
        let wt_targets = WatchTargets::new(
            PathBuf::from("/home/alice/wt1"),
            Some(PathBuf::from("/home/alice/main_repo/.git/worktrees/wt1")),
            Some(PathBuf::from("/home/alice/main_repo/.git")),
        );
        assert_eq!(
            classify_watch_path(&wt_targets, Path::new("/home/alice/wt1/src/app.rs")),
            PathClassification::WorkspacePath(RelFilePath::try_new("src/app.rs")?)
        );
        // Own worktree `.git` file, `index`, and `HEAD` -> `GitMetadata`.
        assert_eq!(
            classify_watch_path(&wt_targets, Path::new("/home/alice/wt1/.git")),
            PathClassification::GitMetadata
        );
        assert_eq!(
            classify_watch_path(
                &wt_targets,
                Path::new("/home/alice/main_repo/.git/worktrees/wt1/index")
            ),
            PathClassification::GitMetadata
        );
        assert_eq!(
            classify_watch_path(
                &wt_targets,
                Path::new("/home/alice/main_repo/.git/worktrees/wt1/HEAD")
            ),
            PathClassification::GitMetadata
        );
        // Shared common refs / packed-refs / info/exclude -> `GitMetadata`.
        assert_eq!(
            classify_watch_path(
                &wt_targets,
                Path::new("/home/alice/main_repo/.git/refs/heads/feat")
            ),
            PathClassification::GitMetadata
        );
        assert_eq!(
            classify_watch_path(
                &wt_targets,
                Path::new("/home/alice/main_repo/.git/packed-refs")
            ),
            PathClassification::GitMetadata
        );
        assert_eq!(
            classify_watch_path(
                &wt_targets,
                Path::new("/home/alice/main_repo/.git/info/exclude")
            ),
            PathClassification::GitMetadata
        );
        // Sibling worktree's index, main worktree's private index/HEAD, and shared objects/logs
        // are ignored for `wt1`.
        assert_eq!(
            classify_watch_path(
                &wt_targets,
                Path::new("/home/alice/main_repo/.git/worktrees/wt2/index")
            ),
            PathClassification::Ignored
        );
        assert_eq!(
            classify_watch_path(&wt_targets, Path::new("/home/alice/main_repo/.git/index")),
            PathClassification::Ignored
        );
        assert_eq!(
            classify_watch_path(&wt_targets, Path::new("/home/alice/main_repo/.git/HEAD")),
            PathClassification::Ignored
        );
        assert_eq!(
            classify_watch_path(
                &wt_targets,
                Path::new("/home/alice/main_repo/.git/objects/ab/cd")
            ),
            PathClassification::Ignored
        );
        assert_eq!(
            classify_watch_path(
                &wt_targets,
                Path::new("/home/alice/main_repo/other_file.rs")
            ),
            PathClassification::Ignored
        );

        // 2. Subdirectory workspace: `/home/alice/monorepo/crates/atcd`.
        let sub_targets = WatchTargets::new(
            PathBuf::from("/home/alice/monorepo/crates/atcd"),
            Some(PathBuf::from("/home/alice/monorepo/.git")),
            Some(PathBuf::from("/home/alice/monorepo/.git")),
        );
        assert_eq!(
            classify_watch_path(
                &sub_targets,
                Path::new("/home/alice/monorepo/crates/atcd/src/lib.rs")
            ),
            PathClassification::WorkspacePath(RelFilePath::try_new("src/lib.rs")?)
        );
        assert_eq!(
            classify_watch_path(
                &sub_targets,
                Path::new("/home/alice/monorepo/crates/other/src/lib.rs")
            ),
            PathClassification::Ignored
        );
        assert_eq!(
            classify_watch_path(&sub_targets, Path::new("/home/alice/monorepo/.git/index")),
            PathClassification::GitMetadata
        );
        assert_eq!(
            classify_watch_path(
                &sub_targets,
                Path::new("/home/alice/monorepo/.git/logs/HEAD")
            ),
            PathClassification::Ignored
        );

        // 3. `git init --separate-git-dir` located inside the workspace root (`/repo/meta`).
        //    Relevant Git metadata must classify as `GitMetadata` and noisy internals as
        //    `Ignored` rather than falling through to `WorkspacePath("meta/...")`.
        let sep_targets = WatchTargets::new(
            PathBuf::from("/home/alice/sep_repo"),
            Some(PathBuf::from("/home/alice/sep_repo/meta")),
            Some(PathBuf::from("/home/alice/sep_repo/meta")),
        );
        assert_eq!(
            classify_watch_path(&sep_targets, Path::new("/home/alice/sep_repo/meta/HEAD")),
            PathClassification::GitMetadata
        );
        assert_eq!(
            classify_watch_path(&sep_targets, Path::new("/home/alice/sep_repo/meta/index")),
            PathClassification::GitMetadata
        );
        assert_eq!(
            classify_watch_path(
                &sep_targets,
                Path::new("/home/alice/sep_repo/meta/objects/ab/1234")
            ),
            PathClassification::Ignored
        );
        assert_eq!(
            classify_watch_path(
                &sep_targets,
                Path::new("/home/alice/sep_repo/meta/index.lock")
            ),
            PathClassification::Ignored
        );
        assert_eq!(
            classify_watch_path(&sep_targets, Path::new("/home/alice/sep_repo/src/lib.rs")),
            PathClassification::WorkspacePath(RelFilePath::try_new("src/lib.rs")?)
        );
        Ok(())
    }

    #[test]
    fn coalescer_enforces_100ms_trailing_debounce_and_500ms_max_latency_ceiling()
    -> Result<(), Box<dyn core::error::Error>> {
        let mut coalescer =
            WorkspaceWatchCoalescer::new(std_targets(), WatchCoalescerConfig::default());
        let t0 = Instant::now();

        // Read-only access and noisy `.git/objects` events never arm the coalescer.
        assert!(!coalescer.ingest(
            &RawWatchEvent::Paths {
                kind: RawWatchEventKind::Access,
                paths: vec![PathBuf::from("/home/alice/repo/src/lib.rs")],
                need_rescan: false,
            },
            t0,
        ));
        assert!(!coalescer.ingest(
            &RawWatchEvent::Paths {
                kind: RawWatchEventKind::Mutation,
                paths: vec![PathBuf::from("/home/alice/repo/.git/objects/ab/cd")],
                need_rescan: false,
            },
            t0,
        ));
        assert!(!coalescer.has_pending());
        assert!(coalescer.next_deadline().is_none());

        // Short burst at 0ms, 40ms, 80ms coalesces into one sorted, deduplicated batch at 180ms.
        assert!(coalescer.ingest(
            &RawWatchEvent::Paths {
                kind: RawWatchEventKind::Mutation,
                paths: vec![PathBuf::from("/home/alice/repo/z.rs")],
                need_rescan: false,
            },
            t0,
        ));
        assert_eq!(
            coalescer.next_deadline(),
            Some(t0 + Duration::from_millis(100))
        );

        assert!(coalescer.ingest(
            &RawWatchEvent::Paths {
                kind: RawWatchEventKind::Mutation,
                paths: vec![
                    PathBuf::from("/home/alice/repo/a.rs"),
                    PathBuf::from("/home/alice/repo/z.rs"),
                ],
                need_rescan: false,
            },
            t0 + Duration::from_millis(40),
        ));
        assert_eq!(
            coalescer.next_deadline(),
            Some(t0 + Duration::from_millis(140))
        );

        assert!(coalescer.ingest(
            &RawWatchEvent::Paths {
                kind: RawWatchEventKind::Mutation,
                paths: vec![PathBuf::from("/home/alice/repo/.git/index")],
                need_rescan: false,
            },
            t0 + Duration::from_millis(80),
        ));
        assert_eq!(
            coalescer.next_deadline(),
            Some(t0 + Duration::from_millis(180))
        );
        assert!(
            coalescer
                .flush_if_ready(t0 + Duration::from_millis(179))
                .is_none()
        );

        let batch = coalescer
            .flush_if_ready(t0 + Duration::from_millis(180))
            .ok_or("expected batch flush at 180ms")?;
        assert_eq!(batch, CoalescedWorkspaceBatch {
            changed_paths: vec![RelFilePath::try_new("a.rs")?, RelFilePath::try_new("z.rs")?],
            git_changed: true,
        });
        assert!(!coalescer.has_pending());

        // Sustained write storm: an event every 50ms MUST flush at the 500ms max-latency ceiling.
        let storm_start = t0 + Duration::from_secs(2);
        for step in 0..10u64 {
            let ts = storm_start + Duration::from_millis(step * 50);
            coalescer.ingest(
                &RawWatchEvent::Paths {
                    kind: RawWatchEventKind::Mutation,
                    paths: vec![PathBuf::from(format!("/home/alice/repo/file_{step}.rs"))],
                    need_rescan: false,
                },
                ts,
            );
            assert!(
                coalescer.flush_if_ready(ts).is_none(),
                "must not flush prematurely at step {step}"
            );
        }
        assert_eq!(
            coalescer.next_deadline(),
            Some(storm_start + Duration::from_millis(500))
        );
        let storm_batch = coalescer
            .flush_if_ready(storm_start + Duration::from_millis(500))
            .ok_or("expected forced flush at 500ms ceiling")?;
        assert_eq!(storm_batch.changed_paths.len(), 10);
        assert!(!storm_batch.git_changed);
        assert!(!coalescer.has_pending());

        // Explicit `max_latency < debounce_window` must honor `max_latency` directly.
        let tight_cfg = WatchCoalescerConfig {
            debounce_window: Duration::from_millis(100),
            max_latency: Duration::from_millis(50),
            ..WatchCoalescerConfig::default()
        };
        let mut tight = WorkspaceWatchCoalescer::new(std_targets(), tight_cfg);
        let t_tight = t0 + Duration::from_secs(5);
        assert!(tight.ingest(
            &RawWatchEvent::Paths {
                kind: RawWatchEventKind::Mutation,
                paths: vec![PathBuf::from("/home/alice/repo/fast.rs")],
                need_rescan: false,
            },
            t_tight,
        ));
        assert_eq!(
            tight.next_deadline(),
            Some(t_tight + Duration::from_millis(50))
        );
        assert!(
            tight
                .flush_if_ready(t_tight + Duration::from_millis(49))
                .is_none()
        );
        let tight_batch = tight
            .flush_if_ready(t_tight + Duration::from_millis(50))
            .ok_or("expected flush at 50ms max_latency")?;
        assert_eq!(tight_batch, CoalescedWorkspaceBatch {
            changed_paths: vec![RelFilePath::try_new("fast.rs")?],
            git_changed: false,
        });
        Ok(())
    }

    #[test]
    fn coalescer_enforces_path_and_byte_caps_and_handles_rescan_and_overflow()
    -> Result<(), Box<dyn core::error::Error>> {
        let cfg = WatchCoalescerConfig {
            debounce_window: Duration::from_millis(100),
            max_latency: Duration::from_millis(500),
            max_batch_paths: 3,
            max_batch_path_bytes: 32,
        };
        let mut coalescer = WorkspaceWatchCoalescer::new(std_targets(), cfg);
        let t0 = Instant::now();

        // 1. Overflow event with zero workspace paths emits `git_changed: true`.
        assert!(coalescer.ingest(&RawWatchEvent::Overflow, t0));
        let overflow_batch = coalescer
            .flush_if_ready(t0 + Duration::from_millis(100))
            .ok_or("expected overflow flush")?;
        assert_eq!(overflow_batch, CoalescedWorkspaceBatch {
            changed_paths: Vec::new(),
            git_changed: true,
        });

        // 2. `need_rescan: true` even on `Access` sets `git_changed: true`.
        let t1 = t0 + Duration::from_secs(1);
        assert!(coalescer.ingest(
            &RawWatchEvent::Paths {
                kind: RawWatchEventKind::Access,
                paths: vec![PathBuf::from("/home/alice/repo/ignored_on_access.rs")],
                need_rescan: true,
            },
            t1,
        ));
        let rescan_batch = coalescer
            .flush_if_ready(t1 + Duration::from_millis(100))
            .ok_or("expected rescan flush")?;
        assert_eq!(rescan_batch, CoalescedWorkspaceBatch {
            changed_paths: Vec::new(),
            git_changed: true,
        });

        // 3. Exceeding `max_batch_paths` caps `changed_paths` and sets `git_changed: true`.
        let t2 = t0 + Duration::from_secs(2);
        coalescer.ingest(
            &RawWatchEvent::Paths {
                kind: RawWatchEventKind::Mutation,
                paths: vec![
                    PathBuf::from("/home/alice/repo/p1.rs"),
                    PathBuf::from("/home/alice/repo/p2.rs"),
                    PathBuf::from("/home/alice/repo/p3.rs"),
                    PathBuf::from("/home/alice/repo/p4.rs"),
                ],
                need_rescan: false,
            },
            t2,
        );
        let capped = coalescer
            .flush_if_ready(t2 + Duration::from_millis(100))
            .ok_or("expected capped flush")?;
        assert_eq!(capped.changed_paths.len(), 3);
        assert!(capped.git_changed);

        // 4. Exceeding `max_batch_path_bytes` caps `changed_paths` and sets `git_changed: true`.
        let t3 = t0 + Duration::from_secs(3);
        coalescer.ingest(
            &RawWatchEvent::Paths {
                kind: RawWatchEventKind::Mutation,
                paths: vec![
                    PathBuf::from("/home/alice/repo/aaaaaaaaaaaaaaaaaaaa.rs"), // 23 bytes
                    PathBuf::from("/home/alice/repo/bbbbbbbbbbbbbbbbbbbb.rs"), // +23 > 32 bytes
                ],
                need_rescan: false,
            },
            t3,
        );
        let byte_capped = coalescer
            .flush_if_ready(t3 + Duration::from_millis(100))
            .ok_or("expected byte-capped flush")?;
        assert_eq!(byte_capped.changed_paths.len(), 1);
        assert!(byte_capped.git_changed);
        Ok(())
    }

    #[derive(Clone, Debug)]
    enum ArbEventSpec {
        WorkspaceFile(String),
        GitMeta(&'static str),
        GitNoisy(&'static str),
        AccessOnly(String),
        Outside(String),
        Overflow,
        NeedRescan,
    }

    fn arb_event_spec() -> impl Strategy<Value = ArbEventSpec> {
        prop_oneof![
            "[a-z]{1,6}(/[a-z]{1,6}){0,2}\\.rs".prop_map(ArbEventSpec::WorkspaceFile),
            prop::sample::select(vec![
                ".git",
                ".git/index",
                ".git/HEAD",
                ".git/packed-refs",
                ".git/refs/heads/main",
                ".git/info/exclude",
            ])
            .prop_map(ArbEventSpec::GitMeta),
            prop::sample::select(vec![
                ".git/objects/ab/1234",
                ".git/logs/HEAD",
                ".git/index.lock",
                ".git/refs/heads/main.lock",
                ".git/hooks/pre-commit",
            ])
            .prop_map(ArbEventSpec::GitNoisy),
            "[a-z]{1,6}\\.txt".prop_map(ArbEventSpec::AccessOnly),
            "[a-z]{1,6}\\.rs".prop_map(ArbEventSpec::Outside),
            Just(ArbEventSpec::Overflow),
            Just(ArbEventSpec::NeedRescan),
        ]
    }

    proptest! {
        #[test]
        fn proptest_coalescer_preserves_git_changed_isolation_bounds_and_max_latency_liveness(
            steps in prop::collection::vec((0u64..150, arb_event_spec()), 1..80),
            max_batch_paths in 1usize..12,
        ) {
            let cfg = WatchCoalescerConfig {
                debounce_window: Duration::from_millis(100),
                max_latency: Duration::from_millis(500),
                max_batch_paths,
                max_batch_path_bytes: 512,
            };
            let mut coalescer = WorkspaceWatchCoalescer::new(std_targets(), cfg);
            let base = Instant::now();
            let mut now = base;

            let mut expected_git_triggers: usize = 0;
            let mut pending_had_git_trigger = false;
            let mut pending_first_at: Option<Instant> = None;
            let mut emitted_git_batches: usize = 0;

            for (delta_ms, spec) in steps {
                let target_now = now + Duration::from_millis(delta_ms);

                // If a deadline passed before the next event arrives, flush at the deadline just as
                // a `tokio::time::sleep_until(deadline)` coordinator loop does.
                if let Some(deadline) = coalescer.next_deadline()
                    && deadline <= target_now
                {
                    let first_at = pending_first_at.expect("pending batch must have start time");
                    prop_assert!(deadline.duration_since(first_at) <= cfg.max_latency);
                    let batch = coalescer
                        .flush_if_ready(deadline)
                        .expect("deadline flush must emit");
                    assert_batch_invariants(&batch, &cfg)?;
                    if pending_had_git_trigger {
                        prop_assert!(batch.git_changed, "dropped git_changed flag on deadline flush");
                        emitted_git_batches += 1;
                    }
                    pending_had_git_trigger = false;
                    pending_first_at = None;
                }

                now = target_now;
                let (raw_event, triggers_git) = match spec {
                    ArbEventSpec::WorkspaceFile(rel) => (
                        RawWatchEvent::Paths {
                            kind: RawWatchEventKind::Mutation,
                            paths: vec![PathBuf::from(format!("/home/alice/repo/{rel}"))],
                            need_rescan: false,
                        },
                        false,
                    ),
                    ArbEventSpec::GitMeta(sub) => (
                        RawWatchEvent::Paths {
                            kind: RawWatchEventKind::Mutation,
                            paths: vec![PathBuf::from(format!("/home/alice/repo/{sub}"))],
                            need_rescan: false,
                        },
                        true,
                    ),
                    ArbEventSpec::GitNoisy(sub) => (
                        RawWatchEvent::Paths {
                            kind: RawWatchEventKind::Mutation,
                            paths: vec![PathBuf::from(format!("/home/alice/repo/{sub}"))],
                            need_rescan: false,
                        },
                        false,
                    ),
                    ArbEventSpec::AccessOnly(rel) => (
                        RawWatchEvent::Paths {
                            kind: RawWatchEventKind::Access,
                            paths: vec![PathBuf::from(format!("/home/alice/repo/{rel}"))],
                            need_rescan: false,
                        },
                        false,
                    ),
                    ArbEventSpec::Outside(rel) => (
                        RawWatchEvent::Paths {
                            kind: RawWatchEventKind::Mutation,
                            paths: vec![PathBuf::from(format!("/home/alice/other/{rel}"))],
                            need_rescan: false,
                        },
                        false,
                    ),
                    ArbEventSpec::Overflow => (RawWatchEvent::Overflow, true),
                    ArbEventSpec::NeedRescan => (
                        RawWatchEvent::Paths {
                            kind: RawWatchEventKind::Other,
                            paths: Vec::new(),
                            need_rescan: true,
                        },
                        true,
                    ),
                };

                let accepted = coalescer.ingest(&raw_event, now);
                if accepted && pending_first_at.is_none() {
                    pending_first_at = Some(now);
                }
                if triggers_git {
                    prop_assert!(accepted);
                    expected_git_triggers += 1;
                    pending_had_git_trigger = true;
                }
            }

            if let Some(deadline) = coalescer.next_deadline() {
                let first_at = pending_first_at.expect("pending batch must have start time");
                prop_assert!(deadline.duration_since(first_at) <= cfg.max_latency);
                let batch = coalescer
                    .flush_if_ready(deadline)
                    .expect("final deadline flush must emit");
                assert_batch_invariants(&batch, &cfg)?;
                if pending_had_git_trigger {
                    prop_assert!(batch.git_changed, "dropped git_changed flag on final flush");
                    emitted_git_batches += 1;
                }
            }

            if expected_git_triggers > 0 {
                prop_assert!(emitted_git_batches > 0);
            }
            prop_assert!(!coalescer.has_pending());
        }
    }

    fn assert_batch_invariants(
        batch: &CoalescedWorkspaceBatch,
        cfg: &WatchCoalescerConfig,
    ) -> Result<(), TestCaseError> {
        prop_assert!(batch.changed_paths.len() <= cfg.max_batch_paths);
        let total_bytes: usize = batch.changed_paths.iter().map(|p| p.as_str().len()).sum();
        prop_assert!(total_bytes <= cfg.max_batch_path_bytes);

        // Strictly sorted and deduplicated, and NEVER leaking any `.git` segment.
        for path in &batch.changed_paths {
            prop_assert!(
                !path.segments().any(|seg| seg == ".git"),
                ".git path leaked into changed_paths: {path}"
            );
        }
        for pair in batch.changed_paths.windows(2) {
            prop_assert!(
                pair[0] < pair[1],
                "changed_paths not strictly sorted/deduped"
            );
        }
        Ok(())
    }
}
