use {
    crate::{
        git_ops::WorkspaceGitContext,
        store::CanonicalWorkspacePath,
        watch_coalescer::{RawWatchEvent, RawWatchEventKind, WatchTargets},
    },
    atc_protocol::WorkspaceId,
    nix::errno::Errno,
    notify::{
        Config, ErrorKind as NotifyErrorKind, Event, EventKind, RecommendedWatcher, RecursiveMode,
        Watcher,
        event::{AccessKind, AccessMode, EventKindMask},
    },
    std::{
        path::PathBuf,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
    },
    tokio::sync::mpsc::{self, error::TrySendError},
};

/// Bounded capacity of the non-blocking callback-to-coordinator filesystem watch channel.
pub const WATCH_EVENT_CHANNEL_CAPACITY: usize = 1_024;

/// Raw filesystem watcher signal delivered from OS watcher threads to the `DaemonServer`
/// coordinator loop.
#[derive(Debug)]
pub struct WorkspaceWatchSignal {
    pub workspace_id: WorkspaceId,
    pub event: RawWatchEvent,
}

/// Builds [`WatchTargets`] from a canonical workspace path and optional probed Git context.
pub fn watch_targets_from_git_context(
    workspace_canon: &CanonicalWorkspacePath,
    git_context: Option<&WorkspaceGitContext>,
) -> WatchTargets {
    WatchTargets::new(
        workspace_canon.as_path().to_path_buf(),
        git_context.map(|ctx| ctx.git_dir.clone()),
        git_context.map(|ctx| ctx.git_common_dir.clone()),
    )
}

/// Per-workspace OS filesystem watcher bridging `notify` callbacks (`macos_fsevent` on macOS,
/// `inotify` on Linux) over a bounded non-blocking `try_send` channel with an atomic overflow flag.
///
/// Degrades gracefully if OS watch limits (`ENOSPC` / `MaxFilesWatch`) or permission errors are
/// encountered without failing daemon startup or `CreateWorkspace`. Dropping this handle stops the
/// underlying OS watcher cleanly.
pub struct WorkspaceWatcher {
    workspace_id: WorkspaceId,
    watcher: Option<RecommendedWatcher>,
    watched_external_paths: Vec<(PathBuf, RecursiveMode)>,
    overflow_flagged: Arc<AtomicBool>,
}

impl WorkspaceWatcher {
    /// Starts watching `targets.workspace_root` recursively plus targeted external `git_dir` /
    /// `git_common_dir` paths when the workspace is a linked Git worktree, subdirectory workspace,
    /// or uses an external `--separate-git-dir`.
    ///
    /// Intended to be invoked inside `tokio::task::spawn_blocking` so recursive Linux `inotify`
    /// registration never blocks the async coordinator loop.
    pub fn start(
        workspace_id: WorkspaceId,
        targets: &WatchTargets,
        tx: mpsc::Sender<WorkspaceWatchSignal>,
    ) -> Self {
        let overflow_flagged = Arc::new(AtomicBool::new(false));
        let overflow_cb = Arc::clone(&overflow_flagged);

        let config =
            Config::default().with_event_kinds(EventKindMask::CORE | EventKindMask::ACCESS_CLOSE);
        let watcher = match RecommendedWatcher::new(
            move |res: notify::Result<Event>| {
                forward_notify_result(workspace_id, res, &tx, &overflow_cb);
            },
            config,
        ) {
            Ok(mut watcher) => {
                if let Err(err) = watcher.watch(&targets.workspace_root, RecursiveMode::Recursive) {
                    if is_watch_limit_error(&err) {
                        tracing::warn!(
                            %workspace_id,
                            root = %targets.workspace_root.display(),
                            %err,
                            "OS filesystem watch limit reached; workspace watcher degraded"
                        );
                    } else {
                        tracing::warn!(
                            %workspace_id,
                            root = %targets.workspace_root.display(),
                            %err,
                            "failed to watch workspace root; workspace watcher degraded"
                        );
                    }
                    None
                } else {
                    Some(watcher)
                }
            },
            Err(err) => {
                if is_watch_limit_error(&err) {
                    tracing::warn!(
                        %workspace_id,
                        root = %targets.workspace_root.display(),
                        %err,
                        "OS filesystem watch limit reached creating watcher; workspace watcher degraded"
                    );
                } else {
                    tracing::warn!(
                        %workspace_id,
                        root = %targets.workspace_root.display(),
                        %err,
                        "failed to initialize filesystem watcher; workspace watcher degraded"
                    );
                }
                None
            },
        };

        let mut instance = Self {
            workspace_id,
            watcher,
            watched_external_paths: Vec::new(),
            overflow_flagged,
        };
        instance.sync_external_git_watches(targets);
        instance
    }

    /// Returns `true` if the OS watcher callback overflowed the bounded channel since the previous
    /// check, clearing the flag atomically.
    pub fn take_overflow(&self) -> bool {
        self.overflow_flagged.swap(false, Ordering::AcqRel)
    }

    /// Synchronizes targeted watches on external `git_dir` / `git_common_dir` paths when a
    /// workspace's Git context changes (for example after `git init` or removing `.git`).
    pub fn sync_external_git_watches(&mut self, targets: &WatchTargets) {
        let Some(watcher) = self.watcher.as_mut() else {
            return;
        };

        let desired = compute_external_git_watch_specs(targets);
        if desired == self.watched_external_paths {
            return;
        }

        // Unwatch obsolete external paths no longer needed.
        for (old_path, _) in &self.watched_external_paths {
            if !desired.iter().any(|(p, _)| p == old_path)
                && let Err(err) = watcher.unwatch(old_path)
                && !matches!(err.kind, NotifyErrorKind::WatchNotFound)
            {
                tracing::debug!(
                    workspace_id = %self.workspace_id,
                    path = %old_path.display(),
                    %err,
                    "failed to unwatch obsolete external Git path"
                );
            }
        }

        let mut active = Vec::new();
        for (path, mode) in desired {
            let already_watched = self
                .watched_external_paths
                .iter()
                .any(|(p, m)| p == &path && *m == mode);
            if already_watched {
                active.push((path, mode));
                continue;
            }
            if !path.is_dir() {
                continue;
            }
            match watcher.watch(&path, mode) {
                Ok(()) => active.push((path, mode)),
                Err(err) if is_watch_limit_error(&err) => {
                    tracing::warn!(
                        workspace_id = %self.workspace_id,
                        path = %path.display(),
                        %err,
                        "OS filesystem watch limit reached adding external Git watch; degrading gracefully"
                    );
                    break;
                },
                Err(err) => {
                    tracing::debug!(
                        workspace_id = %self.workspace_id,
                        path = %path.display(),
                        %err,
                        "skipping inaccessible external Git watch path"
                    );
                },
            }
        }

        self.watched_external_paths = active;
    }
}

/// Pure helper computing targeted external Git watch paths (`NonRecursive` on `git_dir` /
/// `git_common_dir` + `info`, and `Recursive` on `refs`) without registering watches on high-churn
/// `objects/**` or `logs/**` directories.
pub fn compute_external_git_watch_specs(targets: &WatchTargets) -> Vec<(PathBuf, RecursiveMode)> {
    let mut specs: Vec<(PathBuf, RecursiveMode)> = Vec::new();

    let mut push_unique = |path: PathBuf, mode: RecursiveMode| {
        if !specs.iter().any(|(existing, _)| existing == &path) {
            specs.push((path, mode));
        }
    };

    if let Some(git_dir) = &targets.git_dir
        && !git_dir.starts_with(&targets.workspace_root)
    {
        push_unique(git_dir.clone(), RecursiveMode::NonRecursive);
        push_unique(git_dir.join("refs"), RecursiveMode::Recursive);
        push_unique(git_dir.join("info"), RecursiveMode::NonRecursive);
    }

    if let Some(common_dir) = &targets.git_common_dir
        && !common_dir.starts_with(&targets.workspace_root)
        && targets.git_dir.as_ref() != Some(common_dir)
    {
        push_unique(common_dir.clone(), RecursiveMode::NonRecursive);
        push_unique(common_dir.join("refs"), RecursiveMode::Recursive);
        push_unique(common_dir.join("info"), RecursiveMode::NonRecursive);
    }

    specs
}

/// Pure translator converting a `notify::Event` into a platform-neutral [`RawWatchEvent`].
pub fn translate_notify_event(event: Event) -> RawWatchEvent {
    let need_rescan = event.need_rescan();
    let kind = match event.kind {
        EventKind::Create(_) | EventKind::Modify(_) | EventKind::Remove(_) => {
            RawWatchEventKind::Mutation
        },
        EventKind::Access(AccessKind::Close(AccessMode::Write)) => RawWatchEventKind::Mutation,
        EventKind::Access(_) => RawWatchEventKind::Access,
        EventKind::Any | EventKind::Other => RawWatchEventKind::Other,
    };
    RawWatchEvent::Paths {
        kind,
        paths: event.paths,
        need_rescan,
    }
}

/// Returns `true` when `err` indicates an OS filesystem watch limit (`ENOSPC` / `MaxFilesWatch`).
pub fn is_watch_limit_error(err: &notify::Error) -> bool {
    match &err.kind {
        NotifyErrorKind::MaxFilesWatch => true,
        NotifyErrorKind::Io(io_err) => io_err.raw_os_error() == Some(Errno::ENOSPC as i32),
        _ => false,
    }
}

fn forward_notify_result(
    workspace_id: WorkspaceId,
    res: notify::Result<Event>,
    tx: &mpsc::Sender<WorkspaceWatchSignal>,
    overflow_flagged: &AtomicBool,
) {
    let raw_event = match res {
        Ok(event) => translate_notify_event(event),
        Err(err) => {
            if is_watch_limit_error(&err) {
                tracing::warn!(
                    %workspace_id,
                    %err,
                    "OS filesystem watch limit encountered during event delivery"
                );
            } else {
                tracing::debug!(%workspace_id, %err, "filesystem watcher callback reported error");
            }
            RawWatchEvent::Overflow
        },
    };

    if let Err(TrySendError::Full(_)) = tx.try_send(WorkspaceWatchSignal {
        workspace_id,
        event: raw_event,
    }) {
        // Never block OS watcher threads: coalesce queue backpressure into an atomic overflow flag.
        overflow_flagged.store(true, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        notify::event::{CreateKind, Flag, ModifyKind, RemoveKind},
        std::io,
    };

    #[test]
    fn compute_external_git_watch_specs_skips_in_workspace_git_and_targets_external_metadata() {
        // Standard repo: `.git` lives inside `workspace_root` -> zero extra external watches.
        let std_targets = WatchTargets::new(
            PathBuf::from("/repo"),
            Some(PathBuf::from("/repo/.git")),
            Some(PathBuf::from("/repo/.git")),
        );
        assert!(compute_external_git_watch_specs(&std_targets).is_empty());

        // Subdirectory workspace: shared external `/repo/.git` gets targeted non-recursive + refs + info.
        let sub_targets = WatchTargets::new(
            PathBuf::from("/repo/sub"),
            Some(PathBuf::from("/repo/.git")),
            Some(PathBuf::from("/repo/.git")),
        );
        assert_eq!(compute_external_git_watch_specs(&sub_targets), vec![
            (PathBuf::from("/repo/.git"), RecursiveMode::NonRecursive),
            (PathBuf::from("/repo/.git/refs"), RecursiveMode::Recursive),
            (
                PathBuf::from("/repo/.git/info"),
                RecursiveMode::NonRecursive
            ),
        ]);

        // Linked worktree: watches both per-worktree `git_dir` and shared `git_common_dir`.
        let wt_targets = WatchTargets::new(
            PathBuf::from("/wt1"),
            Some(PathBuf::from("/repo/.git/worktrees/wt1")),
            Some(PathBuf::from("/repo/.git")),
        );
        assert_eq!(compute_external_git_watch_specs(&wt_targets), vec![
            (
                PathBuf::from("/repo/.git/worktrees/wt1"),
                RecursiveMode::NonRecursive
            ),
            (
                PathBuf::from("/repo/.git/worktrees/wt1/refs"),
                RecursiveMode::Recursive
            ),
            (
                PathBuf::from("/repo/.git/worktrees/wt1/info"),
                RecursiveMode::NonRecursive
            ),
            (PathBuf::from("/repo/.git"), RecursiveMode::NonRecursive),
            (PathBuf::from("/repo/.git/refs"), RecursiveMode::Recursive),
            (
                PathBuf::from("/repo/.git/info"),
                RecursiveMode::NonRecursive
            ),
        ]);
    }

    #[test]
    fn translate_notify_event_and_watch_limit_classifier_cover_kinds_and_enospc() {
        let create_evt =
            Event::new(EventKind::Create(CreateKind::File)).add_path(PathBuf::from("/repo/a.rs"));
        assert_eq!(translate_notify_event(create_evt), RawWatchEvent::Paths {
            kind: RawWatchEventKind::Mutation,
            paths: vec![PathBuf::from("/repo/a.rs")],
            need_rescan: false,
        });

        let read_access = Event::new(EventKind::Access(AccessKind::Close(AccessMode::Read)))
            .add_path(PathBuf::from("/repo/a.rs"));
        assert_eq!(translate_notify_event(read_access), RawWatchEvent::Paths {
            kind: RawWatchEventKind::Access,
            paths: vec![PathBuf::from("/repo/a.rs")],
            need_rescan: false,
        });

        let write_close = Event::new(EventKind::Access(AccessKind::Close(AccessMode::Write)))
            .add_path(PathBuf::from("/repo/a.rs"));
        assert_eq!(translate_notify_event(write_close), RawWatchEvent::Paths {
            kind: RawWatchEventKind::Mutation,
            paths: vec![PathBuf::from("/repo/a.rs")],
            need_rescan: false,
        });

        let rescan_evt = Event::new(EventKind::Other).set_flag(Flag::Rescan);
        assert_eq!(translate_notify_event(rescan_evt), RawWatchEvent::Paths {
            kind: RawWatchEventKind::Other,
            paths: Vec::new(),
            need_rescan: true,
        });

        let modify_evt = Event::new(EventKind::Modify(ModifyKind::Any));
        assert!(matches!(
            translate_notify_event(modify_evt),
            RawWatchEvent::Paths {
                kind: RawWatchEventKind::Mutation,
                ..
            }
        ));
        let remove_evt = Event::new(EventKind::Remove(RemoveKind::File));
        assert!(matches!(
            translate_notify_event(remove_evt),
            RawWatchEvent::Paths {
                kind: RawWatchEventKind::Mutation,
                ..
            }
        ));

        assert!(is_watch_limit_error(&notify::Error::new(
            NotifyErrorKind::MaxFilesWatch
        )));
        assert!(is_watch_limit_error(&notify::Error::io(
            io::Error::from_raw_os_error(Errno::ENOSPC as i32)
        )));
        assert!(!is_watch_limit_error(&notify::Error::new(
            NotifyErrorKind::PathNotFound
        )));
    }

    #[test]
    fn callback_overflow_sets_atomic_flag_without_blocking() {
        let (tx, _rx) = mpsc::channel(1);
        let overflow = AtomicBool::new(false);
        let ws_id = WorkspaceId::from_bytes([0x11; 16]);

        let evt1 = Event::new(EventKind::Create(CreateKind::File))
            .add_path(PathBuf::from("/repo/first.rs"));
        let evt2 = Event::new(EventKind::Create(CreateKind::File))
            .add_path(PathBuf::from("/repo/second.rs"));

        forward_notify_result(ws_id, Ok(evt1), &tx, &overflow);
        assert!(!overflow.load(Ordering::Acquire));

        // Channel capacity 1 is full -> second event sets atomic overflow flag without blocking.
        forward_notify_result(ws_id, Ok(evt2), &tx, &overflow);
        assert!(overflow.load(Ordering::Acquire));
    }
}
