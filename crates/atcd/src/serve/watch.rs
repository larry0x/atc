use {
    super::{
        DaemonServer,
        state::{
            CoordinatorRuntime, GitRefreshCompleted, PreparedWorkspaceWatch, WatchSyncCompleted,
            WorkspaceWatchState,
        },
    },
    crate::{
        error::DaemonError,
        git::ops::{
            GitEnv, GitSummaryProbeOutcome, compute_workspace_git_summary_and_context,
            probe_git_context,
        },
        store::CanonicalWorkspacePath,
        workspace::watch::{
            WorkspaceWatchSignal, WorkspaceWatcherHandle, watch_targets_from_git_context,
        },
    },
    atc_protocol::{DaemonEvent, SequencedSnapshot, WorkspaceGitSummary, WorkspaceId},
    core::time::Duration,
    std::{collections::HashMap, sync::Arc, time::Instant},
    tokio::{
        sync::{Semaphore, mpsc},
        task::JoinSet,
    },
};

const MAX_CONCURRENT_STARTUP_GIT_PROBES: usize = 8;
const MAX_WATCH_SIGNALS_PER_TURN: usize = 256;

impl DaemonServer {
    /// Computes initial offline [`WorkspaceGitSummary`] values and arms [`WorkspaceWatcherHandle`]
    /// instances for all persisted workspaces in parallel prior to accepting client connections so
    /// the first `GetSnapshot` includes live Git metadata and filesystem watching is active from
    /// the start without bumping the initial `SeqNo`.
    pub(super) async fn populate_startup_git_summaries_and_watchers(
        &mut self,
        watch_state: &mut WorkspaceWatchState,
    ) -> Result<(), DaemonError> {
        let workspaces = self.store.list_workspaces()?;
        if workspaces.is_empty() {
            return Ok(());
        }

        let probe_permits = Arc::new(Semaphore::new(MAX_CONCURRENT_STARTUP_GIT_PROBES));
        let git_env = self.options.git_env.clone();
        let git_timeout = self.options.git_command_timeout;
        let mut probe_tasks = JoinSet::new();

        for ws in workspaces {
            let permits = Arc::clone(&probe_permits);
            let env = git_env.clone();
            let watch_tx = watch_state.watch_tx.clone();
            probe_tasks.spawn(async move {
                let ws_id = ws.record.workspace_id;
                let canonical_path = ws.canonical_path;
                let Ok(_permit) = permits.acquire_owned().await else {
                    let targets = watch_targets_from_git_context(&canonical_path, None);
                    return PreparedWorkspaceWatch {
                        workspace_id: ws_id,
                        canonical_path,
                        targets,
                        watcher: None,
                        git_summary: None,
                    };
                };
                prepare_workspace_watch(ws_id, canonical_path, &env, git_timeout, watch_tx).await
            });
        }

        let mut summaries: HashMap<WorkspaceId, Option<WorkspaceGitSummary>> = HashMap::new();
        let coalescer_config = self.options.watch_coalescer_config;
        let now = Instant::now();
        while let Some(res) = probe_tasks.join_next().await {
            match res {
                Ok(prepared) => {
                    summaries.insert(prepared.workspace_id, prepared.git_summary.clone());
                    watch_state.insert_prepared(prepared, coalescer_config, Vec::new(), now);
                },
                Err(err) => {
                    tracing::debug!(%err, "startup git summary and watcher probe task failed");
                },
            }
        }

        let seq = self.sequenced_snapshot.seq();
        let mut updated = self.sequenced_snapshot.snapshot().clone();
        for ws in &mut updated.workspaces {
            if let Some(summary) = summaries.remove(&ws.workspace_id) {
                ws.git_summary = summary;
            }
        }
        self.sequenced_snapshot = SequencedSnapshot::try_new(seq, updated).map_err(|source| {
            DaemonError::InvalidPersistedProtocolValue {
                context: "rebuilding DaemonSnapshot with startup git summaries",
                source,
            }
        })?;
        Ok(())
    }

    pub(super) fn handle_watch_signals(
        &mut self,
        first_signal: WorkspaceWatchSignal,
        watch_rx: &mut mpsc::Receiver<WorkspaceWatchSignal>,
        rt: &mut CoordinatorRuntime,
    ) {
        let now = Instant::now();
        rt.watch_state.ingest_signal(first_signal, now);

        for _ in 1..MAX_WATCH_SIGNALS_PER_TURN {
            let Ok(sig) = watch_rx.try_recv() else {
                break;
            };
            rt.watch_state.ingest_signal(sig, now);
        }

        // Check every watcher's atomic overflow flag (a flooded sibling workspace can fill the
        // shared channel while another workspace's callback sets its own overflow flag).
        rt.watch_state.drain_all_overflow_flags(now);

        // Flush any batch whose max-latency ceiling has already elapsed even under continuous
        // traffic on `watch_rx`.
        self.pump_due_watch_flushes(rt);
    }

    pub(super) fn pump_due_watch_flushes(&mut self, rt: &mut CoordinatorRuntime) {
        let now = Instant::now();
        rt.watch_state.drain_all_overflow_flags(now);

        let ws_ids: Vec<WorkspaceId> = rt.watch_state.watchers.keys().copied().collect();
        for workspace_id in ws_ids {
            let Some(active) = rt.watch_state.watchers.get_mut(&workspace_id) else {
                continue;
            };
            let Some(batch) = active.coalescer.flush_if_ready(now) else {
                continue;
            };

            let git_changed = batch.git_changed;
            let event = DaemonEvent::WorkspaceFilesChanged {
                workspace_id,
                changed_paths: batch.changed_paths,
                git_changed,
            };
            self.emit_in_memory_event(rt, event);

            if git_changed {
                self.schedule_git_summary_refresh(
                    workspace_id,
                    &mut rt.watch_state,
                    &mut rt.git_refresh_tasks,
                );
            }
        }
    }

    pub(super) fn schedule_git_summary_refresh(
        &self,
        workspace_id: WorkspaceId,
        watch_state: &mut WorkspaceWatchState,
        git_refresh_tasks: &mut JoinSet<GitRefreshCompleted>,
    ) {
        let Some(active) = watch_state.watchers.get_mut(&workspace_id) else {
            return;
        };
        if active.git_refresh_in_flight {
            active.git_refresh_dirty = true;
        } else {
            active.git_refresh_in_flight = true;
            active.git_refresh_dirty = false;
            let canonical_path = active.canonical_path.clone();
            self.spawn_git_summary_refresh(workspace_id, canonical_path, git_refresh_tasks);
        }
    }

    fn spawn_git_summary_refresh(
        &self,
        workspace_id: WorkspaceId,
        canonical_path: CanonicalWorkspacePath,
        git_refresh_tasks: &mut JoinSet<GitRefreshCompleted>,
    ) {
        let git_env = self.options.git_env.clone();
        let git_timeout = self.options.git_command_timeout;
        git_refresh_tasks.spawn(async move {
            let outcome =
                compute_workspace_git_summary_and_context(&canonical_path, &git_env, git_timeout)
                    .await;
            GitRefreshCompleted {
                workspace_id,
                outcome,
            }
        });
    }

    pub(super) fn handle_watch_sync_completed(
        &self,
        completed: WatchSyncCompleted,
        rt: &mut CoordinatorRuntime,
    ) {
        let workspace_id = completed.workspace_id;
        let should_resync = match rt.watch_state.watchers.get_mut(&workspace_id) {
            Some(active) => {
                // Record whether the completed sync actually left external OS watches installed
                // rather than inspecting newer `coalescer.targets()` that may have cleared while
                // this worker was in flight, ensuring queued cleanup syncs unwatch old OS paths.
                active.has_external_watches = completed.outcome.has_active_external_watches;
                active.watch_sync_in_flight = false;
                let dirty = active.watch_sync_dirty;
                active.watch_sync_dirty = false;
                dirty
            },
            None => return,
        };

        if should_resync {
            rt.watch_state.schedule_external_watch_sync(workspace_id);
        }
        // If any external watch (for example a restored `refs/` directory) was newly attached,
        // schedule a follow-up `git_summary` check so ref updates written during restoration are
        // never missed.
        if completed.outcome.restored_watches {
            self.schedule_git_summary_refresh(
                workspace_id,
                &mut rt.watch_state,
                &mut rt.git_refresh_tasks,
            );
        }
    }

    pub(super) fn handle_git_refresh_completed(
        &mut self,
        completed: GitRefreshCompleted,
        rt: &mut CoordinatorRuntime,
    ) {
        let workspace_id = completed.workspace_id;
        if !rt.watch_state.watchers.contains_key(&workspace_id) {
            // Workspace was closed while the refresh was in flight.
            return;
        }

        match completed.outcome {
            GitSummaryProbeOutcome::ProbeFailed => {
                // Transient `git` failure (for example timeout): preserve the last known
                // `git_summary`, existing watch targets, and working external watches untouched.
                tracing::debug!(
                    %workspace_id,
                    "preserving existing git_summary and external watches after failed Git probe"
                );
            },
            GitSummaryProbeOutcome::NotAGitRepo => {
                if let Some(active) = rt.watch_state.watchers.get_mut(&workspace_id) {
                    let new_targets = watch_targets_from_git_context(&active.canonical_path, None);
                    if new_targets != *active.coalescer.targets() {
                        active.coalescer.set_targets(new_targets);
                    }
                }
                rt.watch_state.schedule_external_watch_sync(workspace_id);
                self.apply_refreshed_git_summary(workspace_id, None, rt);
            },
            GitSummaryProbeOutcome::GitRepo { context, summary } => {
                if let Some(active) = rt.watch_state.watchers.get_mut(&workspace_id) {
                    let new_targets =
                        watch_targets_from_git_context(&active.canonical_path, Some(&context));
                    if new_targets != *active.coalescer.targets() {
                        active.coalescer.set_targets(new_targets);
                    }
                }
                // Always schedule blocking external watch verification for workspaces with external
                // Git dirs so restored or inode-replaced `refs/` / `info/` directories are
                // re-watched even when `git_dir` path strings themselves did not change.
                rt.watch_state.schedule_external_watch_sync(workspace_id);
                self.apply_refreshed_git_summary(workspace_id, Some(summary), rt);
            },
        }

        if let Some(active) = rt.watch_state.watchers.get_mut(&workspace_id) {
            if active.git_refresh_dirty {
                active.git_refresh_dirty = false;
                let canonical_path = active.canonical_path.clone();
                self.spawn_git_summary_refresh(
                    workspace_id,
                    canonical_path,
                    &mut rt.git_refresh_tasks,
                );
            } else {
                active.git_refresh_in_flight = false;
            }
        }
    }

    fn apply_refreshed_git_summary(
        &mut self,
        workspace_id: WorkspaceId,
        new_summary: Option<WorkspaceGitSummary>,
        rt: &mut CoordinatorRuntime,
    ) {
        // Preserve `sub_path`, `created_at_utc`, and `updated_at_utc` verbatim; emit
        // `WorkspaceUpserted` strictly when `git_summary` changed.
        let updated_workspace = self
            .sequenced_snapshot
            .snapshot()
            .workspaces
            .iter()
            .find(|ws| ws.workspace_id == workspace_id)
            .and_then(|ws| {
                if ws.git_summary == new_summary {
                    None
                } else {
                    let mut cloned = ws.clone();
                    cloned.git_summary = new_summary;
                    Some(cloned)
                }
            });

        if let Some(workspace) = updated_workspace {
            self.emit_in_memory_event(rt, DaemonEvent::WorkspaceUpserted { workspace });
        }
    }
}

/// Arms the workspace's OS watcher **before** computing its initial offline `git_summary`, so no
/// filesystem or Git mutation can slip between the initial summary snapshot and watcher startup.
pub(super) async fn prepare_workspace_watch(
    workspace_id: WorkspaceId,
    canonical_path: CanonicalWorkspacePath,
    git_env: &GitEnv,
    git_timeout: Duration,
    watch_tx: mpsc::Sender<WorkspaceWatchSignal>,
) -> PreparedWorkspaceWatch {
    let initial_ctx = probe_git_context(&canonical_path, git_env, git_timeout)
        .await
        .ok()
        .flatten();
    let mut targets = watch_targets_from_git_context(&canonical_path, initial_ctx.as_ref());
    let targets_for_watch = targets.clone();
    let watcher = tokio::task::spawn_blocking(move || {
        WorkspaceWatcherHandle::start(workspace_id, &targets_for_watch, watch_tx)
    })
    .await
    .ok();

    let git_summary = match compute_workspace_git_summary_and_context(
        &canonical_path,
        git_env,
        git_timeout,
    )
    .await
    {
        GitSummaryProbeOutcome::GitRepo { context, summary } => {
            let final_targets = watch_targets_from_git_context(&canonical_path, Some(&context));
            if final_targets != targets {
                targets = final_targets.clone();
                if let Some(handle) = watcher.clone()
                    && let Err(err) = tokio::task::spawn_blocking(move || {
                        handle.sync_external_git_watches(&final_targets)
                    })
                    .await
                {
                    tracing::debug!(%err, "failed to sync external git watches during prepare");
                }
            }
            Some(summary)
        },
        GitSummaryProbeOutcome::NotAGitRepo | GitSummaryProbeOutcome::ProbeFailed => None,
    };

    PreparedWorkspaceWatch {
        workspace_id,
        canonical_path,
        targets,
        watcher,
        git_summary,
    }
}
