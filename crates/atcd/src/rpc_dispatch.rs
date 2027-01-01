use {
    crate::{
        acp::flow::AcpHolderHello,
        config::HarnessesConfig,
        error::DaemonError,
        store::{
            AgentTabUpdate, CanonicalWorkspacePath, HolderPid, StateStore, current_utc_timestamp,
            generate_workspace_id,
        },
        terminal::flow::TerminalWindowSize,
    },
    atc_protocol::{
        AgentTabMeta, AgentUpdate, DaemonEvent, DiffSection, HarnessKind, HomeSubPath, PromptBlock,
        RelFilePath, RequestOp, ResponseBody, RpcError, RpcErrorCode, SeqNo, SequencedSnapshot,
        Sha256Digest, TabDetails, TabId, TabRecord, UtcTimestamp, WorkspaceGitSummary, WorkspaceId,
    },
    std::io::ErrorKind,
};

/// Classification of an incoming [`RequestOp`] deciding whether the coordinator handles it
/// synchronously, spawns an asynchronous worker, or returns an immediate validation [`RpcError`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RequestDispatch {
    GetSnapshot,
    AsyncMatchWorkspacePaths {
        sub_prefix: String,
    },
    CloseWorkspace {
        workspace_id: WorkspaceId,
    },
    AsyncCreateWorkspace {
        sub_path: HomeSubPath,
    },
    AsyncListHarnesses,
    AsyncCreateTerminalTab {
        workspace_id: WorkspaceId,
        size: TerminalWindowSize,
    },
    AttachTerminalTab {
        tab_id: TabId,
    },
    DetachTerminalTab {
        tab_id: TabId,
    },
    ResizeTerminalTab {
        tab_id: TabId,
        size: TerminalWindowSize,
    },
    AsyncCloseTerminalTab {
        tab_id: TabId,
    },
    AsyncCreateAgentTab {
        workspace_id: WorkspaceId,
        harness: HarnessKind,
    },
    GetAgentTabState {
        tab_id: TabId,
    },
    SendAgentPrompt {
        tab_id: TabId,
        blocks: Vec<PromptBlock>,
    },
    CancelAgentTurn {
        tab_id: TabId,
    },
    AsyncCloseAgentTab {
        tab_id: TabId,
    },
    AsyncReadWorkspaceTree {
        workspace_id: WorkspaceId,
    },
    AsyncReadFile {
        workspace_id: WorkspaceId,
        rel_path: RelFilePath,
    },
    AsyncWriteFile {
        workspace_id: WorkspaceId,
        rel_path: RelFilePath,
        content: String,
        expected_sha256: Sha256Digest,
    },
    AsyncReadGitChanges {
        workspace_id: WorkspaceId,
    },
    AsyncReadGitDiff {
        workspace_id: WorkspaceId,
        section: DiffSection,
        rel_path: RelFilePath,
    },
    ImmediateError(RpcError),
}

/// Pure classifier mapping a [`RequestOp`] into its coordinator dispatch action.
pub fn classify_request(op: RequestOp, harnesses: &HarnessesConfig) -> RequestDispatch {
    match op {
        RequestOp::GetSnapshot => RequestDispatch::GetSnapshot,
        RequestOp::MatchWorkspacePaths { sub_prefix } => {
            RequestDispatch::AsyncMatchWorkspacePaths { sub_prefix }
        },
        RequestOp::CreateWorkspace { sub_path } => {
            RequestDispatch::AsyncCreateWorkspace { sub_path }
        },
        RequestOp::CloseWorkspace { workspace_id } => {
            RequestDispatch::CloseWorkspace { workspace_id }
        },
        RequestOp::ListHarnesses => RequestDispatch::AsyncListHarnesses,
        RequestOp::CreateTerminalTab {
            workspace_id,
            cols,
            rows,
            pixel_w,
            pixel_h,
        } => RequestDispatch::AsyncCreateTerminalTab {
            workspace_id,
            size: TerminalWindowSize {
                cols,
                rows,
                pixel_w,
                pixel_h,
            },
        },
        RequestOp::AttachTerminalTab { tab_id } => RequestDispatch::AttachTerminalTab { tab_id },
        RequestOp::DetachTerminalTab { tab_id } => RequestDispatch::DetachTerminalTab { tab_id },
        RequestOp::ResizeTerminalTab {
            tab_id,
            cols,
            rows,
            pixel_w,
            pixel_h,
        } => RequestDispatch::ResizeTerminalTab {
            tab_id,
            size: TerminalWindowSize {
                cols,
                rows,
                pixel_w,
                pixel_h,
            },
        },
        RequestOp::CloseTerminalTab { tab_id } => RequestDispatch::AsyncCloseTerminalTab { tab_id },
        RequestOp::CreateAgentTab {
            workspace_id,
            harness,
        } => {
            if harnesses.executable_for(harness).is_none() {
                RequestDispatch::ImmediateError(RpcError::new(
                    RpcErrorCode::HarnessNotConfigured,
                    &format!(
                        "harness '{}' is not configured under [harnesses] in atcd config.toml",
                        harness.display_name()
                    ),
                ))
            } else {
                RequestDispatch::AsyncCreateAgentTab {
                    workspace_id,
                    harness,
                }
            }
        },
        RequestOp::GetAgentTabState { tab_id } => RequestDispatch::GetAgentTabState { tab_id },
        RequestOp::SendAgentPrompt { tab_id, blocks } => {
            RequestDispatch::SendAgentPrompt { tab_id, blocks }
        },
        RequestOp::CancelAgentTurn { tab_id } => RequestDispatch::CancelAgentTurn { tab_id },
        RequestOp::CloseAgentTab { tab_id } => RequestDispatch::AsyncCloseAgentTab { tab_id },
        RequestOp::ReadWorkspaceTree { workspace_id } => {
            RequestDispatch::AsyncReadWorkspaceTree { workspace_id }
        },
        RequestOp::ReadFile {
            workspace_id,
            rel_path,
        } => RequestDispatch::AsyncReadFile {
            workspace_id,
            rel_path,
        },
        RequestOp::WriteFile {
            workspace_id,
            rel_path,
            content,
            expected_sha256,
        } => RequestDispatch::AsyncWriteFile {
            workspace_id,
            rel_path,
            content,
            expected_sha256,
        },
        RequestOp::ReadGitChanges { workspace_id } => {
            RequestDispatch::AsyncReadGitChanges { workspace_id }
        },
        RequestOp::ReadGitDiff {
            workspace_id,
            section,
            rel_path,
        } => RequestDispatch::AsyncReadGitDiff {
            workspace_id,
            section,
            rel_path,
        },
    }
}

/// Pure translator from persistence/daemon errors into structured wire [`RpcError`]s.
pub fn map_daemon_error_to_rpc(err: &DaemonError) -> RpcError {
    match err {
        DaemonError::WorkspaceAlreadyOpen { .. } => {
            RpcError::new(RpcErrorCode::WorkspaceAlreadyOpen, &err.to_string())
        },
        DaemonError::WorkspaceNotFound { .. } | DaemonError::TabNotFound { .. } => {
            RpcError::new(RpcErrorCode::NotFound, &err.to_string())
        },
        DaemonError::WorkspaceHasOpenTabs { open_tabs, .. } => RpcError::workspace_has_open_tabs(
            u32::try_from(*open_tabs).unwrap_or(u32::MAX),
            &err.to_string(),
        ),
        DaemonError::InvalidCanonicalWorkspacePath { .. } => {
            RpcError::new(RpcErrorCode::InvalidPath, &err.to_string())
        },
        DaemonError::PathIo { source, .. } | DaemonError::Io { source, .. } => {
            let code = match source.kind() {
                ErrorKind::PermissionDenied => RpcErrorCode::PermissionDenied,
                ErrorKind::NotADirectory => RpcErrorCode::NotADirectory,
                ErrorKind::NotFound => RpcErrorCode::NotFound,
                _ => RpcErrorCode::IoError,
            };
            RpcError::new(code, &err.to_string())
        },
        _ => RpcError::new(RpcErrorCode::IoError, &err.to_string()),
    }
}

/// Persists a newly resolved workspace and its event sequence in one atomic SQLite transaction,
/// advances `sequenced` by `1`, and returns both the RPC [`ResponseBody::Workspace`] and the
/// sequenced broadcast `(SeqNo, DaemonEvent)`.
pub fn commit_create_workspace(
    store: &mut StateStore,
    sequenced: &mut SequencedSnapshot,
    sub_path: &HomeSubPath,
    canonical_path: &CanonicalWorkspacePath,
    git_summary: Option<WorkspaceGitSummary>,
) -> Result<(ResponseBody, (SeqNo, DaemonEvent)), RpcError> {
    commit_create_workspace_with_id(
        store,
        sequenced,
        generate_workspace_id(),
        sub_path,
        canonical_path,
        git_summary,
    )
}

/// Same as [`commit_create_workspace`] using a caller-supplied [`WorkspaceId`] (allowing
/// `DaemonServer` to arm the workspace's filesystem watcher with that exact ID prior to
/// committing and replying to the client).
pub fn commit_create_workspace_with_id(
    store: &mut StateStore,
    sequenced: &mut SequencedSnapshot,
    workspace_id: WorkspaceId,
    sub_path: &HomeSubPath,
    canonical_path: &CanonicalWorkspacePath,
    git_summary: Option<WorkspaceGitSummary>,
) -> Result<(ResponseBody, (SeqNo, DaemonEvent)), RpcError> {
    let next_seq = sequenced.seq().next().ok_or_else(|| {
        RpcError::new(
            RpcErrorCode::IoError,
            "daemon event sequence counter overflowed",
        )
    })?;
    let now = current_utc_timestamp().map_err(|err| map_daemon_error_to_rpc(&err))?;

    let mut persisted = store
        .insert_workspace_with_event_seq(workspace_id, canonical_path, sub_path, &now, next_seq)
        .map_err(|err| map_daemon_error_to_rpc(&err))?;
    persisted.record.git_summary = git_summary;
    let event = DaemonEvent::WorkspaceUpserted {
        workspace: persisted.record.clone(),
    };
    sequenced.apply(next_seq, &event).map_err(|err| {
        RpcError::new(
            RpcErrorCode::IoError,
            &format!("snapshot reducer error: {err}"),
        )
    })?;
    Ok((ResponseBody::Workspace(persisted.record), (next_seq, event)))
}

/// Deletes an empty workspace and persists its event sequence in one atomic SQLite transaction,
/// advances `sequenced` by `1`, and returns both [`ResponseBody::Ack`] and the sequenced
/// broadcast `(SeqNo, DaemonEvent)`.
pub fn commit_close_workspace(
    store: &mut StateStore,
    sequenced: &mut SequencedSnapshot,
    workspace_id: WorkspaceId,
) -> Result<(ResponseBody, (SeqNo, DaemonEvent)), RpcError> {
    let next_seq = sequenced.seq().next().ok_or_else(|| {
        RpcError::new(
            RpcErrorCode::IoError,
            "daemon event sequence counter overflowed",
        )
    })?;
    store
        .delete_workspace_with_event_seq(workspace_id, next_seq)
        .map_err(|err| map_daemon_error_to_rpc(&err))?;
    let event = DaemonEvent::WorkspaceRemoved { workspace_id };
    sequenced.apply(next_seq, &event).map_err(|err| {
        RpcError::new(
            RpcErrorCode::IoError,
            &format!("snapshot reducer error: {err}"),
        )
    })?;
    Ok((ResponseBody::Ack, (next_seq, event)))
}

/// Persists a newly spawned Terminal tab and its event sequence in one atomic SQLite transaction,
/// advances `sequenced` by `1`, and returns both [`ResponseBody::Tab`] and `(SeqNo, DaemonEvent)`.
pub fn commit_create_terminal_tab(
    store: &mut StateStore,
    sequenced: &mut SequencedSnapshot,
    tab_id: TabId,
    workspace_id: WorkspaceId,
    title: &str,
    holder_pid: Option<HolderPid>,
) -> Result<(ResponseBody, (SeqNo, DaemonEvent)), RpcError> {
    let next_seq = sequenced.seq().next().ok_or_else(|| {
        RpcError::new(
            RpcErrorCode::IoError,
            "daemon event sequence counter overflowed",
        )
    })?;
    let now = current_utc_timestamp().map_err(|err| map_daemon_error_to_rpc(&err))?;
    let persisted = store
        .insert_terminal_tab_with_event_seq(tab_id, workspace_id, title, holder_pid, &now, next_seq)
        .map_err(|err| map_daemon_error_to_rpc(&err))?;
    let event = DaemonEvent::TabUpserted {
        tab: persisted.record.clone(),
    };
    sequenced.apply(next_seq, &event).map_err(|err| {
        RpcError::new(
            RpcErrorCode::IoError,
            &format!("snapshot reducer error: {err}"),
        )
    })?;
    Ok((ResponseBody::Tab(persisted.record), (next_seq, event)))
}

/// Persists a Terminal tab's updated `OSC 0`/`2` title and advances `sequenced` by `1` whenever
/// `title` differs from the tab's currently persisted title; returns `Ok(None)` when unchanged.
pub fn commit_update_terminal_tab_title(
    store: &mut StateStore,
    sequenced: &mut SequencedSnapshot,
    tab_id: TabId,
    title: &str,
) -> Result<Option<(SeqNo, DaemonEvent)>, RpcError> {
    let current = sequenced
        .snapshot()
        .tabs
        .iter()
        .find(|tab| tab.tab_id == tab_id)
        .ok_or_else(|| {
            RpcError::new(RpcErrorCode::NotFound, &format!("tab '{tab_id}' not found"))
        })?;
    if current.title == title {
        return Ok(None);
    }

    let next_seq = sequenced.seq().next().ok_or_else(|| {
        RpcError::new(
            RpcErrorCode::IoError,
            "daemon event sequence counter overflowed",
        )
    })?;
    let now = current_utc_timestamp().map_err(|err| map_daemon_error_to_rpc(&err))?;
    let persisted = store
        .update_terminal_tab_title_with_event_seq(tab_id, title, &now, next_seq)
        .map_err(|err| map_daemon_error_to_rpc(&err))?;
    let event = DaemonEvent::TabUpserted {
        tab: persisted.record,
    };
    sequenced.apply(next_seq, &event).map_err(|err| {
        RpcError::new(
            RpcErrorCode::IoError,
            &format!("snapshot reducer error: {err}"),
        )
    })?;
    Ok(Some((next_seq, event)))
}

/// Deletes a Terminal tab row and advances `meta.last_event_seq` in one atomic SQLite transaction,
/// advances `sequenced` by `1`, and returns `(workspace_id, (SeqNo, DaemonEvent::TabRemoved))`.
pub fn commit_remove_terminal_tab(
    store: &mut StateStore,
    sequenced: &mut SequencedSnapshot,
    tab_id: TabId,
) -> Result<(WorkspaceId, (SeqNo, DaemonEvent)), RpcError> {
    commit_remove_tab(store, sequenced, tab_id)
}

/// Persists a newly spawned Agent tab (`title = "New agent"`, `ActivityStatus::Idle`,
/// `prompt_count = 0`) and its event sequence in one atomic SQLite transaction, advances
/// `sequenced` by `1`, and returns both [`ResponseBody::Tab`] and `(SeqNo, DaemonEvent)`.
pub fn commit_create_agent_tab(
    store: &mut StateStore,
    sequenced: &mut SequencedSnapshot,
    tab_id: TabId,
    workspace_id: WorkspaceId,
    harness: HarnessKind,
    acp_session_id: Option<&str>,
    holder_pid: Option<HolderPid>,
) -> Result<(ResponseBody, (SeqNo, DaemonEvent)), RpcError> {
    let next_seq = sequenced.seq().next().ok_or_else(|| {
        RpcError::new(
            RpcErrorCode::IoError,
            "daemon event sequence counter overflowed",
        )
    })?;
    let now = current_utc_timestamp().map_err(|err| map_daemon_error_to_rpc(&err))?;
    let persisted = store
        .insert_agent_tab(
            tab_id,
            workspace_id,
            harness,
            acp_session_id,
            holder_pid,
            next_seq,
            &now,
        )
        .map_err(|err| map_daemon_error_to_rpc(&err))?;
    let event = DaemonEvent::TabUpserted {
        tab: persisted.record.clone(),
    };
    sequenced.apply(next_seq, &event).map_err(|err| {
        RpcError::new(
            RpcErrorCode::IoError,
            &format!("snapshot reducer error: {err}"),
        )
    })?;
    Ok((ResponseBody::Tab(persisted.record), (next_seq, event)))
}

/// Controls whether [`commit_agent_update`] or [`commit_reconcile_agent_tab`] should attempt a
/// SQLite header write on the current call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AgentDbSyncPolicy {
    /// Normal operation: persist lifecycle and header transitions while skipping SQLite on
    /// high-frequency streaming token deltas.
    PersistHeaderChanges,
    /// A previous SQLite write failed and the retry backoff window has elapsed: attempt to persist
    /// the current header on this call even if this update is a streaming delta.
    RetryDirtyNow,
    /// A previous SQLite write failed and the retry backoff window has not yet elapsed: advance
    /// the live in-memory snapshot without touching SQLite, preserving `db_sync_dirty = true`.
    DeferDuringBackoff,
}

/// Outcome of committing a streamed [`AgentUpdate`] against the coordinator snapshot and SQLite.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentUpdateCommit {
    pub seq: SeqNo,
    pub event: DaemonEvent,
    /// `true` when SQLite remains out of sync with the live Agent tab header (either because a
    /// write failed on this call or was deferred during backoff).
    pub db_sync_dirty: bool,
    /// `true` when this call actually attempted a SQLite write (so the caller should update its
    /// retry backoff timer).
    pub attempted_sqlite_write: bool,
}

/// Outcome of reconciling an Agent tab header against a reattached [`AcpHolderHello`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentReconcileCommit {
    pub broadcast: Option<(SeqNo, DaemonEvent)>,
    /// `true` when SQLite remains out of sync with the live Agent tab header.
    pub db_sync_dirty: bool,
    /// `true` when this call actually attempted a SQLite write.
    pub attempted_sqlite_write: bool,
}

/// Flushes an Agent tab's current header from `sequenced` into SQLite.
///
/// Returns `true` when SQLite is synchronized (or the tab is no longer present in `sequenced`)
/// and `false` if SQLite rejected the write.
pub fn flush_agent_tab_header_to_store(
    store: &mut StateStore,
    sequenced: &SequencedSnapshot,
    tab_id: TabId,
) -> bool {
    let Some(tab) = sequenced
        .snapshot()
        .tabs
        .iter()
        .find(|tab| tab.tab_id == tab_id)
    else {
        return true;
    };
    let TabDetails::Agent(meta) = &tab.details else {
        return true;
    };
    match store.update_agent_tab(tab_id, &AgentTabUpdate {
        title: &tab.title,
        acp_session_id: meta.acp_session_id.as_deref(),
        status: meta.status,
        prompt_count: meta.prompt_count,
        status_updated_seq: meta.status_updated_seq,
        status_updated_at_utc: &meta.status_updated_at_utc,
        updated_at_utc: &tab.updated_at_utc,
    }) {
        Ok(_) => true,
        Err(err) => {
            tracing::warn!(%tab_id, %err, "deferred SQLite flush of Agent tab header failed");
            false
        },
    }
}

/// Applies a streamed [`AgentUpdate`] at the next monotonic sequence number and returns an
/// [`AgentUpdateCommit`] for client broadcast.
///
/// Persists to SQLite via [`StateStore::update_agent_tab`] on lifecycle and header transitions
/// (`TurnStarted`, `TurnFinished`, `TitleChanged`, `StatusChanged`) or when `retry_dirty_sync` is
/// `true` after a prior transient SQLite write failure, avoiding SQLite write amplification on
/// normal high-frequency streaming deltas (`ThoughtDelta`, `AssistantDelta`, `ToolCallUpserted`).
///
/// Because `acp-holder` has already committed the update, a transient SQLite write error still
/// advances `sequenced` and sets `db_sync_dirty = true` so the coordinator and connected clients
/// never diverge from the live holder; reducer errors still leave `sequenced` untouched.
pub fn commit_agent_update(
    store: &mut StateStore,
    sequenced: &mut SequencedSnapshot,
    tab_id: TabId,
    updated_at_utc: UtcTimestamp,
    update: AgentUpdate,
    sync_policy: AgentDbSyncPolicy,
) -> Result<AgentUpdateCommit, RpcError> {
    let next_seq = sequenced.seq().next().ok_or_else(|| {
        RpcError::new(
            RpcErrorCode::IoError,
            "daemon event sequence counter overflowed",
        )
    })?;
    let is_header_transition = matches!(
        update,
        AgentUpdate::TurnStarted { .. }
            | AgentUpdate::TurnFinished
            | AgentUpdate::TitleChanged { .. }
            | AgentUpdate::StatusChanged { .. }
    );
    let should_persist = match sync_policy {
        AgentDbSyncPolicy::PersistHeaderChanges => is_header_transition,
        AgentDbSyncPolicy::RetryDirtyNow => true,
        AgentDbSyncPolicy::DeferDuringBackoff => false,
    };
    let event = DaemonEvent::AgentUpdated {
        tab_id,
        updated_at_utc,
        update,
    };

    if !should_persist {
        sequenced.apply(next_seq, &event).map_err(|err| {
            RpcError::new(
                RpcErrorCode::IoError,
                &format!("snapshot reducer error: {err}"),
            )
        })?;
        return Ok(AgentUpdateCommit {
            seq: next_seq,
            event,
            db_sync_dirty: sync_policy == AgentDbSyncPolicy::DeferDuringBackoff,
            attempted_sqlite_write: false,
        });
    }

    let mut next_sequenced = sequenced.clone();
    next_sequenced.apply(next_seq, &event).map_err(|err| {
        RpcError::new(
            RpcErrorCode::IoError,
            &format!("snapshot reducer error: {err}"),
        )
    })?;
    let updated_tab = next_sequenced
        .snapshot()
        .tabs
        .iter()
        .find(|tab| tab.tab_id == tab_id)
        .ok_or_else(|| {
            RpcError::new(
                RpcErrorCode::NotFound,
                &format!("agent tab '{tab_id}' not found after reducer update"),
            )
        })?;
    let TabDetails::Agent(meta) = &updated_tab.details else {
        return Err(RpcError::new(
            RpcErrorCode::IoError,
            &format!("tab '{tab_id}' is not an Agent tab"),
        ));
    };

    let db_sync_dirty = match store.update_agent_tab(tab_id, &AgentTabUpdate {
        title: &updated_tab.title,
        acp_session_id: meta.acp_session_id.as_deref(),
        status: meta.status,
        prompt_count: meta.prompt_count,
        status_updated_seq: meta.status_updated_seq,
        status_updated_at_utc: &meta.status_updated_at_utc,
        updated_at_utc: &updated_tab.updated_at_utc,
    }) {
        Ok(_) => false,
        Err(err) => {
            tracing::warn!(
                %tab_id,
                %err,
                "failed to persist Agent tab update to SQLite; advancing live snapshot and deferring sync"
            );
            true
        },
    };

    *sequenced = next_sequenced;
    Ok(AgentUpdateCommit {
        seq: next_seq,
        event,
        db_sync_dirty,
        attempted_sqlite_write: true,
    })
}

/// Reconciles a persisted Agent tab's `holder_pid`, `acp_session_id`, `title`, `status`, and
/// `prompt_count` against a reattached [`AcpHolderHello`].
///
/// Refreshes `holder_pid` in SQLite when changed. Whenever any of `title`, `status`,
/// `prompt_count`, or `acp_session_id` changed, persists via [`StateStore::update_agent_tab`] and
/// advances `sequenced` via `DaemonEvent::TabUpserted`. If SQLite temporarily rejects the write
/// (or `sync_policy` is [`AgentDbSyncPolicy::DeferDuringBackoff`]), `sequenced` still advances to
/// match the authoritative holder hello and `db_sync_dirty` is set so subsequent retries
/// synchronize SQLite once the failure clears.
pub fn commit_reconcile_agent_tab(
    store: &mut StateStore,
    sequenced: &mut SequencedSnapshot,
    tab_id: TabId,
    hello: &AcpHolderHello,
    sync_policy: AgentDbSyncPolicy,
) -> Result<AgentReconcileCommit, RpcError> {
    let old_tab = sequenced
        .snapshot()
        .tabs
        .iter()
        .find(|tab| tab.tab_id == tab_id)
        .ok_or_else(|| RpcError::new(RpcErrorCode::NotFound, &format!("tab '{tab_id}' not found")))?
        .clone();
    let TabDetails::Agent(old_meta) = &old_tab.details else {
        return Err(RpcError::new(
            RpcErrorCode::IoError,
            &format!("tab '{tab_id}' is not an Agent tab"),
        ));
    };

    if hello.snapshot.prompt_count < old_meta.prompt_count {
        return Err(RpcError::new(
            RpcErrorCode::IoError,
            &format!(
                "reconnected AcpHolderHello for tab '{tab_id}' regressed prompt_count from {} to {}",
                old_meta.prompt_count, hello.snapshot.prompt_count
            ),
        ));
    }

    let next_acp_session_id = (!hello.acp_session_id.is_empty())
        .then_some(hello.acp_session_id.as_str())
        .or(old_meta.acp_session_id.as_deref());

    let title_changed = old_tab.title != hello.snapshot.title;
    let status_changed = old_meta.status != hello.snapshot.status;
    let prompt_count_changed = old_meta.prompt_count != hello.snapshot.prompt_count;
    let session_id_changed = old_meta.acp_session_id.as_deref() != next_acp_session_id;

    let now = current_utc_timestamp().map_err(|err| map_daemon_error_to_rpc(&err))?;
    let desired_holder_pid = HolderPid::try_new(hello.holder_pid).ok();

    if !title_changed && !status_changed && !prompt_count_changed && !session_id_changed {
        if sync_policy != AgentDbSyncPolicy::DeferDuringBackoff
            && let Some(new_pid) = desired_holder_pid
            && let Ok(Some(persisted)) = store.get_tab(tab_id)
            && persisted.holder_pid != Some(new_pid)
            && let Err(err) = store.update_tab_holder_pid(tab_id, Some(new_pid), &now)
        {
            tracing::debug!(%tab_id, %err, "failed to refresh reattached agent holder_pid");
        }
        let (db_sync_dirty, attempted_sqlite_write) = match sync_policy {
            AgentDbSyncPolicy::PersistHeaderChanges => (false, false),
            AgentDbSyncPolicy::DeferDuringBackoff => (true, false),
            AgentDbSyncPolicy::RetryDirtyNow => (
                !flush_agent_tab_header_to_store(store, sequenced, tab_id),
                true,
            ),
        };
        return Ok(AgentReconcileCommit {
            broadcast: None,
            db_sync_dirty,
            attempted_sqlite_write,
        });
    }

    let next_seq = sequenced.seq().next().ok_or_else(|| {
        RpcError::new(
            RpcErrorCode::IoError,
            "daemon event sequence counter overflowed",
        )
    })?;
    let status_updated_seq = if status_changed {
        next_seq
    } else {
        old_meta.status_updated_seq
    };
    let status_updated_at_utc = if status_changed {
        old_meta.status_updated_at_utc.clone().max(now.clone())
    } else {
        old_meta.status_updated_at_utc.clone()
    };
    let updated_at_utc = old_tab.updated_at_utc.clone().max(now.clone());

    let candidate_tab = TabRecord {
        tab_id,
        workspace_id: old_tab.workspace_id,
        title: hello.snapshot.title.clone(),
        details: TabDetails::Agent(AgentTabMeta {
            harness: old_meta.harness,
            acp_session_id: next_acp_session_id.map(str::to_owned),
            status: hello.snapshot.status,
            prompt_count: hello.snapshot.prompt_count,
            status_updated_seq,
            status_updated_at_utc: status_updated_at_utc.clone(),
        }),
        created_at_utc: old_tab.created_at_utc,
        updated_at_utc: updated_at_utc.clone(),
    };

    // Verify all protocol reducer invariants before touching SQLite.
    let event = DaemonEvent::TabUpserted { tab: candidate_tab };
    let mut probe_sequenced = sequenced.clone();
    probe_sequenced.apply(next_seq, &event).map_err(|err| {
        RpcError::new(
            RpcErrorCode::IoError,
            &format!("snapshot reducer error: {err}"),
        )
    })?;

    if sync_policy == AgentDbSyncPolicy::DeferDuringBackoff {
        *sequenced = probe_sequenced;
        return Ok(AgentReconcileCommit {
            broadcast: Some((next_seq, event)),
            db_sync_dirty: true,
            attempted_sqlite_write: false,
        });
    }

    let (broadcast_event, db_sync_dirty) = match store.update_agent_tab(tab_id, &AgentTabUpdate {
        title: &hello.snapshot.title,
        acp_session_id: next_acp_session_id,
        status: hello.snapshot.status,
        prompt_count: hello.snapshot.prompt_count,
        status_updated_seq,
        status_updated_at_utc: &status_updated_at_utc,
        updated_at_utc: &updated_at_utc,
    }) {
        Ok(persisted) => {
            if let Some(new_pid) = desired_holder_pid
                && persisted.holder_pid != Some(new_pid)
                && let Err(err) = store.update_tab_holder_pid(
                    tab_id,
                    Some(new_pid),
                    &persisted.record.updated_at_utc,
                )
            {
                tracing::debug!(%tab_id, %err, "failed to refresh reattached agent holder_pid");
            }
            let persisted_event = DaemonEvent::TabUpserted {
                tab: persisted.record,
            };
            sequenced.apply(next_seq, &persisted_event).map_err(|err| {
                RpcError::new(
                    RpcErrorCode::IoError,
                    &format!("snapshot reducer error: {err}"),
                )
            })?;
            (persisted_event, false)
        },
        Err(err) => {
            tracing::warn!(
                %tab_id,
                %err,
                "failed to persist reconciled Agent tab header to SQLite; advancing live snapshot and deferring sync"
            );
            *sequenced = probe_sequenced;
            (event, true)
        },
    };

    Ok(AgentReconcileCommit {
        broadcast: Some((next_seq, broadcast_event)),
        db_sync_dirty,
        attempted_sqlite_write: true,
    })
}

/// Deletes an Agent tab row and advances `meta.last_event_seq` in one atomic SQLite transaction,
/// advances `sequenced` by `1`, and returns `(workspace_id, (SeqNo, DaemonEvent::TabRemoved))`.
pub fn commit_remove_agent_tab(
    store: &mut StateStore,
    sequenced: &mut SequencedSnapshot,
    tab_id: TabId,
) -> Result<(WorkspaceId, (SeqNo, DaemonEvent)), RpcError> {
    commit_remove_tab(store, sequenced, tab_id)
}

fn commit_remove_tab(
    store: &mut StateStore,
    sequenced: &mut SequencedSnapshot,
    tab_id: TabId,
) -> Result<(WorkspaceId, (SeqNo, DaemonEvent)), RpcError> {
    let workspace_id = sequenced
        .snapshot()
        .tabs
        .iter()
        .find(|tab| tab.tab_id == tab_id)
        .map(|tab| tab.workspace_id)
        .ok_or_else(|| {
            RpcError::new(RpcErrorCode::NotFound, &format!("tab '{tab_id}' not found"))
        })?;

    let next_seq = sequenced.seq().next().ok_or_else(|| {
        RpcError::new(
            RpcErrorCode::IoError,
            "daemon event sequence counter overflowed",
        )
    })?;
    store
        .delete_tab_with_event_seq(tab_id, next_seq)
        .map_err(|err| map_daemon_error_to_rpc(&err))?;
    let event = DaemonEvent::TabRemoved { tab_id };
    sequenced.apply(next_seq, &event).map_err(|err| {
        RpcError::new(
            RpcErrorCode::IoError,
            &format!("snapshot reducer error: {err}"),
        )
    })?;
    Ok((workspace_id, (next_seq, event)))
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        atc_protocol::{ActivityStatus, AgentTabSnapshot, NEW_AGENT_TAB_TITLE, ToolCallStatus},
    };

    #[test]
    fn classify_request_routes_all_twenty_rpc_ops_and_rejects_unconfigured_harness() {
        let cfg = HarnessesConfig {
            agy: Some("agy".to_owned()),
            opencode: None,
        };
        let ws_id = WorkspaceId::from_bytes([0x11; 16]);
        let tab_id = TabId::from_bytes([0x22; 16]);

        assert_eq!(
            classify_request(RequestOp::GetSnapshot, &cfg),
            RequestDispatch::GetSnapshot
        );
        assert_eq!(
            classify_request(
                RequestOp::MatchWorkspacePaths {
                    sub_prefix: "workspace/a".to_owned(),
                },
                &cfg,
            ),
            RequestDispatch::AsyncMatchWorkspacePaths {
                sub_prefix: "workspace/a".to_owned(),
            }
        );
        assert_eq!(
            classify_request(RequestOp::ListHarnesses, &cfg),
            RequestDispatch::AsyncListHarnesses
        );
        assert_eq!(
            classify_request(
                RequestOp::CloseWorkspace {
                    workspace_id: ws_id
                },
                &cfg
            ),
            RequestDispatch::CloseWorkspace {
                workspace_id: ws_id
            }
        );
        assert_eq!(
            classify_request(
                RequestOp::CreateTerminalTab {
                    workspace_id: ws_id,
                    cols: 120,
                    rows: 40,
                    pixel_w: 960,
                    pixel_h: 640,
                },
                &cfg,
            ),
            RequestDispatch::AsyncCreateTerminalTab {
                workspace_id: ws_id,
                size: TerminalWindowSize {
                    cols: 120,
                    rows: 40,
                    pixel_w: 960,
                    pixel_h: 640,
                },
            }
        );
        assert_eq!(
            classify_request(RequestOp::AttachTerminalTab { tab_id }, &cfg),
            RequestDispatch::AttachTerminalTab { tab_id }
        );
        assert_eq!(
            classify_request(RequestOp::DetachTerminalTab { tab_id }, &cfg),
            RequestDispatch::DetachTerminalTab { tab_id }
        );
        assert_eq!(
            classify_request(
                RequestOp::ResizeTerminalTab {
                    tab_id,
                    cols: 100,
                    rows: 30,
                    pixel_w: 800,
                    pixel_h: 480,
                },
                &cfg,
            ),
            RequestDispatch::ResizeTerminalTab {
                tab_id,
                size: TerminalWindowSize {
                    cols: 100,
                    rows: 30,
                    pixel_w: 800,
                    pixel_h: 480,
                },
            }
        );
        assert_eq!(
            classify_request(RequestOp::CloseTerminalTab { tab_id }, &cfg),
            RequestDispatch::AsyncCloseTerminalTab { tab_id }
        );
        let rel = RelFilePath::try_new("src/lib.rs").expect("valid rel path");
        assert_eq!(
            classify_request(
                RequestOp::ReadFile {
                    workspace_id: ws_id,
                    rel_path: rel.clone(),
                },
                &cfg,
            ),
            RequestDispatch::AsyncReadFile {
                workspace_id: ws_id,
                rel_path: rel.clone(),
            }
        );
        let digest = Sha256Digest::from_bytes([0xab; 32]);
        assert_eq!(
            classify_request(
                RequestOp::WriteFile {
                    workspace_id: ws_id,
                    rel_path: rel.clone(),
                    content: "hello".to_owned(),
                    expected_sha256: digest,
                },
                &cfg,
            ),
            RequestDispatch::AsyncWriteFile {
                workspace_id: ws_id,
                rel_path: rel,
                content: "hello".to_owned(),
                expected_sha256: digest,
            }
        );

        // Unconfigured harness returns `HarnessNotConfigured` immediately.
        assert!(matches!(
            classify_request(
                RequestOp::CreateAgentTab {
                    workspace_id: ws_id,
                    harness: HarnessKind::Opencode,
                },
                &cfg,
            ),
            RequestDispatch::ImmediateError(RpcError {
                code: RpcErrorCode::HarnessNotConfigured,
                ..
            })
        ));

        // Configured harness dispatches asynchronously.
        assert_eq!(
            classify_request(
                RequestOp::CreateAgentTab {
                    workspace_id: ws_id,
                    harness: HarnessKind::Agy,
                },
                &cfg,
            ),
            RequestDispatch::AsyncCreateAgentTab {
                workspace_id: ws_id,
                harness: HarnessKind::Agy,
            }
        );

        assert_eq!(
            classify_request(RequestOp::GetAgentTabState { tab_id }, &cfg),
            RequestDispatch::GetAgentTabState { tab_id }
        );
        let prompt_blocks = vec![PromptBlock::Text {
            text: "Inspect diff".to_owned(),
        }];
        assert_eq!(
            classify_request(
                RequestOp::SendAgentPrompt {
                    tab_id,
                    blocks: prompt_blocks.clone(),
                },
                &cfg,
            ),
            RequestDispatch::SendAgentPrompt {
                tab_id,
                blocks: prompt_blocks,
            }
        );
        assert_eq!(
            classify_request(RequestOp::CancelAgentTurn { tab_id }, &cfg),
            RequestDispatch::CancelAgentTurn { tab_id }
        );
        assert_eq!(
            classify_request(RequestOp::CloseAgentTab { tab_id }, &cfg),
            RequestDispatch::AsyncCloseAgentTab { tab_id }
        );

        assert_eq!(
            classify_request(
                RequestOp::ReadWorkspaceTree {
                    workspace_id: ws_id,
                },
                &cfg,
            ),
            RequestDispatch::AsyncReadWorkspaceTree {
                workspace_id: ws_id,
            }
        );
        assert_eq!(
            classify_request(
                RequestOp::ReadGitChanges {
                    workspace_id: ws_id,
                },
                &cfg,
            ),
            RequestDispatch::AsyncReadGitChanges {
                workspace_id: ws_id,
            }
        );
        assert_eq!(
            classify_request(
                RequestOp::ReadGitDiff {
                    workspace_id: ws_id,
                    section: DiffSection::Staged,
                    rel_path: RelFilePath::try_new("src/lib.rs").expect("valid rel_path"),
                },
                &cfg,
            ),
            RequestDispatch::AsyncReadGitDiff {
                workspace_id: ws_id,
                section: DiffSection::Staged,
                rel_path: RelFilePath::try_new("src/lib.rs").expect("valid rel_path"),
            }
        );
    }

    #[test]
    fn commit_agent_tab_lifecycle_avoids_sqlite_writes_on_streaming_deltas_and_reconciles()
    -> Result<(), Box<dyn core::error::Error>> {
        let mut store = StateStore::open_in_memory()?;
        let mut sequenced = store.load_sequenced_snapshot(&[HarnessKind::Agy])?;

        let sub = HomeSubPath::try_new("workspace/acp-test")?;
        let canon = CanonicalWorkspacePath::try_new("/home/alice/workspace/acp-test")?;
        let (ws_body, _) = commit_create_workspace(&mut store, &mut sequenced, &sub, &canon, None)
            .map_err(|err| format!("create ws failed: {err:?}"))?;
        let ws_id = match ws_body {
            ResponseBody::Workspace(ws) => ws.workspace_id,
            other => panic!("expected Workspace response, got {other:?}"),
        };

        let tab_id = TabId::from_bytes([0x55; 16]);
        let holder_pid = HolderPid::try_new(42_000)?;
        let (tab_body, (seq2, evt2)) = commit_create_agent_tab(
            &mut store,
            &mut sequenced,
            tab_id,
            ws_id,
            HarnessKind::Agy,
            Some("sess-1"),
            Some(holder_pid),
        )
        .map_err(|err| format!("create agent tab failed: {err:?}"))?;
        assert_eq!(seq2, SeqNo::new(2));
        let created_tab = match tab_body {
            ResponseBody::Tab(tab) => tab,
            other => panic!("expected Tab response, got {other:?}"),
        };
        assert_eq!(created_tab.title, NEW_AGENT_TAB_TITLE);
        assert_eq!(evt2, DaemonEvent::TabUpserted { tab: created_tab });

        // 1. TurnStarted persists to SQLite (`Working`, `prompt_count = 1`, fallback title).
        let t1 = UtcTimestamp::from_unix_millis(1_800_000_000_100)?;
        let c3 = commit_agent_update(
            &mut store,
            &mut sequenced,
            tab_id,
            t1.clone(),
            AgentUpdate::TurnStarted {
                entry_id: "e1".to_owned(),
                blocks: vec![PromptBlock::Text {
                    text: "Fix bug".to_owned(),
                }],
                submitted_at_utc: t1.clone(),
            },
            AgentDbSyncPolicy::PersistHeaderChanges,
        )
        .map_err(|err| format!("TurnStarted failed: {err:?}"))?;
        assert_eq!(c3.seq, SeqNo::new(3));
        assert!(!c3.db_sync_dirty);
        assert!(c3.attempted_sqlite_write);
        let db_after_start = store.get_tab(tab_id)?.expect("persisted tab");
        assert_eq!(db_after_start.record.title, "Fix bug");
        assert_eq!(db_after_start.record.updated_at_utc, t1);
        assert!(matches!(
            db_after_start.record.details,
            TabDetails::Agent(ref meta)
                if meta.status == ActivityStatus::Working
                    && meta.prompt_count == 1
                    && meta.status_updated_seq == SeqNo::new(3)
        ));

        // 2. Streaming deltas (`ThoughtDelta`, `ToolCallUpserted`, `AssistantDelta`) advance
        //    in-memory `sequenced` without touching SQLite (`updated_at_utc` in SQLite stays `t1`).
        let t_delta = UtcTimestamp::from_unix_millis(1_800_000_000_900)?;
        let c4 = commit_agent_update(
            &mut store,
            &mut sequenced,
            tab_id,
            t_delta.clone(),
            AgentUpdate::ThoughtDelta {
                entry_id: "e2".to_owned(),
                text_delta: "Thinking...".to_owned(),
                is_complete: false,
            },
            AgentDbSyncPolicy::PersistHeaderChanges,
        )
        .map_err(|err| format!("ThoughtDelta failed: {err:?}"))?;
        let c5 = commit_agent_update(
            &mut store,
            &mut sequenced,
            tab_id,
            t_delta.clone(),
            AgentUpdate::ToolCallUpserted {
                tool_call_id: "tc-1".to_owned(),
                title: "Read".to_owned(),
                detail: None,
                status: ToolCallStatus::InProgress,
            },
            AgentDbSyncPolicy::PersistHeaderChanges,
        )
        .map_err(|err| format!("ToolCallUpserted failed: {err:?}"))?;
        let c6 = commit_agent_update(
            &mut store,
            &mut sequenced,
            tab_id,
            t_delta.clone(),
            AgentUpdate::AssistantDelta {
                entry_id: "e3".to_owned(),
                markdown_delta: "Done.".to_owned(),
            },
            AgentDbSyncPolicy::PersistHeaderChanges,
        )
        .map_err(|err| format!("AssistantDelta failed: {err:?}"))?;
        assert_eq!(
            (c4.seq, c5.seq, c6.seq),
            (SeqNo::new(4), SeqNo::new(5), SeqNo::new(6))
        );
        assert!(
            !c4.attempted_sqlite_write && !c5.attempted_sqlite_write && !c6.attempted_sqlite_write
        );
        assert_eq!(sequenced.seq(), SeqNo::new(6));
        let db_after_deltas = store.get_tab(tab_id)?.expect("persisted tab");
        assert_eq!(
            db_after_deltas.record.updated_at_utc, t1,
            "streaming token deltas must not trigger SQLite writes"
        );
        assert_eq!(store.stored_event_seq()?, SeqNo::new(3));

        // 3. TitleChanged persists title while preserving `status_updated_seq`.
        let t_title = UtcTimestamp::from_unix_millis(1_800_000_001_000)?;
        let c7 = commit_agent_update(
            &mut store,
            &mut sequenced,
            tab_id,
            t_title.clone(),
            AgentUpdate::TitleChanged {
                title: "Renamed Agent".to_owned(),
            },
            AgentDbSyncPolicy::PersistHeaderChanges,
        )
        .map_err(|err| format!("TitleChanged failed: {err:?}"))?;
        assert_eq!(c7.seq, SeqNo::new(7));
        assert!(!c7.db_sync_dirty);
        let db_after_title = store.get_tab(tab_id)?.expect("persisted tab");
        assert_eq!(db_after_title.record.title, "Renamed Agent");
        assert_eq!(db_after_title.record.updated_at_utc, t_title);

        // 4. TurnFinished persists `Done` and advances `status_updated_seq` + `meta.last_event_seq`.
        let t_done = UtcTimestamp::from_unix_millis(1_800_000_002_000)?;
        let c8 = commit_agent_update(
            &mut store,
            &mut sequenced,
            tab_id,
            t_done,
            AgentUpdate::TurnFinished,
            AgentDbSyncPolicy::PersistHeaderChanges,
        )
        .map_err(|err| format!("TurnFinished failed: {err:?}"))?;
        assert_eq!(c8.seq, SeqNo::new(8));
        assert!(!c8.db_sync_dirty);
        assert_eq!(store.stored_event_seq()?, SeqNo::new(8));

        // 5. Reconciling identical hello is a no-op (`broadcast == None`), while changed header emits `TabUpserted`.
        let unchanged_hello = AcpHolderHello {
            tab_id,
            harness: HarnessKind::Agy,
            holder_pid: 42_001,
            harness_pid: 42_002,
            acp_session_id: "sess-1".to_owned(),
            snapshot: AgentTabSnapshot {
                tab_id,
                title: "Renamed Agent".to_owned(),
                status: ActivityStatus::Done,
                prompt_count: 1,
                entries: Vec::new(),
            },
            harness_exited: false,
        };
        assert_eq!(
            commit_reconcile_agent_tab(
                &mut store,
                &mut sequenced,
                tab_id,
                &unchanged_hello,
                AgentDbSyncPolicy::PersistHeaderChanges,
            )
            .map_err(|err| format!("reconcile unchanged failed: {err:?}"))?,
            AgentReconcileCommit {
                broadcast: None,
                db_sync_dirty: false,
                attempted_sqlite_write: false,
            }
        );
        assert_eq!(
            store.get_tab(tab_id)?.expect("tab").holder_pid,
            Some(HolderPid::try_new(42_001)?)
        );

        let updated_hello = AcpHolderHello {
            snapshot: AgentTabSnapshot {
                tab_id,
                title: "Reconciled Offline Title".to_owned(),
                status: ActivityStatus::Working,
                prompt_count: 2,
                entries: Vec::new(),
            },
            ..unchanged_hello
        };
        let reconciled = commit_reconcile_agent_tab(
            &mut store,
            &mut sequenced,
            tab_id,
            &updated_hello,
            AgentDbSyncPolicy::PersistHeaderChanges,
        )
        .map_err(|err| format!("reconcile changed failed: {err:?}"))?;
        assert!(!reconciled.db_sync_dirty);
        assert!(reconciled.attempted_sqlite_write);
        let (seq9, evt9) = reconciled
            .broadcast
            .expect("expected TabUpserted on header change");
        assert_eq!(seq9, SeqNo::new(9));
        assert!(matches!(
            evt9,
            DaemonEvent::TabUpserted { ref tab }
                if tab.title == "Reconciled Offline Title"
                    && matches!(
                        tab.details,
                        TabDetails::Agent(ref meta)
                            if meta.status == ActivityStatus::Working
                                && meta.prompt_count == 2
                                && meta.status_updated_seq == SeqNo::new(9)
                    )
        ));

        // 6. Remove agent tab cleanly.
        let (removed_ws, (seq10, evt10)) =
            commit_remove_agent_tab(&mut store, &mut sequenced, tab_id)
                .map_err(|err| format!("remove agent tab failed: {err:?}"))?;
        assert_eq!(removed_ws, ws_id);
        assert_eq!(seq10, SeqNo::new(10));
        assert_eq!(evt10, DaemonEvent::TabRemoved { tab_id });
        assert!(store.get_tab(tab_id)?.is_none());
        Ok(())
    }

    #[test]
    fn commit_agent_update_survives_transient_sqlite_write_failure_and_recovers()
    -> Result<(), Box<dyn core::error::Error>> {
        let tmp_dir =
            std::env::temp_dir().join(format!("atc-rpc-dispatch-dirty-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp_dir);
        std::fs::create_dir_all(&tmp_dir)?;
        std::fs::set_permissions(
            &tmp_dir,
            std::os::unix::fs::PermissionsExt::from_mode(0o700),
        )?;
        let db_path = tmp_dir.join("state.db");

        let mut store = StateStore::open(&db_path)?;
        let mut sequenced = store.load_sequenced_snapshot(&[HarnessKind::Agy])?;

        let sub = HomeSubPath::try_new("workspace/dirty-test")?;
        let canon = CanonicalWorkspacePath::try_new("/home/alice/workspace/dirty-test")?;
        let (ws_body, _) = commit_create_workspace(&mut store, &mut sequenced, &sub, &canon, None)
            .map_err(|err| format!("create ws failed: {err:?}"))?;
        let ws_id = match ws_body {
            ResponseBody::Workspace(ws) => ws.workspace_id,
            other => panic!("expected Workspace response, got {other:?}"),
        };

        let tab_id = TabId::from_bytes([0x66; 16]);
        let holder_pid = HolderPid::try_new(42_100)?;
        let _ = commit_create_agent_tab(
            &mut store,
            &mut sequenced,
            tab_id,
            ws_id,
            HarnessKind::Agy,
            Some("sess-dirty"),
            Some(holder_pid),
        )
        .map_err(|err| format!("create agent tab failed: {err:?}"))?;

        let t1 = UtcTimestamp::from_unix_millis(1_800_000_010_000)?;
        let start1 = commit_agent_update(
            &mut store,
            &mut sequenced,
            tab_id,
            t1.clone(),
            AgentUpdate::TurnStarted {
                entry_id: "u1".to_owned(),
                blocks: vec![PromptBlock::Text {
                    text: "Prompt 1".to_owned(),
                }],
                submitted_at_utc: t1,
            },
            AgentDbSyncPolicy::PersistHeaderChanges,
        )
        .map_err(|err| format!("TurnStarted 1 failed: {err:?}"))?;
        assert!(!start1.db_sync_dirty);
        assert!(start1.attempted_sqlite_write);

        // Simulate transient SQLite failure on `UPDATE tabs`.
        let fault_conn = rusqlite::Connection::open(&db_path)?;
        fault_conn.execute_batch(
            "CREATE TRIGGER fail_tabs_update BEFORE UPDATE ON tabs \
             BEGIN SELECT RAISE(ABORT, 'simulated transient write failure'); END;",
        )?;

        // TurnFinished MUST still advance live `sequenced` (`Working -> Done`) and flag `db_sync_dirty`.
        let t2 = UtcTimestamp::from_unix_millis(1_800_000_020_000)?;
        let finish1 = commit_agent_update(
            &mut store,
            &mut sequenced,
            tab_id,
            t2,
            AgentUpdate::TurnFinished,
            AgentDbSyncPolicy::PersistHeaderChanges,
        )
        .map_err(|err| format!("TurnFinished under transient SQLite fault failed: {err:?}"))?;
        assert!(finish1.db_sync_dirty);
        assert!(finish1.attempted_sqlite_write);
        assert_eq!(
            sequenced.snapshot().workspace_activity_status(ws_id),
            ActivityStatus::Done
        );

        // During backoff cooldown (`DeferDuringBackoff`), both TurnStarted and streaming token
        // deltas MUST advance live `sequenced` cleanly WITHOUT touching SQLite.
        let t3 = UtcTimestamp::from_unix_millis(1_800_000_030_000)?;
        let start2 = commit_agent_update(
            &mut store,
            &mut sequenced,
            tab_id,
            t3.clone(),
            AgentUpdate::TurnStarted {
                entry_id: "u2".to_owned(),
                blocks: vec![PromptBlock::Text {
                    text: "Prompt 2".to_owned(),
                }],
                submitted_at_utc: t3,
            },
            AgentDbSyncPolicy::DeferDuringBackoff,
        )
        .map_err(|err| format!("TurnStarted 2 during backoff failed: {err:?}"))?;
        assert!(start2.db_sync_dirty);
        assert!(!start2.attempted_sqlite_write);
        assert_eq!(
            sequenced.snapshot().workspace_activity_status(ws_id),
            ActivityStatus::Working
        );

        let t_tok = UtcTimestamp::from_unix_millis(1_800_000_035_000)?;
        let deferred_delta = commit_agent_update(
            &mut store,
            &mut sequenced,
            tab_id,
            t_tok,
            AgentUpdate::AssistantDelta {
                entry_id: "a2".to_owned(),
                markdown_delta: "Streaming during backoff".to_owned(),
            },
            AgentDbSyncPolicy::DeferDuringBackoff,
        )
        .map_err(|err| format!("deferred token delta failed: {err:?}"))?;
        assert!(deferred_delta.db_sync_dirty);
        assert!(!deferred_delta.attempted_sqlite_write);

        // Clear the transient SQLite failure -> once backoff elapses (`RetryDirtyNow`), SQLite catches up!
        fault_conn.execute_batch("DROP TRIGGER fail_tabs_update;")?;
        drop(fault_conn);

        let t4 = UtcTimestamp::from_unix_millis(1_800_000_040_000)?;
        let delta = commit_agent_update(
            &mut store,
            &mut sequenced,
            tab_id,
            t4,
            AgentUpdate::AssistantDelta {
                entry_id: "a2".to_owned(),
                markdown_delta: " Recovered".to_owned(),
            },
            AgentDbSyncPolicy::RetryDirtyNow,
        )
        .map_err(|err| format!("dirty sync retry failed: {err:?}"))?;
        assert!(!delta.db_sync_dirty);
        assert!(delta.attempted_sqlite_write);

        let persisted = store.get_tab(tab_id)?.expect("persisted tab");
        assert!(matches!(
            persisted.record.details,
            TabDetails::Agent(ref meta)
                if meta.status == ActivityStatus::Working && meta.prompt_count == 2
        ));

        let _ = std::fs::remove_dir_all(&tmp_dir);
        Ok(())
    }

    #[test]
    fn commit_create_and_close_workspace_advance_sequenced_snapshot_and_preserve_open_tabs_error()
    -> Result<(), Box<dyn core::error::Error>> {
        let mut store = StateStore::open_in_memory()?;
        let mut sequenced = store.load_sequenced_snapshot(&[])?;
        assert_eq!(sequenced.seq(), SeqNo::ZERO);

        let sub = HomeSubPath::try_new("workspace/atc")?;
        let canon = CanonicalWorkspacePath::try_new("/home/alice/workspace/atc")?;

        let (body, (seq1, evt1)) =
            commit_create_workspace(&mut store, &mut sequenced, &sub, &canon, None)
                .map_err(|err| format!("create failed: {err:?}"))?;
        assert_eq!(seq1, SeqNo::new(1));
        assert_eq!(sequenced.seq(), SeqNo::new(1));
        assert_eq!(store.stored_event_seq()?, SeqNo::new(1));
        let ws = match body {
            ResponseBody::Workspace(ws) => ws,
            other => panic!("expected Workspace response, got {other:?}"),
        };
        assert_eq!(evt1, DaemonEvent::WorkspaceUpserted {
            workspace: ws.clone()
        });

        // Duplicate canonical path maps cleanly to `WorkspaceAlreadyOpen`.
        let dup_err = commit_create_workspace(&mut store, &mut sequenced, &sub, &canon, None)
            .expect_err("duplicate workspace must fail");
        assert_eq!(dup_err.code, RpcErrorCode::WorkspaceAlreadyOpen);
        assert_eq!(sequenced.seq(), SeqNo::new(1));

        // Closing a workspace that holds an open tab maps to `WorkspaceHasOpenTabs` with `open_tabs`.
        let now = current_utc_timestamp()?;
        store.insert_terminal_tab(
            TabId::from_bytes([0xaa; 16]),
            ws.workspace_id,
            "Terminal",
            None,
            &now,
        )?;
        let has_tabs = commit_close_workspace(&mut store, &mut sequenced, ws.workspace_id)
            .expect_err("workspace with open tab must fail close");
        assert_eq!(has_tabs.code, RpcErrorCode::WorkspaceHasOpenTabs);
        assert_eq!(has_tabs.open_tabs, Some(1));

        // Delete the tab directly and close workspace -> advances to seq 2 and emits WorkspaceRemoved.
        store.delete_tab(TabId::from_bytes([0xaa; 16]))?;
        let (ack, (seq2, evt2)) =
            commit_close_workspace(&mut store, &mut sequenced, ws.workspace_id)
                .map_err(|err| format!("close failed: {err:?}"))?;
        assert_eq!(ack, ResponseBody::Ack);
        assert_eq!(seq2, SeqNo::new(2));
        assert_eq!(evt2, DaemonEvent::WorkspaceRemoved {
            workspace_id: ws.workspace_id,
        });
        assert!(sequenced.snapshot().workspaces.is_empty());
        assert_eq!(store.stored_event_seq()?, SeqNo::new(2));
        Ok(())
    }
}
