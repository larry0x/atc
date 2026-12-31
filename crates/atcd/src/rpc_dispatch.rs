use {
    crate::{
        config::HarnessesConfig,
        error::DaemonError,
        store::{CanonicalWorkspacePath, StateStore, current_utc_timestamp, generate_workspace_id},
    },
    atc_protocol::{
        DaemonEvent, HomeSubPath, RequestOp, ResponseBody, RpcError, RpcErrorCode, SeqNo,
        SequencedSnapshot, WorkspaceId,
    },
    std::io::ErrorKind,
};

/// Classification of an incoming [`RequestOp`] deciding whether the coordinator handles it
/// synchronously, spawns an asynchronous worker, or returns a deterministic stub [`RpcError`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RequestDispatch {
    GetSnapshot,
    CloseWorkspace { workspace_id: WorkspaceId },
    AsyncCreateWorkspace { sub_path: HomeSubPath },
    AsyncListHarnesses,
    ImmediateError(RpcError),
}

/// Pure classifier mapping a [`RequestOp`] into its coordinator dispatch action.
pub fn classify_request(op: RequestOp, harnesses: &HarnessesConfig) -> RequestDispatch {
    match op {
        RequestOp::GetSnapshot => RequestDispatch::GetSnapshot,
        RequestOp::CreateWorkspace { sub_path } => {
            RequestDispatch::AsyncCreateWorkspace { sub_path }
        },
        RequestOp::CloseWorkspace { workspace_id } => {
            RequestDispatch::CloseWorkspace { workspace_id }
        },
        RequestOp::ListHarnesses => RequestDispatch::AsyncListHarnesses,
        other => RequestDispatch::ImmediateError(stub_rpc_error(&other, harnesses)),
    }
}

/// Returns a deterministic [`RpcError`] for operations not yet wired in the current phase.
pub fn stub_rpc_error(op: &RequestOp, harnesses: &HarnessesConfig) -> RpcError {
    match op {
        RequestOp::CreateAgentTab { harness, .. } => {
            if harnesses.executable_for(*harness).is_none() {
                RpcError::new(
                    RpcErrorCode::HarnessNotConfigured,
                    &format!(
                        "harness '{}' is not configured under [harnesses] in atcd.toml",
                        harness.display_name()
                    ),
                )
            } else {
                RpcError::new(
                    RpcErrorCode::IoError,
                    "CreateAgentTab is not yet implemented (planned for Phase 4)",
                )
            }
        },
        RequestOp::CreateTerminalTab { .. }
        | RequestOp::AttachTerminalTab { .. }
        | RequestOp::DetachTerminalTab { .. }
        | RequestOp::ResizeTerminalTab { .. }
        | RequestOp::CloseTerminalTab { .. } => RpcError::new(
            RpcErrorCode::IoError,
            "terminal tab supervision RPCs are not yet wired (planned for PR 2.8)",
        ),
        RequestOp::MatchWorkspacePaths { .. }
        | RequestOp::ReadWorkspaceTree { .. }
        | RequestOp::ReadFile { .. }
        | RequestOp::WriteFile { .. }
        | RequestOp::ReadGitChanges { .. }
        | RequestOp::ReadGitDiff { .. } => RpcError::new(
            RpcErrorCode::IoError,
            "workspace path, file, and Git diff RPCs are not yet implemented (planned for Phase 3)",
        ),
        RequestOp::GetAgentTabState { .. }
        | RequestOp::SendAgentPrompt { .. }
        | RequestOp::CancelAgentTurn { .. }
        | RequestOp::CloseAgentTab { .. } => RpcError::new(
            RpcErrorCode::IoError,
            "ACP agent tab RPCs are not yet implemented (planned for Phase 4)",
        ),
        RequestOp::GetSnapshot
        | RequestOp::CreateWorkspace { .. }
        | RequestOp::CloseWorkspace { .. }
        | RequestOp::ListHarnesses => RpcError::new(
            RpcErrorCode::IoError,
            "operation should be handled directly rather than stubbed",
        ),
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

/// Persists a newly resolved workspace in `store`, advances `sequenced` by `1`, and returns both
/// the RPC [`ResponseBody::Workspace`] and the sequenced broadcast `(SeqNo, DaemonEvent)`.
pub fn commit_create_workspace(
    store: &mut StateStore,
    sequenced: &mut SequencedSnapshot,
    sub_path: &HomeSubPath,
    canonical_path: &CanonicalWorkspacePath,
) -> Result<(ResponseBody, (SeqNo, DaemonEvent)), RpcError> {
    let next_seq = sequenced.seq().next().ok_or_else(|| {
        RpcError::new(
            RpcErrorCode::IoError,
            "daemon event sequence counter overflowed",
        )
    })?;
    let now = current_utc_timestamp().map_err(|err| map_daemon_error_to_rpc(&err))?;
    let workspace_id = generate_workspace_id();

    let persisted = store
        .insert_workspace(workspace_id, canonical_path, sub_path, &now)
        .map_err(|err| map_daemon_error_to_rpc(&err))?;
    let event = DaemonEvent::WorkspaceUpserted {
        workspace: persisted.record.clone(),
    };
    commit_sequenced_event(store, sequenced, next_seq, event.clone())?;
    Ok((ResponseBody::Workspace(persisted.record), (next_seq, event)))
}

/// Deletes an empty workspace from `store`, advances `sequenced` by `1`, and returns both
/// [`ResponseBody::Ack`] and the sequenced broadcast `(SeqNo, DaemonEvent)`.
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
        .delete_workspace(workspace_id)
        .map_err(|err| map_daemon_error_to_rpc(&err))?;
    let event = DaemonEvent::WorkspaceRemoved { workspace_id };
    commit_sequenced_event(store, sequenced, next_seq, event.clone())?;
    Ok((ResponseBody::Ack, (next_seq, event)))
}

fn commit_sequenced_event(
    store: &mut StateStore,
    sequenced: &mut SequencedSnapshot,
    next_seq: SeqNo,
    event: DaemonEvent,
) -> Result<(), RpcError> {
    store
        .record_event_seq(next_seq)
        .map_err(|err| map_daemon_error_to_rpc(&err))?;
    sequenced.apply(next_seq, &event).map_err(|err| {
        RpcError::new(
            RpcErrorCode::IoError,
            &format!("snapshot reducer error: {err}"),
        )
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        atc_protocol::{HarnessKind, TabId},
    };

    #[test]
    fn classify_request_routes_phase_2_7_ops_and_deterministic_stubs() {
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

        // Configured harness returns deterministic Phase 4 stub `IoError`.
        assert!(matches!(
            classify_request(
                RequestOp::CreateAgentTab {
                    workspace_id: ws_id,
                    harness: HarnessKind::Agy,
                },
                &cfg,
            ),
            RequestDispatch::ImmediateError(RpcError {
                code: RpcErrorCode::IoError,
                ..
            })
        ));

        // Phase 3 and unimplemented Phase 4 ops return deterministic `IoError`.
        assert!(matches!(
            classify_request(
                RequestOp::ReadWorkspaceTree {
                    workspace_id: ws_id
                },
                &cfg
            ),
            RequestDispatch::ImmediateError(RpcError {
                code: RpcErrorCode::IoError,
                ..
            })
        ));
        assert!(matches!(
            classify_request(RequestOp::GetAgentTabState { tab_id }, &cfg),
            RequestDispatch::ImmediateError(RpcError {
                code: RpcErrorCode::IoError,
                ..
            })
        ));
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
            commit_create_workspace(&mut store, &mut sequenced, &sub, &canon)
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
        let dup_err = commit_create_workspace(&mut store, &mut sequenced, &sub, &canon)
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
