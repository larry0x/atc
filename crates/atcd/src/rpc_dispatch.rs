use {
    crate::{
        config::HarnessesConfig,
        error::DaemonError,
        store::{
            CanonicalWorkspacePath, HolderPid, StateStore, current_utc_timestamp,
            generate_workspace_id,
        },
        terminal::flow::TerminalWindowSize,
    },
    atc_protocol::{
        DaemonEvent, DiffSection, HomeSubPath, RelFilePath, RequestOp, ResponseBody, RpcError,
        RpcErrorCode, SeqNo, SequencedSnapshot, Sha256Digest, TabId, WorkspaceGitSummary,
        WorkspaceId,
    },
    std::io::ErrorKind,
};

/// Classification of an incoming [`RequestOp`] deciding whether the coordinator handles it
/// synchronously, spawns an asynchronous worker, or returns a deterministic stub [`RpcError`].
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
        RequestOp::GetAgentTabState { .. }
        | RequestOp::SendAgentPrompt { .. }
        | RequestOp::CancelAgentTurn { .. }
        | RequestOp::CloseAgentTab { .. } => RpcError::new(
            RpcErrorCode::IoError,
            "ACP agent tab RPCs are not yet implemented (planned for Phase 4)",
        ),
        RequestOp::GetSnapshot
        | RequestOp::MatchWorkspacePaths { .. }
        | RequestOp::CreateWorkspace { .. }
        | RequestOp::CloseWorkspace { .. }
        | RequestOp::ListHarnesses
        | RequestOp::CreateTerminalTab { .. }
        | RequestOp::AttachTerminalTab { .. }
        | RequestOp::DetachTerminalTab { .. }
        | RequestOp::ResizeTerminalTab { .. }
        | RequestOp::CloseTerminalTab { .. }
        | RequestOp::ReadWorkspaceTree { .. }
        | RequestOp::ReadFile { .. }
        | RequestOp::WriteFile { .. }
        | RequestOp::ReadGitChanges { .. }
        | RequestOp::ReadGitDiff { .. } => RpcError::new(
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
    use {super::*, atc_protocol::HarnessKind};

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
        // Unimplemented Phase 4 ops return deterministic `IoError`.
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
