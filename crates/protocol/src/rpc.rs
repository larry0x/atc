use {
    crate::{
        digest::Sha256Digest,
        id::{BootId, MachineName, RequestId, SeqNo, TabId, WorkspaceId},
        path::{HomeSubPath, RelFilePath},
        records::{
            AgentTabSnapshot, AgentUpdate, DaemonSnapshot, DiffSection, FileDiff, FileReadResult,
            GitChanges, HarnessAvailability, HarnessKind, PromptBlock, TabRecord,
            WorkspacePathMatches, WorkspaceRecord, WorkspaceTree, WriteFileResult,
        },
        timestamp::UtcTimestamp,
    },
    serde::{Deserialize, Serialize},
};

/// Wire protocol version negotiated during `ClientControl::Hello` and `ServerControl::Hello`.
pub const PROTOCOL_VERSION: u32 = 1;

/// Deterministic error code returned inside [`RpcError`] when an RPC request is rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RpcErrorCode {
    InvalidPath,
    NotADirectory,
    PermissionDenied,
    NotFound,
    WorkspaceAlreadyOpen,
    WorkspaceHasOpenTabs,
    HarnessNotConfigured,
    HarnessSpawnFailed,
    TurnAlreadyActive,
    IoError,
}

/// Structured RPC failure payload carried in `ServerControl::Response`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RpcError {
    pub code: RpcErrorCode,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open_tabs: Option<u32>,
}

impl RpcError {
    pub fn new(code: RpcErrorCode, message: &str) -> Self {
        Self {
            code,
            message: message.to_owned(),
            open_tabs: None,
        }
    }

    pub fn workspace_has_open_tabs(open_tabs: u32, message: &str) -> Self {
        Self {
            code: RpcErrorCode::WorkspaceHasOpenTabs,
            message: message.to_owned(),
            open_tabs: Some(open_tabs),
        }
    }
}

/// JSON control message sent from `atc` client to `atcd` daemon over `0x01` frames.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientControl {
    Hello {
        protocol_version: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        auth_token: Option<String>,
    },
    Request {
        id: RequestId,
        op: RequestOp,
    },
}

/// Complete catalog of client-to-daemon RPC operations in version `1`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum RequestOp {
    GetSnapshot,

    // Workspace and directory operations
    MatchWorkspacePaths {
        sub_prefix: String,
    },
    CreateWorkspace {
        sub_path: HomeSubPath,
    },
    CloseWorkspace {
        workspace_id: WorkspaceId,
    },

    // Terminal tab operations
    CreateTerminalTab {
        workspace_id: WorkspaceId,
        cols: u16,
        rows: u16,
        pixel_w: u16,
        pixel_h: u16,
    },
    AttachTerminalTab {
        tab_id: TabId,
    },
    DetachTerminalTab {
        tab_id: TabId,
    },
    ResizeTerminalTab {
        tab_id: TabId,
        cols: u16,
        rows: u16,
        pixel_w: u16,
        pixel_h: u16,
    },
    CloseTerminalTab {
        tab_id: TabId,
    },

    // Agent (ACP) tab operations
    ListHarnesses,
    CreateAgentTab {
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
    CloseAgentTab {
        tab_id: TabId,
    },

    // Workspace code editor and Git diff operations
    ReadWorkspaceTree {
        workspace_id: WorkspaceId,
    },
    ReadFile {
        workspace_id: WorkspaceId,
        rel_path: RelFilePath,
    },
    WriteFile {
        workspace_id: WorkspaceId,
        rel_path: RelFilePath,
        #[serde(with = "crate::base64_utf8")]
        content: String,
        expected_sha256: Sha256Digest,
    },
    ReadGitChanges {
        workspace_id: WorkspaceId,
    },
    ReadGitDiff {
        workspace_id: WorkspaceId,
        section: DiffSection,
        rel_path: RelFilePath,
    },
}

/// JSON control or event message sent from `atcd` daemon to `atc` client over `0x01` frames.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerControl {
    Hello {
        protocol_version: u32,
        machine_name: MachineName,
        boot_id: BootId,
    },
    Response {
        id: RequestId,
        result: Result<ResponseBody, RpcError>,
    },
    Event {
        seq: SeqNo,
        event: DaemonEvent,
    },
}

/// Successful RPC response variants paired with [`RequestOp`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ResponseBody {
    Ack,
    Snapshot {
        seq: SeqNo,
        snapshot: DaemonSnapshot,
    },
    WorkspacePathMatches(WorkspacePathMatches),
    Workspace(WorkspaceRecord),
    Tab(TabRecord),
    TerminalAttached {
        ring_offset: u64,
    },
    Harnesses {
        harnesses: Vec<HarnessAvailability>,
    },
    AgentTabState(AgentTabSnapshot),
    WorkspaceTree(WorkspaceTree),
    FileRead(FileReadResult),
    FileWritten(WriteFileResult),
    GitChanges(GitChanges),
    FileDiff(FileDiff),
}

/// Sequenced state-mutation events broadcast by `atcd` after `GetSnapshot`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DaemonEvent {
    WorkspaceUpserted {
        workspace: WorkspaceRecord,
    },
    WorkspaceRemoved {
        workspace_id: WorkspaceId,
    },
    TabUpserted {
        tab: TabRecord,
    },
    TabRemoved {
        tab_id: TabId,
    },
    AgentUpdated {
        tab_id: TabId,
        updated_at_utc: UtcTimestamp,
        update: AgentUpdate,
    },
    WorkspaceFilesChanged {
        workspace_id: WorkspaceId,
        changed_paths: Vec<RelFilePath>,
        git_changed: bool,
    },
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            frame::{FrameDecoder, ServerFrame},
            records::{
                ActivityStatus, AgentTabMeta, AgentTimelineEntry, DiffHunk, DiffLine, DiffLineKind,
                ExactPathStatus, GitChangeEntry, GitChangeFlag, MatchedDirEntry, NonEditableReason,
                TabDetails, ToolCallStatus, TreeEntry, TreeEntryKind, WorkspaceGitSummary,
            },
        },
    };

    fn sample_ts() -> Result<UtcTimestamp, crate::ProtocolError> {
        UtcTimestamp::try_new("2026-12-30T17:20:00.000Z")
    }

    fn sample_digest() -> Result<Sha256Digest, crate::ProtocolError> {
        Sha256Digest::try_new("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")
    }

    #[test]
    fn client_hello_omits_absent_auth_token_and_preserves_present_auth_token()
    -> Result<(), Box<dyn core::error::Error>> {
        let hello_no_token = ClientControl::Hello {
            protocol_version: PROTOCOL_VERSION,
            auth_token: None,
        };
        let encoded = serde_json::to_string(&hello_no_token)?;
        assert!(!encoded.contains("auth_token"));
        let decoded: ClientControl = serde_json::from_str(&encoded)?;
        assert_eq!(decoded, hello_no_token);

        let hello_with_token = ClientControl::Hello {
            protocol_version: PROTOCOL_VERSION,
            auth_token: Some("reserved-future-token".to_owned()),
        };
        let encoded_token = serde_json::to_string(&hello_with_token)?;
        assert!(encoded_token.contains("auth_token"));
        let decoded_token: ClientControl = serde_json::from_str(&encoded_token)?;
        assert_eq!(decoded_token, hello_with_token);
        Ok(())
    }

    #[test]
    fn all_request_operations_round_trip_json() -> Result<(), Box<dyn core::error::Error>> {
        let ws_id = WorkspaceId::from_bytes([1; 16]);
        let tab_id = TabId::from_bytes([2; 16]);
        let sub_path = HomeSubPath::try_new("workspace/atc")?;
        let rel_path = RelFilePath::try_new("crates/protocol/src/lib.rs")?;
        let digest = sample_digest()?;

        let ops = vec![
            RequestOp::GetSnapshot,
            RequestOp::MatchWorkspacePaths {
                sub_prefix: "workspace/a".to_owned(),
            },
            RequestOp::CreateWorkspace { sub_path },
            RequestOp::CloseWorkspace {
                workspace_id: ws_id,
            },
            RequestOp::CreateTerminalTab {
                workspace_id: ws_id,
                cols: 120,
                rows: 40,
                pixel_w: 960,
                pixel_h: 640,
            },
            RequestOp::AttachTerminalTab { tab_id },
            RequestOp::DetachTerminalTab { tab_id },
            RequestOp::ResizeTerminalTab {
                tab_id,
                cols: 100,
                rows: 30,
                pixel_w: 800,
                pixel_h: 480,
            },
            RequestOp::CloseTerminalTab { tab_id },
            RequestOp::ListHarnesses,
            RequestOp::CreateAgentTab {
                workspace_id: ws_id,
                harness: HarnessKind::Opencode,
            },
            RequestOp::GetAgentTabState { tab_id },
            RequestOp::SendAgentPrompt {
                tab_id,
                blocks: vec![PromptBlock::Text {
                    text: "Inspect crates/protocol".to_owned(),
                }],
            },
            RequestOp::CancelAgentTurn { tab_id },
            RequestOp::CloseAgentTab { tab_id },
            RequestOp::ReadWorkspaceTree {
                workspace_id: ws_id,
            },
            RequestOp::ReadFile {
                workspace_id: ws_id,
                rel_path: rel_path.clone(),
            },
            RequestOp::WriteFile {
                workspace_id: ws_id,
                rel_path: rel_path.clone(),
                content: "pub mod frame;\n".to_owned(),
                expected_sha256: digest,
            },
            RequestOp::ReadGitChanges {
                workspace_id: ws_id,
            },
            RequestOp::ReadGitDiff {
                workspace_id: ws_id,
                section: DiffSection::Staged,
                rel_path,
            },
        ];

        for (idx, op) in ops.into_iter().enumerate() {
            let msg = ClientControl::Request {
                id: RequestId::new(idx as u64 + 1),
                op,
            };
            let json = serde_json::to_string(&msg)?;
            let round_tripped: ClientControl = serde_json::from_str(&json)?;
            assert_eq!(round_tripped, msg);
        }
        Ok(())
    }

    #[test]
    fn server_responses_and_events_round_trip_and_enforce_newtype_validation()
    -> Result<(), Box<dyn core::error::Error>> {
        let ts = sample_ts()?;
        let digest = sample_digest()?;
        let ws_id = WorkspaceId::from_bytes([3; 16]);
        let tab_id = TabId::from_bytes([4; 16]);
        let sub_path = HomeSubPath::try_new("workspace/atc")?;
        let rel_path = RelFilePath::try_new("docs/spec.md")?;

        let ws_record = WorkspaceRecord {
            workspace_id: ws_id,
            sub_path: sub_path.clone(),
            git_summary: Some(WorkspaceGitSummary {
                head_branch: Some("main".to_owned()),
                ahead_of_default: Some(2),
                behind_default: Some(0),
            }),
            created_at_utc: ts.clone(),
            updated_at_utc: ts.clone(),
        };
        let agent_tab = TabRecord {
            tab_id,
            workspace_id: ws_id,
            title: "New agent".to_owned(),
            details: TabDetails::Agent(AgentTabMeta {
                harness: HarnessKind::Agy,
                acp_session_id: Some("sess-1".to_owned()),
                status: ActivityStatus::NeedsInput,
                prompt_count: 1,
                status_updated_seq: SeqNo::new(5),
                status_updated_at_utc: ts.clone(),
            }),
            created_at_utc: ts.clone(),
            updated_at_utc: ts.clone(),
        };

        let messages = vec![
            ServerControl::Hello {
                protocol_version: PROTOCOL_VERSION,
                machine_name: MachineName::try_new("host-alpha")?,
                boot_id: BootId::try_new("boot-uuid-1")?,
            },
            ServerControl::Response {
                id: RequestId::new(1),
                result: Ok(ResponseBody::Ack),
            },
            ServerControl::Response {
                id: RequestId::new(2),
                result: Ok(ResponseBody::Snapshot {
                    seq: SeqNo::new(5),
                    snapshot: DaemonSnapshot {
                        configured_harnesses: vec![HarnessKind::Agy, HarnessKind::Opencode],
                        workspaces: vec![ws_record.clone()],
                        tabs: vec![agent_tab.clone()],
                    },
                }),
            },
            ServerControl::Response {
                id: RequestId::new(3),
                result: Ok(ResponseBody::WorkspacePathMatches(WorkspacePathMatches {
                    normalized_sub_path: sub_path,
                    exact_status: ExactPathStatus::AlreadyOpened,
                    matches: vec![MatchedDirEntry {
                        sub_path: HomeSubPath::try_new("workspace/atc-next")?,
                        already_opened: false,
                    }],
                })),
            },
            ServerControl::Response {
                id: RequestId::new(4),
                result: Ok(ResponseBody::Workspace(ws_record.clone())),
            },
            ServerControl::Response {
                id: RequestId::new(5),
                result: Ok(ResponseBody::Tab(agent_tab.clone())),
            },
            ServerControl::Response {
                id: RequestId::new(6),
                result: Ok(ResponseBody::TerminalAttached { ring_offset: 1_024 }),
            },
            ServerControl::Response {
                id: RequestId::new(7),
                result: Ok(ResponseBody::Harnesses {
                    harnesses: Vec::new(),
                }),
            },
            ServerControl::Response {
                id: RequestId::new(8),
                result: Ok(ResponseBody::Harnesses {
                    harnesses: vec![HarnessAvailability {
                        harness: HarnessKind::Agy,
                        configured: true,
                        resolved_executable: Some("/usr/local/bin/agy".to_owned()),
                        version: Some("0.1.0".to_owned()),
                    }],
                }),
            },
            ServerControl::Response {
                id: RequestId::new(9),
                result: Ok(ResponseBody::AgentTabState(AgentTabSnapshot {
                    tab_id,
                    title: "Inspect spec".to_owned(),
                    status: ActivityStatus::Working,
                    prompt_count: 1,
                    entries: vec![
                        AgentTimelineEntry::UserPrompt {
                            entry_id: "e1".to_owned(),
                            blocks: vec![PromptBlock::Text {
                                text: "check spec".to_owned(),
                            }],
                            submitted_at_utc: ts.clone(),
                        },
                        AgentTimelineEntry::Thought {
                            entry_id: "t1".to_owned(),
                            text: "Reading specification...".to_owned(),
                            is_complete: true,
                        },
                        AgentTimelineEntry::ToolCall {
                            tool_call_id: "tc1".to_owned(),
                            title: "Read docs/spec.md".to_owned(),
                            detail: Some("416 lines".to_owned()),
                            status: ToolCallStatus::Completed,
                        },
                        AgentTimelineEntry::AssistantMessage {
                            entry_id: "a1".to_owned(),
                            markdown: "Specification verified.".to_owned(),
                        },
                    ],
                })),
            },
            ServerControl::Response {
                id: RequestId::new(4),
                result: Ok(ResponseBody::WorkspaceTree(WorkspaceTree {
                    entries: vec![TreeEntry {
                        rel_path: rel_path.clone(),
                        kind: TreeEntryKind::File,
                        is_gitignored: false,
                    }],
                })),
            },
            ServerControl::Response {
                id: RequestId::new(5),
                result: Ok(ResponseBody::FileRead(FileReadResult::NonEditable {
                    reason: NonEditableReason::TooLarge,
                    byte_len: crate::records::MAX_EDITABLE_FILE_LEN + 1,
                })),
            },
            ServerControl::Response {
                id: RequestId::new(6),
                result: Ok(ResponseBody::FileWritten(WriteFileResult::Conflict {
                    current_sha256: digest,
                })),
            },
            ServerControl::Response {
                id: RequestId::new(7),
                result: Ok(ResponseBody::GitChanges(GitChanges {
                    is_git_repo: true,
                    head_branch: Some("feat/protocol".to_owned()),
                    staged: vec![GitChangeEntry {
                        rel_path: rel_path.clone(),
                        orig_path: Some(RelFilePath::try_new("docs/old-spec.md")?),
                        flag: GitChangeFlag::R,
                    }],
                    unstaged: vec![GitChangeEntry {
                        rel_path: rel_path.clone(),
                        orig_path: None,
                        flag: GitChangeFlag::M,
                    }],
                })),
            },
            ServerControl::Response {
                id: RequestId::new(8),
                result: Ok(ResponseBody::FileDiff(FileDiff {
                    old_label: "a/docs/spec.md".to_owned(),
                    new_label: "b/docs/spec.md".to_owned(),
                    is_binary: false,
                    hunks: vec![DiffHunk {
                        header: "@@ -1,2 +1,2 @@".to_owned(),
                        old_start: 1,
                        old_lines: 2,
                        new_start: 1,
                        new_lines: 2,
                        lines: vec![
                            DiffLine {
                                kind: DiffLineKind::Deletion,
                                old_line_no: Some(1),
                                new_line_no: None,
                                content: "old".to_owned(),
                                missing_trailing_newline: false,
                            },
                            DiffLine {
                                kind: DiffLineKind::Addition,
                                old_line_no: None,
                                new_line_no: Some(1),
                                content: "new".to_owned(),
                                missing_trailing_newline: true,
                            },
                        ],
                    }],
                })),
            },
            ServerControl::Response {
                id: RequestId::new(9),
                result: Err(RpcError::workspace_has_open_tabs(
                    2,
                    "close open tabs before closing workspace",
                )),
            },
            ServerControl::Event {
                seq: SeqNo::new(6),
                event: DaemonEvent::AgentUpdated {
                    tab_id,
                    updated_at_utc: ts,
                    update: AgentUpdate::TurnFinished,
                },
            },
            ServerControl::Event {
                seq: SeqNo::new(7),
                event: DaemonEvent::WorkspaceFilesChanged {
                    workspace_id: ws_id,
                    changed_paths: vec![rel_path],
                    git_changed: true,
                },
            },
        ];

        let mut decoder = FrameDecoder::new();
        for msg in messages {
            let json = serde_json::to_string(&msg)?;
            let round_tripped: ServerControl = serde_json::from_str(&json)?;
            assert_eq!(round_tripped, msg);

            let wire = ServerFrame::Control(msg.clone()).encode_to_vec()?;
            decoder.extend_from_slice(&wire);
            assert_eq!(
                decoder.decode_server_frame()?,
                Some(ServerFrame::Control(msg))
            );
        }

        // Verify invalid nested paths and boot identifiers inside RPC JSON payloads are rejected during deserialization.
        let traversal_req =
            r#"{"type":"request","id":1,"op":{"op":"create_workspace","sub_path":"../escape"}}"#;
        assert!(serde_json::from_str::<ClientControl>(traversal_req).is_err());

        for bad_hello in [
            r#"{"type":"hello","protocol_version":1,"machine_name":"host-alpha","boot_id":""}"#,
            r#"{"type":"hello","protocol_version":1,"machine_name":"host-alpha","boot_id":" boot-1"}"#,
            r#"{"type":"hello","protocol_version":1,"machine_name":"host-alpha","boot_id":"boot\n1"}"#,
        ] {
            assert!(
                serde_json::from_str::<ServerControl>(bad_hello).is_err(),
                "expected ServerControl::Hello deserialization rejection for {bad_hello}"
            );
        }
        Ok(())
    }
}
