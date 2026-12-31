#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

//! Shared wire newtypes, framing, RPC schema, and pure deterministic snapshot reducers for ATC.

mod base64_utf8;
pub mod digest;
pub mod error;
pub mod frame;
pub mod id;
pub mod path;
pub mod records;
pub mod reducer;
pub mod rpc;
pub mod sorting;
pub mod timestamp;

pub use {
    digest::Sha256Digest,
    error::{
        BootIdError, FrameError, JsonCodecError, MachineNameError, PathValidationError,
        ProtocolError, ReducerError, Sha256ParseError, TimestampError,
    },
    frame::{
        ClientFrame, FRAME_HEADER_LEN, FrameDecoder, FrameKind, MAX_FRAME_PAYLOAD_LEN, ServerFrame,
        encode_client_control, encode_server_control, encode_terminal_ack, encode_terminal_input,
        encode_terminal_output,
    },
    id::{BootId, MachineName, RequestId, SeqNo, TabId, WorkspaceId},
    path::{HomeSubPath, RelFilePath},
    records::{
        ActivityStatus, AgentTabMeta, AgentTabSnapshot, AgentTimelineEntry, AgentUpdate,
        DaemonSnapshot, DiffHunk, DiffLine, DiffLineKind, DiffSection, ExactPathStatus, FileDiff,
        FileReadResult, GitChangeEntry, GitChangeFlag, GitChanges, HarnessAvailability,
        HarnessKind, MAX_EDITABLE_FILE_LEN, MatchedDirEntry, NonEditableReason, PromptBlock,
        TabDetails, TabRecord, ToolCallStatus, TreeEntry, TreeEntryKind, WorkspaceGitSummary,
        WorkspacePathMatches, WorkspaceRecord, WorkspaceTree, WriteFileResult,
    },
    reducer::{
        MAX_FALLBACK_AGENT_TITLE_CHARS, NEW_AGENT_TAB_TITLE, SequencedSnapshot, apply_agent_update,
        apply_event, apply_sequenced_event, derive_fallback_agent_title, validate_snapshot,
        workspace_activity_status,
    },
    rpc::{
        ClientControl, DaemonEvent, PROTOCOL_VERSION, RequestOp, ResponseBody, RpcError,
        RpcErrorCode, ServerControl,
    },
    sorting::{
        AgentListItem, AgentsSortOrder, SpacesSortOrder, WorkspaceListItem, collect_sorted_agents,
        collect_sorted_workspaces, compare_agents, compare_workspaces, sort_agents,
        sort_workspaces,
    },
    timestamp::UtcTimestamp,
};
