use {
    crate::{
        digest::Sha256Digest,
        id::{SeqNo, TabId, WorkspaceId},
        path::{HomeSubPath, RelFilePath},
        timestamp::UtcTimestamp,
    },
    serde::{Deserialize, Serialize},
};

/// Maximum file byte length (`8` mebibytes) opened as an editable UTF-8 buffer or text diff.
pub const MAX_EDITABLE_FILE_LEN: u64 = 8_388_608;

/// Supported ACP coding-agent harnesses in version `1`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HarnessKind {
    Agy,
    Opencode,
}

impl HarnessKind {
    pub const fn display_name(self) -> &'static str {
        match self {
            Self::Agy => "Antigravity",
            Self::Opencode => "OpenCode",
        }
    }

    pub const fn default_binary_name(self) -> &'static str {
        match self {
            Self::Agy => "agy",
            Self::Opencode => "opencode",
        }
    }

    pub const fn acp_subcommand(self) -> &'static str {
        "acp"
    }
}

/// Configuration and binary-resolution report for one [`HarnessKind`] on an `atcd` host.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HarnessAvailability {
    pub harness: HarnessKind,
    pub configured: bool,
    pub resolved_executable: Option<String>,
    pub version: Option<String>,
}

/// Activity indicator of an open `Agent` tab (or rolled-up workspace status).
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum ActivityStatus {
    /// Zero prompts have been submitted on this Agent tab (or zero non-`Idle` Agent tabs exist in a workspace).
    #[default]
    Idle,
    /// An ACP `session/prompt` turn is actively executing.
    Working,
    /// At least one prompt has been submitted and no turn is currently executing.
    Done,
    /// Reserved for deferred interactive permission or input prompts.
    NeedsInput,
}

/// Offline local Git branch and default-branch divergence summary for a workspace.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceGitSummary {
    pub head_branch: Option<String>,
    pub ahead_of_default: Option<u32>,
    pub behind_default: Option<u32>,
}

/// Persisted workspace record owned by one `atcd` daemon.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceRecord {
    pub workspace_id: WorkspaceId,
    pub sub_path: HomeSubPath,
    pub git_summary: Option<WorkspaceGitSummary>,
    pub created_at_utc: UtcTimestamp,
    pub updated_at_utc: UtcTimestamp,
}

/// Classification of the normalized exact path `~/<sub_prefix>` during `MatchWorkspacePaths`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExactPathStatus {
    AlreadyOpened,
    ExistingDirectory,
    NewFolder,
    NotADirectory,
}

/// One existing child directory matching `~/<sub_prefix>*` during `MatchWorkspacePaths`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MatchedDirEntry {
    pub sub_path: HomeSubPath,
    pub already_opened: bool,
}

/// Wildcard folder completion response for `MatchWorkspacePaths`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspacePathMatches {
    pub normalized_sub_path: HomeSubPath,
    pub exact_status: ExactPathStatus,
    pub matches: Vec<MatchedDirEntry>,
}

/// Persisted open session tab record (`Terminal` or `Agent`) owned by one `atcd` daemon.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TabRecord {
    pub tab_id: TabId,
    pub workspace_id: WorkspaceId,
    pub title: String,
    pub details: TabDetails,
    pub created_at_utc: UtcTimestamp,
    pub updated_at_utc: UtcTimestamp,
}

/// Category-specific metadata distinguishing `Terminal` tabs from `Agent` tabs at the type level.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TabDetails {
    Terminal,
    Agent(AgentTabMeta),
}

/// Agent-specific runtime metadata carried on an `Agent` [`TabRecord`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentTabMeta {
    pub harness: HarnessKind,
    pub acp_session_id: Option<String>,
    pub status: ActivityStatus,
    pub prompt_count: u64,
    pub status_updated_seq: SeqNo,
    pub status_updated_at_utc: UtcTimestamp,
}

/// Authoritative snapshot of one `atcd` daemon synchronized via `GetSnapshot` and `DaemonEvent`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DaemonSnapshot {
    pub configured_harnesses: Vec<HarnessKind>,
    pub workspaces: Vec<WorkspaceRecord>,
    pub tabs: Vec<TabRecord>,
}

/// Structured user prompt content block forwarded verbatim to ACP `session/prompt`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum PromptBlock {
    Text { text: String },
}

/// Execution lifecycle status of one ACP tool call row in the Agent timeline.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolCallStatus {
    Pending,
    InProgress,
    Completed,
    Failed,
}

/// One structured item rendered in an `Agent` tab's conversation timeline.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AgentTimelineEntry {
    UserPrompt {
        entry_id: String,
        blocks: Vec<PromptBlock>,
        submitted_at_utc: UtcTimestamp,
    },
    Thought {
        entry_id: String,
        text: String,
        is_complete: bool,
    },
    ToolCall {
        tool_call_id: String,
        title: String,
        detail: Option<String>,
        status: ToolCallStatus,
    },
    AssistantMessage {
        entry_id: String,
        markdown: String,
    },
}

/// Buffered structured transcript and status of an open `Agent` tab returned by `GetAgentTabState`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentTabSnapshot {
    pub tab_id: TabId,
    pub title: String,
    pub status: ActivityStatus,
    pub prompt_count: u64,
    pub entries: Vec<AgentTimelineEntry>,
}

/// Incremental mutation streamed inside `DaemonEvent::AgentUpdated`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AgentUpdate {
    TurnStarted {
        entry_id: String,
        blocks: Vec<PromptBlock>,
        submitted_at_utc: UtcTimestamp,
    },
    ThoughtDelta {
        entry_id: String,
        text_delta: String,
        is_complete: bool,
    },
    AssistantDelta {
        entry_id: String,
        markdown_delta: String,
    },
    ToolCallUpserted {
        tool_call_id: String,
        title: String,
        detail: Option<String>,
        status: ToolCallStatus,
    },
    TitleChanged {
        title: String,
    },
    TurnFinished,
    StatusChanged {
        status: ActivityStatus,
    },
}

/// Filesystem node category in [`WorkspaceTree`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TreeEntryKind {
    File,
    Directory,
    Symlink,
}

/// One file, directory, or symlink entry inside a workspace file tree.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TreeEntry {
    pub rel_path: RelFilePath,
    pub kind: TreeEntryKind,
    pub is_gitignored: bool,
}

/// Workspace directory listing returned by `ReadWorkspaceTree` (excluding `.git/`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceTree {
    pub entries: Vec<TreeEntry>,
}

/// Explanation why a file cannot be opened as an editable UTF-8 text buffer in `atc`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NonEditableReason {
    /// File length exceeds [`MAX_EDITABLE_FILE_LEN`] (`8` mebibytes).
    TooLarge,
    /// File bytes are not valid UTF-8.
    InvalidUtf8,
}

/// Result of `ReadFile`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum FileReadResult {
    Utf8 {
        #[serde(with = "crate::base64_utf8")]
        content: String,
        sha256: Sha256Digest,
    },
    NonEditable {
        reason: NonEditableReason,
        byte_len: u64,
    },
}

/// Result of `WriteFile` enforcing optimistic-concurrency SHA-256 verification.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum WriteFileResult {
    Saved { new_sha256: Sha256Digest },
    Conflict { current_sha256: Sha256Digest },
}

/// Four-letter Git status badge displayed in the `Diff` directory column.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum GitChangeFlag {
    /// Modified.
    M,
    /// Added (untracked working-tree files also normalize to `A`).
    A,
    /// Deleted.
    D,
    /// Renamed.
    R,
}

/// One staged or unstaged changed file row returned by `ReadGitChanges`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitChangeEntry {
    pub rel_path: RelFilePath,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub orig_path: Option<RelFilePath>,
    pub flag: GitChangeFlag,
}

/// Staged (`HEAD` vs. index) and unstaged (index vs. working tree) Git status lists.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitChanges {
    pub is_git_repo: bool,
    pub head_branch: Option<String>,
    pub staged: Vec<GitChangeEntry>,
    pub unstaged: Vec<GitChangeEntry>,
}

/// Comparison target selector for `ReadGitDiff`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiffSection {
    /// Index blob compared against `HEAD` blob.
    Staged,
    /// Working-tree file compared against index blob (or empty blob for untracked files).
    Unstaged,
}

/// Line polarity inside a unified [`DiffHunk`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiffLineKind {
    Context,
    Addition,
    Deletion,
}

/// One line inside a unified [`DiffHunk`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiffLine {
    pub kind: DiffLineKind,
    pub old_line_no: Option<u32>,
    pub new_line_no: Option<u32>,
    pub content: String,
    /// `true` when this line was not terminated by a trailing `'\n'` (standard unified diff
    /// `\ No newline at end of file`).
    #[serde(default, skip_serializing_if = "is_false")]
    pub missing_trailing_newline: bool,
}

const fn is_false(value: &bool) -> bool {
    !*value
}

/// One contiguous unified diff hunk inside a [`FileDiff`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiffHunk {
    pub header: String,
    pub old_start: u32,
    pub old_lines: u32,
    pub new_start: u32,
    pub new_lines: u32,
    pub lines: Vec<DiffLine>,
}

/// Unified file diff returned by `ReadGitDiff`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileDiff {
    pub old_label: String,
    pub new_label: String,
    pub is_binary: bool,
    pub hunks: Vec<DiffHunk>,
}
