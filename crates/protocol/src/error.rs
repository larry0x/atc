use {
    crate::{
        id::{SeqNo, TabId, WorkspaceId},
        path::HomeSubPath,
        records::ActivityStatus,
    },
    core::fmt,
    std::sync::Arc,
    thiserror::Error,
};

/// Top-level error returned by `atc-protocol` validation, framing, and reduction operations.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum ProtocolError {
    #[error("invalid machine name: {0}")]
    InvalidMachineName(#[from] MachineNameError),

    #[error("invalid boot identifier: {0}")]
    InvalidBootId(#[from] BootIdError),

    #[error("invalid UUID identifier: {0}")]
    InvalidUuid(#[from] uuid::Error),

    #[error("invalid UTC timestamp: {0}")]
    InvalidTimestamp(#[from] TimestampError),

    #[error("invalid SHA-256 digest: {0}")]
    InvalidSha256(#[from] Sha256ParseError),

    #[error("invalid home-relative workspace subpath: {0}")]
    InvalidHomeSubPath(#[source] PathValidationError),

    #[error("invalid workspace-relative file path: {0}")]
    InvalidRelFilePath(#[source] PathValidationError),

    #[error("wire frame error: {0}")]
    Frame(#[from] FrameError),

    #[error("snapshot reducer error: {0}")]
    Reducer(#[from] ReducerError),
}

/// Validation failure for [`crate::MachineName`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Error)]
pub enum MachineNameError {
    #[error("machine name must not be empty")]
    Empty,

    #[error("machine name must not have leading or trailing whitespace")]
    SurroundingWhitespace,

    #[error("machine name must not contain control characters")]
    ControlCharacter,
}

/// Validation failure for [`crate::BootId`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Error)]
pub enum BootIdError {
    #[error("boot identifier must not be empty")]
    Empty,

    #[error("boot identifier must not have leading or trailing whitespace")]
    SurroundingWhitespace,

    #[error("boot identifier must not contain control characters")]
    ControlCharacter,
}

/// Lexical path validation failure for [`crate::HomeSubPath`] and [`crate::RelFilePath`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Error)]
pub enum PathValidationError {
    #[error("path must not be empty")]
    Empty,

    #[error("path must not contain zero-valued bytes")]
    ContainsNul,

    #[error("path must not start with '/'")]
    LeadingSlash,

    #[error("canonical path must not end with '/'")]
    TrailingSlash,

    #[error("canonical path must not contain empty '//' segments")]
    EmptySegment,

    #[error("canonical path must not contain '.' current-directory segments")]
    CurrentDirSegment,

    #[error("path must not contain '..' parent-directory traversal segments")]
    ParentTraversal,
}

/// Validation failure for [`crate::Sha256Digest`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Error)]
pub enum Sha256ParseError {
    #[error("SHA-256 hexadecimal digest must be 64 bytes, got {actual}")]
    InvalidLength { actual: usize },

    #[error("SHA-256 digest contains non-lowercase-hexadecimal byte 0x{byte:02x} at index {index}")]
    InvalidHexByte { index: usize, byte: u8 },
}

/// Validation failure for [`crate::UtcTimestamp`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Error)]
pub enum TimestampError {
    #[error("timestamp must conform to YYYY-MM-DDThh:mm:ss.sssZ")]
    InvalidFormat,

    #[error("timestamp {field} value {value} is out of valid calendar range")]
    InvalidCalendarValue { field: &'static str, value: u16 },

    #[error("Unix millisecond timestamp {unix_millis} lies outside 0000-01-01..=9999-12-31")]
    OutOfRange { unix_millis: i64 },
}

/// Multiplexed wire framing and payload decoding failure.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum FrameError {
    #[error("frame payload length {declared_len} bytes exceeds maximum {max_len} bytes")]
    PayloadTooLarge { declared_len: usize, max_len: usize },

    #[error("unknown wire frame kind tag 0x{raw_tag:02x}")]
    UnknownFrameKind { raw_tag: u8 },

    #[error("frame kind 0x{raw_tag:02x} is invalid for this stream direction")]
    UnexpectedFrameDirection { raw_tag: u8 },

    #[error(
        "binary frame kind 0x{raw_tag:02x} requires at least {expected_min} payload bytes, got {actual}"
    )]
    TruncatedBinaryPayload {
        raw_tag: u8,
        expected_min: usize,
        actual: usize,
    },

    #[error("binary frame kind 0x{raw_tag:02x} requires {expected} payload bytes, got {actual}")]
    InvalidBinaryPayloadLength {
        raw_tag: u8,
        expected: usize,
        actual: usize,
    },

    #[error("frame decoder is poisoned after an earlier framing violation")]
    DecoderPoisoned,

    #[error("invalid JSON control payload: {0}")]
    InvalidControlJson(#[from] JsonCodecError),
}

/// Pure snapshot and Agent-timeline state-reduction failure.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum ReducerError {
    #[error(
        "event sequence discontinuity (expected {expected:?}, received {actual}); snapshot resynchronization required"
    )]
    SequenceGap {
        expected: Option<SeqNo>,
        actual: SeqNo,
    },

    #[error("duplicate workspace identifier {workspace_id} in snapshot")]
    DuplicateWorkspaceId { workspace_id: WorkspaceId },

    #[error("duplicate workspace subpath '~/{sub_path}' in snapshot")]
    DuplicateWorkspaceSubPath { sub_path: HomeSubPath },

    #[error("duplicate tab identifier {tab_id} in snapshot")]
    DuplicateTabId { tab_id: TabId },

    #[error("referenced workspace {workspace_id} does not exist in snapshot")]
    WorkspaceNotFound { workspace_id: WorkspaceId },

    #[error("referenced tab {tab_id} does not exist in snapshot")]
    TabNotFound { tab_id: TabId },

    #[error("workspace {workspace_id} cannot change its immutable subpath or creation timestamp")]
    ImmutableWorkspacePathChanged { workspace_id: WorkspaceId },

    #[error("workspace {workspace_id} cannot be removed while {open_tabs} tab(s) remain open")]
    WorkspaceHasOpenTabs {
        workspace_id: WorkspaceId,
        open_tabs: usize,
    },

    #[error(
        "tab {tab_id} cannot change its workspace, tab category, harness, or creation timestamp"
    )]
    ImmutableTabIdentityChanged { tab_id: TabId },

    #[error("tab {tab_id} is a terminal tab and cannot process agent updates")]
    NotAnAgentTab { tab_id: TabId },

    #[error("agent tab {tab_id} already has an active turn")]
    TurnAlreadyActive { tab_id: TabId },

    #[error(
        "invalid activity state for agent tab {tab_id} (prompt_count={prompt_count}, status={status:?})"
    )]
    InvalidActivityState {
        tab_id: TabId,
        prompt_count: u64,
        status: ActivityStatus,
    },

    #[error("fresh idle agent tab {tab_id} must carry initial title 'New agent'")]
    InvalidIdleAgentTitle { tab_id: TabId },

    #[error("agent tab {tab_id} prompt counter decreased or overflowed")]
    InvalidPromptCountProgression { tab_id: TabId },

    #[error("agent tab {tab_id} status_updated_seq regressed from {previous} to {next}")]
    InvalidStatusSequenceProgression {
        tab_id: TabId,
        previous: SeqNo,
        next: SeqNo,
    },
}

/// Cloneable, equality-comparable wrapper around [`serde_json::Error`] preserving `Error::source`.
#[derive(Clone, Debug)]
pub struct JsonCodecError(Arc<serde_json::Error>);

impl PartialEq for JsonCodecError {
    fn eq(&self, other: &Self) -> bool {
        self.0.line() == other.0.line()
            && self.0.column() == other.0.column()
            && self.0.classify() == other.0.classify()
            && self.0.to_string() == other.0.to_string()
    }
}

impl Eq for JsonCodecError {}

impl fmt::Display for JsonCodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl core::error::Error for JsonCodecError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        Some(&*self.0)
    }
}

impl From<serde_json::Error> for JsonCodecError {
    fn from(err: serde_json::Error) -> Self {
        Self(Arc::new(err))
    }
}

#[cfg(test)]
mod tests {
    use {super::*, core::error::Error};

    #[test]
    fn all_protocol_error_variants_preserve_underlying_source() {
        let uuid_err = uuid::Uuid::parse_str("invalid").expect_err("expected invalid UUID");
        let json_err = serde_json::from_str::<u32>("not-json").expect_err("expected invalid JSON");
        let codec_err = JsonCodecError::from(json_err);
        assert!(codec_err.source().is_some());

        let frame_err = FrameError::from(codec_err);
        assert!(frame_err.source().is_some());

        let reducer_err = ReducerError::SequenceGap {
            expected: Some(SeqNo::new(1)),
            actual: SeqNo::new(3),
        };

        let errors = [
            ProtocolError::InvalidMachineName(MachineNameError::Empty),
            ProtocolError::InvalidBootId(BootIdError::Empty),
            ProtocolError::InvalidUuid(uuid_err),
            ProtocolError::InvalidTimestamp(TimestampError::InvalidFormat),
            ProtocolError::InvalidSha256(Sha256ParseError::InvalidLength { actual: 0 }),
            ProtocolError::InvalidHomeSubPath(PathValidationError::ParentTraversal),
            ProtocolError::InvalidRelFilePath(PathValidationError::Empty),
            ProtocolError::Frame(frame_err),
            ProtocolError::Reducer(reducer_err),
        ];

        for err in &errors {
            assert!(
                err.source().is_some(),
                "expected Error::source() to return Some for {err:?}"
            );
        }
    }
}
