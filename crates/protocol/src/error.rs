use thiserror::Error;

/// Top-level error returned by `atc-protocol` validation, framing, and reduction operations.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum ProtocolError {
    #[error("invalid machine name: {0}")]
    InvalidMachineName(#[from] MachineNameError),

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

#[cfg(test)]
mod tests {
    use {super::*, core::error::Error};

    #[test]
    fn all_protocol_error_variants_preserve_underlying_source() {
        let uuid_err = uuid::Uuid::parse_str("invalid").expect_err("expected invalid UUID");
        let errors = [
            ProtocolError::InvalidMachineName(MachineNameError::Empty),
            ProtocolError::InvalidUuid(uuid_err),
            ProtocolError::InvalidTimestamp(TimestampError::InvalidFormat),
            ProtocolError::InvalidSha256(Sha256ParseError::InvalidLength { actual: 0 }),
            ProtocolError::InvalidHomeSubPath(PathValidationError::ParentTraversal),
            ProtocolError::InvalidRelFilePath(PathValidationError::Empty),
        ];

        for err in &errors {
            assert!(
                err.source().is_some(),
                "expected Error::source() to return Some for {err:?}"
            );
        }
    }
}
