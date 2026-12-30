#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

//! Shared wire newtypes, framing, RPC schema, and pure deterministic snapshot reducers for ATC.

pub mod digest;
pub mod error;
pub mod id;
pub mod path;
pub mod timestamp;

pub use {
    digest::Sha256Digest,
    error::{
        MachineNameError, PathValidationError, ProtocolError, Sha256ParseError, TimestampError,
    },
    id::{MachineName, RequestId, SeqNo, TabId, WorkspaceId},
    path::{HomeSubPath, RelFilePath},
    timestamp::UtcTimestamp,
};
