#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

//! Headless session daemon (`atcd`) library surface exported for the `atcd` binary entrypoint
//! and integration tests under `crates/atcd/tests/`.
//!
//! Per `docs/spec.md` Section `2.1`, the GPUI desktop client (`crates/atc`) must never depend on
//! this crate; `atc` and `atcd` communicate strictly over `atc-protocol` sockets.

pub mod boot_id;
pub mod cli;
pub mod config;
pub mod error;
pub mod holder_ipc;
pub mod paths;
pub mod pty_flow;
pub mod pty_holder;
pub mod ring_log;
pub mod store;
pub mod terminal_stream;
pub mod transport;
