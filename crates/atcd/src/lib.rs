#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    deny(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::let_underscore_must_use
    )
)]

//! Headless session daemon (`atcd`) library exports for `main.rs` and integration tests.

pub mod acp;
pub mod boot_id;
pub mod cli;
pub mod client_conn;
pub mod config;
pub mod error;
pub mod fd_util;
pub mod git;
pub mod harnesses;
pub mod holder_ipc;
pub mod holder_lifecycle;
pub mod paths;
pub mod rpc_dispatch;
pub mod serve;
pub mod store;
pub mod terminal;
pub mod transport;
pub mod workspace;
