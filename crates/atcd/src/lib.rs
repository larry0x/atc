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

pub mod boot_id;
pub mod cli;
pub mod client_conn;
pub mod config;
pub mod error;
pub mod fd_util;
pub mod file_ops;
pub mod git_diff;
pub mod git_ops;
pub mod git_parse;
pub mod harnesses;
pub mod holder_client;
pub mod holder_ipc;
pub mod paths;
pub mod pty_flow;
pub mod pty_holder;
pub mod ring_log;
pub mod rpc_dispatch;
pub mod serve;
pub mod store;
pub mod terminal_attach;
pub mod terminal_stream;
pub mod terminal_tab;
pub mod transport;
pub mod tree_ops;
pub mod watch_coalescer;
pub mod workspace_ops;
pub mod workspace_watch;
