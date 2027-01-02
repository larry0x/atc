#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    deny(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::let_underscore_must_use
    )
)]

//! Desktop GUI client (`atc`) library exports for `main.rs` and integration tests.

pub mod agent;
pub mod app;
pub mod bridge;
pub mod cli;
pub mod components;
pub mod config;
pub mod error;
pub mod paths;
pub mod terminal;
