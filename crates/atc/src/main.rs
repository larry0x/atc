#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    deny(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::let_underscore_must_use
    )
)]

use std::process::ExitCode;

fn main() -> ExitCode {
    atc::cli::run_cli()
}
