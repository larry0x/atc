#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

//! Headless session daemon (`atcd`) binary entrypoint.

use clap::Parser;

fn main() {
    let parsed = atcd::cli::AtcdCli::parse();
    if let Err((exit_code, message)) = atcd::dispatch_cli_command(parsed.into_command()) {
        eprintln!("{message}");
        std::process::exit(exit_code);
    }
}
