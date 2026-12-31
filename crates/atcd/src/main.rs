#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    deny(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::let_underscore_must_use
    )
)]

fn main() -> std::process::ExitCode {
    atcd::cli::dispatch_cli_command()
}
