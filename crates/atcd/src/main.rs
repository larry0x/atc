#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

//! Headless session daemon (`atcd`) binary crate.

mod async_pool;
mod boot_id;
mod cli;
mod client_conn;
mod config;
mod error;
mod harnesses;
mod holder_ipc;
mod paths;
mod pty_flow;
mod pty_holder;
mod ring_log;
mod serve;
mod store;
mod terminal_attach;
mod terminal_stream;
mod transport;
mod workspace_ops;

use clap::Parser;

fn main() {
    let parsed = cli::AtcdCli::parse();
    match parsed.into_command() {
        cli::AtcdCommand::PtyChildExec(args) => {
            if let Err(err) = pty_holder::run_pty_child_exec_from_json(&args.spec_json) {
                eprintln!("atcd pty-child-exec error: {err}");
                std::process::exit(127);
            }
        },
        cli::AtcdCommand::PtyHolder(args) => {
            if let Err(err) = pty_holder::run_pty_holder_from_spec_json(&args.spec_json) {
                eprintln!("atcd pty-holder error: {err}");
                std::process::exit(1);
            }
        },
        cli::AtcdCommand::Serve => {
            if let Err(err) = serve::run_serve_from_env() {
                eprintln!("atcd serve error: {err}");
                std::process::exit(1);
            }
        },
    }
}

#[cfg(test)]
mod error_source_tests {
    use {crate::error::DaemonError, core::error::Error, std::path::PathBuf};

    #[test]
    fn wrapped_daemon_errors_preserve_underlying_error_source() {
        let io_err = DaemonError::Io {
            context: "sample io",
            source: std::io::Error::other("boom"),
        };
        assert!(io_err.source().is_some());

        let path_io_err = DaemonError::PathIo {
            context: "sample path io",
            path: PathBuf::from("/tmp/sample"),
            source: std::io::Error::other("boom"),
        };
        assert!(path_io_err.source().is_some());

        let nix_err = DaemonError::Nix {
            context: "sample nix",
            source: nix::errno::Errno::EPERM,
        };
        assert!(nix_err.source().is_some());

        let rustix_err = DaemonError::Rustix {
            context: "sample rustix",
            source: rustix::io::Errno::PERM,
        };
        assert!(rustix_err.source().is_some());

        let json_source = serde_json::from_str::<u32>("not-json").expect_err("invalid json");
        let json_err = DaemonError::Json {
            context: "sample json",
            source: json_source,
        };
        assert!(json_err.source().is_some());

        let toml_err = toml::from_str::<u32>("not = [valid").expect_err("invalid toml");
        let cfg_err = DaemonError::ConfigParse {
            path: PathBuf::from("/tmp/atcd.toml"),
            source: toml_err,
        };
        assert!(cfg_err.source().is_some());

        let name_err =
            atc_protocol::MachineName::try_new("").expect_err("empty machine name must fail");
        let invalid_machine = DaemonError::InvalidMachineName {
            raw: String::new(),
            source: name_err,
        };
        assert!(invalid_machine.source().is_some());

        let sqlite_err = DaemonError::Sqlite {
            context: "sample sqlite",
            source: rusqlite::Error::InvalidQuery,
        };
        assert!(sqlite_err.source().is_some());

        let proto_err =
            atc_protocol::WorkspaceId::try_new("not-a-uuid").expect_err("bad uuid must fail");
        let persisted_proto_err = DaemonError::InvalidPersistedProtocolValue {
            context: "sample persisted protocol value",
            source: proto_err,
        };
        assert!(persisted_proto_err.source().is_some());
    }
}
