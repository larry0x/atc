#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

//! Headless session daemon (`atcd`) library surface shared by the `atcd` binary entrypoint and
//! integration test suites under `crates/atcd/tests/`.
//!
//! Per `docs/spec.md` Section `2.1`, the GPUI desktop client (`crates/atc`) must never depend on
//! this crate; `atc` and `atcd` communicate strictly over `atc-protocol` sockets.

pub mod async_pool;
pub mod boot_id;
pub mod cli;
pub mod client_conn;
pub mod config;
pub mod error;
pub mod harnesses;
pub mod holder_ipc;
pub mod paths;
pub mod pty_flow;
pub mod pty_holder;
pub mod ring_log;
mod rpc_dispatch;
pub mod serve;
pub mod store;
pub mod terminal_attach;
pub mod terminal_stream;
pub mod terminal_tab;
pub mod transport;
pub mod workspace_ops;

/// Dispatches a parsed [`cli::AtcdCommand`], returning `(exit_code, formatted_error)` on failure.
pub fn dispatch_cli_command(command: cli::AtcdCommand) -> Result<(), (i32, String)> {
    match command {
        cli::AtcdCommand::PtyChildExec(args) => {
            pty_holder::run_pty_child_exec_from_json(&args.spec_json)
                .map_err(|err| (127, format!("atcd pty-child-exec error: {err}")))
        },
        cli::AtcdCommand::PtyHolder(args) => {
            pty_holder::run_pty_holder_from_spec_json(&args.spec_json)
                .map_err(|err| (1, format!("atcd pty-holder error: {err}")))
        },
        cli::AtcdCommand::Serve => {
            serve::run_serve_from_env().map_err(|err| (1, format!("atcd serve error: {err}")))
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
