#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]
// FIXME(PR 2.4): remove once the `atcd serve` and `atcd pty-holder` CLI dispatcher in `main()` wires all modules.
#![allow(dead_code)]

//! Headless session daemon (`atcd`) binary crate.

mod boot_id;
mod config;
mod error;
mod paths;
mod store;
mod transport;

fn main() {
    // FIXME(PR 2.4): wire `atcd serve` and `atcd pty-holder` CLI entrypoint.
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
