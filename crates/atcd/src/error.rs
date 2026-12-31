use {
    std::{net::IpAddr, path::PathBuf},
    thiserror::Error,
};

/// Errors produced by `atcd` configuration, path setup, boot-ID lookup, SQLite persistence, and transport security guards.
#[derive(Debug, Error)]
pub enum DaemonError {
    #[error("$HOME environment variable must be set to a non-empty absolute UTF-8 path")]
    InvalidHomeDir,

    #[error("environment variable {var} contains non-UTF-8 or NUL path bytes")]
    InvalidEnvPath { var: &'static str },

    #[error("I/O failure while {context} at '{}': {source}", path.display())]
    PathIo {
        context: &'static str,
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },

    #[error("I/O failure while {context}: {source}")]
    Io {
        context: &'static str,
        #[source]
        source: std::io::Error,
    },

    #[error("UNIX syscall failure while {context}: {source}")]
    Nix {
        context: &'static str,
        #[source]
        source: nix::errno::Errno,
    },

    #[error("POSIX ioctl/termios failure while {context}: {source}")]
    Rustix {
        context: &'static str,
        #[source]
        source: rustix::io::Errno,
    },

    #[error("JSON codec failure while {context}: {source}")]
    Json {
        context: &'static str,
        #[source]
        source: serde_json::Error,
    },

    #[error("refusing to use symlinked state path '{}'", path.display())]
    SymlinkStatePath { path: PathBuf },

    #[error("state path '{}' is not a directory", path.display())]
    StatePathNotDirectory { path: PathBuf },

    #[error(
        "mutable state path '{}' overlaps read-only configuration path '{}'",
        state_path.display(),
        config_dir.display()
    )]
    OverlappingConfigAndStatePaths {
        config_dir: PathBuf,
        state_path: PathBuf,
    },

    #[error(
        "refusing to bind Unix socket '{}' inside insecure parent directory '{}' (expected owner UID {expected_uid} and mode 0700, got owner UID {actual_uid} and mode {actual_mode:04o})",
        socket_path.display(),
        parent_dir.display()
    )]
    InsecureSocketParentDir {
        socket_path: PathBuf,
        parent_dir: PathBuf,
        expected_uid: u32,
        actual_uid: u32,
        actual_mode: u32,
    },

    #[error("Unix socket '{}' is already bound by a running process", path.display())]
    SocketAlreadyInUse { path: PathBuf },

    #[error("existing path '{}' is not a Unix domain socket", path.display())]
    ExistingPathNotSocket { path: PathBuf },

    #[error(
        "Unix domain socket peer UID {peer_uid} does not match daemon effective UID {expected_uid}"
    )]
    PeerUidMismatch { expected_uid: u32, peer_uid: u32 },

    #[error("failed to parse configuration file '{}': {source}", path.display())]
    ConfigParse {
        path: PathBuf,
        #[source]
        source: toml::de::Error,
    },

    #[error("invalid machine_name '{raw}': {source}")]
    InvalidMachineName {
        raw: String,
        #[source]
        source: atc_protocol::ProtocolError,
    },

    #[error("invalid daemon configuration: {reason}")]
    InvalidConfig { reason: String },

    #[error(
        "forbidden TCP bind IP address {ip}: must belong to Tailscale (100.64.0.0/10 or fd7a:115c:a1e0::/48) or loopback (127.0.0.0/8 or ::1)"
    )]
    ForbiddenBindIp { ip: IpAddr },

    #[error(
        "rejected TCP connection from forbidden peer IP address {ip}: must belong to Tailscale (100.64.0.0/10 or fd7a:115c:a1e0::/48) or loopback (127.0.0.0/8 or ::1)"
    )]
    ForbiddenPeerIp { ip: IpAddr },

    #[error(
        "network interface '{interface}' either does not exist or has zero assigned Tailscale IP addresses"
    )]
    InterfaceMissingTailscaleIp { interface: String },

    #[error("unable to determine OS boot identifier: {detail}")]
    BootIdUnavailable { detail: String },

    #[error("SQLite failure while {context}: {source}")]
    Sqlite {
        context: &'static str,
        #[source]
        source: rusqlite::Error,
    },

    #[error(
        "refusing to open state database '{}' inside insecure parent directory '{}' (expected owner UID {expected_uid} and mode 0700, got owner UID {actual_uid} and mode {actual_mode:04o})",
        db_path.display(),
        parent_dir.display()
    )]
    InsecureStateParentDir {
        db_path: PathBuf,
        parent_dir: PathBuf,
        expected_uid: u32,
        actual_uid: u32,
        actual_mode: u32,
    },

    #[error("state database path '{}' is not a regular file", path.display())]
    StateDbPathNotRegularFile { path: PathBuf },

    #[error("unsupported state.db schema user_version {found} (supported up to {supported})")]
    UnsupportedSchemaVersion { found: i32, supported: u32 },

    #[error("corrupt persisted daemon state ({context}): {detail}")]
    CorruptPersistedState {
        context: &'static str,
        detail: String,
    },

    #[error("corrupt persisted protocol value ({context}): {source}")]
    InvalidPersistedProtocolValue {
        context: &'static str,
        #[source]
        source: atc_protocol::ProtocolError,
    },

    #[error(
        "invalid canonical workspace directory path '{raw}': must be a non-empty normalized absolute UTF-8 path without '.' or '..' components or NUL bytes"
    )]
    InvalidCanonicalWorkspacePath { raw: String },

    #[error("invalid holder process identifier {raw}: must be a positive 32-bit integer")]
    InvalidHolderPid { raw: i64 },

    #[error("system clock value cannot be represented as a canonical UTC timestamp: {detail}")]
    SystemClockOutOfRange { detail: String },

    #[error(
        "workspace conflicts with already-open workspace '{existing_workspace_id}' (canonical path '{existing_path}', sub_path '{existing_sub_path}')"
    )]
    WorkspaceAlreadyOpen {
        existing_workspace_id: atc_protocol::WorkspaceId,
        existing_path: String,
        existing_sub_path: atc_protocol::HomeSubPath,
    },

    #[error("workspace '{workspace_id}' does not exist")]
    WorkspaceNotFound {
        workspace_id: atc_protocol::WorkspaceId,
    },

    #[error("cannot close workspace '{workspace_id}' while {open_tabs} open tab(s) belong to it")]
    WorkspaceHasOpenTabs {
        workspace_id: atc_protocol::WorkspaceId,
        open_tabs: usize,
    },

    #[error("tab '{tab_id}' already exists")]
    DuplicateTabId { tab_id: atc_protocol::TabId },

    #[error("tab '{tab_id}' does not exist")]
    TabNotFound { tab_id: atc_protocol::TabId },

    #[error("tab '{tab_id}' kind mismatch: expected '{expected}', found '{actual}'")]
    TabKindMismatch {
        tab_id: atc_protocol::TabId,
        expected: &'static str,
        actual: String,
    },

    #[error("holder IPC protocol error ({context}): {detail}")]
    HolderProtocol {
        context: &'static str,
        detail: String,
    },

    #[error("pty-holder failed to start for tab '{tab_id}': {detail}")]
    HolderStartupFailed {
        tab_id: atc_protocol::TabId,
        detail: String,
    },

    #[error(
        "unable to read a consistent RingLog scrollback window at '{}' after {attempts} concurrent rotation retries",
        dir.display()
    )]
    ScrollbackReadContention { dir: PathBuf, attempts: usize },

    #[error(
        "PTY input stalled under backpressure after accepting {sent_bytes} byte(s) with {remaining_bytes} byte(s) unsent: {detail}"
    )]
    PtyInputBackpressure {
        sent_bytes: usize,
        remaining_bytes: usize,
        detail: String,
    },

    #[error(
        "PTY input side is closed ({accepted_bytes} byte(s) accepted before closure, {undelivered_bytes} byte(s) undelivered)"
    )]
    PtyInputClosed {
        accepted_bytes: usize,
        undelivered_bytes: usize,
    },
}

#[cfg(test)]
mod tests {
    use {super::DaemonError, core::error::Error, std::path::PathBuf};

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
