use {
    std::{net::IpAddr, path::PathBuf},
    thiserror::Error,
};

/// Errors produced by `atcd` configuration, path setup, boot-ID lookup, and transport security guards.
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
}
