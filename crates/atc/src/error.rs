use {std::path::PathBuf, thiserror::Error};

/// Validation failures for configured UI or monospace font family names.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum FontFamilyError {
    #[error("font family name must not be empty or whitespace-only")]
    Empty,

    #[error("font family name must not have leading or trailing whitespace")]
    SurroundingWhitespace,

    #[error("font family name must not contain control characters")]
    ControlCharacter,
}

/// Validation and parsing failures for configured `[[machines]].endpoint` URLs.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum EndpointError {
    #[error("endpoint URL must not have leading or trailing whitespace")]
    SurroundingWhitespace,

    #[error("endpoint URL must include a scheme (`unix://` or `tcp://`)")]
    MissingScheme,

    #[error("unsupported endpoint scheme '{scheme}': expected `unix` or `tcp`")]
    UnsupportedScheme { scheme: String },

    #[error("`unix://` endpoint must specify an absolute socket path")]
    EmptyUnixPath,

    #[error("`unix://` endpoint path must be absolute (starting with `unix:///`)")]
    RelativeUnixPath,

    #[error("`unix://` endpoint path must not contain control characters")]
    InvalidUnixPathControlCharacter,

    #[error("`unix://` endpoint path must name a socket file rather than a directory")]
    InvalidUnixPathDirectory,

    #[error("`unix://` socket path must be valid UTF-8")]
    NonUtf8UnixPath,

    #[error("`tcp://` endpoint must specify `<host>:<port>`")]
    EmptyAuthority,

    #[error("`tcp://` endpoint must not contain whitespace or control characters")]
    InvalidAuthorityCharacter,

    #[error("`tcp://` endpoint must not include userinfo (`user@`)")]
    UserinfoNotAllowed,

    #[error("`tcp://` endpoint must not include a path, query, or fragment")]
    PathOrQueryNotAllowed,

    #[error("`tcp://` endpoint must include an explicit `:<port>`")]
    MissingPort,

    #[error(
        "IPv6 literals in `tcp://` endpoints must be enclosed in square brackets (`[addr]:port`)"
    )]
    UnbracketedIpv6,

    #[error("invalid bracketed IPv6 literal in `tcp://` endpoint")]
    InvalidIpv6Literal,

    #[error("`tcp://` endpoint host must not be empty")]
    EmptyHost,

    #[error("invalid DNS hostname or IP address in `tcp://` endpoint")]
    InvalidHostname,

    #[error("unspecified IP address (`0.0.0.0` or `::`) is not a valid `tcp://` client endpoint")]
    UnspecifiedIp,

    #[error("`tcp://` endpoint port must be non-zero (`1..=65535`)")]
    ZeroPort,

    #[error("`tcp://` endpoint port must be a valid decimal integer in `1..=65535`")]
    InvalidPort,
}

/// Errors produced by `atc` path resolution and read-only configuration loading.
#[derive(Debug, Error)]
pub enum ClientError {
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

    #[error("failed to parse configuration file '{}': {source}", path.display())]
    ConfigParse {
        path: PathBuf,
        #[source]
        source: toml::de::Error,
    },

    #[error("invalid machine name '{raw}': {source}")]
    InvalidMachineName {
        raw: String,
        #[source]
        source: atc_protocol::ProtocolError,
    },

    #[error("duplicate machine name '{name}' in [[machines]] configuration")]
    DuplicateMachineName { name: atc_protocol::MachineName },

    #[error("invalid font family name for `{field}` ('{raw}'): {source}")]
    InvalidFontFamily {
        field: &'static str,
        raw: String,
        #[source]
        source: FontFamilyError,
    },

    #[error("invalid machine endpoint '{raw}': {source}")]
    InvalidEndpoint {
        raw: String,
        #[source]
        source: EndpointError,
    },

    #[error("invalid client configuration: {reason}")]
    InvalidConfig { reason: String },

    #[error("failed to initialize background Tokio bridge runtime: {source}")]
    RuntimeInit {
        #[source]
        source: std::io::Error,
    },

    #[error("failed to start multi-machine bridge worker: {source}")]
    BridgeStart {
        #[source]
        source: crate::bridge::BridgeError,
    },

    #[error("failed to open main window: {reason}")]
    WindowOpen { reason: String },
}

#[cfg(test)]
mod tests {
    use {super::*, core::error::Error};

    #[test]
    fn wrapped_client_errors_preserve_underlying_error_source() {
        let path_io = ClientError::PathIo {
            context: "reading client configuration file",
            path: PathBuf::from("/tmp/atc/config.toml"),
            source: std::io::Error::other("io failure"),
        };
        assert!(path_io.source().is_some());

        let toml_err = toml::from_str::<u32>("invalid = [toml").expect_err("invalid toml");
        let cfg_parse = ClientError::ConfigParse {
            path: PathBuf::from("/tmp/atc/config.toml"),
            source: toml_err,
        };
        assert!(cfg_parse.source().is_some());

        let name_err =
            atc_protocol::MachineName::try_new("").expect_err("empty machine name must fail");
        let invalid_machine = ClientError::InvalidMachineName {
            raw: String::new(),
            source: name_err,
        };
        assert!(invalid_machine.source().is_some());

        let invalid_font = ClientError::InvalidFontFamily {
            field: "appearance.ui_font",
            raw: String::new(),
            source: FontFamilyError::Empty,
        };
        assert!(invalid_font.source().is_some());

        let invalid_endpoint = ClientError::InvalidEndpoint {
            raw: "http://example.com".to_owned(),
            source: EndpointError::UnsupportedScheme {
                scheme: "http".to_owned(),
            },
        };
        assert!(invalid_endpoint.source().is_some());

        let runtime_init = ClientError::RuntimeInit {
            source: std::io::Error::other("runtime failure"),
        };
        assert!(runtime_init.source().is_some());

        let bridge_start = ClientError::BridgeStart {
            source: crate::bridge::BridgeError::DuplicateMachineName {
                name: atc_protocol::MachineName::try_new("local").expect("valid machine name"),
            },
        };
        assert!(bridge_start.source().is_some());

        let window_open = ClientError::WindowOpen {
            reason: "display backend unavailable".to_owned(),
        };
        assert_eq!(
            window_open.to_string(),
            "failed to open main window: display backend unavailable"
        );
        assert!(window_open.source().is_none());
    }
}
