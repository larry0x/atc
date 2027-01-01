use {
    crate::{
        error::{ClientError, EndpointError, FontFamilyError},
        paths::AtcPaths,
    },
    atc_protocol::MachineName,
    core::{fmt, num::NonZeroU16, str::FromStr},
    serde::{Deserialize, Deserializer, Serialize, Serializer},
    std::{
        collections::HashSet,
        net::{IpAddr, Ipv4Addr, Ipv6Addr},
        path::Path,
    },
};

/// Default client machine label when `[[machines]]` is omitted from `config.toml`.
pub const DEFAULT_LOCAL_MACHINE_NAME: &str = "local";

/// Built-in Ghostty-aligned theme selection in `[appearance].theme`.
///
/// Automatic OS `"system"` theme tracking is deferred from version `1`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ThemeName {
    /// Matches Ghostty's `GitHub Light Default`.
    Light,
    /// Matches Ghostty's `Noctis Lux` (compiled default).
    #[default]
    Dimmed,
    /// Matches Ghostty's `GitHub Dark Default`.
    Dark,
}

impl ThemeName {
    /// Returns the canonical lowercase configuration string for this theme.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Light => "light",
            Self::Dimmed => "dimmed",
            Self::Dark => "dark",
        }
    }
}

impl fmt::Display for ThemeName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Validated non-empty font family name override (`appearance.ui_font` / `appearance.mono_font`).
///
/// Invariants:
/// - Non-empty and not whitespace-only.
/// - Zero leading or trailing whitespace characters.
/// - Zero Unicode control characters (including `\0`, `\n`, `\r`, and `\t`).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct FontFamilyName(String);

impl FontFamilyName {
    /// Validates and constructs a [`FontFamilyName`].
    pub fn try_new(value: &str) -> Result<Self, FontFamilyError> {
        validate_font_family_name(value)?;
        Ok(Self(value.to_owned()))
    }

    /// Returns the validated font family name string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

fn validate_font_family_name(value: &str) -> Result<(), FontFamilyError> {
    if value.is_empty() {
        return Err(FontFamilyError::Empty);
    }
    if value.chars().any(char::is_control) {
        return Err(FontFamilyError::ControlCharacter);
    }
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(FontFamilyError::Empty);
    }
    if trimmed != value {
        return Err(FontFamilyError::SurroundingWhitespace);
    }
    Ok(())
}

impl AsRef<str> for FontFamilyName {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl fmt::Display for FontFamilyName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for FontFamilyName {
    type Err = FontFamilyError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::try_new(s)
    }
}

impl TryFrom<&str> for FontFamilyName {
    type Error = FontFamilyError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}

impl TryFrom<String> for FontFamilyName {
    type Error = FontFamilyError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        validate_font_family_name(&value)?;
        Ok(Self(value))
    }
}

impl<'de> Deserialize<'de> for FontFamilyName {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Self::try_from(raw).map_err(serde::de::Error::custom)
    }
}

/// Validated `[appearance]` configuration section.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AppearanceConfig {
    pub theme: ThemeName,
    pub ui_font: Option<FontFamilyName>,
    pub mono_font: Option<FontFamilyName>,
}

/// Validated absolute UTF-8 filesystem path for a `unix://` daemon endpoint.
///
/// Invariants:
/// - Non-empty, valid UTF-8, and absolute (starts with `/`).
/// - Zero Unicode control characters (including `\0`).
/// - No trailing whitespace.
/// - Does not end with `/` or name a directory component (`.`, `..`, or `/`).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct UnixSocketPath(String);

impl UnixSocketPath {
    /// Validates and constructs a [`UnixSocketPath`] from a UTF-8 path string.
    pub fn try_new(value: &str) -> Result<Self, EndpointError> {
        validate_unix_socket_path(value)?;
        Ok(Self(value.to_owned()))
    }

    /// Validates and constructs a [`UnixSocketPath`] from a [`Path`].
    pub fn try_from_path(path: &Path) -> Result<Self, EndpointError> {
        let Some(utf8) = path.to_str() else {
            return Err(EndpointError::NonUtf8UnixPath);
        };
        Self::try_new(utf8)
    }

    /// Returns the socket path as a [`Path`].
    pub fn as_path(&self) -> &Path {
        Path::new(&self.0)
    }

    /// Returns the socket path as a UTF-8 string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

fn validate_unix_socket_path(value: &str) -> Result<(), EndpointError> {
    if value.is_empty() {
        return Err(EndpointError::EmptyUnixPath);
    }
    if value.chars().any(char::is_control) {
        return Err(EndpointError::InvalidUnixPathControlCharacter);
    }
    if !value.starts_with('/') {
        return Err(EndpointError::RelativeUnixPath);
    }
    if value.trim() != value {
        return Err(EndpointError::SurroundingWhitespace);
    }
    if value.ends_with('/')
        || value.ends_with("/.")
        || value.ends_with("/..")
        || Path::new(value).file_name().is_none()
    {
        return Err(EndpointError::InvalidUnixPathDirectory);
    }
    Ok(())
}

impl AsRef<Path> for UnixSocketPath {
    fn as_ref(&self) -> &Path {
        self.as_path()
    }
}

impl fmt::Display for UnixSocketPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for UnixSocketPath {
    type Err = EndpointError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::try_new(s)
    }
}

impl TryFrom<&str> for UnixSocketPath {
    type Error = EndpointError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}

impl Serialize for UnixSocketPath {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for UnixSocketPath {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Self::try_new(&raw).map_err(serde::de::Error::custom)
    }
}

/// Validated DNS / Tailnet MagicDNS hostname (excluding raw IP literals).
///
/// Invariants:
/// - Total length in `1..=253` ASCII bytes.
/// - Dot-separated labels of length `1..=63`, each containing solely ASCII alphanumeric
///   characters or `-`, with neither leading nor trailing `-`.
/// - Final label is not purely ASCII digits (rejecting malformed IPv4 literals such as `127.0.0.256`).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct Hostname(String);

impl Hostname {
    /// Validates and constructs a [`Hostname`].
    pub fn try_new(value: &str) -> Result<Self, EndpointError> {
        validate_hostname(value)?;
        Ok(Self(value.to_owned()))
    }

    /// Returns the hostname as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

fn validate_hostname(value: &str) -> Result<(), EndpointError> {
    if value.is_empty() {
        return Err(EndpointError::EmptyHost);
    }
    if value.len() > 253 {
        return Err(EndpointError::InvalidHostname);
    }

    let mut last_label = "";
    for label in value.split('.') {
        if label.is_empty() || label.len() > 63 {
            return Err(EndpointError::InvalidHostname);
        }
        if label.starts_with('-') || label.ends_with('-') {
            return Err(EndpointError::InvalidHostname);
        }
        if !label
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        {
            return Err(EndpointError::InvalidHostname);
        }
        last_label = label;
    }

    // Per RFC 3986 / WHATWG URL host parsing, a DNS top-level label cannot be all-numeric,
    // which prevents malformed IPv4 addresses (such as `127.0.0.256`) from passing as hostnames.
    if last_label.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(EndpointError::InvalidHostname);
    }

    Ok(())
}

impl AsRef<str> for Hostname {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl fmt::Display for Hostname {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for Hostname {
    type Err = EndpointError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::try_new(s)
    }
}

impl TryFrom<&str> for Hostname {
    type Error = EndpointError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}

impl<'de> Deserialize<'de> for Hostname {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Self::try_new(&raw).map_err(serde::de::Error::custom)
    }
}

/// Validated TCP host component of a `tcp://<host>:<port>` endpoint.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum TcpHost {
    Ip(IpAddr),
    Hostname(Hostname),
}

impl fmt::Display for TcpHost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Ip(IpAddr::V4(v4)) => fmt::Display::fmt(v4, f),
            Self::Ip(IpAddr::V6(v6)) => write!(f, "[{v6}]"),
            Self::Hostname(host) => fmt::Display::fmt(host, f),
        }
    }
}

/// Validated `tcp://<host>:<port>` daemon endpoint with a non-unspecified host and non-zero port.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct TcpEndpoint {
    host: TcpHost,
    port: NonZeroU16,
}

impl TcpEndpoint {
    /// Validates and constructs a [`TcpEndpoint`], rejecting unspecified IP addresses (`0.0.0.0`, `::`).
    pub fn try_new(host: TcpHost, port: NonZeroU16) -> Result<Self, EndpointError> {
        if let TcpHost::Ip(ip) = &host
            && is_unspecified_ip(*ip)
        {
            return Err(EndpointError::UnspecifiedIp);
        }
        Ok(Self { host, port })
    }

    /// Returns the validated TCP host.
    pub const fn host(&self) -> &TcpHost {
        &self.host
    }

    /// Returns the validated non-zero TCP port.
    pub const fn port(&self) -> NonZeroU16 {
        self.port
    }
}

fn is_unspecified_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_unspecified(),
        IpAddr::V6(v6) => {
            v6.is_unspecified() || v6.to_ipv4_mapped().is_some_and(|v4| v4.is_unspecified())
        },
    }
}

impl fmt::Display for TcpEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "tcp://{}:{}", self.host, self.port)
    }
}

/// Validated daemon connection endpoint (`unix:///abs/path` or `tcp://<host>:<port>`).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum MachineEndpoint {
    Unix(UnixSocketPath),
    Tcp(TcpEndpoint),
}

impl MachineEndpoint {
    /// Parses and validates a `unix://` or `tcp://` endpoint URL string.
    pub fn parse(raw: &str) -> Result<Self, EndpointError> {
        if raw.trim() != raw {
            return Err(EndpointError::SurroundingWhitespace);
        }

        let Some((scheme, rest)) = raw.split_once("://") else {
            return Err(EndpointError::MissingScheme);
        };

        match scheme {
            "unix" => Ok(Self::Unix(UnixSocketPath::try_new(rest)?)),
            "tcp" => Ok(Self::Tcp(parse_tcp_authority(rest)?)),
            other => Err(EndpointError::UnsupportedScheme {
                scheme: other.to_owned(),
            }),
        }
    }
}

fn parse_tcp_authority(authority: &str) -> Result<TcpEndpoint, EndpointError> {
    if authority.is_empty() {
        return Err(EndpointError::EmptyAuthority);
    }
    if authority
        .chars()
        .any(|ch| ch.is_control() || ch.is_whitespace())
    {
        return Err(EndpointError::InvalidAuthorityCharacter);
    }
    if authority.contains('@') {
        return Err(EndpointError::UserinfoNotAllowed);
    }
    if authority.contains('/')
        || authority.contains('?')
        || authority.contains('#')
        || authority.contains('\\')
    {
        return Err(EndpointError::PathOrQueryNotAllowed);
    }

    if let Some(after_open) = authority.strip_prefix('[') {
        let Some((ip_str, rest)) = after_open.split_once(']') else {
            return Err(EndpointError::InvalidIpv6Literal);
        };
        let Some(port_str) = rest.strip_prefix(':') else {
            return Err(EndpointError::MissingPort);
        };
        let port = parse_port(port_str)?;
        let v6 = ip_str
            .parse::<Ipv6Addr>()
            .map_err(|_| EndpointError::InvalidIpv6Literal)?;
        return TcpEndpoint::try_new(TcpHost::Ip(IpAddr::V6(v6)), port);
    }

    if authority.contains('[') || authority.contains(']') {
        return Err(EndpointError::InvalidIpv6Literal);
    }

    let Some((host_str, port_str)) = authority.split_once(':') else {
        return Err(EndpointError::MissingPort);
    };
    if port_str.contains(':') {
        return Err(EndpointError::UnbracketedIpv6);
    }
    if host_str.is_empty() {
        return Err(EndpointError::EmptyHost);
    }

    let port = parse_port(port_str)?;
    let host = if let Ok(v4) = host_str.parse::<Ipv4Addr>() {
        TcpHost::Ip(IpAddr::V4(v4))
    } else {
        TcpHost::Hostname(Hostname::try_new(host_str)?)
    };

    TcpEndpoint::try_new(host, port)
}

fn parse_port(raw: &str) -> Result<NonZeroU16, EndpointError> {
    if raw.is_empty() || !raw.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(EndpointError::InvalidPort);
    }
    if raw == "0" {
        return Err(EndpointError::ZeroPort);
    }
    if raw.starts_with('0') {
        return Err(EndpointError::InvalidPort);
    }
    let port_num = raw.parse::<u16>().map_err(|_| EndpointError::InvalidPort)?;
    NonZeroU16::new(port_num).ok_or(EndpointError::ZeroPort)
}

impl fmt::Display for MachineEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unix(path) => write!(f, "unix://{path}"),
            Self::Tcp(tcp) => fmt::Display::fmt(tcp, f),
        }
    }
}

impl FromStr for MachineEndpoint {
    type Err = EndpointError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl TryFrom<&str> for MachineEndpoint {
    type Error = EndpointError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::parse(value)
    }
}

impl Serialize for MachineEndpoint {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for MachineEndpoint {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Self::parse(&raw).map_err(serde::de::Error::custom)
    }
}

/// Validated `[[machines]]` entry associating a unique client label with a daemon endpoint.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MachineConfig {
    pub name: MachineName,
    pub endpoint: MachineEndpoint,
}

/// Validated read-only client configuration loaded from `$XDG_CONFIG_HOME/atc/config.toml`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AtcConfig {
    pub appearance: AppearanceConfig,
    pub machines: Vec<MachineConfig>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawAtcConfig {
    #[serde(default)]
    appearance: RawAppearanceConfig,
    machines: Option<Vec<RawMachineConfig>>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawAppearanceConfig {
    theme: Option<ThemeName>,
    ui_font: Option<String>,
    mono_font: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawMachineConfig {
    name: String,
    endpoint: String,
}

/// Constructs the compiled default client configuration connecting solely to `local_daemon_socket_path`.
pub fn default_atc_config(local_daemon_socket_path: &Path) -> Result<AtcConfig, ClientError> {
    Ok(AtcConfig {
        appearance: AppearanceConfig::default(),
        machines: vec![default_local_machine(local_daemon_socket_path)?],
    })
}

fn default_local_machine(local_daemon_socket_path: &Path) -> Result<MachineConfig, ClientError> {
    let name = MachineName::try_new(DEFAULT_LOCAL_MACHINE_NAME).map_err(|source| {
        ClientError::InvalidMachineName {
            raw: DEFAULT_LOCAL_MACHINE_NAME.to_owned(),
            source,
        }
    })?;
    let socket_path =
        UnixSocketPath::try_from_path(local_daemon_socket_path).map_err(|source| {
            ClientError::InvalidEndpoint {
                raw: format!("unix://{}", local_daemon_socket_path.display()),
                source,
            }
        })?;
    Ok(MachineConfig {
        name,
        endpoint: MachineEndpoint::Unix(socket_path),
    })
}

/// Loads `$XDG_CONFIG_HOME/atc/config.toml` read-only using resolved [`AtcPaths`].
///
/// Never creates or modifies any directory or file. Missing `config.toml` returns compiled defaults.
pub fn load_atc_config(paths: &AtcPaths) -> Result<AtcConfig, ClientError> {
    load_atc_config_from_file(&paths.config_file, &paths.local_daemon_socket_path)
}

/// Loads `config_file` read-only with an explicit fallback `local_daemon_socket_path`.
///
/// Never creates or modifies any directory or file. Missing `config_file` returns compiled defaults.
pub fn load_atc_config_from_file(
    config_file: &Path,
    local_daemon_socket_path: &Path,
) -> Result<AtcConfig, ClientError> {
    match std::fs::read_to_string(config_file) {
        Ok(contents) => parse_atc_config_toml(&contents, config_file, local_daemon_socket_path),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            default_atc_config(local_daemon_socket_path)
        },
        Err(source) => Err(ClientError::PathIo {
            context: "reading client configuration file",
            path: config_file.to_path_buf(),
            source,
        }),
    }
}

/// Pure validator and parser for `$XDG_CONFIG_HOME/atc/config.toml` content.
pub fn parse_atc_config_toml(
    toml_text: &str,
    source_path: &Path,
    local_daemon_socket_path: &Path,
) -> Result<AtcConfig, ClientError> {
    let raw: RawAtcConfig =
        toml::from_str(toml_text).map_err(|source| ClientError::ConfigParse {
            path: source_path.to_path_buf(),
            source,
        })?;

    let appearance = AppearanceConfig {
        theme: raw.appearance.theme.unwrap_or_default(),
        ui_font: parse_optional_font("appearance.ui_font", raw.appearance.ui_font)?,
        mono_font: parse_optional_font("appearance.mono_font", raw.appearance.mono_font)?,
    };

    let machines = match raw.machines {
        None => vec![default_local_machine(local_daemon_socket_path)?],
        Some(raw_machines) => {
            if raw_machines.is_empty() {
                return Err(ClientError::InvalidConfig {
                    reason: "`machines` must contain at least one entry when specified".to_owned(),
                });
            }
            let mut seen_names = HashSet::with_capacity(raw_machines.len());
            let mut validated = Vec::with_capacity(raw_machines.len());
            for entry in raw_machines {
                let name = MachineName::try_new(&entry.name).map_err(|source| {
                    ClientError::InvalidMachineName {
                        raw: entry.name,
                        source,
                    }
                })?;
                if !seen_names.insert(name.clone()) {
                    return Err(ClientError::DuplicateMachineName { name });
                }
                let endpoint = MachineEndpoint::parse(&entry.endpoint).map_err(|source| {
                    ClientError::InvalidEndpoint {
                        raw: entry.endpoint,
                        source,
                    }
                })?;
                validated.push(MachineConfig { name, endpoint });
            }
            validated
        },
    };

    Ok(AtcConfig {
        appearance,
        machines,
    })
}

fn parse_optional_font(
    field: &'static str,
    raw: Option<String>,
) -> Result<Option<FontFamilyName>, ClientError> {
    let Some(value) = raw else {
        return Ok(None);
    };
    FontFamilyName::try_new(&value)
        .map(Some)
        .map_err(|source| ClientError::InvalidFontFamily {
            field,
            raw: value,
            source,
        })
}

#[cfg(test)]
mod tests {
    use {super::*, std::fs};

    const DEFAULT_SOCK: &str = "/Users/alice/.local/state/atc/daemon/atcd.sock";

    #[test]
    fn missing_config_file_returns_defaults_and_never_creates_config_dir()
    -> Result<(), Box<dyn core::error::Error>> {
        let unique = format!(
            "atc-client-config-missing-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        );
        let root = std::env::temp_dir().join(unique);
        let config_dir = root.join("xdg-config").join("atc");
        let state_dir = root.join("xdg-state").join("atc");
        let paths = AtcPaths::from_roots(root.clone(), config_dir.clone(), state_dir);

        let loaded = load_atc_config(&paths)?;
        assert_eq!(loaded.appearance, AppearanceConfig {
            theme: ThemeName::Dimmed,
            ui_font: None,
            mono_font: None,
        });
        assert_eq!(loaded.machines.len(), 1);
        assert_eq!(loaded.machines[0].name.as_str(), DEFAULT_LOCAL_MACHINE_NAME);
        assert_eq!(
            loaded.machines[0].endpoint,
            MachineEndpoint::Unix(UnixSocketPath::try_from_path(
                &paths.local_daemon_socket_path
            )?)
        );
        assert!(
            !config_dir.exists(),
            "atc must never create $XDG_CONFIG_HOME/atc when config.toml is missing"
        );
        assert!(
            !root.exists(),
            "atc must not touch parent directories when config.toml is missing"
        );
        Ok(())
    }

    #[test]
    fn parses_full_spec_section_4_2_2_example_preserving_order()
    -> Result<(), Box<dyn core::error::Error>> {
        let spec_toml = r#"
[appearance]
theme = "dimmed"
ui_font   = "Inter"
mono_font = "JetBrains Mono"

[[machines]]
name     = "workstation"
endpoint = "unix:///Users/alice/.local/state/atc/daemon/atcd.sock"

[[machines]]
name     = "host-alpha"
endpoint = "tcp://100.64.0.12:7640"

[[machines]]
name     = "host-beta"
endpoint = "tcp://host-beta.tailnet-example.ts.net:7640"
"#;
        let parsed =
            parse_atc_config_toml(spec_toml, Path::new("config.toml"), Path::new(DEFAULT_SOCK))?;
        assert_eq!(parsed.appearance.theme, ThemeName::Dimmed);
        assert_eq!(
            parsed
                .appearance
                .ui_font
                .as_ref()
                .map(FontFamilyName::as_str),
            Some("Inter")
        );
        assert_eq!(
            parsed
                .appearance
                .mono_font
                .as_ref()
                .map(FontFamilyName::as_str),
            Some("JetBrains Mono")
        );

        let names: Vec<&str> = parsed.machines.iter().map(|m| m.name.as_str()).collect();
        assert_eq!(names, vec!["workstation", "host-alpha", "host-beta"]);

        assert_eq!(
            parsed.machines[0].endpoint.to_string(),
            "unix:///Users/alice/.local/state/atc/daemon/atcd.sock"
        );
        assert_eq!(
            parsed.machines[1].endpoint,
            MachineEndpoint::Tcp(TcpEndpoint::try_new(
                TcpHost::Ip(IpAddr::V4(Ipv4Addr::new(100, 64, 0, 12))),
                NonZeroU16::new(7640).ok_or("nonzero")?,
            )?)
        );
        assert_eq!(
            parsed.machines[2].endpoint,
            MachineEndpoint::Tcp(TcpEndpoint::try_new(
                TcpHost::Hostname(Hostname::try_new("host-beta.tailnet-example.ts.net")?),
                NonZeroU16::new(7640).ok_or("nonzero")?,
            )?)
        );
        Ok(())
    }

    #[test]
    fn supports_all_three_themes_defaults_and_rejects_unknown_themes_including_system()
    -> Result<(), Box<dyn core::error::Error>> {
        for (raw, expected) in [
            ("light", ThemeName::Light),
            ("dimmed", ThemeName::Dimmed),
            ("dark", ThemeName::Dark),
        ] {
            let doc = format!("[appearance]\ntheme = \"{raw}\"\n");
            let parsed =
                parse_atc_config_toml(&doc, Path::new("config.toml"), Path::new(DEFAULT_SOCK))?;
            assert_eq!(parsed.appearance.theme, expected);
            assert_eq!(expected.as_str(), raw);
            assert_eq!(expected.to_string(), raw);
        }

        // Empty TOML falls back to Dimmed, None fonts, and the default local machine.
        let empty = parse_atc_config_toml("", Path::new("config.toml"), Path::new(DEFAULT_SOCK))?;
        assert_eq!(empty.appearance.theme, ThemeName::Dimmed);
        assert_eq!(empty.appearance.ui_font, None);
        assert_eq!(empty.appearance.mono_font, None);
        assert_eq!(empty.machines.len(), 1);
        assert_eq!(empty.machines[0].name.as_str(), DEFAULT_LOCAL_MACHINE_NAME);
        assert_eq!(
            empty.machines[0].endpoint.to_string(),
            format!("unix://{DEFAULT_SOCK}")
        );

        // Unknown themes (including deferred "system" and wrong case) are rejected.
        for bad_theme in ["system", "Light", "DARK", "auto", ""] {
            let doc = format!("[appearance]\ntheme = \"{bad_theme}\"\n");
            assert!(
                matches!(
                    parse_atc_config_toml(&doc, Path::new("config.toml"), Path::new(DEFAULT_SOCK)),
                    Err(ClientError::ConfigParse { .. })
                ),
                "expected ConfigParse rejection for theme {bad_theme:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn rejects_unknown_fields_invalid_fonts_duplicate_names_and_empty_machines()
    -> Result<(), Box<dyn core::error::Error>> {
        // Unknown top-level, appearance, and machine keys.
        for unknown_doc in [
            "unknown_top = true\n",
            "[appearance]\nunknown_key = 1\n",
            "[[machines]]\nname = \"a\"\nendpoint = \"tcp://127.0.0.1:7640\"\nextra = 1\n",
        ] {
            assert!(
                matches!(
                    parse_atc_config_toml(
                        unknown_doc,
                        Path::new("config.toml"),
                        Path::new(DEFAULT_SOCK)
                    ),
                    Err(ClientError::ConfigParse { .. })
                ),
                "expected deny_unknown_fields rejection for {unknown_doc:?}"
            );
        }

        // Invalid fonts.
        for (doc, expected_field, expected_err) in [
            (
                "[appearance]\nui_font = \"\"\n",
                "appearance.ui_font",
                FontFamilyError::Empty,
            ),
            (
                "[appearance]\nui_font = \"   \"\n",
                "appearance.ui_font",
                FontFamilyError::Empty,
            ),
            (
                "[appearance]\nmono_font = \" JetBrains Mono\"\n",
                "appearance.mono_font",
                FontFamilyError::SurroundingWhitespace,
            ),
            (
                "[appearance]\nmono_font = \"JetBrains Mono \"\n",
                "appearance.mono_font",
                FontFamilyError::SurroundingWhitespace,
            ),
            (
                "[appearance]\nui_font = \"Inter\\u0000\"\n",
                "appearance.ui_font",
                FontFamilyError::ControlCharacter,
            ),
            (
                "[appearance]\nmono_font = \"Mono\\nFont\"\n",
                "appearance.mono_font",
                FontFamilyError::ControlCharacter,
            ),
        ] {
            let err = parse_atc_config_toml(doc, Path::new("config.toml"), Path::new(DEFAULT_SOCK))
                .expect_err("invalid font must fail");
            assert!(
                matches!(
                    err,
                    ClientError::InvalidFontFamily { field, ref source, .. }
                        if field == expected_field && *source == expected_err
                ),
                "unexpected error for {doc:?}: {err:?}"
            );
        }

        // Explicit empty machines array is rejected.
        assert!(matches!(
            parse_atc_config_toml(
                "machines = []\n",
                Path::new("config.toml"),
                Path::new(DEFAULT_SOCK)
            ),
            Err(ClientError::InvalidConfig { .. })
        ));

        // Duplicate machine names are rejected.
        let dup_doc = r#"
[[machines]]
name = "host-alpha"
endpoint = "tcp://100.64.0.12:7640"

[[machines]]
name = "host-alpha"
endpoint = "tcp://100.64.0.13:7640"
"#;
        assert!(matches!(
            parse_atc_config_toml(dup_doc, Path::new("config.toml"), Path::new(DEFAULT_SOCK)),
            Err(ClientError::DuplicateMachineName { ref name }) if name.as_str() == "host-alpha"
        ));

        // Invalid machine name is rejected with InvalidMachineName.
        let bad_name_doc = r#"
[[machines]]
name = " host-alpha"
endpoint = "tcp://100.64.0.12:7640"
"#;
        assert!(matches!(
            parse_atc_config_toml(
                bad_name_doc,
                Path::new("config.toml"),
                Path::new(DEFAULT_SOCK)
            ),
            Err(ClientError::InvalidMachineName { .. })
        ));

        // Reading an existing invalid TOML file returns ConfigParse without modifying it.
        let unique = format!(
            "atc-client-bad-toml-{}-{}.toml",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        );
        let bad_file = std::env::temp_dir().join(unique);
        fs::write(&bad_file, "broken = [toml\n")?;
        assert!(matches!(
            load_atc_config_from_file(&bad_file, Path::new(DEFAULT_SOCK)),
            Err(ClientError::ConfigParse { .. })
        ));
        fs::remove_file(&bad_file)?;

        // Attempting to read a directory path as `config.toml` surfaces a typed `PathIo` error.
        let dir_path = std::env::temp_dir().join(format!(
            "atc-client-config-dir-err-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        ));
        fs::create_dir_all(&dir_path)?;
        assert!(matches!(
            load_atc_config_from_file(&dir_path, Path::new(DEFAULT_SOCK)),
            Err(ClientError::PathIo { .. })
        ));
        fs::remove_dir_all(&dir_path)?;
        Ok(())
    }

    #[test]
    fn validates_valid_and_invalid_machine_endpoints() -> Result<(), Box<dyn core::error::Error>> {
        let valid_cases = [
            "unix:///Users/alice/.local/state/atc/daemon/atcd.sock",
            "unix:///tmp/atcd.sock",
            "unix:///Users/Alice Smith/.local/state/atc/daemon/atcd.sock",
            "tcp://100.64.0.12:7640",
            "tcp://127.0.0.1:7640",
            "tcp://[fd7a:115c:a1e0::1]:7640",
            "tcp://[::1]:7640",
            "tcp://host-beta.tailnet-example.ts.net:7640",
            "tcp://localhost:1",
            "tcp://node-1:65535",
        ];
        for raw in valid_cases {
            let parsed = MachineEndpoint::parse(raw)?;
            assert_eq!(parsed.to_string(), raw, "round-trip mismatch for {raw}");
        }

        let invalid_cases = [
            ("", EndpointError::MissingScheme),
            ("100.64.0.12:7640", EndpointError::MissingScheme),
            (
                " tcp://127.0.0.1:7640",
                EndpointError::SurroundingWhitespace,
            ),
            (
                "unix:///tmp/atcd.sock ",
                EndpointError::SurroundingWhitespace,
            ),
            (
                "http://100.64.0.12:7640",
                EndpointError::UnsupportedScheme {
                    scheme: "http".to_owned(),
                },
            ),
            (
                "https://host-beta.ts.net:7640",
                EndpointError::UnsupportedScheme {
                    scheme: "https".to_owned(),
                },
            ),
            ("unix://", EndpointError::EmptyUnixPath),
            ("unix://relative.sock", EndpointError::RelativeUnixPath),
            ("unix://./atcd.sock", EndpointError::RelativeUnixPath),
            ("unix:// /tmp/a.sock", EndpointError::RelativeUnixPath),
            ("unix:///", EndpointError::InvalidUnixPathDirectory),
            ("unix:///tmp/dir/", EndpointError::InvalidUnixPathDirectory),
            ("unix:///tmp/.", EndpointError::InvalidUnixPathDirectory),
            ("unix:///tmp/..", EndpointError::InvalidUnixPathDirectory),
            (
                "unix:///tmp/bad\0.sock",
                EndpointError::InvalidUnixPathControlCharacter,
            ),
            (
                "unix:///tmp/bad\n.sock",
                EndpointError::InvalidUnixPathControlCharacter,
            ),
            ("tcp://", EndpointError::EmptyAuthority),
            ("tcp://127.0.0.1", EndpointError::MissingPort),
            ("tcp://[::1]", EndpointError::MissingPort),
            ("tcp://[fd7a:115c:a1e0::1]", EndpointError::MissingPort),
            ("tcp://:7640", EndpointError::EmptyHost),
            ("tcp://127.0.0.1:0", EndpointError::ZeroPort),
            ("tcp://[::1]:0", EndpointError::ZeroPort),
            ("tcp://127.0.0.1:07640", EndpointError::InvalidPort),
            ("tcp://127.0.0.1:+7640", EndpointError::InvalidPort),
            ("tcp://127.0.0.1:65536", EndpointError::InvalidPort),
            ("tcp://127.0.0.1:abc", EndpointError::InvalidPort),
            ("tcp://127.0.0.1:", EndpointError::InvalidPort),
            ("tcp://0.0.0.0:7640", EndpointError::UnspecifiedIp),
            ("tcp://[::]:7640", EndpointError::UnspecifiedIp),
            ("tcp://[::ffff:0.0.0.0]:7640", EndpointError::UnspecifiedIp),
            (
                "tcp://fd7a:115c:a1e0::1:7640",
                EndpointError::UnbracketedIpv6,
            ),
            ("tcp://::1:7640", EndpointError::UnbracketedIpv6),
            ("tcp://[::1:7640", EndpointError::InvalidIpv6Literal),
            ("tcp://[not-ipv6]:7640", EndpointError::InvalidIpv6Literal),
            (
                "tcp://user@100.64.0.12:7640",
                EndpointError::UserinfoNotAllowed,
            ),
            (
                "tcp://100.64.0.12:7640/path",
                EndpointError::PathOrQueryNotAllowed,
            ),
            (
                "tcp://100.64.0.12:7640?a=b",
                EndpointError::PathOrQueryNotAllowed,
            ),
            (
                "tcp://100.64.0.12:7640#frag",
                EndpointError::PathOrQueryNotAllowed,
            ),
            (
                "tcp://host name:7640",
                EndpointError::InvalidAuthorityCharacter,
            ),
            (
                "tcp://host\tname:7640",
                EndpointError::InvalidAuthorityCharacter,
            ),
            ("tcp://127.0.0.256:7640", EndpointError::InvalidHostname),
            ("tcp://999.999.999.999:7640", EndpointError::InvalidHostname),
            ("tcp://-bad.ts.net:7640", EndpointError::InvalidHostname),
            ("tcp://bad-.ts.net:7640", EndpointError::InvalidHostname),
            ("tcp://a..b.ts.net:7640", EndpointError::InvalidHostname),
            ("tcp://bad_host.ts.net:7640", EndpointError::InvalidHostname),
            ("tcp://trailing.dot.:7640", EndpointError::InvalidHostname),
        ];

        for (raw, expected) in invalid_cases {
            let actual = MachineEndpoint::parse(raw);
            assert_eq!(
                actual,
                Err(expected.clone()),
                "expected {expected:?} for endpoint {raw:?}"
            );
        }

        // Direct `UnixSocketPath` diagnostic ordering: control characters before whitespace.
        assert_eq!(
            UnixSocketPath::try_new("/tmp/a.sock\n"),
            Err(EndpointError::InvalidUnixPathControlCharacter)
        );
        assert_eq!(
            UnixSocketPath::try_new("/tmp/a.sock "),
            Err(EndpointError::SurroundingWhitespace)
        );

        // `Hostname` is strictly disjoint from IPv4 literals.
        assert_eq!(
            Hostname::try_new("127.0.0.1"),
            Err(EndpointError::InvalidHostname)
        );
        assert_eq!(
            Hostname::try_new("0.0.0.0"),
            Err(EndpointError::InvalidHostname)
        );
        Ok(())
    }

    fn encode_toml_basic_string(raw: &str) -> String {
        let mut out = String::with_capacity(raw.len() + 2);
        out.push('"');
        for ch in raw.chars() {
            match ch {
                '\\' => out.push_str("\\\\"),
                '"' => out.push_str("\\\""),
                '\u{0008}' => out.push_str("\\b"),
                '\t' => out.push_str("\\t"),
                '\n' => out.push_str("\\n"),
                '\u{000c}' => out.push_str("\\f"),
                '\r' => out.push_str("\\r"),
                c if (c as u32) <= 0x1f || c == '\u{007f}' => {
                    use core::fmt::Write as _;
                    let _ = write!(out, "\\u{:04x}", c as u32);
                },
                c => out.push(c),
            }
        }
        out.push('"');
        out
    }

    #[derive(Debug, Deserialize)]
    struct FontTomlWrapper {
        font: FontFamilyName,
    }

    #[derive(Debug, Deserialize)]
    struct UnixSocketPathTomlWrapper {
        path: UnixSocketPath,
    }

    #[derive(Debug, Deserialize)]
    struct HostnameTomlWrapper {
        host: Hostname,
    }

    #[derive(Debug, Deserialize)]
    struct EndpointTomlWrapper {
        endpoint: MachineEndpoint,
    }

    proptest::proptest! {
        #[test]
        fn font_family_try_new_matches_toml_deserialization(raw in ".*") {
            let encoded_doc = format!("font = {}\n", encode_toml_basic_string(&raw));
            let direct = FontFamilyName::try_new(&raw);
            let via_de: Result<FontTomlWrapper, _> = toml::from_str(&encoded_doc);

            proptest::prop_assert_eq!(direct.is_ok(), via_de.is_ok());
            if let (Ok(a), Ok(b)) = (direct, via_de) {
                proptest::prop_assert_eq!(a, b.font);
            }
        }

        #[test]
        fn unix_socket_path_try_new_matches_toml_deserialization(raw in ".*") {
            let encoded_doc = format!("path = {}\n", encode_toml_basic_string(&raw));
            let direct = UnixSocketPath::try_new(&raw);
            let via_de: Result<UnixSocketPathTomlWrapper, _> = toml::from_str(&encoded_doc);

            proptest::prop_assert_eq!(direct.is_ok(), via_de.is_ok());
            if let (Ok(a), Ok(b)) = (direct, via_de) {
                proptest::prop_assert_eq!(a, b.path);
            }
        }

        #[test]
        fn hostname_try_new_matches_toml_deserialization(raw in ".*") {
            let encoded_doc = format!("host = {}\n", encode_toml_basic_string(&raw));
            let direct = Hostname::try_new(&raw);
            let via_de: Result<HostnameTomlWrapper, _> = toml::from_str(&encoded_doc);

            proptest::prop_assert_eq!(direct.is_ok(), via_de.is_ok());
            if let (Ok(a), Ok(b)) = (direct, via_de) {
                proptest::prop_assert_eq!(a, b.host);
            }
        }

        #[test]
        fn unix_endpoint_round_trips_and_matches_deserialization(
            segments in proptest::collection::vec("[a-zA-Z0-9._-]{1,16}", 1..5),
            file in "[a-zA-Z0-9_-]{1,16}\\.sock",
        ) {
            let path = format!("/{}/{}", segments.join("/"), file);
            let raw = format!("unix://{path}");
            let parsed = MachineEndpoint::parse(&raw)
                .map_err(|e| proptest::test_runner::TestCaseError::fail(e.to_string()))?;
            let formatted = parsed.to_string();
            proptest::prop_assert_eq!(&formatted, &raw);
            proptest::prop_assert_eq!(MachineEndpoint::parse(&formatted), Ok(parsed.clone()));

            let doc = format!("endpoint = {}\n", encode_toml_basic_string(&raw));
            let via_de: EndpointTomlWrapper = toml::from_str(&doc)
                .map_err(|e| proptest::test_runner::TestCaseError::fail(e.to_string()))?;
            proptest::prop_assert_eq!(via_de.endpoint, parsed);
        }

        #[test]
        fn tcp_ipv4_endpoint_round_trips(
            a in 1u8..=255,
            b in 0u8..=255,
            c in 0u8..=255,
            d in 0u8..=255,
            port in 1u16..=65535,
        ) {
            let ip = Ipv4Addr::new(a, b, c, d);
            let raw = format!("tcp://{ip}:{port}");
            let parsed = MachineEndpoint::parse(&raw)
                .map_err(|e| proptest::test_runner::TestCaseError::fail(e.to_string()))?;
            let formatted = parsed.to_string();
            proptest::prop_assert_eq!(&formatted, &raw);
            proptest::prop_assert_eq!(MachineEndpoint::parse(&formatted), Ok(parsed));
        }

        #[test]
        fn tcp_ipv6_endpoint_round_trips(
            s0 in 1u16..=0xffff,
            s1 in 0u16..=0xffff,
            s6 in 0u16..=0xffff,
            s7 in 1u16..=0xffff,
            port in 1u16..=65535,
        ) {
            let ip = Ipv6Addr::new(s0, s1, 0, 0, 0, 0, s6, s7);
            let raw = format!("tcp://[{ip}]:{port}");
            let parsed = MachineEndpoint::parse(&raw)
                .map_err(|e| proptest::test_runner::TestCaseError::fail(e.to_string()))?;
            let formatted = parsed.to_string();
            proptest::prop_assert_eq!(&formatted, &raw);
            proptest::prop_assert_eq!(MachineEndpoint::parse(&formatted), Ok(parsed));
        }

        #[test]
        fn tcp_hostname_endpoint_round_trips(
            prefix_labels in proptest::collection::vec("[a-z0-9]([a-z0-9-]{0,12}[a-z0-9])?", 0..4),
            tld in "[a-z]{2,8}",
            port in 1u16..=65535,
        ) {
            let mut labels = prefix_labels;
            labels.push(tld);
            let host = labels.join(".");
            let raw = format!("tcp://{host}:{port}");
            let parsed = MachineEndpoint::parse(&raw)
                .map_err(|e| proptest::test_runner::TestCaseError::fail(e.to_string()))?;
            let formatted = parsed.to_string();
            proptest::prop_assert_eq!(&formatted, &raw);
            proptest::prop_assert_eq!(MachineEndpoint::parse(&formatted), Ok(parsed));
        }

        #[test]
        fn arbitrary_strings_match_between_parse_and_toml_deserialization(raw in ".*") {
            let doc = format!("endpoint = {}\n", encode_toml_basic_string(&raw));
            let direct = MachineEndpoint::parse(&raw);
            let via_de: Result<EndpointTomlWrapper, _> = toml::from_str(&doc);

            proptest::prop_assert_eq!(direct.is_ok(), via_de.is_ok());
            if let (Ok(a), Ok(b)) = (direct, via_de) {
                proptest::prop_assert_eq!(a, b.endpoint);
            }
        }
    }
}
