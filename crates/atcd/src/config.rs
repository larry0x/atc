use {
    crate::{error::DaemonError, transport::validate_bind_ip},
    atc_protocol::{HarnessKind, MachineName},
    serde::Deserialize,
    std::{net::IpAddr, path::Path},
};

/// Default Tailnet TCP port when `[listen]` specifies `interface` or `addrs` without `port`.
pub const DEFAULT_TCP_PORT: u16 = 7640;

/// Validated read-only daemon configuration loaded from `$XDG_CONFIG_HOME/atcd/config.toml`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AtcdConfig {
    pub machine_name: MachineName,
    pub listen: ListenConfig,
    pub harnesses: HarnessesConfig,
}

/// Validated socket and Tailnet TCP bind configuration under `[listen]`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListenConfig {
    pub unix_socket: bool,
    pub tcp: Option<TcpListenTarget>,
}

/// Source of Tailscale / loopback TCP addresses when TCP listening is enabled.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TcpListenTarget {
    /// Explicit bind IP addresses (every address already verified against Tailscale and loopback ranges).
    Addresses { addrs: Vec<IpAddr>, port: u16 },
    /// Network interface name (such as `"tailscale0"`) resolved to its Tailscale addresses at startup.
    Interface { interface: String, port: u16 },
}

/// Optional ACP harness executable configurations under `[harnesses]`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HarnessesConfig {
    pub agy: Option<String>,
    pub opencode: Option<String>,
}

impl HarnessesConfig {
    /// Returns the subset of `[Agy, Opencode]` configured on this daemon host in canonical order.
    pub fn configured_harnesses(&self) -> Vec<HarnessKind> {
        let mut list = Vec::new();
        if self.agy.is_some() {
            list.push(HarnessKind::Agy);
        }
        if self.opencode.is_some() {
            list.push(HarnessKind::Opencode);
        }
        list
    }

    /// Returns the configured executable path or binary name for `harness`, if configured.
    pub fn executable_for(&self, harness: HarnessKind) -> Option<&str> {
        match harness {
            HarnessKind::Agy => self.agy.as_deref(),
            HarnessKind::Opencode => self.opencode.as_deref(),
        }
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawAtcdConfig {
    machine_name: Option<String>,
    #[serde(default)]
    listen: RawListenConfig,
    #[serde(default)]
    harnesses: RawHarnessesConfig,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawListenConfig {
    unix_socket: Option<bool>,
    addrs: Option<Vec<IpAddr>>,
    interface: Option<String>,
    port: Option<u16>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawHarnessesConfig {
    agy: Option<String>,
    opencode: Option<String>,
}

/// Resolves the OS hostname into a valid default [`MachineName`], falling back to `"localhost"` if empty.
pub fn resolve_default_machine_name() -> Result<MachineName, DaemonError> {
    let os_host = nix::unistd::gethostname().map_err(|source| DaemonError::Nix {
        context: "reading OS hostname via gethostname",
        source,
    })?;
    let lossy = os_host.to_string_lossy();
    normalize_hostname_to_machine_name(&lossy)
}

fn normalize_hostname_to_machine_name(raw_host: &str) -> Result<MachineName, DaemonError> {
    let filtered: String = raw_host.chars().filter(|ch| !ch.is_control()).collect();
    let trimmed = filtered.trim().trim_end_matches('.').trim();
    let candidate = if trimmed.is_empty() {
        "localhost"
    } else {
        trimmed
    };
    MachineName::try_new(candidate).map_err(|source| DaemonError::InvalidMachineName {
        raw: candidate.to_owned(),
        source,
    })
}

/// Loads `$XDG_CONFIG_HOME/atcd/config.toml` read-only, returning compiled defaults solely when the file does not exist.
pub fn load_atcd_config(config_file: &Path) -> Result<AtcdConfig, DaemonError> {
    let default_machine = resolve_default_machine_name()?;
    load_atcd_config_with_default_machine(config_file, &default_machine)
}

/// Loads `config_file` read-only with an explicit fallback `default_machine_name`.
pub fn load_atcd_config_with_default_machine(
    config_file: &Path,
    default_machine_name: &MachineName,
) -> Result<AtcdConfig, DaemonError> {
    match std::fs::read_to_string(config_file) {
        Ok(contents) => parse_atcd_config_toml(&contents, config_file, default_machine_name),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(AtcdConfig {
            machine_name: default_machine_name.clone(),
            listen: ListenConfig {
                unix_socket: true,
                tcp: None,
            },
            harnesses: HarnessesConfig::default(),
        }),
        Err(source) => Err(DaemonError::PathIo {
            context: "reading daemon configuration file",
            path: config_file.to_path_buf(),
            source,
        }),
    }
}

/// Pure validator and parser for `$XDG_CONFIG_HOME/atcd/config.toml` content.
pub fn parse_atcd_config_toml(
    toml_text: &str,
    source_path: &Path,
    default_machine_name: &MachineName,
) -> Result<AtcdConfig, DaemonError> {
    let raw: RawAtcdConfig =
        toml::from_str(toml_text).map_err(|source| DaemonError::ConfigParse {
            path: source_path.to_path_buf(),
            source,
        })?;

    let machine_name = match raw.machine_name {
        Some(raw_name) => {
            MachineName::try_new(&raw_name).map_err(|source| DaemonError::InvalidMachineName {
                raw: raw_name,
                source,
            })?
        },
        None => default_machine_name.clone(),
    };

    let unix_socket = raw.listen.unix_socket.unwrap_or(true);
    let tcp = validate_tcp_listen_config(raw.listen.addrs, raw.listen.interface, raw.listen.port)?;

    if !unix_socket && tcp.is_none() {
        return Err(DaemonError::InvalidConfig {
            reason: "at least one listener (`listen.unix_socket`, `listen.interface`, or `listen.addrs`) must be enabled".to_owned(),
        });
    }

    let harnesses = HarnessesConfig {
        agy: validate_optional_executable("harnesses.agy", raw.harnesses.agy)?,
        opencode: validate_optional_executable("harnesses.opencode", raw.harnesses.opencode)?,
    };

    Ok(AtcdConfig {
        machine_name,
        listen: ListenConfig { unix_socket, tcp },
        harnesses,
    })
}

fn validate_tcp_listen_config(
    addrs: Option<Vec<IpAddr>>,
    interface: Option<String>,
    port: Option<u16>,
) -> Result<Option<TcpListenTarget>, DaemonError> {
    if addrs.is_some() && interface.is_some() {
        return Err(DaemonError::InvalidConfig {
            reason: "specify either `listen.addrs` or `listen.interface`, not both".to_owned(),
        });
    }

    let resolved_port = port.unwrap_or(DEFAULT_TCP_PORT);
    if resolved_port == 0 {
        return Err(DaemonError::InvalidConfig {
            reason: "`listen.port` must be non-zero".to_owned(),
        });
    }

    if let Some(raw_addrs) = addrs {
        if raw_addrs.is_empty() {
            return Err(DaemonError::InvalidConfig {
                reason: "`listen.addrs` must contain at least one IP address when specified"
                    .to_owned(),
            });
        }
        let mut deduped = Vec::with_capacity(raw_addrs.len());
        for ip in raw_addrs {
            let normalized = validate_bind_ip(ip)?;
            if !deduped.contains(&normalized) {
                deduped.push(normalized);
            }
        }
        return Ok(Some(TcpListenTarget::Addresses {
            addrs: deduped,
            port: resolved_port,
        }));
    }

    if let Some(raw_iface) = interface {
        let trimmed = raw_iface.trim();
        if trimmed.is_empty() || trimmed.chars().any(char::is_control) {
            return Err(DaemonError::InvalidConfig {
                reason: "`listen.interface` must be a non-empty interface name without control characters".to_owned(),
            });
        }
        return Ok(Some(TcpListenTarget::Interface {
            interface: trimmed.to_owned(),
            port: resolved_port,
        }));
    }

    if port.is_some() {
        return Err(DaemonError::InvalidConfig {
            reason: "`listen.port` requires either `listen.interface` or `listen.addrs`".to_owned(),
        });
    }

    Ok(None)
}

fn validate_optional_executable(
    field_name: &'static str,
    raw: Option<String>,
) -> Result<Option<String>, DaemonError> {
    let Some(value) = raw else {
        return Ok(None);
    };
    let trimmed = value.trim();
    if trimmed.is_empty() || value.chars().any(char::is_control) || trimmed != value {
        return Err(DaemonError::InvalidConfig {
            reason: format!(
                "`{field_name}` must be a non-empty executable path without surrounding whitespace or control characters"
            ),
        });
    }
    Ok(Some(value))
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        std::net::{Ipv4Addr, Ipv6Addr},
    };

    fn fallback_machine() -> Result<MachineName, atc_protocol::ProtocolError> {
        MachineName::try_new("fallback-host")
    }

    #[test]
    fn missing_config_file_returns_compiled_defaults_and_syntax_errors_fail()
    -> Result<(), Box<dyn core::error::Error>> {
        let default_host = fallback_machine()?;
        let missing_path = std::env::temp_dir().join("atc-nonexistent-config-file-99999.toml");
        let defaults = load_atcd_config_with_default_machine(&missing_path, &default_host)?;

        assert_eq!(defaults.machine_name, default_host);
        assert!(defaults.listen.unix_socket);
        assert_eq!(defaults.listen.tcp, None);
        assert!(defaults.harnesses.configured_harnesses().is_empty());

        let unique = format!(
            "atc-bad-config-{}.toml",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        );
        let bad_file = std::env::temp_dir().join(unique);
        std::fs::write(&bad_file, "unknown_key = true\n")?;
        assert!(matches!(
            load_atcd_config_with_default_machine(&bad_file, &default_host),
            Err(DaemonError::ConfigParse { .. })
        ));
        std::fs::remove_file(&bad_file)?;

        assert_eq!(
            normalize_hostname_to_machine_name("  host-alpha . \n")?.as_str(),
            "host-alpha"
        );
        assert_eq!(
            normalize_hostname_to_machine_name("...")?.as_str(),
            "localhost"
        );
        Ok(())
    }

    #[test]
    fn parses_spec_config_with_interface_and_explicit_tailscale_addrs()
    -> Result<(), Box<dyn core::error::Error>> {
        let default_host = fallback_machine()?;
        let spec_toml = r#"
            machine_name = "host-alpha"

            [listen]
            unix_socket = true
            interface   = "tailscale0"
            port        = 7640

            [harnesses]
            agy      = "agy"
            opencode = "/opt/bin/opencode"
        "#;
        let parsed = parse_atcd_config_toml(spec_toml, Path::new("config.toml"), &default_host)?;
        assert_eq!(parsed.machine_name.as_str(), "host-alpha");
        assert!(parsed.listen.unix_socket);
        assert_eq!(
            parsed.listen.tcp,
            Some(TcpListenTarget::Interface {
                interface: "tailscale0".to_owned(),
                port: 7640,
            })
        );
        assert_eq!(parsed.harnesses.configured_harnesses(), vec![
            HarnessKind::Agy,
            HarnessKind::Opencode
        ]);
        assert_eq!(
            parsed.harnesses.executable_for(HarnessKind::Opencode),
            Some("/opt/bin/opencode")
        );

        let explicit_addrs = r#"
            [listen]
            unix_socket = false
            addrs       = ["100.64.0.12", "127.0.0.1", "fd7a:115c:a1e0::1", "100.64.0.12"]
        "#;
        let parsed_addrs =
            parse_atcd_config_toml(explicit_addrs, Path::new("config.toml"), &default_host)?;
        assert!(!parsed_addrs.listen.unix_socket);
        assert_eq!(
            parsed_addrs.listen.tcp,
            Some(TcpListenTarget::Addresses {
                addrs: vec![
                    IpAddr::V4(Ipv4Addr::new(100, 64, 0, 12)),
                    IpAddr::V4(Ipv4Addr::LOCALHOST),
                    IpAddr::V6(Ipv6Addr::new(0xfd7a, 0x115c, 0xa1e0, 0, 0, 0, 0, 1)),
                ],
                port: DEFAULT_TCP_PORT,
            })
        );
        Ok(())
    }

    #[test]
    fn rejects_forbidden_ips_conflicting_listen_options_and_empty_executables()
    -> Result<(), Box<dyn core::error::Error>> {
        let default_host = fallback_machine()?;

        for forbidden_toml in [
            r#"[listen]
               addrs = ["0.0.0.0"]"#,
            r#"[listen]
               addrs = ["::"]"#,
            r#"[listen]
               addrs = ["192.168.1.10"]"#,
            r#"[listen]
               addrs = ["8.8.8.8"]"#,
        ] {
            assert!(
                matches!(
                    parse_atcd_config_toml(forbidden_toml, Path::new("config.toml"), &default_host),
                    Err(DaemonError::ForbiddenBindIp { .. })
                ),
                "expected ForbiddenBindIp for {forbidden_toml}"
            );
        }

        for invalid_toml in [
            r#"[listen]
               unix_socket = false"#,
            r#"[listen]
               port = 7640"#,
            r#"[listen]
               interface = "tailscale0"
               port = 0"#,
            r#"[listen]
               interface = "tailscale0"
               addrs = ["127.0.0.1"]"#,
            r#"[listen]
               addrs = []"#,
            r#"[harnesses]
               agy = """#,
            r#"[harnesses]
               opencode = " opencode ""#,
        ] {
            assert!(
                matches!(
                    parse_atcd_config_toml(invalid_toml, Path::new("config.toml"), &default_host),
                    Err(DaemonError::InvalidConfig { .. })
                ),
                "expected InvalidConfig for {invalid_toml}"
            );
        }
        Ok(())
    }
}
