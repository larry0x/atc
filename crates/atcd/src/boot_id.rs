use {crate::error::DaemonError, core::fmt};

/// Validated non-empty single-line OS boot identifier free of control characters.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BootId(String);

impl BootId {
    /// Trims surrounding whitespace and validates that the boot identifier is non-empty
    /// and contains zero Unicode control characters (including `\n`, `\r`, and `\0`).
    pub fn try_new(raw: &str) -> Result<Self, DaemonError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(DaemonError::BootIdUnavailable {
                detail: "boot identifier output was empty".to_owned(),
            });
        }
        if trimmed.chars().any(char::is_control) {
            return Err(DaemonError::BootIdUnavailable {
                detail: "boot identifier contains control characters".to_owned(),
            });
        }
        Ok(Self(trimmed.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for BootId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for BootId {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

/// Validates and normalizes a raw OS boot identifier string into a [`BootId`].
pub fn parse_boot_id(raw: &str) -> Result<BootId, DaemonError> {
    BootId::try_new(raw)
}

/// Reads a [`BootId`] from a plain UTF-8 file (such as `/proc/sys/kernel/random/boot_id`).
#[cfg(any(target_os = "linux", test))]
pub fn read_boot_id_from_file(path: &std::path::Path) -> Result<BootId, DaemonError> {
    let raw = std::fs::read_to_string(path).map_err(|source| DaemonError::PathIo {
        context: "reading OS boot identifier",
        path: path.to_path_buf(),
        source,
    })?;
    parse_boot_id(&raw)
}

/// Reads the active OS boot identifier (`kern.bootsessionuuid` on macOS, `/proc/sys/kernel/random/boot_id` on Linux).
pub fn read_current_boot_id() -> Result<BootId, DaemonError> {
    #[cfg(target_os = "macos")]
    {
        let output = std::process::Command::new("/usr/sbin/sysctl")
            .args(["-n", "kern.bootsessionuuid"])
            .output()
            .map_err(|source| DaemonError::Io {
                context: "executing /usr/sbin/sysctl -n kern.bootsessionuuid",
                source,
            })?;
        if !output.status.success() {
            return Err(DaemonError::BootIdUnavailable {
                detail: format!("sysctl exited with status {}", output.status),
            });
        }
        let text =
            String::from_utf8(output.stdout).map_err(|err| DaemonError::BootIdUnavailable {
                detail: format!("sysctl output was not valid UTF-8: {err}"),
            })?;
        parse_boot_id(&text)
    }

    #[cfg(target_os = "linux")]
    {
        read_boot_id_from_file(std::path::Path::new("/proc/sys/kernel/random/boot_id"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_boot_id_trims_newlines_and_rejects_empty_or_control_chars() -> Result<(), DaemonError>
    {
        let parsed = parse_boot_id("  9F8E7D6C-5B4A-3210-FEDC-BA9876543210\n")?;
        assert_eq!(parsed.as_str(), "9F8E7D6C-5B4A-3210-FEDC-BA9876543210");
        assert_eq!(parsed.to_string(), "9F8E7D6C-5B4A-3210-FEDC-BA9876543210");
        assert!(matches!(
            parse_boot_id("   \n\t "),
            Err(DaemonError::BootIdUnavailable { .. })
        ));
        assert!(matches!(
            parse_boot_id("line1\nline2"),
            Err(DaemonError::BootIdUnavailable { .. })
        ));
        assert!(matches!(
            parse_boot_id("bad\0id"),
            Err(DaemonError::BootIdUnavailable { .. })
        ));
        Ok(())
    }

    #[test]
    fn reads_boot_id_from_file_and_live_host_kernel() -> Result<(), Box<dyn core::error::Error>> {
        let unique = format!(
            "atc-boot-id-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        );
        let file_path = std::env::temp_dir().join(unique);
        std::fs::write(&file_path, "3f2504e0-4f89-11d3-9a0c-0305e82c3301\n")?;
        assert_eq!(
            read_boot_id_from_file(&file_path)?.as_str(),
            "3f2504e0-4f89-11d3-9a0c-0305e82c3301"
        );
        std::fs::remove_file(&file_path)?;

        let first = read_current_boot_id()?;
        let second = read_current_boot_id()?;
        assert!(!first.as_str().is_empty());
        assert_eq!(first, second);
        Ok(())
    }
}
