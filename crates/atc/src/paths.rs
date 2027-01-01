use {
    crate::error::ClientError,
    std::{ffi::OsStr, path::PathBuf},
};

const CONFIG_APP_DIR_NAME: &str = "atc";
const STATE_APP_DIR_NAME: &str = "atc";
const CONFIG_FILE_NAME: &str = "config.toml";
const DAEMON_SUBDIR: &str = "daemon";
const SOCKET_FILE_NAME: &str = "atcd.sock";

/// Resolved read-only XDG configuration and default local daemon socket paths for `atc`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AtcPaths {
    pub home_dir: PathBuf,
    pub config_dir: PathBuf,
    pub config_file: PathBuf,
    pub state_dir: PathBuf,
    pub local_daemon_socket_path: PathBuf,
}

impl AtcPaths {
    /// Resolves `AtcPaths` from the current process environment (`HOME`, `XDG_CONFIG_HOME`, `XDG_STATE_HOME`).
    pub fn from_env() -> Result<Self, ClientError> {
        let home = std::env::var_os("HOME");
        let xdg_config = std::env::var_os("XDG_CONFIG_HOME");
        let xdg_state = std::env::var_os("XDG_STATE_HOME");
        resolve_paths_from_vars(home.as_deref(), xdg_config.as_deref(), xdg_state.as_deref())
    }

    /// Constructs `AtcPaths` rooted underneath explicit `home_dir`, `config_dir`, and `state_dir` roots.
    pub fn from_roots(home_dir: PathBuf, config_dir: PathBuf, state_dir: PathBuf) -> Self {
        let config_file = config_dir.join(CONFIG_FILE_NAME);
        let local_daemon_socket_path = state_dir.join(DAEMON_SUBDIR).join(SOCKET_FILE_NAME);

        Self {
            home_dir,
            config_dir,
            config_file,
            state_dir,
            local_daemon_socket_path,
        }
    }
}

/// Pure XDG directory resolver conforming to Section `4.1` of `docs/spec.md`.
///
/// - `$HOME` must be present, non-empty, absolute, valid UTF-8, and free of zero-valued bytes.
/// - `$XDG_CONFIG_HOME` and `$XDG_STATE_HOME` must be valid UTF-8 and free of zero-valued bytes
///   when set; empty or relative values fall back to `$HOME/.config` and `$HOME/.local/state`.
pub fn resolve_paths_from_vars(
    home: Option<&OsStr>,
    xdg_config_home: Option<&OsStr>,
    xdg_state_home: Option<&OsStr>,
) -> Result<AtcPaths, ClientError> {
    let Some(home_os) = home else {
        return Err(ClientError::InvalidHomeDir);
    };
    let Some(home_str) = home_os.to_str() else {
        return Err(ClientError::InvalidHomeDir);
    };
    if home_str.is_empty() || home_str.contains('\0') {
        return Err(ClientError::InvalidHomeDir);
    }
    let home_dir = PathBuf::from(home_str);
    if !home_dir.is_absolute() {
        return Err(ClientError::InvalidHomeDir);
    }

    let config_base = match resolve_optional_xdg_root("XDG_CONFIG_HOME", xdg_config_home)? {
        Some(dir) => dir,
        None => home_dir.join(".config"),
    };
    let state_base = match resolve_optional_xdg_root("XDG_STATE_HOME", xdg_state_home)? {
        Some(dir) => dir,
        None => home_dir.join(".local").join("state"),
    };

    Ok(AtcPaths::from_roots(
        home_dir,
        config_base.join(CONFIG_APP_DIR_NAME),
        state_base.join(STATE_APP_DIR_NAME),
    ))
}

fn resolve_optional_xdg_root(
    var: &'static str,
    raw: Option<&OsStr>,
) -> Result<Option<PathBuf>, ClientError> {
    let Some(os_val) = raw else {
        return Ok(None);
    };
    let Some(utf8_val) = os_val.to_str() else {
        return Err(ClientError::InvalidEnvPath { var });
    };
    if utf8_val.contains('\0') {
        return Err(ClientError::InvalidEnvPath { var });
    }
    if utf8_val.is_empty() {
        return Ok(None);
    }
    let candidate = PathBuf::from(utf8_val);
    if !candidate.is_absolute() {
        return Ok(None);
    }
    Ok(Some(candidate))
}

#[cfg(test)]
mod tests {
    use {super::*, std::os::unix::ffi::OsStrExt};

    #[test]
    fn resolves_default_and_explicit_xdg_directories() -> Result<(), ClientError> {
        let defaults = resolve_paths_from_vars(Some(OsStr::new("/home/alice")), None, None)?;
        assert_eq!(defaults.home_dir, PathBuf::from("/home/alice"));
        assert_eq!(
            defaults.config_dir,
            PathBuf::from("/home/alice/.config/atc")
        );
        assert_eq!(
            defaults.config_file,
            PathBuf::from("/home/alice/.config/atc/config.toml")
        );
        assert_eq!(
            defaults.state_dir,
            PathBuf::from("/home/alice/.local/state/atc")
        );
        assert_eq!(
            defaults.local_daemon_socket_path,
            PathBuf::from("/home/alice/.local/state/atc/daemon/atcd.sock")
        );

        let custom = resolve_paths_from_vars(
            Some(OsStr::new("/Users/alice")),
            Some(OsStr::new("/etc/xdg-alice")),
            Some(OsStr::new("/var/lib/alice-state")),
        )?;
        assert_eq!(custom.home_dir, PathBuf::from("/Users/alice"));
        assert_eq!(custom.config_dir, PathBuf::from("/etc/xdg-alice/atc"));
        assert_eq!(
            custom.config_file,
            PathBuf::from("/etc/xdg-alice/atc/config.toml")
        );
        assert_eq!(custom.state_dir, PathBuf::from("/var/lib/alice-state/atc"));
        assert_eq!(
            custom.local_daemon_socket_path,
            PathBuf::from("/var/lib/alice-state/atc/daemon/atcd.sock")
        );
        Ok(())
    }

    #[test]
    fn falls_back_on_empty_or_relative_xdg_vars_and_rejects_invalid_home_or_env()
    -> Result<(), ClientError> {
        let fallback = resolve_paths_from_vars(
            Some(OsStr::new("/home/alice")),
            Some(OsStr::new("")),
            Some(OsStr::new("relative/state")),
        )?;
        assert_eq!(
            fallback.config_dir,
            PathBuf::from("/home/alice/.config/atc")
        );
        assert_eq!(
            fallback.state_dir,
            PathBuf::from("/home/alice/.local/state/atc")
        );

        let relative_cfg = resolve_paths_from_vars(
            Some(OsStr::new("/home/alice")),
            Some(OsStr::new("relative/config")),
            Some(OsStr::new("")),
        )?;
        assert_eq!(
            relative_cfg.config_dir,
            PathBuf::from("/home/alice/.config/atc")
        );
        assert_eq!(
            relative_cfg.state_dir,
            PathBuf::from("/home/alice/.local/state/atc")
        );

        assert!(matches!(
            resolve_paths_from_vars(None, None, None),
            Err(ClientError::InvalidHomeDir)
        ));
        assert!(matches!(
            resolve_paths_from_vars(Some(OsStr::new("")), None, None),
            Err(ClientError::InvalidHomeDir)
        ));
        assert!(matches!(
            resolve_paths_from_vars(Some(OsStr::new("relative/home")), None, None),
            Err(ClientError::InvalidHomeDir)
        ));
        assert!(matches!(
            resolve_paths_from_vars(Some(OsStr::new("/home/\0alice")), None, None),
            Err(ClientError::InvalidHomeDir)
        ));
        assert!(matches!(
            resolve_paths_from_vars(Some(OsStr::from_bytes(b"/home/\xff")), None, None),
            Err(ClientError::InvalidHomeDir)
        ));

        assert!(matches!(
            resolve_paths_from_vars(
                Some(OsStr::new("/home/alice")),
                Some(OsStr::from_bytes(b"/cfg/\xff")),
                None
            ),
            Err(ClientError::InvalidEnvPath {
                var: "XDG_CONFIG_HOME"
            })
        ));
        assert!(matches!(
            resolve_paths_from_vars(
                Some(OsStr::new("/home/alice")),
                Some(OsStr::new("/cfg/\0bad")),
                None
            ),
            Err(ClientError::InvalidEnvPath {
                var: "XDG_CONFIG_HOME"
            })
        ));
        assert!(matches!(
            resolve_paths_from_vars(
                Some(OsStr::new("/home/alice")),
                None,
                Some(OsStr::from_bytes(b"/state/\xff"))
            ),
            Err(ClientError::InvalidEnvPath {
                var: "XDG_STATE_HOME"
            })
        ));
        assert!(matches!(
            resolve_paths_from_vars(
                Some(OsStr::new("/home/alice")),
                None,
                Some(OsStr::new("/state/\0bad"))
            ),
            Err(ClientError::InvalidEnvPath {
                var: "XDG_STATE_HOME"
            })
        ));
        Ok(())
    }

    proptest::proptest! {
        #[test]
        fn resolve_paths_invariants_hold_for_valid_absolute_and_fallback_xdg_vars(
            home_seg in "[a-zA-Z0-9_-]{1,16}",
            cfg_mode in 0u8..4,
            cfg_seg in "[a-zA-Z0-9_-]{1,16}",
            state_mode in 0u8..4,
            state_seg in "[a-zA-Z0-9_-]{1,16}",
        ) {
            let home = format!("/home/{home_seg}");
            let cfg_val = match cfg_mode {
                0 => None,
                1 => Some(String::new()),
                2 => Some(format!("rel/{cfg_seg}")),
                _ => Some(format!("/xdg-cfg/{cfg_seg}")),
            };
            let state_val = match state_mode {
                0 => None,
                1 => Some(String::new()),
                2 => Some(format!("rel/{state_seg}")),
                _ => Some(format!("/xdg-state/{state_seg}")),
            };

            let resolved = resolve_paths_from_vars(
                Some(OsStr::new(&home)),
                cfg_val.as_deref().map(OsStr::new),
                state_val.as_deref().map(OsStr::new),
            )
            .map_err(|e| proptest::test_runner::TestCaseError::fail(e.to_string()))?;

            proptest::prop_assert!(resolved.home_dir.is_absolute());
            proptest::prop_assert!(resolved.config_dir.is_absolute());
            proptest::prop_assert!(resolved.config_file.is_absolute());
            proptest::prop_assert!(resolved.state_dir.is_absolute());
            proptest::prop_assert!(resolved.local_daemon_socket_path.is_absolute());

            proptest::prop_assert_eq!(&resolved.config_file, &resolved.config_dir.join("config.toml"));
            proptest::prop_assert_eq!(
                &resolved.local_daemon_socket_path,
                &resolved.state_dir.join("daemon").join("atcd.sock")
            );

            let expected_cfg = match cfg_mode {
                3 => PathBuf::from(format!("/xdg-cfg/{cfg_seg}/atc")),
                _ => PathBuf::from(format!("{home}/.config/atc")),
            };
            let expected_state = match state_mode {
                3 => PathBuf::from(format!("/xdg-state/{state_seg}/atc")),
                _ => PathBuf::from(format!("{home}/.local/state/atc")),
            };
            proptest::prop_assert_eq!(resolved.config_dir, expected_cfg);
            proptest::prop_assert_eq!(resolved.state_dir, expected_state);
        }

        #[test]
        fn resolve_paths_rejects_any_non_absolute_home(
            raw in "[^/][^\\x00]{0,32}",
        ) {
            proptest::prop_assert!(matches!(
                resolve_paths_from_vars(Some(OsStr::new(&raw)), None, None),
                Err(ClientError::InvalidHomeDir)
            ));
        }
    }
}
