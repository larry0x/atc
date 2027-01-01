use {
    crate::error::DaemonError,
    atc_protocol::TabId,
    std::{
        ffi::OsStr,
        fs,
        os::unix::fs::{MetadataExt, PermissionsExt},
        path::{Path, PathBuf},
    },
};

const CONFIG_APP_DIR_NAME: &str = "atcd";
const STATE_APP_DIR_NAME: &str = "atc";
const CONFIG_FILE_NAME: &str = "config.toml";
const DAEMON_SUBDIR: &str = "daemon";
const SOCKET_FILE_NAME: &str = "atcd.sock";
const DAEMON_LOCK_FILE_NAME: &str = "atcd.lock";
const STATE_DB_FILE_NAME: &str = "state.db";
const HOLDERS_SUBDIR: &str = "holders";
const SCROLLBACK_SUBDIR: &str = "scrollback";
const PRIVATE_DIR_MODE: u32 = 0o700;

/// Resolved XDG configuration and mutable runtime paths for `atcd`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AtcdPaths {
    pub home_dir: PathBuf,
    pub config_dir: PathBuf,
    pub config_file: PathBuf,
    pub state_dir: PathBuf,
    pub daemon_dir: PathBuf,
    pub daemon_lock_path: PathBuf,
    pub unix_socket_path: PathBuf,
    pub state_db_path: PathBuf,
    pub holders_dir: PathBuf,
    pub scrollback_dir: PathBuf,
}

impl AtcdPaths {
    /// Resolves `AtcdPaths` from the current process environment (`HOME`, `XDG_CONFIG_HOME`, `XDG_STATE_HOME`).
    pub fn from_env() -> Result<Self, DaemonError> {
        let home = std::env::var_os("HOME");
        let xdg_config = std::env::var_os("XDG_CONFIG_HOME");
        let xdg_state = std::env::var_os("XDG_STATE_HOME");
        resolve_paths_from_vars(home.as_deref(), xdg_config.as_deref(), xdg_state.as_deref())
    }

    /// Constructs `AtcdPaths` rooted underneath explicit `home_dir`, `config_dir`, and `state_dir` roots.
    pub fn from_roots(home_dir: PathBuf, config_dir: PathBuf, state_dir: PathBuf) -> Self {
        let config_file = config_dir.join(CONFIG_FILE_NAME);
        let daemon_dir = state_dir.join(DAEMON_SUBDIR);
        let daemon_lock_path = daemon_dir.join(DAEMON_LOCK_FILE_NAME);
        let unix_socket_path = daemon_dir.join(SOCKET_FILE_NAME);
        let state_db_path = daemon_dir.join(STATE_DB_FILE_NAME);
        let holders_dir = daemon_dir.join(HOLDERS_SUBDIR);
        let scrollback_dir = daemon_dir.join(SCROLLBACK_SUBDIR);

        Self {
            home_dir,
            config_dir,
            config_file,
            state_dir,
            daemon_dir,
            daemon_lock_path,
            unix_socket_path,
            state_db_path,
            holders_dir,
            scrollback_dir,
        }
    }

    /// Returns `$XDG_STATE_HOME/atc/daemon/holders/<tab_id>.sock`.
    pub fn holder_socket_path(&self, tab_id: TabId) -> PathBuf {
        self.holders_dir.join(format!("{tab_id}.sock"))
    }

    /// Returns `$XDG_STATE_HOME/atc/daemon/scrollback/<tab_id>`.
    pub fn tab_scrollback_dir(&self, tab_id: TabId) -> PathBuf {
        self.scrollback_dir.join(tab_id.to_string())
    }

    /// Creates `state_dir`, `daemon_dir`, `holders_dir`, and `scrollback_dir` if missing,
    /// refuses symlinks or any path overlapping `config_dir`, and enforces mode `0700` on each
    /// directory (never touching `config_dir`).
    pub fn ensure_state_dirs(&self) -> Result<(), DaemonError> {
        self.validate_non_overlapping_lexical()?;
        self.validate_non_overlapping_on_disk()?;

        for dir in self.managed_state_dirs() {
            ensure_private_directory(dir)?;
        }
        Ok(())
    }

    const fn managed_state_dirs(&self) -> [&PathBuf; 4] {
        [
            &self.state_dir,
            &self.daemon_dir,
            &self.holders_dir,
            &self.scrollback_dir,
        ]
    }

    fn validate_non_overlapping_lexical(&self) -> Result<(), DaemonError> {
        let norm_config = lexically_normalize_path(&self.config_dir);
        for state_path in self.managed_state_dirs() {
            let norm_state = lexically_normalize_path(state_path);
            if normalized_paths_overlap(&norm_config, &norm_state) {
                return Err(DaemonError::OverlappingConfigAndStatePaths {
                    config_dir: self.config_dir.clone(),
                    state_path: state_path.clone(),
                });
            }
        }
        Ok(())
    }

    fn validate_non_overlapping_on_disk(&self) -> Result<(), DaemonError> {
        let resolved_config = canonicalize_existing_prefix(&self.config_dir)?;
        for state_path in self.managed_state_dirs() {
            let resolved_state = canonicalize_existing_prefix(state_path)?;
            if normalized_paths_overlap(&resolved_config, &resolved_state) {
                return Err(DaemonError::OverlappingConfigAndStatePaths {
                    config_dir: self.config_dir.clone(),
                    state_path: state_path.clone(),
                });
            }
        }
        Ok(())
    }
}

/// Pure XDG directory resolver conforming to Section `4.1` of `docs/spec.md`.
pub fn resolve_paths_from_vars(
    home: Option<&OsStr>,
    xdg_config_home: Option<&OsStr>,
    xdg_state_home: Option<&OsStr>,
) -> Result<AtcdPaths, DaemonError> {
    let Some(home_os) = home else {
        return Err(DaemonError::InvalidHomeDir);
    };
    let Some(home_str) = home_os.to_str() else {
        return Err(DaemonError::InvalidHomeDir);
    };
    if home_str.is_empty() || home_str.contains('\0') {
        return Err(DaemonError::InvalidHomeDir);
    }
    let home_dir = PathBuf::from(home_str);
    if !home_dir.is_absolute() {
        return Err(DaemonError::InvalidHomeDir);
    }

    let config_base = match resolve_optional_xdg_root("XDG_CONFIG_HOME", xdg_config_home)? {
        Some(dir) => dir,
        None => home_dir.join(".config"),
    };
    let state_base = match resolve_optional_xdg_root("XDG_STATE_HOME", xdg_state_home)? {
        Some(dir) => dir,
        None => home_dir.join(".local").join("state"),
    };

    let paths = AtcdPaths::from_roots(
        home_dir,
        config_base.join(CONFIG_APP_DIR_NAME),
        state_base.join(STATE_APP_DIR_NAME),
    );
    paths.validate_non_overlapping_lexical()?;
    Ok(paths)
}

fn resolve_optional_xdg_root(
    var: &'static str,
    raw: Option<&OsStr>,
) -> Result<Option<PathBuf>, DaemonError> {
    let Some(os_val) = raw else {
        return Ok(None);
    };
    let Some(utf8_val) = os_val.to_str() else {
        return Err(DaemonError::InvalidEnvPath { var });
    };
    if utf8_val.contains('\0') {
        return Err(DaemonError::InvalidEnvPath { var });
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

fn lexically_normalize_path(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            std::path::Component::Prefix(prefix) => out.push(prefix.as_os_str()),
            std::path::Component::RootDir => out.push(component.as_os_str()),
            std::path::Component::CurDir => {},
            std::path::Component::ParentDir => {
                let can_pop = matches!(
                    out.components().next_back(),
                    Some(std::path::Component::Normal(_))
                );
                if can_pop {
                    out.pop();
                } else if !path.is_absolute() {
                    out.push(component.as_os_str());
                }
            },
            std::path::Component::Normal(part) => out.push(part),
        }
    }
    out
}

fn normalized_paths_overlap(a: &Path, b: &Path) -> bool {
    a.starts_with(b) || b.starts_with(a)
}

fn canonicalize_existing_prefix(path: &Path) -> Result<PathBuf, DaemonError> {
    let normalized = lexically_normalize_path(path);
    let mut current = normalized.as_path();
    let mut missing_tail: Vec<&OsStr> = Vec::new();

    loop {
        match fs::canonicalize(current) {
            Ok(mut canonical) => {
                for part in missing_tail.into_iter().rev() {
                    canonical.push(part);
                }
                return Ok(canonical);
            },
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                let Some(name) = current.file_name() else {
                    return Ok(normalized);
                };
                missing_tail.push(name);
                let Some(parent) = current.parent() else {
                    return Ok(normalized);
                };
                current = parent;
            },
            Err(source) => {
                return Err(DaemonError::PathIo {
                    context: "resolving path ancestors for overlap verification",
                    path: current.to_path_buf(),
                    source,
                });
            },
        }
    }
}

fn ensure_private_directory(dir: &Path) -> Result<(), DaemonError> {
    match fs::symlink_metadata(dir) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(DaemonError::SymlinkStatePath {
                    path: dir.to_path_buf(),
                });
            }
            if !meta.file_type().is_dir() {
                return Err(DaemonError::StatePathNotDirectory {
                    path: dir.to_path_buf(),
                });
            }
        },
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            fs::create_dir_all(dir).map_err(|source| DaemonError::PathIo {
                context: "creating state directory",
                path: dir.to_path_buf(),
                source,
            })?;
            // Re-stat without following symlinks after creation.
            let meta = fs::symlink_metadata(dir).map_err(|source| DaemonError::PathIo {
                context: "inspecting created state directory",
                path: dir.to_path_buf(),
                source,
            })?;
            if meta.file_type().is_symlink() {
                return Err(DaemonError::SymlinkStatePath {
                    path: dir.to_path_buf(),
                });
            }
            if !meta.file_type().is_dir() {
                return Err(DaemonError::StatePathNotDirectory {
                    path: dir.to_path_buf(),
                });
            }
        },
        Err(source) => {
            return Err(DaemonError::PathIo {
                context: "inspecting state directory",
                path: dir.to_path_buf(),
                source,
            });
        },
    }

    fs::set_permissions(dir, fs::Permissions::from_mode(PRIVATE_DIR_MODE)).map_err(|source| {
        DaemonError::PathIo {
            context: "setting mode 0700 on state directory",
            path: dir.to_path_buf(),
            source,
        }
    })?;

    let final_meta = fs::symlink_metadata(dir).map_err(|source| DaemonError::PathIo {
        context: "verifying state directory permissions",
        path: dir.to_path_buf(),
        source,
    })?;
    let expected_uid = nix::unistd::Uid::effective().as_raw();
    if final_meta.uid() != expected_uid || (final_meta.mode() & 0o777) != PRIVATE_DIR_MODE {
        return Err(DaemonError::InsecureSocketParentDir {
            socket_path: dir.to_path_buf(),
            parent_dir: dir.to_path_buf(),
            expected_uid,
            actual_uid: final_meta.uid(),
            actual_mode: final_meta.mode() & 0o777,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use {super::*, std::os::unix::ffi::OsStrExt};

    #[test]
    fn resolves_default_and_explicit_xdg_directories() -> Result<(), DaemonError> {
        let defaults = resolve_paths_from_vars(Some(OsStr::new("/home/alice")), None, None)?;
        assert_eq!(defaults.home_dir, PathBuf::from("/home/alice"));
        assert_eq!(
            defaults.config_dir,
            PathBuf::from("/home/alice/.config/atcd")
        );
        assert_eq!(
            defaults.config_file,
            PathBuf::from("/home/alice/.config/atcd/config.toml")
        );
        assert_eq!(
            defaults.state_dir,
            PathBuf::from("/home/alice/.local/state/atc")
        );
        assert_eq!(
            defaults.unix_socket_path,
            PathBuf::from("/home/alice/.local/state/atc/daemon/atcd.sock")
        );
        assert_eq!(
            defaults.state_db_path,
            PathBuf::from("/home/alice/.local/state/atc/daemon/state.db")
        );

        let custom = resolve_paths_from_vars(
            Some(OsStr::new("/Users/alice")),
            Some(OsStr::new("/etc/xdg-alice")),
            Some(OsStr::new("/var/lib/alice-state")),
        )?;
        assert_eq!(custom.config_dir, PathBuf::from("/etc/xdg-alice/atcd"));
        assert_eq!(
            custom.config_file,
            PathBuf::from("/etc/xdg-alice/atcd/config.toml")
        );
        assert_eq!(custom.state_dir, PathBuf::from("/var/lib/alice-state/atc"));

        let tab_id = TabId::from_bytes([0xab; 16]);
        assert_eq!(
            custom.holder_socket_path(tab_id),
            PathBuf::from(
                "/var/lib/alice-state/atc/daemon/holders/abababab-abab-abab-abab-abababababab.sock"
            )
        );
        assert_eq!(
            custom.tab_scrollback_dir(tab_id),
            PathBuf::from(
                "/var/lib/alice-state/atc/daemon/scrollback/abababab-abab-abab-abab-abababababab"
            )
        );
        Ok(())
    }

    #[test]
    fn falls_back_on_empty_or_relative_xdg_vars_and_rejects_invalid_home_or_non_utf8()
    -> Result<(), DaemonError> {
        // Per XDG Base Directory Specification and Section 4.1, empty or relative XDG values are ignored.
        let fallback = resolve_paths_from_vars(
            Some(OsStr::new("/home/alice")),
            Some(OsStr::new("")),
            Some(OsStr::new("relative/state")),
        )?;
        assert_eq!(
            fallback.config_dir,
            PathBuf::from("/home/alice/.config/atcd")
        );
        assert_eq!(
            fallback.state_dir,
            PathBuf::from("/home/alice/.local/state/atc")
        );

        assert!(matches!(
            resolve_paths_from_vars(None, None, None),
            Err(DaemonError::InvalidHomeDir)
        ));
        assert!(matches!(
            resolve_paths_from_vars(Some(OsStr::new("")), None, None),
            Err(DaemonError::InvalidHomeDir)
        ));
        assert!(matches!(
            resolve_paths_from_vars(Some(OsStr::new("relative/home")), None, None),
            Err(DaemonError::InvalidHomeDir)
        ));
        assert!(matches!(
            resolve_paths_from_vars(Some(OsStr::from_bytes(b"/home/\xff")), None, None),
            Err(DaemonError::InvalidHomeDir)
        ));
        assert!(matches!(
            resolve_paths_from_vars(
                Some(OsStr::new("/home/alice")),
                Some(OsStr::from_bytes(b"/cfg/\xff")),
                None
            ),
            Err(DaemonError::InvalidEnvPath {
                var: "XDG_CONFIG_HOME"
            })
        ));
        assert!(matches!(
            resolve_paths_from_vars(
                Some(OsStr::new("/home/alice")),
                None,
                Some(OsStr::new("/state/\0bad"))
            ),
            Err(DaemonError::InvalidEnvPath {
                var: "XDG_STATE_HOME"
            })
        ));
        Ok(())
    }

    #[test]
    fn ensure_state_dirs_enforces_0700_leaves_config_untouched_and_rejects_symlinks()
    -> Result<(), Box<dyn core::error::Error>> {
        let unique = format!(
            "atc-paths-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        );
        let root = std::env::temp_dir().join(unique);
        fs::create_dir_all(&root)?;

        let config_dir = root.join("config").join("atcd");
        let state_dir = root.join("state").join("atc");
        // Pre-create `state_dir` with overly permissive `0755` mode to verify tightening to `0700`.
        fs::create_dir_all(&state_dir)?;
        fs::set_permissions(&state_dir, fs::Permissions::from_mode(0o755))?;

        let paths = AtcdPaths::from_roots(root.clone(), config_dir.clone(), state_dir.clone());
        paths.ensure_state_dirs()?;

        assert!(
            !config_dir.exists(),
            "atcd must never create or write to $XDG_CONFIG_HOME/atcd"
        );
        for dir in [
            &paths.state_dir,
            &paths.daemon_dir,
            &paths.holders_dir,
            &paths.scrollback_dir,
        ] {
            let mode = fs::symlink_metadata(dir)?.permissions().mode() & 0o777;
            assert_eq!(mode, 0o700, "expected mode 0700 on {}", dir.display());
        }

        // Replace `holders_dir` with a symlink and verify `ensure_state_dirs` refuses it.
        fs::remove_dir(&paths.holders_dir)?;
        let outside = root.join("outside-target");
        fs::create_dir_all(&outside)?;
        std::os::unix::fs::symlink(&outside, &paths.holders_dir)?;
        assert!(matches!(
            paths.ensure_state_dirs(),
            Err(DaemonError::SymlinkStatePath { .. })
        ));

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn rejects_overlapping_config_and_state_trees_without_mutating_config()
    -> Result<(), Box<dyn core::error::Error>> {
        // 1. Equal `XDG_CONFIG_HOME` and `XDG_STATE_HOME` resolve to distinct sibling directories
        //    (`.../atcd` vs `.../atc`) and do not overlap.
        let shared = resolve_paths_from_vars(
            Some(OsStr::new("/home/alice")),
            Some(OsStr::new("/home/alice/shared")),
            Some(OsStr::new("/home/alice/shared")),
        )?;
        assert_eq!(shared.config_dir, PathBuf::from("/home/alice/shared/atcd"));
        assert_eq!(shared.state_dir, PathBuf::from("/home/alice/shared/atc"));

        // 2. `state_dir` nested inside `config_dir`, or `config_dir` nested inside `state_dir`
        //    (including dot-segment aliases).
        assert!(matches!(
            resolve_paths_from_vars(
                Some(OsStr::new("/home/alice")),
                Some(OsStr::new("/home/alice/.config")),
                Some(OsStr::new("/home/alice/.config/atcd")),
            ),
            Err(DaemonError::OverlappingConfigAndStatePaths { .. })
        ));
        assert!(matches!(
            resolve_paths_from_vars(
                Some(OsStr::new("/home/alice")),
                Some(OsStr::new("/home/alice/.local/state/atc")),
                None,
            ),
            Err(DaemonError::OverlappingConfigAndStatePaths { .. })
        ));
        assert!(matches!(
            resolve_paths_from_vars(
                Some(OsStr::new("/home/alice")),
                Some(OsStr::new("/home/alice/.local/state/other/../atc/.")),
                None,
            ),
            Err(DaemonError::OverlappingConfigAndStatePaths { .. })
        ));

        // 3. Sibling directories sharing a string prefix (`/atc` vs `/atc-state`) do not overlap.
        let sibling = resolve_paths_from_vars(
            Some(OsStr::new("/home/alice")),
            Some(OsStr::new("/home/alice/atc")),
            Some(OsStr::new("/home/alice/atc-state")),
        )?;
        assert_eq!(sibling.config_dir, PathBuf::from("/home/alice/atc/atcd"));
        assert_eq!(
            sibling.state_dir,
            PathBuf::from("/home/alice/atc-state/atc")
        );

        // 4. `ensure_state_dirs` rejects both direct `from_roots` overlaps and symlinked XDG roots
        //    before changing `config_dir` permissions or creating `daemon`, `holders`, or `scrollback`.
        let unique = format!(
            "atc-overlap-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        );
        let root = std::env::temp_dir().join(unique);
        let xdg_cfg_root = root.join("xdg-config");
        let config_dir = xdg_cfg_root.join("atcd");
        fs::create_dir_all(&config_dir)?;
        fs::set_permissions(&config_dir, fs::Permissions::from_mode(0o755))?;

        let direct_overlap =
            AtcdPaths::from_roots(root.clone(), config_dir.clone(), config_dir.clone());
        assert!(matches!(
            direct_overlap.ensure_state_dirs(),
            Err(DaemonError::OverlappingConfigAndStatePaths { .. })
        ));

        let symlink_state_root = root.join("xdg-state-link");
        std::os::unix::fs::symlink(&config_dir, &symlink_state_root)?;
        let symlink_overlap = AtcdPaths::from_roots(
            root.clone(),
            config_dir.clone(),
            symlink_state_root.join("atc"),
        );
        assert!(matches!(
            symlink_overlap.ensure_state_dirs(),
            Err(DaemonError::OverlappingConfigAndStatePaths { .. })
        ));

        // Verify `config_dir` remained untouched (`0755`, zero daemon subdirectories created).
        let cfg_mode = fs::symlink_metadata(&config_dir)?.permissions().mode() & 0o777;
        assert_eq!(cfg_mode, 0o755);
        assert!(!config_dir.join("daemon").exists());
        assert!(!config_dir.join("holders").exists());
        assert!(!config_dir.join("scrollback").exists());

        fs::remove_dir_all(&root)?;
        Ok(())
    }
}
