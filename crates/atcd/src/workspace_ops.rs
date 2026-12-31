use {
    crate::store::CanonicalWorkspacePath,
    atc_protocol::{HomeSubPath, RpcError, RpcErrorCode},
    std::{
        fs,
        io::ErrorKind,
        path::{Path, PathBuf},
    },
};

/// Resolves and (if missing) creates `$HOME/<sub_path>` while verifying symbolic-link containment
/// inside canonical `$HOME` **prior** to creating any missing child directories (`docs/spec.md` Section `5.4.1`).
pub fn ensure_canonical_workspace_dir(
    home_dir: &Path,
    sub_path: &HomeSubPath,
) -> Result<CanonicalWorkspacePath, RpcError> {
    if !home_dir.is_absolute() {
        return Err(RpcError::new(
            RpcErrorCode::InvalidPath,
            "daemon $HOME path is not an absolute path",
        ));
    }

    let home_meta = fs::metadata(home_dir).map_err(|err| match err.kind() {
        ErrorKind::NotFound => RpcError::new(
            RpcErrorCode::InvalidPath,
            "daemon $HOME directory does not exist",
        ),
        _ => map_workspace_io_error(err, home_dir),
    })?;
    if !home_meta.is_dir() {
        return Err(RpcError::new(
            RpcErrorCode::NotADirectory,
            "daemon $HOME path is not a directory",
        ));
    }

    let canonical_home =
        fs::canonicalize(home_dir).map_err(|err| map_workspace_io_error(err, home_dir))?;

    let mut current: PathBuf = canonical_home.clone();
    for segment in sub_path.segments() {
        current.push(segment);
        match fs::symlink_metadata(&current) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    let resolved = fs::canonicalize(&current).map_err(|err| match err.kind() {
                        ErrorKind::NotFound => RpcError::new(
                            RpcErrorCode::InvalidPath,
                            &format!(
                                "workspace path '{}' traverses a broken symbolic link",
                                sub_path.to_tilde_string()
                            ),
                        ),
                        _ => map_workspace_io_error(err, &current),
                    })?;
                    if !resolved.starts_with(&canonical_home) {
                        return Err(RpcError::new(
                            RpcErrorCode::InvalidPath,
                            &format!(
                                "workspace path '{}' resolves outside $HOME",
                                sub_path.to_tilde_string()
                            ),
                        ));
                    }
                    let target_meta = fs::metadata(&resolved)
                        .map_err(|err| map_workspace_io_error(err, &resolved))?;
                    if !target_meta.is_dir() {
                        return Err(RpcError::new(
                            RpcErrorCode::NotADirectory,
                            &format!(
                                "workspace path '{}' exists and is not a directory",
                                sub_path.to_tilde_string()
                            ),
                        ));
                    }
                    current = resolved;
                } else if meta.file_type().is_dir() {
                    let resolved = fs::canonicalize(&current)
                        .map_err(|err| map_workspace_io_error(err, &current))?;
                    if !resolved.starts_with(&canonical_home) {
                        return Err(RpcError::new(
                            RpcErrorCode::InvalidPath,
                            &format!(
                                "workspace path '{}' resolves outside $HOME",
                                sub_path.to_tilde_string()
                            ),
                        ));
                    }
                    current = resolved;
                } else {
                    return Err(RpcError::new(
                        RpcErrorCode::NotADirectory,
                        &format!(
                            "workspace path '{}' exists and is not a directory",
                            sub_path.to_tilde_string()
                        ),
                    ));
                }
            },
            Err(err) if err.kind() == ErrorKind::NotFound => {
                match fs::create_dir(&current) {
                    Ok(()) => {},
                    Err(create_err) if create_err.kind() == ErrorKind::AlreadyExists => {},
                    Err(create_err) => return Err(map_workspace_io_error(create_err, &current)),
                }

                let created_meta = fs::symlink_metadata(&current)
                    .map_err(|e| map_workspace_io_error(e, &current))?;
                if created_meta.file_type().is_symlink() {
                    let resolved = fs::canonicalize(&current).map_err(|_| {
                        RpcError::new(
                            RpcErrorCode::InvalidPath,
                            "workspace path changed concurrently to a broken symbolic link",
                        )
                    })?;
                    if !resolved.starts_with(&canonical_home) {
                        return Err(RpcError::new(
                            RpcErrorCode::InvalidPath,
                            &format!(
                                "workspace path '{}' resolves outside $HOME",
                                sub_path.to_tilde_string()
                            ),
                        ));
                    }
                    let target_meta = fs::metadata(&resolved)
                        .map_err(|e| map_workspace_io_error(e, &resolved))?;
                    if !target_meta.is_dir() {
                        return Err(RpcError::new(
                            RpcErrorCode::NotADirectory,
                            &format!(
                                "workspace path '{}' is not a directory",
                                sub_path.to_tilde_string()
                            ),
                        ));
                    }
                    current = resolved;
                } else if !created_meta.file_type().is_dir() {
                    return Err(RpcError::new(
                        RpcErrorCode::NotADirectory,
                        &format!(
                            "workspace path '{}' exists and is not a directory",
                            sub_path.to_tilde_string()
                        ),
                    ));
                }
            },
            Err(err) => return Err(map_workspace_io_error(err, &current)),
        }
    }

    let final_canonical =
        fs::canonicalize(&current).map_err(|err| map_workspace_io_error(err, &current))?;
    if !final_canonical.starts_with(&canonical_home) {
        return Err(RpcError::new(
            RpcErrorCode::InvalidPath,
            &format!(
                "workspace path '{}' resolves outside $HOME",
                sub_path.to_tilde_string()
            ),
        ));
    }
    let final_meta = fs::metadata(&final_canonical)
        .map_err(|err| map_workspace_io_error(err, &final_canonical))?;
    if !final_meta.is_dir() {
        return Err(RpcError::new(
            RpcErrorCode::NotADirectory,
            &format!(
                "workspace path '{}' is not a directory",
                sub_path.to_tilde_string()
            ),
        ));
    }

    let utf8 = final_canonical
        .into_os_string()
        .into_string()
        .map_err(|_| {
            RpcError::new(
                RpcErrorCode::InvalidPath,
                "canonical workspace path is not valid UTF-8",
            )
        })?;
    CanonicalWorkspacePath::try_new(&utf8)
        .map_err(|err| RpcError::new(RpcErrorCode::InvalidPath, &err.to_string()))
}

fn map_workspace_io_error(err: std::io::Error, path: &Path) -> RpcError {
    let code = match err.kind() {
        ErrorKind::NotADirectory => RpcErrorCode::NotADirectory,
        ErrorKind::PermissionDenied => RpcErrorCode::PermissionDenied,
        _ => RpcErrorCode::IoError,
    };
    RpcError::new(code, &format!("'{}': {err}", path.display()))
}

#[cfg(test)]
mod tests {
    use {super::*, std::os::unix::fs::symlink};

    #[test]
    fn creates_missing_nested_dirs_resolves_in_home_symlinks_and_blocks_escaping_symlinks_before_mkdir()
    -> Result<(), Box<dyn core::error::Error>> {
        let unique = format!(
            "atc-ws-ops-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        );
        let root = std::env::temp_dir().join(unique);
        let home = root.join("home");
        let outside = root.join("outside");
        fs::create_dir_all(&home)?;
        fs::create_dir_all(&outside)?;
        let canon_home = fs::canonicalize(&home)?;

        // 1. Root `~/` resolves directly to canonical `$HOME`.
        let root_ws = ensure_canonical_workspace_dir(&home, &HomeSubPath::root())
            .expect("root workspace must resolve");
        assert_eq!(root_ws.as_path(), canon_home);

        // 2. Missing nested folder `~/workspace/local/atc` is created automatically.
        let nested_sub = HomeSubPath::try_new("workspace/local/atc")?;
        let created = ensure_canonical_workspace_dir(&home, &nested_sub)
            .expect("missing nested directory must be created");
        assert_eq!(created.as_path(), canon_home.join("workspace/local/atc"));
        assert!(created.as_path().is_dir());

        // 3. Internal symlink `~/alias -> ~/workspace/local` resolves to the canonical target.
        symlink(canon_home.join("workspace/local"), home.join("alias"))?;
        let via_alias =
            ensure_canonical_workspace_dir(&home, &HomeSubPath::try_new("alias/atc-2")?)
                .expect("in-home symlink must resolve cleanly");
        assert_eq!(
            via_alias.as_path(),
            canon_home.join("workspace/local/atc-2")
        );
        assert!(via_alias.as_path().is_dir());

        // 4. Escaping symlink `~/escape -> ../outside` is rejected BEFORE creating any subdirectory outside `$HOME`!
        symlink(&outside, home.join("escape"))?;
        let err_direct = ensure_canonical_workspace_dir(&home, &HomeSubPath::try_new("escape")?)
            .expect_err("escaping symlink must be rejected");
        assert_eq!(err_direct.code, RpcErrorCode::InvalidPath);

        let err_nested = ensure_canonical_workspace_dir(
            &home,
            &HomeSubPath::try_new("escape/must_not_exist/child")?,
        )
        .expect_err("nested path under escaping symlink must be rejected");
        assert_eq!(err_nested.code, RpcErrorCode::InvalidPath);
        assert!(
            !outside.join("must_not_exist").exists(),
            "directory creation must never occur through an escaping symlink"
        );

        // 5. Dangling symlink `~/broken -> ../outside/nonexistent` fails with `InvalidPath`.
        symlink(outside.join("nonexistent"), home.join("broken"))?;
        let err_broken =
            ensure_canonical_workspace_dir(&home, &HomeSubPath::try_new("broken/sub")?)
                .expect_err("dangling symlink must be rejected");
        assert_eq!(err_broken.code, RpcErrorCode::InvalidPath);

        // 6. Regular file at target or ancestor fails with `NotADirectory`.
        let file_path = home.join("plain.txt");
        fs::write(&file_path, b"not a directory")?;
        assert_eq!(
            ensure_canonical_workspace_dir(&home, &HomeSubPath::try_new("plain.txt")?)
                .expect_err("file target must fail")
                .code,
            RpcErrorCode::NotADirectory
        );
        assert_eq!(
            ensure_canonical_workspace_dir(&home, &HomeSubPath::try_new("plain.txt/sub")?)
                .expect_err("file ancestor must fail")
                .code,
            RpcErrorCode::NotADirectory
        );

        fs::remove_dir_all(&root)?;
        Ok(())
    }
}
