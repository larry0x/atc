use {
    crate::store::CanonicalWorkspacePath,
    atc_protocol::{HomeSubPath, RpcError, RpcErrorCode},
    std::{fs, io::ErrorKind, path::Path},
};

/// Resolves `~/<sub_path>` underneath `home_dir` (`$HOME`), creating missing directories
/// segment-by-segment while guaranteeing that no symlink ancestor or target escapes canonical
/// `$HOME` ($H_{\text{canon}}$) prior to creating directories on disk (`docs/spec.md` Sections `3.4` & `5.4.1`).
pub fn ensure_canonical_workspace_dir(
    home_dir: &Path,
    sub_path: &HomeSubPath,
) -> Result<CanonicalWorkspacePath, RpcError> {
    if !home_dir.is_absolute() {
        return Err(RpcError::new(
            RpcErrorCode::InvalidPath,
            "daemon $HOME path is not an absolute directory path",
        ));
    }

    let home_meta = fs::metadata(home_dir).map_err(|err| map_fs_error(err, "$HOME"))?;
    if !home_meta.is_dir() {
        return Err(RpcError::new(
            RpcErrorCode::NotADirectory,
            "daemon $HOME path is not a directory",
        ));
    }
    let home_canon = fs::canonicalize(home_dir).map_err(|err| map_fs_error(err, "$HOME"))?;

    let mut current = home_canon.clone();
    for segment in sub_path.segments() {
        let next = current.join(segment);
        match fs::symlink_metadata(&next) {
            Ok(lmeta) => {
                if lmeta.file_type().is_symlink() {
                    let target_meta = match fs::metadata(&next) {
                        Ok(meta) => meta,
                        Err(err) if err.kind() == ErrorKind::NotFound => {
                            return Err(RpcError::new(
                                RpcErrorCode::NotADirectory,
                                &format!(
                                    "path component '{segment}' in '{}' is a broken symbolic link",
                                    sub_path.to_tilde_string()
                                ),
                            ));
                        },
                        Err(err) => return Err(map_fs_error(err, &sub_path.to_tilde_string())),
                    };
                    if !target_meta.is_dir() {
                        return Err(RpcError::new(
                            RpcErrorCode::NotADirectory,
                            &format!(
                                "path component '{segment}' in '{}' is not a directory",
                                sub_path.to_tilde_string()
                            ),
                        ));
                    }
                    let resolved = fs::canonicalize(&next)
                        .map_err(|err| map_fs_error(err, &sub_path.to_tilde_string()))?;
                    if !resolved.starts_with(&home_canon) {
                        return Err(RpcError::new(
                            RpcErrorCode::InvalidPath,
                            &format!(
                                "workspace path '{}' resolves outside $HOME",
                                sub_path.to_tilde_string()
                            ),
                        ));
                    }
                    current = resolved;
                } else if lmeta.file_type().is_dir() {
                    let resolved = fs::canonicalize(&next)
                        .map_err(|err| map_fs_error(err, &sub_path.to_tilde_string()))?;
                    if !resolved.starts_with(&home_canon) {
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
                            "path component '{segment}' in '{}' already exists as a non-directory file",
                            sub_path.to_tilde_string()
                        ),
                    ));
                }
            },
            Err(err) if err.kind() == ErrorKind::NotFound => {
                fs::create_dir(&next)
                    .map_err(|create_err| map_fs_error(create_err, &sub_path.to_tilde_string()))?;
                current = next;
            },
            Err(err) => return Err(map_fs_error(err, &sub_path.to_tilde_string())),
        }
    }

    let final_canon =
        fs::canonicalize(&current).map_err(|err| map_fs_error(err, &sub_path.to_tilde_string()))?;
    if !final_canon.starts_with(&home_canon) {
        return Err(RpcError::new(
            RpcErrorCode::InvalidPath,
            &format!(
                "workspace path '{}' resolves outside $HOME",
                sub_path.to_tilde_string()
            ),
        ));
    }

    let utf8 = final_canon.into_os_string().into_string().map_err(|_| {
        RpcError::new(
            RpcErrorCode::InvalidPath,
            "canonical path is not valid UTF-8",
        )
    })?;
    CanonicalWorkspacePath::try_new(&utf8)
        .map_err(|err| RpcError::new(RpcErrorCode::InvalidPath, &err.to_string()))
}

pub fn map_fs_error(err: std::io::Error, target_label: &str) -> RpcError {
    match err.kind() {
        ErrorKind::PermissionDenied => RpcError::new(
            RpcErrorCode::PermissionDenied,
            &format!("permission denied accessing '{target_label}': {err}"),
        ),
        ErrorKind::NotADirectory => RpcError::new(
            RpcErrorCode::NotADirectory,
            &format!("'{target_label}' is not a directory: {err}"),
        ),
        _ => RpcError::new(
            RpcErrorCode::IoError,
            &format!("I/O error accessing '{target_label}': {err}"),
        ),
    }
}

#[cfg(test)]
mod tests {
    use {super::*, std::path::PathBuf};

    #[test]
    fn creates_missing_nested_dirs_resolves_in_home_symlinks_and_blocks_escaping_symlinks()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = PathBuf::from(format!("/tmp/atc-wsop-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let home = root.join("home");
        let outside = root.join("outside");
        fs::create_dir_all(&home)?;
        fs::create_dir_all(&outside)?;
        let home_canon = fs::canonicalize(&home)?;

        // 1. Root `~/` resolves to `home_canon`.
        let root_ws =
            ensure_canonical_workspace_dir(&home, &HomeSubPath::root()).expect("root workspace");
        assert_eq!(root_ws.as_path(), home_canon.as_path());

        // 2. Missing nested folder `~/projects/atc` is created automatically.
        let created = ensure_canonical_workspace_dir(&home, &HomeSubPath::try_new("projects/atc")?)
            .expect("created nested workspace");
        assert!(created.as_path().is_dir());
        assert!(created.as_path().starts_with(&home_canon));

        // 3. Regular file at target or ancestor fails with `NotADirectory`.
        let file_path = home.join("notes.txt");
        fs::write(&file_path, b"hello")?;
        assert_eq!(
            ensure_canonical_workspace_dir(&home, &HomeSubPath::try_new("notes.txt")?)
                .expect_err("file target")
                .code,
            RpcErrorCode::NotADirectory
        );
        assert_eq!(
            ensure_canonical_workspace_dir(&home, &HomeSubPath::try_new("notes.txt/child")?)
                .expect_err("file ancestor")
                .code,
            RpcErrorCode::NotADirectory
        );

        // 4. Internal symlink `~/alias -> ~/projects/atc` resolves to identical canonical path.
        std::os::unix::fs::symlink(home.join("projects/atc"), home.join("alias"))?;
        let aliased = ensure_canonical_workspace_dir(&home, &HomeSubPath::try_new("alias")?)
            .expect("aliased workspace");
        assert_eq!(aliased, created);

        // 5. Escaping symlink `~/escape -> /tmp/.../outside` MUST reject `~/escape/pwned` BEFORE creating `outside/pwned`!
        std::os::unix::fs::symlink(&outside, home.join("escape"))?;
        assert_eq!(
            ensure_canonical_workspace_dir(&home, &HomeSubPath::try_new("escape")?)
                .expect_err("direct escape")
                .code,
            RpcErrorCode::InvalidPath
        );
        assert_eq!(
            ensure_canonical_workspace_dir(&home, &HomeSubPath::try_new("escape/pwned")?)
                .expect_err("nested escape")
                .code,
            RpcErrorCode::InvalidPath
        );
        assert!(
            !outside.join("pwned").exists(),
            "must never create directories outside canonical $HOME through an escaping symlink"
        );

        // 6. Broken symlink fails with `NotADirectory`.
        std::os::unix::fs::symlink(home.join("does-not-exist"), home.join("broken"))?;
        assert_eq!(
            ensure_canonical_workspace_dir(&home, &HomeSubPath::try_new("broken/sub")?)
                .expect_err("broken symlink")
                .code,
            RpcErrorCode::NotADirectory
        );

        fs::remove_dir_all(&root)?;
        Ok(())
    }
}
