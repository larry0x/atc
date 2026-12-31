use {
    crate::store::CanonicalWorkspacePath,
    atc_protocol::{HomeSubPath, RpcError, RpcErrorCode},
    nix::{
        errno::Errno,
        fcntl::{OFlag, open, openat},
        sys::stat::{Mode, mkdirat},
    },
    std::{
        fs,
        io::ErrorKind,
        os::fd::{AsFd, OwnedFd},
        path::{Component, Path, PathBuf},
    },
};

#[cfg(target_os = "linux")]
const DIR_OPEN_FLAGS: OFlag = OFlag::O_PATH
    .union(OFlag::O_DIRECTORY)
    .union(OFlag::O_CLOEXEC);

#[cfg(target_os = "macos")]
const DIR_OPEN_FLAGS: OFlag = OFlag::O_SEARCH
    .union(OFlag::O_DIRECTORY)
    .union(OFlag::O_CLOEXEC);

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
const DIR_OPEN_FLAGS: OFlag = OFlag::O_RDONLY
    .union(OFlag::O_DIRECTORY)
    .union(OFlag::O_CLOEXEC);

const DIR_NOFOLLOW_FLAGS: OFlag = DIR_OPEN_FLAGS.union(OFlag::O_NOFOLLOW);
const DEFAULT_DIR_MODE: Mode = Mode::from_bits_truncate(0o777);

/// Resolves `$HOME/<sub_path>` segment-by-segment, verifying symbolic-link containment inside
/// canonical `$HOME` prior to creating any missing directory on disk (`docs/spec.md` Sections
/// `3.4`, `5.4.1`, and `5.4.5`).
///
/// Guarantees:
/// - Never creates any directory outside canonical `$HOME` (even when `sub_path` traverses an
///   existing symbolic link pointing outside `$HOME`, such as `~/escape_link/new_child`).
/// - Rejects paths where the target or any existing ancestor is a non-directory file with
///   [`RpcErrorCode::NotADirectory`].
/// - Rejects symbolic links resolving outside canonical `$HOME`, symlink loops, or non-UTF-8
///   canonical paths with [`RpcErrorCode::InvalidPath`].
/// - Allows symbolic links whose canonical targets stay within canonical `$HOME`, returning the
///   validated [`CanonicalWorkspacePath`].
pub fn resolve_or_create_workspace_dir(
    home_dir: &Path,
    sub_path: &HomeSubPath,
) -> Result<CanonicalWorkspacePath, RpcError> {
    if !home_dir.is_absolute() {
        return Err(RpcError::new(
            RpcErrorCode::InvalidPath,
            "daemon $HOME directory must be an absolute path",
        ));
    }

    let home_canon = fs::canonicalize(home_dir)
        .map_err(|err| map_io_error(&err, "resolving canonical $HOME directory"))?;
    if !home_canon.is_dir() {
        return Err(RpcError::new(
            RpcErrorCode::NotADirectory,
            "daemon $HOME path is not a directory",
        ));
    }

    let mut current_dir_fd = open(&home_canon, DIR_OPEN_FLAGS, Mode::empty())
        .map_err(|err| map_errno(err, "opening canonical $HOME directory"))?;
    let mut current_canon = home_canon.clone();
    for segment in sub_path.as_str().split('/').filter(|s| !s.is_empty()) {
        (current_dir_fd, current_canon) =
            step_or_create_contained_segment(&home_canon, current_dir_fd, &current_canon, segment)?;
    }
    drop(current_dir_fd);

    let final_canon = fs::canonicalize(&current_canon)
        .map_err(|err| map_io_error(&err, "canonicalizing workspace directory"))?;
    if !final_canon.starts_with(&home_canon) {
        return Err(RpcError::new(
            RpcErrorCode::InvalidPath,
            "workspace path resolves outside $HOME",
        ));
    }
    if !final_canon.is_dir() {
        return Err(RpcError::new(
            RpcErrorCode::NotADirectory,
            "workspace path is not a directory",
        ));
    }

    let utf8_path = final_canon.to_str().ok_or_else(|| {
        RpcError::new(
            RpcErrorCode::InvalidPath,
            "canonical workspace path is not valid UTF-8",
        )
    })?;
    CanonicalWorkspacePath::try_new(utf8_path)
        .map_err(|err| RpcError::new(RpcErrorCode::InvalidPath, &err.to_string()))
}

fn step_or_create_contained_segment(
    home_canon: &Path,
    parent_fd: OwnedFd,
    current_canon: &Path,
    segment: &str,
) -> Result<(OwnedFd, PathBuf), RpcError> {
    match openat(&parent_fd, segment, DIR_NOFOLLOW_FLAGS, Mode::empty()) {
        Ok(child_fd) => {
            let candidate = current_canon.join(segment);
            let resolved = fs::canonicalize(&candidate).map_err(|err| {
                map_io_error(&err, "canonicalizing existing workspace path segment")
            })?;
            if !resolved.starts_with(home_canon) {
                return Err(RpcError::new(
                    RpcErrorCode::InvalidPath,
                    "workspace path segment resolves outside $HOME",
                ));
            }
            Ok((child_fd, resolved))
        },
        Err(Errno::ENOENT) => {
            create_contained_directory(home_canon, parent_fd, current_canon, segment)
        },
        Err(Errno::ELOOP | Errno::ENOTDIR | Errno::EMLINK) => {
            // `O_NOFOLLOW | O_DIRECTORY` fails with `ELOOP` (Linux/macOS on symlink; BSD variants
            // may also report `EMLINK`) or `ENOTDIR` (non-directory file).
            let candidate = current_canon.join(segment);
            let meta = fs::symlink_metadata(&candidate)
                .map_err(|err| map_io_error(&err, "inspecting workspace path segment"))?;
            resolve_existing_non_direct_entry(
                home_canon,
                current_canon,
                &candidate,
                meta.file_type(),
            )
        },
        Err(err) => Err(map_errno(err, "opening workspace path segment")),
    }
}

fn resolve_existing_non_direct_entry(
    home_canon: &Path,
    current_canon: &Path,
    candidate: &Path,
    file_type: fs::FileType,
) -> Result<(OwnedFd, PathBuf), RpcError> {
    if file_type.is_symlink() {
        match fs::canonicalize(candidate) {
            Ok(resolved) => {
                if !resolved.starts_with(home_canon) {
                    return Err(RpcError::new(
                        RpcErrorCode::InvalidPath,
                        "symbolic link in workspace path resolves outside $HOME",
                    ));
                }
                if !resolved.is_dir() {
                    return Err(RpcError::new(
                        RpcErrorCode::NotADirectory,
                        "symbolic link in workspace path points to a non-directory",
                    ));
                }
                let target_fd = open(&resolved, DIR_NOFOLLOW_FLAGS, Mode::empty())
                    .map_err(|err| map_errno(err, "opening resolved symbolic link target"))?;
                return Ok((target_fd, resolved));
            },
            Err(err) if err.kind() == ErrorKind::NotFound => {
                // Dangling symlink: inspect link target so escaping symlinks report `InvalidPath`,
                // while dangling in-home symlinks report `NotADirectory`.
                let raw_target = fs::read_link(candidate).map_err(|read_err| {
                    map_io_error(&read_err, "reading dangling symbolic link")
                })?;
                let lexical = lexical_resolve_link(current_canon, &raw_target);
                if !lexical.starts_with(home_canon) {
                    return Err(RpcError::new(
                        RpcErrorCode::InvalidPath,
                        "dangling symbolic link in workspace path points outside $HOME",
                    ));
                }
                return Err(RpcError::new(
                    RpcErrorCode::NotADirectory,
                    "dangling symbolic link blocks workspace directory creation",
                ));
            },
            Err(err) => {
                return Err(map_io_error(
                    &err,
                    "resolving symbolic link in workspace path",
                ));
            },
        }
    }

    if !file_type.is_dir() {
        return Err(RpcError::new(
            RpcErrorCode::NotADirectory,
            "workspace path or ancestor exists as a non-directory file",
        ));
    }

    let resolved = fs::canonicalize(candidate)
        .map_err(|err| map_io_error(&err, "canonicalizing existing workspace path segment"))?;
    if !resolved.starts_with(home_canon) {
        return Err(RpcError::new(
            RpcErrorCode::InvalidPath,
            "workspace path segment resolves outside $HOME",
        ));
    }
    let dir_fd = open(&resolved, DIR_OPEN_FLAGS, Mode::empty())
        .map_err(|err| map_errno(err, "opening canonical workspace directory segment"))?;
    Ok((dir_fd, resolved))
}

fn create_contained_directory(
    home_canon: &Path,
    parent_fd: OwnedFd,
    current_canon: &Path,
    segment: &str,
) -> Result<(OwnedFd, PathBuf), RpcError> {
    // Create the child directly relative to the already-verified, inode-pinned `parent_fd` via
    // `mkdirat(2)` so replacing an ancestor directory with a symlink concurrently cannot redirect
    // directory creation outside `$HOME`.
    match mkdirat(parent_fd.as_fd(), segment, DEFAULT_DIR_MODE) {
        Ok(()) => {
            let child_fd = openat(&parent_fd, segment, DIR_NOFOLLOW_FLAGS, Mode::empty())
                .map_err(|err| map_errno(err, "opening created workspace directory"))?;
            let candidate = current_canon.join(segment);
            let resolved = fs::canonicalize(&candidate)
                .map_err(|err| map_io_error(&err, "canonicalizing created workspace directory"))?;
            if !resolved.starts_with(home_canon) {
                return Err(RpcError::new(
                    RpcErrorCode::InvalidPath,
                    "created workspace directory resolved outside $HOME",
                ));
            }
            if !resolved.is_dir() {
                return Err(RpcError::new(
                    RpcErrorCode::NotADirectory,
                    "created workspace path is not a directory",
                ));
            }
            Ok((child_fd, resolved))
        },
        Err(Errno::EEXIST) => {
            // Concurrent creation race: re-open pinned child via `openat(O_NOFOLLOW)` or inspect
            // if the racing creator placed a symlink or non-directory file.
            step_or_create_contained_segment(home_canon, parent_fd, current_canon, segment)
        },
        Err(err) => Err(map_errno(err, "creating workspace directory")),
    }
}

fn map_errno(err: Errno, context: &str) -> RpcError {
    let code = match err {
        Errno::EACCES | Errno::EPERM => RpcErrorCode::PermissionDenied,
        Errno::ENOTDIR => RpcErrorCode::NotADirectory,
        Errno::ELOOP | Errno::EINVAL => RpcErrorCode::InvalidPath,
        _ => RpcErrorCode::IoError,
    };
    RpcError::new(code, &format!("{context}: {err}"))
}

fn lexical_resolve_link(parent_canon: &Path, raw_target: &Path) -> PathBuf {
    let base = if raw_target.is_absolute() {
        raw_target.to_path_buf()
    } else {
        parent_canon.join(raw_target)
    };
    let mut normalized = PathBuf::new();
    for component in base.components() {
        match component {
            Component::Prefix(prefix) => normalized.push(prefix.as_os_str()),
            Component::RootDir => normalized.push(Path::new("/")),
            Component::CurDir => {},
            Component::ParentDir => {
                normalized.pop();
            },
            Component::Normal(part) => normalized.push(part),
        }
    }

    // Canonicalize the deepest existing ancestor so symlinked OS prefixes (such as `/tmp` ->
    // `/private/tmp` on macOS) match `home_canon` accurately before checking containment.
    let mut cursor = normalized.clone();
    let mut missing_tail = Vec::new();
    while !cursor.as_os_str().is_empty() {
        if let Ok(canon_ancestor) = fs::canonicalize(&cursor) {
            let mut resolved = canon_ancestor;
            for part in missing_tail.into_iter().rev() {
                resolved.push(part);
            }
            return resolved;
        }
        let Some(name) = cursor.file_name() else {
            break;
        };
        missing_tail.push(name.to_os_string());
        if !cursor.pop() {
            break;
        }
    }
    normalized
}

fn map_io_error(err: &std::io::Error, context: &str) -> RpcError {
    let code = if err.raw_os_error() == Some(Errno::ELOOP as i32) {
        RpcErrorCode::InvalidPath
    } else {
        match err.kind() {
            ErrorKind::PermissionDenied => RpcErrorCode::PermissionDenied,
            ErrorKind::NotADirectory => RpcErrorCode::NotADirectory,
            ErrorKind::InvalidInput => RpcErrorCode::InvalidPath,
            _ => RpcErrorCode::IoError,
        }
    };
    RpcError::new(code, &format!("{context}: {err}"))
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        std::{
            os::unix::fs::symlink,
            sync::atomic::{AtomicU64, Ordering},
        },
    };

    static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

    fn make_test_root(label: &str) -> Result<PathBuf, Box<dyn core::error::Error>> {
        let id = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
        let root = PathBuf::from(format!(
            "/tmp/atc-wsops-{label}-{}-{id}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root)?;
        Ok(root)
    }

    #[test]
    fn creates_nested_directories_and_resolves_home_root() -> Result<(), Box<dyn core::error::Error>>
    {
        let root = make_test_root("create")?;
        let home = root.join("home");
        fs::create_dir_all(&home)?;
        let home_canon = fs::canonicalize(&home)?;

        // Empty `HomeSubPath` resolves `$HOME` itself.
        let root_sub = HomeSubPath::try_new("")?;
        let resolved_home = resolve_or_create_workspace_dir(&home, &root_sub)
            .map_err(|err| format!("expected $HOME to resolve: {err:?}"))?;
        assert_eq!(resolved_home.as_path(), home_canon.as_path());

        // Missing multi-segment path is created segment-by-segment under `$HOME`.
        let nested_sub = HomeSubPath::try_new("projects/rust/atc")?;
        let resolved_nested = resolve_or_create_workspace_dir(&home, &nested_sub)
            .map_err(|err| format!("expected nested workspace creation: {err:?}"))?;
        assert_eq!(
            resolved_nested.as_path(),
            home_canon.join("projects/rust/atc").as_path()
        );
        assert!(resolved_nested.as_path().is_dir());

        // Re-running on existing directory is idempotent.
        let again = resolve_or_create_workspace_dir(&home, &nested_sub)
            .map_err(|err| format!("expected idempotent resolution: {err:?}"))?;
        assert_eq!(again, resolved_nested);

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn rejects_escaping_symlink_before_creating_any_child_directory()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = make_test_root("escape")?;
        let home = root.join("home");
        let outside = root.join("outside");
        fs::create_dir_all(&home)?;
        fs::create_dir_all(&outside)?;

        symlink(&outside, home.join("escape_link"))?;

        // Direct escaping symlink fails with `InvalidPath`.
        let err_direct =
            resolve_or_create_workspace_dir(&home, &HomeSubPath::try_new("escape_link")?)
                .expect_err("escaping symlink must be rejected");
        assert_eq!(err_direct.code, RpcErrorCode::InvalidPath);

        // Nested child through escaping symlink MUST fail with `InvalidPath` AND must NOT create
        // `outside/should_not_exist` on disk!
        let err_nested = resolve_or_create_workspace_dir(
            &home,
            &HomeSubPath::try_new("escape_link/should_not_exist/deeper")?,
        )
        .expect_err("nested path through escaping symlink must be rejected");
        assert_eq!(err_nested.code, RpcErrorCode::InvalidPath);
        assert!(
            !outside.join("should_not_exist").exists(),
            "segment-by-segment check must reject escaping symlink prior to create_dir"
        );

        // Dangling symlink pointing outside `$HOME` fails with `InvalidPath`.
        symlink(outside.join("missing_target"), home.join("dangling_out"))?;
        let err_dangling_out =
            resolve_or_create_workspace_dir(&home, &HomeSubPath::try_new("dangling_out/child")?)
                .expect_err("dangling outside symlink must fail");
        assert_eq!(err_dangling_out.code, RpcErrorCode::InvalidPath);

        // Symlink loop fails with `InvalidPath`.
        symlink(home.join("loop_b"), home.join("loop_a"))?;
        symlink(home.join("loop_a"), home.join("loop_b"))?;
        let err_loop = resolve_or_create_workspace_dir(&home, &HomeSubPath::try_new("loop_a/sub")?)
            .expect_err("symlink loop must fail");
        assert_eq!(err_loop.code, RpcErrorCode::InvalidPath);

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn permits_in_home_symlink_and_rejects_non_directory_files()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = make_test_root("inhome")?;
        let home = root.join("home");
        let real_dir = home.join("real_projects");
        fs::create_dir_all(&real_dir)?;
        let home_canon = fs::canonicalize(&home)?;

        // Symlink staying inside `$HOME` is allowed and resolves to its canonical target.
        symlink(&real_dir, home.join("proj_alias"))?;
        let resolved =
            resolve_or_create_workspace_dir(&home, &HomeSubPath::try_new("proj_alias/subapp")?)
                .map_err(|err| format!("in-home symlink should succeed: {err:?}"))?;
        assert_eq!(
            resolved.as_path(),
            home_canon.join("real_projects/subapp").as_path()
        );
        assert!(real_dir.join("subapp").is_dir());

        // Regular file at leaf or ancestor returns `NotADirectory`.
        let file_path = home.join("plain.txt");
        fs::write(&file_path, b"hello")?;
        let err_leaf = resolve_or_create_workspace_dir(&home, &HomeSubPath::try_new("plain.txt")?)
            .expect_err("regular file leaf must fail");
        assert_eq!(err_leaf.code, RpcErrorCode::NotADirectory);

        let err_ancestor =
            resolve_or_create_workspace_dir(&home, &HomeSubPath::try_new("plain.txt/nested")?)
                .expect_err("regular file ancestor must fail");
        assert_eq!(err_ancestor.code, RpcErrorCode::NotADirectory);

        // Symlink pointing to a regular file inside `$HOME` returns `NotADirectory`.
        symlink(&file_path, home.join("file_link"))?;
        let err_file_link =
            resolve_or_create_workspace_dir(&home, &HomeSubPath::try_new("file_link/child")?)
                .expect_err("symlink to file must fail");
        assert_eq!(err_file_link.code, RpcErrorCode::NotADirectory);

        // Dangling symlink pointing inside `$HOME` returns `NotADirectory`.
        symlink(home.join("not_yet_created"), home.join("dangling_in"))?;
        let err_dangling_in =
            resolve_or_create_workspace_dir(&home, &HomeSubPath::try_new("dangling_in/child")?)
                .expect_err("dangling in-home symlink must fail");
        assert_eq!(err_dangling_in.code, RpcErrorCode::NotADirectory);

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn traverses_search_only_ancestor_and_creates_child_under_write_search_parent()
    -> Result<(), Box<dyn core::error::Error>> {
        use std::os::unix::fs::PermissionsExt;

        let root = make_test_root("perm")?;
        let home = root.join("home");
        let exec_only_ancestor = home.join("exec_only");
        let readable_leaf = exec_only_ancestor.join("workspace");
        let write_search_parent = home.join("write_search");

        fs::create_dir_all(&readable_leaf)?;
        fs::create_dir_all(&write_search_parent)?;
        let home_canon = fs::canonicalize(&home)?;

        // Mode `0111` permits directory traversal (search) without read permission;
        // mode `0300` permits creating new children without read permission.
        fs::set_permissions(&exec_only_ancestor, fs::Permissions::from_mode(0o111))?;
        fs::set_permissions(&write_search_parent, fs::Permissions::from_mode(0o300))?;

        let traverse_res =
            resolve_or_create_workspace_dir(&home, &HomeSubPath::try_new("exec_only/workspace")?);
        let create_res =
            resolve_or_create_workspace_dir(&home, &HomeSubPath::try_new("write_search/new_ws")?);

        // Restore readable modes before asserting so temporary directory cleanup always succeeds.
        let _ = fs::set_permissions(&exec_only_ancestor, fs::Permissions::from_mode(0o700));
        let _ = fs::set_permissions(&write_search_parent, fs::Permissions::from_mode(0o700));

        let traversed =
            traverse_res.map_err(|err| format!("expected 0111 ancestor traversal: {err:?}"))?;
        assert_eq!(
            traversed.as_path(),
            home_canon.join("exec_only/workspace").as_path()
        );

        let created =
            create_res.map_err(|err| format!("expected 0300 parent mkdirat creation: {err:?}"))?;
        assert_eq!(
            created.as_path(),
            home_canon.join("write_search/new_ws").as_path()
        );
        assert!(write_search_parent.join("new_ws").is_dir());

        fs::remove_dir_all(&root)?;
        Ok(())
    }
}
