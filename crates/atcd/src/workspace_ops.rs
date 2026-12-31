use {
    crate::store::CanonicalWorkspacePath,
    atc_protocol::{
        ExactPathStatus, HomeSubPath, MAX_FRAME_PAYLOAD_LEN, MatchedDirEntry, RequestId,
        ResponseBody, RpcError, RpcErrorCode, ServerControl, WorkspacePathMatches,
    },
    nix::{
        errno::Errno,
        fcntl::{OFlag, open, openat},
        sys::stat::{Mode, mkdirat},
    },
    std::{
        collections::HashSet,
        fs,
        io::{self, ErrorKind},
        os::fd::{AsFd, OwnedFd},
        path::{Component, Path, PathBuf},
    },
};

#[cfg(target_os = "linux")]
pub(crate) const DIR_OPEN_FLAGS: OFlag = OFlag::O_PATH
    .union(OFlag::O_DIRECTORY)
    .union(OFlag::O_CLOEXEC);

#[cfg(target_os = "macos")]
pub(crate) const DIR_OPEN_FLAGS: OFlag = OFlag::O_SEARCH
    .union(OFlag::O_DIRECTORY)
    .union(OFlag::O_CLOEXEC);

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub(crate) const DIR_OPEN_FLAGS: OFlag = OFlag::O_RDONLY
    .union(OFlag::O_DIRECTORY)
    .union(OFlag::O_CLOEXEC);

pub(crate) const DIR_NOFOLLOW_FLAGS: OFlag = DIR_OPEN_FLAGS.union(OFlag::O_NOFOLLOW);
const DEFAULT_DIR_MODE: Mode = Mode::from_bits_truncate(0o777);
/// Minimum serialized JSON byte length of one [`MatchedDirEntry`] excluding `sub_path` bytes:
/// `{"sub_path":"","already_opened":true}` (`37` bytes).
const MIN_MATCHED_DIR_ENTRY_JSON_BYTES: usize = 37;

/// Parsed and validated query derived from a raw `MatchWorkspacePaths` `sub_prefix`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkspaceMatchQuery {
    pub normalized_sub_path: HomeSubPath,
    pub search_dir_sub_path: HomeSubPath,
    pub name_prefix: String,
}

/// Validates a raw user-entered `~/` suffix (`sub_prefix`) and splits it into the normalized exact
/// target path and `(search_dir_sub_path, name_prefix)` for wildcard folder completion
/// (`docs/spec.md` Section `5.4.1`).
///
/// Rejects zero-valued bytes, leading `'/'`, and `'..'` traversal components with
/// [`RpcErrorCode::InvalidPath`].
pub fn split_workspace_match_prefix(sub_prefix: &str) -> Result<WorkspaceMatchQuery, RpcError> {
    let normalized_sub_path = HomeSubPath::normalize_user_prefix(sub_prefix)
        .map_err(|err| RpcError::new(RpcErrorCode::InvalidPath, &err.to_string()))?;

    if sub_prefix.is_empty() || sub_prefix.ends_with('/') {
        return Ok(WorkspaceMatchQuery {
            search_dir_sub_path: normalized_sub_path.clone(),
            normalized_sub_path,
            name_prefix: String::new(),
        });
    }

    if sub_prefix == "." || sub_prefix.ends_with("/.") {
        return Ok(WorkspaceMatchQuery {
            search_dir_sub_path: normalized_sub_path.clone(),
            normalized_sub_path,
            name_prefix: ".".to_owned(),
        });
    }

    let (search_dir_sub_path, name_prefix) = match normalized_sub_path.as_str().rsplit_once('/') {
        Some((parent, leaf)) => {
            let parent_sub = HomeSubPath::try_new(parent)
                .map_err(|err| RpcError::new(RpcErrorCode::InvalidPath, &err.to_string()))?;
            (parent_sub, leaf.to_owned())
        },
        None => (HomeSubPath::root(), normalized_sub_path.as_str().to_owned()),
    };

    Ok(WorkspaceMatchQuery {
        normalized_sub_path,
        search_dir_sub_path,
        name_prefix,
    })
}

/// Evaluates read-only wildcard folder completion for `~/<sub_prefix>*` strictly underneath
/// canonical `$HOME` (`docs/spec.md` Sections `5.4.1` and `5.4.5`).
///
/// Guarantees:
/// - Never creates, modifies, or deletes any directory or file on disk.
/// - Rejects invalid prefixes, escaping symbolic links, dangling outside symbolic links, and
///   symlink loops traversed by `sub_prefix` with [`RpcErrorCode::InvalidPath`].
/// - Classifies `ExactPathStatus` against canonical `$HOME` and `open_workspace_paths`
///   (`AlreadyOpened`, `ExistingDirectory`, `NewFolder`, or `NotADirectory`).
/// - Enumerates existing contained child directories in `search_dir` whose names start with
///   `name_prefix`, sorted lexicographically, marking `already_opened` by canonical path, skipping
///   escaping/dangling/non-directory siblings, and omitting any entry equal to
///   `normalized_sub_path`.
pub fn match_workspace_paths(
    home_dir: &Path,
    sub_prefix: &str,
    open_workspace_paths: &HashSet<CanonicalWorkspacePath>,
) -> Result<WorkspacePathMatches, RpcError> {
    match_workspace_paths_with_max_payload(
        home_dir,
        sub_prefix,
        open_workspace_paths,
        MAX_FRAME_PAYLOAD_LEN,
    )
}

fn match_workspace_paths_with_max_payload(
    home_dir: &Path,
    sub_prefix: &str,
    open_workspace_paths: &HashSet<CanonicalWorkspacePath>,
    max_payload_bytes: usize,
) -> Result<WorkspacePathMatches, RpcError> {
    let query = split_workspace_match_prefix(sub_prefix)?;
    let home_canon = resolve_canonical_home_dir(home_dir)?;

    let exact_inspection = inspect_contained_home_path(&home_canon, &query.normalized_sub_path)?;
    let exact_status = match &exact_inspection {
        InspectedHomePath::Directory { canonical_path } => {
            if open_workspace_paths.contains(canonical_path) {
                ExactPathStatus::AlreadyOpened
            } else {
                ExactPathStatus::ExistingDirectory
            }
        },
        InspectedHomePath::MissingUnderContainedAncestors => ExactPathStatus::NewFolder,
        InspectedHomePath::NotADirectory => ExactPathStatus::NotADirectory,
    };

    let search_dir_canon = if query.search_dir_sub_path == query.normalized_sub_path {
        match exact_inspection {
            InspectedHomePath::Directory { canonical_path } => Some(canonical_path),
            InspectedHomePath::MissingUnderContainedAncestors
            | InspectedHomePath::NotADirectory => None,
        }
    } else {
        match inspect_contained_home_path(&home_canon, &query.search_dir_sub_path)? {
            InspectedHomePath::Directory { canonical_path } => Some(canonical_path),
            InspectedHomePath::MissingUnderContainedAncestors
            | InspectedHomePath::NotADirectory => None,
        }
    };

    let matches = match search_dir_canon {
        Some(dir_canon) => enumerate_matching_child_dirs(
            &home_canon,
            dir_canon.as_path(),
            &query,
            open_workspace_paths,
            max_payload_bytes,
        )?,
        None => Vec::new(),
    };

    ensure_match_response_fits_frame(
        WorkspacePathMatches {
            normalized_sub_path: query.normalized_sub_path,
            exact_status,
            matches,
        },
        max_payload_bytes,
    )
}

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
    let home_canon = resolve_canonical_home_dir(home_dir)?;

    let mut current_dir_fd = open(&home_canon, DIR_OPEN_FLAGS, Mode::empty())
        .map_err(|err| map_errno(err, "opening canonical $HOME directory"))?;
    let mut current_canon = home_canon.clone();
    for segment in sub_path.segments() {
        (current_dir_fd, current_canon) =
            step_or_create_contained_segment(&home_canon, current_dir_fd, &current_canon, segment)?;
    }
    drop(current_dir_fd);

    canonical_contained_workspace_path(&home_canon, &current_canon)
}

fn resolve_canonical_home_dir(home_dir: &Path) -> Result<PathBuf, RpcError> {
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
    Ok(home_canon)
}

fn canonical_contained_workspace_path(
    home_canon: &Path,
    candidate: &Path,
) -> Result<CanonicalWorkspacePath, RpcError> {
    let final_canon = fs::canonicalize(candidate)
        .map_err(|err| map_io_error(&err, "canonicalizing workspace directory"))?;
    if !final_canon.starts_with(home_canon) {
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

enum InspectedHomePath {
    Directory {
        canonical_path: CanonicalWorkspacePath,
    },
    MissingUnderContainedAncestors,
    NotADirectory,
}

enum SegmentResolution {
    Directory { dir_fd: OwnedFd, canonical: PathBuf },
    NotADirectory(&'static str),
}

fn inspect_contained_home_path(
    home_canon: &Path,
    sub_path: &HomeSubPath,
) -> Result<InspectedHomePath, RpcError> {
    let mut current_dir_fd = open(home_canon, DIR_OPEN_FLAGS, Mode::empty())
        .map_err(|err| map_errno(err, "opening canonical $HOME directory"))?;
    let mut current_canon = home_canon.to_path_buf();

    for segment in sub_path.segments() {
        match openat(&current_dir_fd, segment, DIR_NOFOLLOW_FLAGS, Mode::empty()) {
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
                current_dir_fd = child_fd;
                current_canon = resolved;
            },
            Err(Errno::ENOENT) => {
                return Ok(InspectedHomePath::MissingUnderContainedAncestors);
            },
            Err(Errno::ELOOP | Errno::ENOTDIR | Errno::EMLINK) => {
                let candidate = current_canon.join(segment);
                let meta = match fs::symlink_metadata(&candidate) {
                    Ok(meta) => meta,
                    Err(err) if err.kind() == ErrorKind::NotFound => {
                        return Ok(InspectedHomePath::MissingUnderContainedAncestors);
                    },
                    Err(err) => {
                        return Err(map_io_error(&err, "inspecting workspace path segment"));
                    },
                };
                match resolve_existing_non_direct_entry(
                    home_canon,
                    &current_canon,
                    &candidate,
                    meta.file_type(),
                )? {
                    SegmentResolution::Directory { dir_fd, canonical } => {
                        current_dir_fd = dir_fd;
                        current_canon = canonical;
                    },
                    SegmentResolution::NotADirectory(_) => {
                        return Ok(InspectedHomePath::NotADirectory);
                    },
                }
            },
            Err(err) => return Err(map_errno(err, "opening workspace path segment")),
        }
    }
    drop(current_dir_fd);

    let canonical_path = canonical_contained_workspace_path(home_canon, &current_canon)?;
    Ok(InspectedHomePath::Directory { canonical_path })
}

fn enumerate_matching_child_dirs(
    home_canon: &Path,
    search_dir_canon: &Path,
    query: &WorkspaceMatchQuery,
    open_workspace_paths: &HashSet<CanonicalWorkspacePath>,
    max_payload_bytes: usize,
) -> Result<Vec<MatchedDirEntry>, RpcError> {
    let entries = match fs::read_dir(search_dir_canon) {
        Ok(entries) => entries,
        Err(err) => {
            tracing::debug!(
                path = %search_dir_canon.display(),
                %err,
                "skipping unreadable search directory during MatchWorkspacePaths"
            );
            return Ok(Vec::new());
        },
    };

    let mut matches = Vec::new();
    let mut lower_bound_json_bytes: usize = 0;
    for entry_res in entries {
        let Ok(entry) = entry_res else {
            continue;
        };
        let file_name_os = entry.file_name();
        let Some(name) = file_name_os.to_str() else {
            continue;
        };
        if !name.starts_with(&query.name_prefix) {
            continue;
        }
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        if !file_type.is_dir() && !file_type.is_symlink() {
            continue;
        }

        let child_sub_raw = if query.search_dir_sub_path.is_empty() {
            name.to_owned()
        } else {
            format!("{}/{name}", query.search_dir_sub_path)
        };
        let Ok(child_sub_path) = HomeSubPath::try_new(&child_sub_raw) else {
            continue;
        };
        if child_sub_path == query.normalized_sub_path {
            continue;
        }

        // Resolve and verify `$HOME` containment for every child directory or symlink.
        // Sibling entries that point outside `$HOME`, dangle, loop, or resolve to non-directories
        // are omitted rather than failing completion for valid siblings.
        let child_path = search_dir_canon.join(name);
        let Ok(resolved) = fs::canonicalize(&child_path) else {
            continue;
        };
        if !resolved.starts_with(home_canon) || !resolved.is_dir() {
            continue;
        }
        let Some(utf8_canon) = resolved.to_str() else {
            continue;
        };
        let Ok(canonical_path) = CanonicalWorkspacePath::try_new(utf8_canon) else {
            continue;
        };

        let entry_min_bytes = MIN_MATCHED_DIR_ENTRY_JSON_BYTES
            .saturating_add(child_sub_path.as_str().len())
            .saturating_add(usize::from(!matches.is_empty()));
        lower_bound_json_bytes = lower_bound_json_bytes.saturating_add(entry_min_bytes);
        if lower_bound_json_bytes > max_payload_bytes {
            return Err(RpcError::new(
                RpcErrorCode::IoError,
                &format!(
                    "MatchWorkspacePaths response exceeds maximum frame payload length ({max_payload_bytes} bytes); refine the path prefix"
                ),
            ));
        }

        matches.push(MatchedDirEntry {
            sub_path: child_sub_path,
            already_opened: open_workspace_paths.contains(&canonical_path),
        });
    }

    matches.sort_by(|lhs, rhs| lhs.sub_path.cmp(&rhs.sub_path));
    Ok(matches)
}

struct ByteCounter(usize);

impl io::Write for ByteCounter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0 = self.0.saturating_add(buf.len());
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn ensure_match_response_fits_frame(
    matches: WorkspacePathMatches,
    max_payload_bytes: usize,
) -> Result<WorkspacePathMatches, RpcError> {
    let envelope = ServerControl::Response {
        id: RequestId::new(u64::MAX),
        result: Ok(ResponseBody::WorkspacePathMatches(matches)),
    };
    let mut counter = ByteCounter(0);
    serde_json::to_writer(&mut counter, &envelope).map_err(|err| {
        RpcError::new(
            RpcErrorCode::IoError,
            &format!("failed to measure MatchWorkspacePaths response size: {err}"),
        )
    })?;
    if counter.0 > max_payload_bytes {
        return Err(RpcError::new(
            RpcErrorCode::IoError,
            &format!(
                "MatchWorkspacePaths response ({} bytes) exceeds maximum frame payload length ({max_payload_bytes} bytes); refine the path prefix",
                counter.0
            ),
        ));
    }
    match envelope {
        ServerControl::Response {
            result: Ok(ResponseBody::WorkspacePathMatches(matches)),
            ..
        } => Ok(matches),
        _ => Err(RpcError::new(
            RpcErrorCode::IoError,
            "unexpected response envelope variant",
        )),
    }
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
            match resolve_existing_non_direct_entry(
                home_canon,
                current_canon,
                &candidate,
                meta.file_type(),
            )? {
                SegmentResolution::Directory { dir_fd, canonical } => Ok((dir_fd, canonical)),
                SegmentResolution::NotADirectory(reason) => {
                    Err(RpcError::new(RpcErrorCode::NotADirectory, reason))
                },
            }
        },
        Err(err) => Err(map_errno(err, "opening workspace path segment")),
    }
}

fn resolve_existing_non_direct_entry(
    home_canon: &Path,
    current_canon: &Path,
    candidate: &Path,
    file_type: fs::FileType,
) -> Result<SegmentResolution, RpcError> {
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
                    return Ok(SegmentResolution::NotADirectory(
                        "symbolic link in workspace path points to a non-directory",
                    ));
                }
                let target_fd = open(&resolved, DIR_NOFOLLOW_FLAGS, Mode::empty())
                    .map_err(|err| map_errno(err, "opening resolved symbolic link target"))?;
                return Ok(SegmentResolution::Directory {
                    dir_fd: target_fd,
                    canonical: resolved,
                });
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
                return Ok(SegmentResolution::NotADirectory(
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
        return Ok(SegmentResolution::NotADirectory(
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
    Ok(SegmentResolution::Directory {
        dir_fd,
        canonical: resolved,
    })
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

pub(crate) fn lexical_resolve_link(parent_canon: &Path, raw_target: &Path) -> PathBuf {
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

    #[test]
    fn split_workspace_match_prefix_handles_trailing_slashes_dots_and_invalid_inputs()
    -> Result<(), Box<dyn core::error::Error>> {
        let cases = [
            ("", "", "", ""),
            ("./", "", "", ""),
            ("./.", "", "", "."),
            (".", "", "", "."),
            (".c", ".c", "", ".c"),
            ("workspace", "workspace", "", "workspace"),
            ("workspace/", "workspace", "workspace", ""),
            ("workspace//", "workspace", "workspace", ""),
            ("workspace/.", "workspace", "workspace", "."),
            ("workspace/./", "workspace", "workspace", ""),
            ("workspace/a", "workspace/a", "workspace", "a"),
            (
                "workspace//local/./atc",
                "workspace/local/atc",
                "workspace/local",
                "atc",
            ),
            (
                "workspace//local/./atc/",
                "workspace/local/atc",
                "workspace/local/atc",
                "",
            ),
        ];

        for (raw, expected_norm, expected_search, expected_prefix) in cases {
            let query = split_workspace_match_prefix(raw)
                .map_err(|err| format!("expected valid prefix {raw:?}: {err:?}"))?;
            assert_eq!(
                query.normalized_sub_path.as_str(),
                expected_norm,
                "normalized mismatch for {raw:?}"
            );
            assert_eq!(
                query.search_dir_sub_path.as_str(),
                expected_search,
                "search_dir mismatch for {raw:?}"
            );
            assert_eq!(
                query.name_prefix, expected_prefix,
                "name_prefix mismatch for {raw:?}"
            );
        }

        for invalid in [
            "/",
            "/etc/passwd",
            "..",
            "../outside",
            "workspace/..",
            "workspace/../outside",
            "workspace\0atc",
        ] {
            let err = split_workspace_match_prefix(invalid)
                .expect_err(&format!("expected InvalidPath for {invalid:?}"));
            assert_eq!(err.code, RpcErrorCode::InvalidPath);
        }
        Ok(())
    }

    #[test]
    fn match_workspace_paths_classifies_statuses_aliases_siblings_and_never_mutates_disk()
    -> Result<(), Box<dyn core::error::Error>> {
        use std::os::unix::fs::PermissionsExt;

        let root = make_test_root("match")?;
        let home = root.join("home");
        let outside = root.join("outside");
        fs::create_dir_all(home.join("workspace/atc"))?;
        fs::create_dir_all(home.join("workspace/atlas"))?;
        fs::create_dir_all(home.join("workspace/beta"))?;
        fs::create_dir_all(home.join("workspace/.hidden"))?;
        fs::create_dir_all(home.join("workspace-2"))?;
        fs::create_dir_all(home.join(".config"))?;
        fs::create_dir_all(home.join("exec_only/sub"))?;
        fs::create_dir_all(&outside)?;

        let plain_file = home.join("plain.txt");
        fs::write(&plain_file, b"not a dir")?;
        fs::create_dir_all(home.join("plain.txt_dir"))?;
        fs::write(home.join("workspace/at_file.txt"), b"file")?;

        // Symlinks: in-home alias to opened dir, escaping symlink, dangling-in, dangling-out, loop.
        symlink(home.join("workspace/atc"), home.join("workspace/atc_alias"))?;
        symlink(&outside, home.join("workspace/at_escape"))?;
        symlink(&outside, home.join("escape_link"))?;
        symlink(home.join("not_created"), home.join("dangling_in"))?;
        symlink(outside.join("missing"), home.join("dangling_out"))?;
        symlink(home.join("loop_b"), home.join("loop_a"))?;
        symlink(home.join("loop_a"), home.join("loop_b"))?;

        let home_canon = fs::canonicalize(&home)?;
        let atc_canon = CanonicalWorkspacePath::try_new(
            home_canon
                .join("workspace/atc")
                .to_str()
                .ok_or("utf8 path")?,
        )?;
        let open_set = HashSet::from([atc_canon]);

        // 1. Exact opened directory omits itself and finds matching siblings sorted lexicographically.
        let res_exact_open = match_workspace_paths(&home, "workspace/atc", &open_set)
            .map_err(|err| format!("match workspace/atc failed: {err:?}"))?;
        assert_eq!(res_exact_open.normalized_sub_path.as_str(), "workspace/atc");
        assert_eq!(res_exact_open.exact_status, ExactPathStatus::AlreadyOpened);
        assert_eq!(res_exact_open.matches, vec![MatchedDirEntry {
            sub_path: HomeSubPath::try_new("workspace/atc_alias")?,
            already_opened: true,
        }]);

        // 2. In-home symlink alias to opened workspace also classifies as `AlreadyOpened`.
        let res_alias = match_workspace_paths(&home, "workspace/atc_alias", &open_set)
            .map_err(|err| format!("match workspace/atc_alias failed: {err:?}"))?;
        assert_eq!(res_alias.exact_status, ExactPathStatus::AlreadyOpened);
        assert!(res_alias.matches.is_empty());

        // 3. Partial prefix `"workspace/at"` classifies as `NewFolder` and skips files & escaping
        //    symlinks while including valid contained directories sorted lexicographically.
        let res_prefix = match_workspace_paths(&home, "workspace/at", &open_set)
            .map_err(|err| format!("match workspace/at failed: {err:?}"))?;
        assert_eq!(res_prefix.normalized_sub_path.as_str(), "workspace/at");
        assert_eq!(res_prefix.exact_status, ExactPathStatus::NewFolder);
        assert_eq!(res_prefix.matches, vec![
            MatchedDirEntry {
                sub_path: HomeSubPath::try_new("workspace/atc")?,
                already_opened: true,
            },
            MatchedDirEntry {
                sub_path: HomeSubPath::try_new("workspace/atc_alias")?,
                already_opened: true,
            },
            MatchedDirEntry {
                sub_path: HomeSubPath::try_new("workspace/atlas")?,
                already_opened: false,
            },
        ]);

        // 4. Trailing slash lists all contained child directories inside `workspace/`.
        let res_trailing = match_workspace_paths(&home, "workspace/", &open_set)
            .map_err(|err| format!("match workspace/ failed: {err:?}"))?;
        assert_eq!(res_trailing.normalized_sub_path.as_str(), "workspace");
        assert_eq!(
            res_trailing.exact_status,
            ExactPathStatus::ExistingDirectory
        );
        assert_eq!(res_trailing.matches, vec![
            MatchedDirEntry {
                sub_path: HomeSubPath::try_new("workspace/.hidden")?,
                already_opened: false,
            },
            MatchedDirEntry {
                sub_path: HomeSubPath::try_new("workspace/atc")?,
                already_opened: true,
            },
            MatchedDirEntry {
                sub_path: HomeSubPath::try_new("workspace/atc_alias")?,
                already_opened: true,
            },
            MatchedDirEntry {
                sub_path: HomeSubPath::try_new("workspace/atlas")?,
                already_opened: false,
            },
            MatchedDirEntry {
                sub_path: HomeSubPath::try_new("workspace/beta")?,
                already_opened: false,
            },
        ]);

        // 5. Non-trailing `"workspace"` lists sibling dirs in `$HOME` starting with `"workspace"`.
        let res_sibling = match_workspace_paths(&home, "workspace", &open_set)
            .map_err(|err| format!("match workspace failed: {err:?}"))?;
        assert_eq!(res_sibling.exact_status, ExactPathStatus::ExistingDirectory);
        assert_eq!(res_sibling.matches, vec![MatchedDirEntry {
            sub_path: HomeSubPath::try_new("workspace-2")?,
            already_opened: false,
        }]);

        // 6. Dotfile completion (`"."` and `"workspace/."`).
        let res_dot_home = match_workspace_paths(&home, ".", &open_set)
            .map_err(|err| format!("match . failed: {err:?}"))?;
        assert_eq!(res_dot_home.normalized_sub_path, HomeSubPath::root());
        assert_eq!(
            res_dot_home.exact_status,
            ExactPathStatus::ExistingDirectory
        );
        assert_eq!(res_dot_home.matches, vec![MatchedDirEntry {
            sub_path: HomeSubPath::try_new(".config")?,
            already_opened: false,
        }]);

        let res_dot_ws = match_workspace_paths(&home, "workspace/.", &open_set)
            .map_err(|err| format!("match workspace/. failed: {err:?}"))?;
        assert_eq!(res_dot_ws.normalized_sub_path.as_str(), "workspace");
        assert_eq!(res_dot_ws.exact_status, ExactPathStatus::ExistingDirectory);
        assert_eq!(res_dot_ws.matches, vec![MatchedDirEntry {
            sub_path: HomeSubPath::try_new("workspace/.hidden")?,
            already_opened: false,
        }]);

        // 7. Missing nested folders report `NewFolder`, empty matches, and zero filesystem writes.
        let res_missing = match_workspace_paths(&home, "brand_new/nested/leaf", &open_set)
            .map_err(|err| format!("match missing nested failed: {err:?}"))?;
        assert_eq!(res_missing.exact_status, ExactPathStatus::NewFolder);
        assert!(res_missing.matches.is_empty());
        assert!(!home.join("brand_new").exists());

        // 8. Regular file at leaf reports `NotADirectory` while still returning sibling dir match;
        //    regular file as ancestor and dangling in-home symlink report `NotADirectory`.
        let res_file = match_workspace_paths(&home, "plain.txt", &open_set)
            .map_err(|err| format!("match plain.txt failed: {err:?}"))?;
        assert_eq!(res_file.exact_status, ExactPathStatus::NotADirectory);
        assert_eq!(res_file.matches, vec![MatchedDirEntry {
            sub_path: HomeSubPath::try_new("plain.txt_dir")?,
            already_opened: false,
        }]);

        let res_file_child = match_workspace_paths(&home, "plain.txt/nested", &open_set)
            .map_err(|err| format!("match plain.txt/nested failed: {err:?}"))?;
        assert_eq!(res_file_child.exact_status, ExactPathStatus::NotADirectory);
        assert!(res_file_child.matches.is_empty());

        let res_dangling_in = match_workspace_paths(&home, "dangling_in/child", &open_set)
            .map_err(|err| format!("match dangling_in/child failed: {err:?}"))?;
        assert_eq!(res_dangling_in.exact_status, ExactPathStatus::NotADirectory);
        assert!(res_dangling_in.matches.is_empty());

        // 9. Traversing escaping symlinks, dangling-outside symlinks, or symlink loops fails with `InvalidPath`.
        for bad_target in [
            "escape_link",
            "escape_link/",
            "escape_link/new_child",
            "dangling_out",
            "dangling_out/child",
            "loop_a",
            "loop_a/sub",
        ] {
            let err = match_workspace_paths(&home, bad_target, &open_set)
                .expect_err(&format!("expected InvalidPath for {bad_target:?}"));
            assert_eq!(err.code, RpcErrorCode::InvalidPath);
        }
        assert!(!outside.join("new_child").exists());

        // 10. Search-only (`0o111`) ancestor still classifies `ExistingDirectory` and degrades
        //     unreadable `search_dir` listing gracefully to empty `matches`.
        let exec_only = home.join("exec_only");
        fs::set_permissions(&exec_only, fs::Permissions::from_mode(0o111))?;
        let res_exec = match_workspace_paths(&home, "exec_only/sub", &open_set);
        let _ = fs::set_permissions(&exec_only, fs::Permissions::from_mode(0o700));
        let res_exec = res_exec.map_err(|err| format!("match exec_only/sub failed: {err:?}"))?;
        assert_eq!(res_exec.exact_status, ExactPathStatus::ExistingDirectory);
        assert!(res_exec.matches.is_empty());

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn match_workspace_paths_enforces_frame_payload_budget_without_oversized_response()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = make_test_root("match-budget")?;
        let home = root.join("home");
        let many = home.join("many");
        fs::create_dir_all(&many)?;
        for idx in 0..32_u32 {
            fs::create_dir_all(many.join(format!("dir_{idx:02}_with_a_long_descriptive_name")))?;
        }

        let open_set = HashSet::new();
        let full = match_workspace_paths(&home, "many/", &open_set)
            .map_err(|err| format!("full match failed: {err:?}"))?;
        assert_eq!(full.matches.len(), 32);

        let exact_wire_payload_len = serde_json::to_vec(&ServerControl::Response {
            id: RequestId::new(u64::MAX),
            result: Ok(ResponseBody::WorkspacePathMatches(full.clone())),
        })?
        .len();

        // Exact limit succeeds and produces an encodable frame within `exact_wire_payload_len`.
        let at_limit = match_workspace_paths_with_max_payload(
            &home,
            "many/",
            &open_set,
            exact_wire_payload_len,
        )
        .map_err(|err| format!("exact limit should succeed: {err:?}"))?;
        assert_eq!(at_limit, full);

        // One byte below the exact encoded response fails cleanly with `IoError`.
        let one_short = match_workspace_paths_with_max_payload(
            &home,
            "many/",
            &open_set,
            exact_wire_payload_len - 1,
        )
        .expect_err("response exceeding exact frame budget must fail");
        assert_eq!(one_short.code, RpcErrorCode::IoError);

        // Tight budget triggers early abort inside `enumerate_matching_child_dirs`.
        let early_abort = match_workspace_paths_with_max_payload(&home, "many/", &open_set, 256)
            .expect_err("tight frame budget must fail early");
        assert_eq!(early_abort.code, RpcErrorCode::IoError);

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    proptest::proptest! {
        #[test]
        fn split_workspace_match_prefix_preserves_normalization_and_split_invariants(
            raw in "[a-zA-Z0-9._/\\-\0]{0,40}"
        ) {
            let expected_norm = HomeSubPath::normalize_user_prefix(&raw);
            let split = split_workspace_match_prefix(&raw);
            proptest::prop_assert_eq!(split.is_ok(), expected_norm.is_ok());

            match (split, expected_norm) {
                (Ok(query), Ok(norm)) => {
                    proptest::prop_assert_eq!(&query.normalized_sub_path, &norm);
                    proptest::prop_assert!(!query.name_prefix.contains('/'));
                    proptest::prop_assert!(!query.name_prefix.contains('\0'));

                    if raw.is_empty() || raw.ends_with('/') {
                        proptest::prop_assert_eq!(&query.search_dir_sub_path, &norm);
                        proptest::prop_assert!(query.name_prefix.is_empty());
                    } else if raw == "." || raw.ends_with("/.") {
                        proptest::prop_assert_eq!(&query.search_dir_sub_path, &norm);
                        proptest::prop_assert_eq!(query.name_prefix.as_str(), ".");
                    } else {
                        proptest::prop_assert!(!query.name_prefix.is_empty());
                        let rejoined = if query.search_dir_sub_path.is_empty() {
                            query.name_prefix.clone()
                        } else {
                            format!("{}/{}", query.search_dir_sub_path, query.name_prefix)
                        };
                        proptest::prop_assert_eq!(rejoined, norm.as_str());
                    }
                },
                (Err(rpc_err), Err(_)) => {
                    proptest::prop_assert_eq!(rpc_err.code, RpcErrorCode::InvalidPath);
                },
                _ => unreachable!("is_ok equality already asserted"),
            }
        }
    }
}
