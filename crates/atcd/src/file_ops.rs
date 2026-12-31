use {
    crate::{
        store::CanonicalWorkspacePath,
        workspace_ops::{DIR_NOFOLLOW_FLAGS, DIR_OPEN_FLAGS, lexical_resolve_link},
    },
    atc_protocol::{
        FileReadResult, MAX_EDITABLE_FILE_LEN, NonEditableReason, RelFilePath, RpcError,
        RpcErrorCode, Sha256Digest, WriteFileResult,
    },
    nix::{
        errno::Errno,
        fcntl::{OFlag, open, openat, renameat},
        sys::stat::{Mode, SFlag, fstat},
        unistd::{UnlinkatFlags, unlinkat},
    },
    sha2::{Digest, Sha256},
    std::{
        collections::HashMap,
        fs::{self, File},
        io::{self, ErrorKind, Read, Write},
        os::{
            fd::{AsFd, OwnedFd},
            unix::fs::PermissionsExt,
        },
        path::{Path, PathBuf},
        sync::{
            Arc, Mutex, Weak,
            atomic::{AtomicU64, Ordering},
        },
    },
};

const FILE_OPEN_READ_FLAGS: OFlag = OFlag::O_RDONLY
    .union(OFlag::O_NONBLOCK)
    .union(OFlag::O_NOFOLLOW)
    .union(OFlag::O_CLOEXEC);

const TEMP_FILE_OPEN_FLAGS: OFlag = OFlag::O_WRONLY
    .union(OFlag::O_CREAT)
    .union(OFlag::O_EXCL)
    .union(OFlag::O_NOFOLLOW)
    .union(OFlag::O_CLOEXEC);

const TEMP_FILE_INITIAL_MODE: Mode = Mode::from_bits_truncate(0o600);
const STREAM_HASH_CHUNK_LEN: usize = 64 * 1024;
const MAX_TEMP_CREATE_ATTEMPTS: usize = 32;
const MAX_WRITE_RETARGET_RETRIES: usize = 3;
const PRESERVED_PERM_MASK: u32 = 0o777;

static TEMP_FILE_SEQ: AtomicU64 = AtomicU64::new(0);

/// Pure SHA-256 digest computation returning a validated [`Sha256Digest`].
pub fn sha256_bytes(bytes: &[u8]) -> Sha256Digest {
    let digest: [u8; 32] = Sha256::digest(bytes).into();
    Sha256Digest::from_bytes(digest)
}

/// Pure classifier translating read file bytes and reported file length into [`FileReadResult`]
/// (`docs/spec.md` Section `5.4.4`).
///
/// Enforces the maximum editable byte length $F_{\text{max}} = 8{,}388{,}608$:
/// - If $\max(\text{reported\_byte\_len}, \text{bytes.len()}) > F_{\text{max}}$, returns
///   [`FileReadResult::NonEditable`] with [`NonEditableReason::TooLarge`].
/// - Else if `bytes` is invalid UTF-8, returns [`FileReadResult::NonEditable`] with
///   [`NonEditableReason::InvalidUtf8`].
/// - Else returns [`FileReadResult::Utf8`] paired with its exact [`Sha256Digest`].
pub fn classify_read_file_bytes(bytes: Vec<u8>, reported_byte_len: u64) -> FileReadResult {
    let actual_len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    let effective_len = reported_byte_len.max(actual_len);
    if effective_len > MAX_EDITABLE_FILE_LEN {
        return FileReadResult::NonEditable {
            reason: NonEditableReason::TooLarge,
            byte_len: effective_len,
        };
    }

    match String::from_utf8(bytes) {
        Ok(content) => {
            let sha256 = sha256_bytes(content.as_bytes());
            FileReadResult::Utf8 { content, sha256 }
        },
        Err(utf8_err) => {
            let byte_len = u64::try_from(utf8_err.into_bytes().len()).unwrap_or(u64::MAX);
            FileReadResult::NonEditable {
                reason: NonEditableReason::InvalidUtf8,
                byte_len,
            }
        },
    }
}

/// Pure guard rejecting `WriteFile` UTF-8 payloads whose byte length exceeds
/// [`MAX_EDITABLE_FILE_LEN`] (`8` mebibytes).
pub fn check_write_payload_len(content: &str) -> Result<(), RpcError> {
    let len = u64::try_from(content.len()).unwrap_or(u64::MAX);
    if len > MAX_EDITABLE_FILE_LEN {
        return Err(RpcError::new(
            RpcErrorCode::IoError,
            &format!(
                "file content length ({len} bytes) exceeds maximum editable length ({MAX_EDITABLE_FILE_LEN} bytes)"
            ),
        ));
    }
    Ok(())
}

/// Pure optimistic-concurrency SHA-256 verification helper for `WriteFile`.
pub fn check_expected_sha256(
    current_sha256: Sha256Digest,
    expected_sha256: Sha256Digest,
) -> Result<(), WriteFileResult> {
    if current_sha256 == expected_sha256 {
        Ok(())
    } else {
        Err(WriteFileResult::Conflict { current_sha256 })
    }
}

/// In-daemon per-canonical-file lock table serializing concurrent `WriteFile` operations targeting
/// the same canonical file (including through distinct in-workspace symbolic links), pruning idle
/// entries automatically on unlock.
#[derive(Clone, Debug, Default)]
pub struct FileWriteLocks {
    inner: Arc<Mutex<HashMap<PathBuf, Weak<Mutex<()>>>>>,
}

impl FileWriteLocks {
    pub fn with_lock<T>(&self, canonical_path: &Path, f: impl FnOnce() -> T) -> T {
        let file_mutex = {
            let mut map = self.inner.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(existing) = map.get(canonical_path).and_then(Weak::upgrade) {
                existing
            } else {
                let created = Arc::new(Mutex::new(()));
                map.insert(canonical_path.to_path_buf(), Arc::downgrade(&created));
                created
            }
        };

        let cleanup = LockEntryCleanup {
            locks: self,
            path: canonical_path,
            mutex: file_mutex,
        };
        let _guard = cleanup.mutex.lock().unwrap_or_else(|p| p.into_inner());
        f()
    }

    #[cfg(test)]
    fn active_entry_count(&self) -> usize {
        self.inner.lock().unwrap_or_else(|p| p.into_inner()).len()
    }
}

struct LockEntryCleanup<'a> {
    locks: &'a FileWriteLocks,
    path: &'a Path,
    mutex: Arc<Mutex<()>>,
}

impl Drop for LockEntryCleanup<'_> {
    fn drop(&mut self) {
        let mut map = self.locks.inner.lock().unwrap_or_else(|p| p.into_inner());
        // `_guard` has already dropped before `cleanup`, so `strong_count == 1` guarantees no other
        // caller holds or awaits this per-file mutex while `self.locks.inner` is locked.
        if let Some(weak) = map.get(self.path)
            && Arc::strong_count(&self.mutex) == 1
            && Weak::ptr_eq(weak, &Arc::downgrade(&self.mutex))
        {
            map.remove(self.path);
        }
    }
}

/// Resolved, workspace-contained regular file ready for safe reading or atomic replacement.
struct ResolvedWorkspaceFile {
    parent_dir_fd: OwnedFd,
    file_name: String,
    canonical_path: PathBuf,
    file_fd: OwnedFd,
    mode_bits: u32,
    byte_len: u64,
}

/// Reads a regular file strictly inside `workspace_canon` (`docs/spec.md` Sections `5.4.4` and
/// `5.4.5`).
///
/// Guarantees:
/// - Rejects symlinks escaping the workspace root, symlink loops, directories, FIFOs, sockets, and
///   devices with [`RpcErrorCode::InvalidPath`].
/// - Opens with `O_NONBLOCK | O_CLOEXEC` and verifies `fstat` `S_IFREG` before reading so special
///   files never hang `atcd`.
/// - Caps reads at `MAX_EDITABLE_FILE_LEN + 1` bytes so multi-gigabyte files return
///   [`NonEditableReason::TooLarge`] without unbounded memory allocation.
pub fn read_workspace_file(
    workspace_canon: &CanonicalWorkspacePath,
    rel_path: &RelFilePath,
) -> Result<FileReadResult, RpcError> {
    let resolved = resolve_contained_workspace_file(workspace_canon, rel_path)?;
    if resolved.byte_len > MAX_EDITABLE_FILE_LEN {
        return Ok(FileReadResult::NonEditable {
            reason: NonEditableReason::TooLarge,
            byte_len: resolved.byte_len,
        });
    }

    let file = File::from(resolved.file_fd);
    let initial_cap = usize::try_from(resolved.byte_len).unwrap_or(0);
    let mut bytes = Vec::with_capacity(initial_cap);
    let max_read = MAX_EDITABLE_FILE_LEN.saturating_add(1);
    let mut reader = file.take(max_read);
    reader
        .read_to_end(&mut bytes)
        .map_err(|err| map_io_error(&err, "reading workspace file"))?;

    let reported_len = if u64::try_from(bytes.len()).unwrap_or(u64::MAX) > MAX_EDITABLE_FILE_LEN {
        let underlying = reader.into_inner();
        underlying
            .metadata()
            .map(|meta| meta.len())
            .unwrap_or_else(|_| u64::try_from(bytes.len()).unwrap_or(u64::MAX))
    } else {
        u64::try_from(bytes.len()).unwrap_or(u64::MAX)
    };

    Ok(classify_read_file_bytes(bytes, reported_len))
}

/// Atomically writes `content` to a workspace-contained regular file iff its current on-disk
/// SHA-256 digest equals `expected_sha256` (`docs/spec.md` Sections `5.4.4` and `5.4.5`).
///
/// Guarantees:
/// - Rejects payloads larger than `MAX_EDITABLE_FILE_LEN` prior to touching disk.
/// - Serializes concurrent `WriteFile` operations on the same canonical file via `locks`.
/// - Streams on-disk bytes through SHA-256 in fixed `64`-KiB chunks under the lock so even large
///   externally modified files return [`WriteFileResult::Conflict`] without touching disk.
/// - Preserves permission mode bits (`0o777`) via `fchmod` on a sibling temporary file created
///   with `O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC`, flushes via `sync_all`, and replaces the
///   target atomically via `renameat(2)`, cleaning up the temporary file on any error.
pub fn write_workspace_file(
    workspace_canon: &CanonicalWorkspacePath,
    rel_path: &RelFilePath,
    content: &str,
    expected_sha256: Sha256Digest,
    locks: &FileWriteLocks,
) -> Result<WriteFileResult, RpcError> {
    check_write_payload_len(content)?;

    for _attempt in 0..MAX_WRITE_RETARGET_RETRIES {
        let initial = resolve_contained_workspace_file(workspace_canon, rel_path)?;
        let locked_canonical = initial.canonical_path;
        drop(initial.file_fd);
        drop(initial.parent_dir_fd);

        let outcome = locks.with_lock(&locked_canonical, || {
            let resolved = resolve_contained_workspace_file(workspace_canon, rel_path)?;
            if resolved.canonical_path != locked_canonical {
                // An in-workspace symlink retargeted concurrently before lock acquisition; retry
                // against the new canonical target.
                return Ok(None);
            }

            let current_sha256 = hash_open_file(resolved.file_fd)?;
            if let Err(conflict) = check_expected_sha256(current_sha256, expected_sha256) {
                return Ok(Some(conflict));
            }

            let preserved_mode = resolved.mode_bits & PRESERVED_PERM_MASK;
            atomic_replace_file(
                &resolved.parent_dir_fd,
                &resolved.file_name,
                content.as_bytes(),
                preserved_mode,
            )?;

            let new_sha256 = sha256_bytes(content.as_bytes());
            Ok(Some(WriteFileResult::Saved { new_sha256 }))
        })?;

        if let Some(result) = outcome {
            return Ok(result);
        }
    }

    Err(RpcError::new(
        RpcErrorCode::IoError,
        "workspace file target changed repeatedly during WriteFile; retry save",
    ))
}

fn hash_open_file(file_fd: OwnedFd) -> Result<Sha256Digest, RpcError> {
    let mut file = File::from(file_fd);
    let mut hasher = Sha256::new();
    let mut buf = [0_u8; STREAM_HASH_CHUNK_LEN];
    loop {
        let n = file
            .read(&mut buf)
            .map_err(|err| map_io_error(&err, "hashing current workspace file"))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    let digest: [u8; 32] = hasher.finalize().into();
    Ok(Sha256Digest::from_bytes(digest))
}

struct TempFileGuard<'a> {
    parent_dir_fd: &'a OwnedFd,
    tmp_name: String,
    armed: bool,
}

impl<'a> TempFileGuard<'a> {
    fn new(parent_dir_fd: &'a OwnedFd, tmp_name: String) -> Self {
        Self {
            parent_dir_fd,
            tmp_name,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for TempFileGuard<'_> {
    fn drop(&mut self) {
        if self.armed
            && let Err(err) = unlinkat(
                self.parent_dir_fd.as_fd(),
                self.tmp_name.as_str(),
                UnlinkatFlags::NoRemoveDir,
            )
            && err != Errno::ENOENT
        {
            tracing::debug!(
                tmp_name = %self.tmp_name,
                %err,
                "failed to clean up temporary WriteFile artifact"
            );
        }
    }
}

fn atomic_replace_file(
    parent_dir_fd: &OwnedFd,
    target_file_name: &str,
    bytes: &[u8],
    preserved_mode: u32,
) -> Result<(), RpcError> {
    let pid = std::process::id();
    let mut created = None;

    for _ in 0..MAX_TEMP_CREATE_ATTEMPTS {
        let seq = TEMP_FILE_SEQ.fetch_add(1, Ordering::Relaxed);
        let candidate_name = format!(".atc-write-{pid}-{seq}.tmp");
        match openat(
            parent_dir_fd,
            candidate_name.as_str(),
            TEMP_FILE_OPEN_FLAGS,
            TEMP_FILE_INITIAL_MODE,
        ) {
            Ok(fd) => {
                created = Some((candidate_name, fd));
                break;
            },
            Err(Errno::EEXIST) => continue,
            Err(err) => return Err(map_errno(err, "creating temporary file for WriteFile")),
        }
    }

    let Some((tmp_name, tmp_fd)) = created else {
        return Err(RpcError::new(
            RpcErrorCode::IoError,
            "failed to allocate unique temporary filename for WriteFile",
        ));
    };

    let mut guard = TempFileGuard::new(parent_dir_fd, tmp_name.clone());
    let mut tmp_file = File::from(tmp_fd);
    tmp_file
        .write_all(bytes)
        .map_err(|err| map_io_error(&err, "writing temporary file for WriteFile"))?;
    tmp_file
        .set_permissions(fs::Permissions::from_mode(preserved_mode))
        .map_err(|err| map_io_error(&err, "preserving permissions on temporary WriteFile"))?;
    tmp_file
        .sync_all()
        .map_err(|err| map_io_error(&err, "syncing temporary file for WriteFile"))?;
    drop(tmp_file);

    renameat(
        parent_dir_fd,
        tmp_name.as_str(),
        parent_dir_fd,
        target_file_name,
    )
    .map_err(|err| map_errno(err, "atomically renaming WriteFile temporary file"))?;
    guard.disarm();
    Ok(())
}

fn resolve_contained_workspace_file(
    workspace_canon: &CanonicalWorkspacePath,
    rel_path: &RelFilePath,
) -> Result<ResolvedWorkspaceFile, RpcError> {
    let root_canon = fs::canonicalize(workspace_canon.as_path())
        .map_err(|err| map_io_error(&err, "resolving workspace root directory"))?;
    if !root_canon.is_dir() {
        return Err(RpcError::new(
            RpcErrorCode::NotADirectory,
            "workspace root is not a directory",
        ));
    }

    let mut current_dir_fd = open(&root_canon, DIR_OPEN_FLAGS, Mode::empty())
        .map_err(|err| map_errno(err, "opening workspace root directory"))?;
    let mut current_canon = root_canon.clone();

    if let Some(parent_rel) = rel_path.parent() {
        for segment in parent_rel.segments() {
            (current_dir_fd, current_canon) =
                step_contained_dir(&root_canon, current_dir_fd, &current_canon, segment)?;
        }
    }

    let leaf_name = rel_path.file_name();
    open_contained_leaf_file(&root_canon, current_dir_fd, &current_canon, leaf_name)
}

fn step_contained_dir(
    root_canon: &Path,
    parent_fd: OwnedFd,
    current_canon: &Path,
    segment: &str,
) -> Result<(OwnedFd, PathBuf), RpcError> {
    match openat(&parent_fd, segment, DIR_NOFOLLOW_FLAGS, Mode::empty()) {
        Ok(child_fd) => {
            let candidate = current_canon.join(segment);
            let resolved = fs::canonicalize(&candidate)
                .map_err(|err| map_io_error(&err, "canonicalizing workspace directory segment"))?;
            if !resolved.starts_with(root_canon) {
                return Err(RpcError::new(
                    RpcErrorCode::InvalidPath,
                    "workspace path segment resolves outside workspace root",
                ));
            }
            Ok((child_fd, resolved))
        },
        Err(Errno::ENOENT) => Err(RpcError::new(
            RpcErrorCode::NotFound,
            "parent directory in workspace path does not exist",
        )),
        Err(Errno::ELOOP | Errno::ENOTDIR | Errno::EMLINK) => {
            let candidate = current_canon.join(segment);
            let meta = fs::symlink_metadata(&candidate)
                .map_err(|err| map_io_error(&err, "inspecting workspace directory segment"))?;
            if meta.file_type().is_symlink() {
                match fs::canonicalize(&candidate) {
                    Ok(resolved) => {
                        if !resolved.starts_with(root_canon) {
                            return Err(RpcError::new(
                                RpcErrorCode::InvalidPath,
                                "symbolic link in workspace path resolves outside workspace root",
                            ));
                        }
                        if !resolved.is_dir() {
                            return Err(RpcError::new(
                                RpcErrorCode::NotADirectory,
                                "symbolic link in workspace path points to a non-directory",
                            ));
                        }
                        let target_fd = open(&resolved, DIR_NOFOLLOW_FLAGS, Mode::empty())
                            .map_err(|err| map_errno(err, "opening resolved symbolic link dir"))?;
                        Ok((target_fd, resolved))
                    },
                    Err(err) if err.kind() == ErrorKind::NotFound => {
                        let raw_target = fs::read_link(&candidate).map_err(|read_err| {
                            map_io_error(&read_err, "reading dangling symbolic link")
                        })?;
                        let lexical = lexical_resolve_link(current_canon, &raw_target);
                        if !lexical.starts_with(root_canon) {
                            return Err(RpcError::new(
                                RpcErrorCode::InvalidPath,
                                "dangling symbolic link in workspace path points outside workspace root",
                            ));
                        }
                        Err(RpcError::new(
                            RpcErrorCode::NotFound,
                            "dangling symbolic link target does not exist",
                        ))
                    },
                    Err(err) => Err(map_io_error(&err, "resolving symbolic link in workspace")),
                }
            } else if !meta.file_type().is_dir() {
                Err(RpcError::new(
                    RpcErrorCode::NotADirectory,
                    "intermediate workspace path component is not a directory",
                ))
            } else {
                let resolved = fs::canonicalize(&candidate).map_err(|err| {
                    map_io_error(&err, "canonicalizing workspace directory segment")
                })?;
                if !resolved.starts_with(root_canon) {
                    return Err(RpcError::new(
                        RpcErrorCode::InvalidPath,
                        "workspace directory segment resolves outside workspace root",
                    ));
                }
                let dir_fd = open(&resolved, DIR_OPEN_FLAGS, Mode::empty())
                    .map_err(|err| map_errno(err, "opening canonical workspace directory"))?;
                Ok((dir_fd, resolved))
            }
        },
        Err(err) => Err(map_errno(err, "opening workspace directory segment")),
    }
}

fn open_contained_leaf_file(
    root_canon: &Path,
    parent_fd: OwnedFd,
    parent_canon: &Path,
    leaf_name: &str,
) -> Result<ResolvedWorkspaceFile, RpcError> {
    match openat(&parent_fd, leaf_name, FILE_OPEN_READ_FLAGS, Mode::empty()) {
        Ok(file_fd) => {
            let canonical_path = parent_canon.join(leaf_name);
            if !canonical_path.starts_with(root_canon) {
                return Err(RpcError::new(
                    RpcErrorCode::InvalidPath,
                    "workspace file resolves outside workspace root",
                ));
            }
            verify_regular_file(parent_fd, leaf_name.to_owned(), canonical_path, file_fd)
        },
        Err(Errno::ENOENT) => Err(RpcError::new(
            RpcErrorCode::NotFound,
            "workspace file does not exist",
        )),
        Err(Errno::ELOOP | Errno::EMLINK) => {
            let candidate = parent_canon.join(leaf_name);
            let target_canon = match fs::canonicalize(&candidate) {
                Ok(resolved) => resolved,
                Err(err) if err.kind() == ErrorKind::NotFound => {
                    let raw_target = fs::read_link(&candidate).map_err(|read_err| {
                        map_io_error(&read_err, "reading dangling symbolic link")
                    })?;
                    let lexical = lexical_resolve_link(parent_canon, &raw_target);
                    if !lexical.starts_with(root_canon) {
                        return Err(RpcError::new(
                            RpcErrorCode::InvalidPath,
                            "dangling symbolic link points outside workspace root",
                        ));
                    }
                    return Err(RpcError::new(
                        RpcErrorCode::NotFound,
                        "dangling symbolic link target does not exist",
                    ));
                },
                Err(err) => return Err(map_io_error(&err, "resolving workspace file symlink")),
            };

            if !target_canon.starts_with(root_canon) {
                return Err(RpcError::new(
                    RpcErrorCode::InvalidPath,
                    "symbolic link resolves outside workspace root",
                ));
            }

            let target_parent = target_canon.parent().ok_or_else(|| {
                RpcError::new(
                    RpcErrorCode::InvalidPath,
                    "resolved symbolic link target has no parent directory",
                )
            })?;
            let target_name = target_canon
                .file_name()
                .and_then(|os| os.to_str())
                .ok_or_else(|| {
                    RpcError::new(
                        RpcErrorCode::InvalidPath,
                        "resolved symbolic link target filename is not valid UTF-8",
                    )
                })?
                .to_owned();

            let target_parent_fd = open(target_parent, DIR_OPEN_FLAGS, Mode::empty())
                .map_err(|err| map_errno(err, "opening symbolic link target parent directory"))?;
            let target_file_fd = openat(
                &target_parent_fd,
                target_name.as_str(),
                FILE_OPEN_READ_FLAGS,
                Mode::empty(),
            )
            .map_err(|err| map_leaf_open_errno(err, "opening symbolic link target file"))?;

            verify_regular_file(target_parent_fd, target_name, target_canon, target_file_fd)
        },
        Err(err) => Err(map_leaf_open_errno(err, "opening workspace file")),
    }
}

fn verify_regular_file(
    parent_dir_fd: OwnedFd,
    file_name: String,
    canonical_path: PathBuf,
    file_fd: OwnedFd,
) -> Result<ResolvedWorkspaceFile, RpcError> {
    let st = fstat(&file_fd).map_err(|err| map_errno(err, "inspecting workspace file metadata"))?;
    let file_type = SFlag::from_bits_truncate(st.st_mode) & SFlag::S_IFMT;
    if file_type != SFlag::S_IFREG {
        return Err(RpcError::new(
            RpcErrorCode::InvalidPath,
            "workspace path is not a regular file",
        ));
    }

    let mode_bits = u32::from(st.st_mode);
    let byte_len = u64::try_from(st.st_size).unwrap_or(0);
    Ok(ResolvedWorkspaceFile {
        parent_dir_fd,
        file_name,
        canonical_path,
        file_fd,
        mode_bits,
        byte_len,
    })
}

fn map_leaf_open_errno(err: Errno, context: &str) -> RpcError {
    match err {
        Errno::EISDIR | Errno::ENXIO | Errno::EOPNOTSUPP => RpcError::new(
            RpcErrorCode::InvalidPath,
            &format!("{context}: not a regular file ({err})"),
        ),
        other => map_errno(other, context),
    }
}

fn map_errno(err: Errno, context: &str) -> RpcError {
    let code = match err {
        Errno::ENOENT => RpcErrorCode::NotFound,
        Errno::EACCES | Errno::EPERM => RpcErrorCode::PermissionDenied,
        Errno::ENOTDIR => RpcErrorCode::NotADirectory,
        Errno::ELOOP | Errno::EINVAL => RpcErrorCode::InvalidPath,
        _ => RpcErrorCode::IoError,
    };
    RpcError::new(code, &format!("{context}: {err}"))
}

fn map_io_error(err: &io::Error, context: &str) -> RpcError {
    let code = if err.raw_os_error() == Some(Errno::ELOOP as i32) {
        RpcErrorCode::InvalidPath
    } else {
        match err.kind() {
            ErrorKind::NotFound => RpcErrorCode::NotFound,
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
        nix::unistd::mkfifo,
        std::{
            os::unix::{fs::symlink, net::UnixListener},
            sync::{Arc, Barrier},
            thread,
        },
    };

    static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

    fn make_test_root(label: &str) -> Result<PathBuf, Box<dyn core::error::Error>> {
        let id = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
        let root = PathBuf::from(format!(
            "/tmp/atc-fileops-{label}-{}-{id}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root)?;
        Ok(root)
    }

    fn canonical_ws(path: &Path) -> Result<CanonicalWorkspacePath, Box<dyn core::error::Error>> {
        let canon = fs::canonicalize(path)?;
        let utf8 = canon.to_str().ok_or("utf8 workspace path")?;
        Ok(CanonicalWorkspacePath::try_new(utf8)?)
    }

    #[test]
    fn pure_sha256_and_read_classification_enforce_spec_boundaries()
    -> Result<(), Box<dyn core::error::Error>> {
        // Empty input SHA-256 test vector.
        assert_eq!(
            sha256_bytes(b"").to_hex(),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        // "abc" SHA-256 test vector.
        assert_eq!(
            sha256_bytes(b"abc").to_hex(),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );

        // Exact `F_max` boundary is editable; `F_max + 1` is `TooLarge`.
        let max_len_usize = usize::try_from(MAX_EDITABLE_FILE_LEN)?;
        let at_limit = vec![b'a'; max_len_usize];
        let at_limit_res = classify_read_file_bytes(at_limit, MAX_EDITABLE_FILE_LEN);
        match at_limit_res {
            FileReadResult::Utf8 { content, sha256 } => {
                assert_eq!(content.len(), max_len_usize);
                assert_eq!(sha256, sha256_bytes(content.as_bytes()));
            },
            other => return Err(format!("expected Utf8 at exact F_max, got {other:?}").into()),
        }

        let over_reported = classify_read_file_bytes(Vec::new(), MAX_EDITABLE_FILE_LEN + 1);
        assert_eq!(over_reported, FileReadResult::NonEditable {
            reason: NonEditableReason::TooLarge,
            byte_len: MAX_EDITABLE_FILE_LEN + 1,
        });

        let invalid_utf8 = classify_read_file_bytes(vec![0xff, 0xfe, 0x00], 3);
        assert_eq!(invalid_utf8, FileReadResult::NonEditable {
            reason: NonEditableReason::InvalidUtf8,
            byte_len: 3,
        });

        // Optimistic-concurrency digest check.
        let d1 = sha256_bytes(b"v1");
        let d2 = sha256_bytes(b"v2");
        assert_eq!(check_expected_sha256(d1, d1), Ok(()));
        assert_eq!(
            check_expected_sha256(d2, d1),
            Err(WriteFileResult::Conflict { current_sha256: d2 })
        );

        // Write payload guard.
        assert!(check_write_payload_len("hello").is_ok());
        let oversized = "x".repeat(max_len_usize + 1);
        let err = check_write_payload_len(&oversized)
            .expect_err("payload larger than F_max must be rejected");
        assert_eq!(err.code, RpcErrorCode::IoError);
        Ok(())
    }

    #[test]
    fn read_file_handles_utf8_invalid_utf8_too_large_symlinks_and_special_files()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = make_test_root("read")?;
        let ws_dir = root.join("ws");
        let outside = root.join("outside");
        fs::create_dir_all(ws_dir.join("src"))?;
        fs::create_dir_all(&outside)?;
        let ws = canonical_ws(&ws_dir)?;

        // 1. Valid UTF-8 file (including control chars and Unicode).
        let text = "line1\n\x07unicode: 日本語\n";
        fs::write(ws_dir.join("src/lib.rs"), text)?;
        let read_ok = read_workspace_file(&ws, &RelFilePath::try_new("src/lib.rs")?)
            .map_err(|err| format!("read src/lib.rs failed: {err:?}"))?;
        assert_eq!(read_ok, FileReadResult::Utf8 {
            content: text.to_owned(),
            sha256: sha256_bytes(text.as_bytes()),
        });

        // 2. Invalid UTF-8 file returns `NonEditable::InvalidUtf8`.
        fs::write(ws_dir.join("bin.dat"), [0x80_u8, 0xff, 0x00, 0x41])?;
        let read_bin = read_workspace_file(&ws, &RelFilePath::try_new("bin.dat")?)
            .map_err(|err| format!("read bin.dat failed: {err:?}"))?;
        assert_eq!(read_bin, FileReadResult::NonEditable {
            reason: NonEditableReason::InvalidUtf8,
            byte_len: 4,
        });

        // 3. Sparse file exceeding `F_max` returns `NonEditable::TooLarge` immediately without reading.
        let huge_path = ws_dir.join("huge.txt");
        let huge_file = File::create(&huge_path)?;
        huge_file.set_len(MAX_EDITABLE_FILE_LEN + 1)?;
        drop(huge_file);
        let read_huge = read_workspace_file(&ws, &RelFilePath::try_new("huge.txt")?)
            .map_err(|err| format!("read huge.txt failed: {err:?}"))?;
        assert_eq!(read_huge, FileReadResult::NonEditable {
            reason: NonEditableReason::TooLarge,
            byte_len: MAX_EDITABLE_FILE_LEN + 1,
        });

        // 4. In-workspace symlink succeeds; escaping symlink, dangling-outside, and loop fail `InvalidPath`.
        symlink(ws_dir.join("src/lib.rs"), ws_dir.join("alias.rs"))?;
        let read_alias = read_workspace_file(&ws, &RelFilePath::try_new("alias.rs")?)
            .map_err(|err| format!("read alias.rs failed: {err:?}"))?;
        assert_eq!(read_alias, read_ok);

        fs::write(outside.join("secret.txt"), "secret")?;
        symlink(outside.join("secret.txt"), ws_dir.join("escape.txt"))?;
        symlink(&outside, ws_dir.join("escape_dir"))?;
        symlink(outside.join("missing"), ws_dir.join("dangling_out"))?;
        symlink(ws_dir.join("missing_in"), ws_dir.join("dangling_in"))?;
        symlink(ws_dir.join("loop_b"), ws_dir.join("loop_a"))?;
        symlink(ws_dir.join("loop_a"), ws_dir.join("loop_b"))?;

        for bad in [
            "escape.txt",
            "escape_dir/secret.txt",
            "dangling_out",
            "loop_a",
        ] {
            let err = read_workspace_file(&ws, &RelFilePath::try_new(bad)?)
                .expect_err(&format!("expected InvalidPath for {bad}"));
            assert_eq!(err.code, RpcErrorCode::InvalidPath);
        }

        // Dangling in-workspace symlink and missing file report `NotFound`.
        for missing in ["dangling_in", "does_not_exist.rs", "no_dir/file.rs"] {
            let err = read_workspace_file(&ws, &RelFilePath::try_new(missing)?)
                .expect_err(&format!("expected NotFound for {missing}"));
            assert_eq!(err.code, RpcErrorCode::NotFound);
        }

        // File used as parent directory reports `NotADirectory`.
        let err_not_dir = read_workspace_file(&ws, &RelFilePath::try_new("src/lib.rs/child")?)
            .expect_err("file as parent must return NotADirectory");
        assert_eq!(err_not_dir.code, RpcErrorCode::NotADirectory);

        // 5. Directory, FIFO (must NOT block!), and Unix socket fail with `InvalidPath`.
        let err_dir = read_workspace_file(&ws, &RelFilePath::try_new("src")?)
            .expect_err("directory must fail ReadFile");
        assert_eq!(err_dir.code, RpcErrorCode::InvalidPath);

        let fifo_path = ws_dir.join("pipe.fifo");
        mkfifo(&fifo_path, Mode::from_bits_truncate(0o600))?;
        let err_fifo = read_workspace_file(&ws, &RelFilePath::try_new("pipe.fifo")?)
            .expect_err("FIFO must fail ReadFile without blocking");
        assert_eq!(err_fifo.code, RpcErrorCode::InvalidPath);

        let sock_path = ws_dir.join("peer.sock");
        let _sock = UnixListener::bind(&sock_path)?;
        let err_sock = read_workspace_file(&ws, &RelFilePath::try_new("peer.sock")?)
            .expect_err("socket must fail ReadFile");
        assert_eq!(err_sock.code, RpcErrorCode::InvalidPath);

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn write_file_enforces_sha256_conflict_preserves_mode_and_serializes_concurrent_writers()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = make_test_root("write")?;
        let ws_dir = root.join("ws");
        fs::create_dir_all(&ws_dir)?;
        let ws = canonical_ws(&ws_dir)?;
        let locks = FileWriteLocks::default();

        // Create an executable script (mode 0o755) and an in-workspace symlink alias to it.
        let script_path = ws_dir.join("run.sh");
        fs::write(&script_path, "#!/bin/sh\necho v1\n")?;
        fs::set_permissions(&script_path, fs::Permissions::from_mode(0o755))?;
        symlink(&script_path, ws_dir.join("run_alias.sh"))?;

        let rel = RelFilePath::try_new("run.sh")?;
        let alias_rel = RelFilePath::try_new("run_alias.sh")?;
        let v1_sha = sha256_bytes(b"#!/bin/sh\necho v1\n");

        // 1. Wrong expected SHA-256 returns `Conflict` without touching disk.
        let wrong_sha = sha256_bytes(b"wrong");
        let conflict = write_workspace_file(&ws, &rel, "overwrite", wrong_sha, &locks)
            .map_err(|err| format!("conflict check failed: {err:?}"))?;
        assert_eq!(conflict, WriteFileResult::Conflict {
            current_sha256: v1_sha,
        });
        assert_eq!(fs::read_to_string(&script_path)?, "#!/bin/sh\necho v1\n");

        // 2. Matching expected SHA-256 saves atomically and preserves 0o755 mode bits.
        let v2_body = "#!/bin/sh\necho v2\n";
        let saved = write_workspace_file(&ws, &rel, v2_body, v1_sha, &locks)
            .map_err(|err| format!("write v2 failed: {err:?}"))?;
        let v2_sha = sha256_bytes(v2_body.as_bytes());
        assert_eq!(saved, WriteFileResult::Saved { new_sha256: v2_sha });
        assert_eq!(fs::read_to_string(&script_path)?, v2_body);
        assert_eq!(
            fs::metadata(&script_path)?.permissions().mode() & PRESERVED_PERM_MASK,
            0o755
        );
        // Zero leftover temp files in workspace directory.
        for entry in fs::read_dir(&ws_dir)? {
            let name = entry?.file_name();
            assert!(
                !name.to_string_lossy().starts_with(".atc-write-"),
                "found leftover temp file {name:?}"
            );
        }

        // 3. Concurrent writes (one via real path, one via in-workspace symlink alias) both using
        //    `v2_sha` must serialize cleanly: exactly ONE saves and the other gets `Conflict`.
        let barrier = Arc::new(Barrier::new(2));
        let ws_a = ws.clone();
        let rel_a = rel.clone();
        let locks_a = locks.clone();
        let b_a = Arc::clone(&barrier);
        let t_a = thread::spawn(move || {
            b_a.wait();
            write_workspace_file(&ws_a, &rel_a, "from_real", v2_sha, &locks_a)
        });

        let ws_b = ws.clone();
        let rel_b = alias_rel.clone();
        let locks_b = locks.clone();
        let b_b = Arc::clone(&barrier);
        let t_b = thread::spawn(move || {
            b_b.wait();
            write_workspace_file(&ws_b, &rel_b, "from_alias", v2_sha, &locks_b)
        });

        let res_a = t_a
            .join()
            .map_err(|_| "thread A panicked")?
            .map_err(|err| format!("write A failed: {err:?}"))?;
        let res_b = t_b
            .join()
            .map_err(|_| "thread B panicked")?
            .map_err(|err| format!("write B failed: {err:?}"))?;

        let (winner_sha, loser_conflict_sha) = match (res_a, res_b) {
            (
                WriteFileResult::Saved { new_sha256 },
                WriteFileResult::Conflict { current_sha256 },
            )
            | (
                WriteFileResult::Conflict { current_sha256 },
                WriteFileResult::Saved { new_sha256 },
            ) => (new_sha256, current_sha256),
            other => {
                return Err(
                    format!("expected exactly one Saved and one Conflict, got {other:?}").into(),
                );
            },
        };
        assert_eq!(winner_sha, loser_conflict_sha);
        // Symlink itself must remain a symlink (target file was updated, not the symlink replaced).
        assert!(
            fs::symlink_metadata(ws_dir.join("run_alias.sh"))?
                .file_type()
                .is_symlink()
        );
        // Lock map must prune idle entries completely once all writers finish.
        assert_eq!(locks.active_entry_count(), 0);

        // 4. Guarded overwrite using the returned `current_sha256` succeeds cleanly.
        let final_body = "guarded_overwrite\n";
        let final_res = write_workspace_file(&ws, &rel, final_body, loser_conflict_sha, &locks)
            .map_err(|err| format!("guarded overwrite failed: {err:?}"))?;
        assert_eq!(final_res, WriteFileResult::Saved {
            new_sha256: sha256_bytes(final_body.as_bytes()),
        });
        assert_eq!(fs::read_to_string(&script_path)?, final_body);

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    proptest::proptest! {
        #[test]
        fn classify_read_file_bytes_matches_utf8_and_digest_invariants(
            bytes in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..512)
        ) {
            let expected_len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
            let res = classify_read_file_bytes(bytes.clone(), expected_len);
            match core::str::from_utf8(&bytes) {
                Ok(text) => {
                    proptest::prop_assert_eq!(res, FileReadResult::Utf8 {
                        content: text.to_owned(),
                        sha256: sha256_bytes(&bytes),
                    });
                },
                Err(_) => {
                    proptest::prop_assert_eq!(res, FileReadResult::NonEditable {
                        reason: NonEditableReason::InvalidUtf8,
                        byte_len: expected_len,
                    });
                },
            }
        }
    }
}
