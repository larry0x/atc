use {
    crate::{
        git::diff::DiffBlob,
        store::CanonicalWorkspacePath,
        workspace::ops::{DIR_NOFOLLOW_FLAGS, DIR_OPEN_FLAGS},
    },
    atc_protocol::{
        FileReadResult, MAX_EDITABLE_FILE_LEN, NonEditableReason, RelFilePath, RpcError,
        RpcErrorCode, Sha256Digest, WriteFileResult,
    },
    nix::{
        errno::Errno,
        fcntl::{OFlag, open, openat, readlinkat, renameat},
        sys::stat::{FileStat, Mode, SFlag, fstat},
        unistd::{UnlinkatFlags, unlinkat},
    },
    sha2::{Digest, Sha256},
    std::{
        collections::{HashMap, VecDeque},
        fs::{self, File},
        io::{self, ErrorKind, Read, Write},
        os::{
            fd::{AsFd, BorrowedFd, OwnedFd},
            unix::{ffi::OsStrExt, fs::PermissionsExt},
        },
        path::{Component, Path, PathBuf},
        sync::{
            Arc, Mutex, Weak,
            atomic::{AtomicBool, AtomicU64, Ordering},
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
const MAX_SYMLINK_HOPS: usize = 40;
const PRESERVED_PERM_MASK: u32 = 0o777;

static TEMP_FILE_SEQ: AtomicU64 = AtomicU64::new(0);

#[cfg(target_os = "macos")]
const fn stat_mode_to_u32(mode: u16) -> u32 {
    mode as u32
}

#[cfg(not(target_os = "macos"))]
const fn stat_mode_to_u32(mode: u32) -> u32 {
    mode
}

#[cfg(target_os = "macos")]
const fn stat_dev_to_u64(dev: i32) -> u64 {
    dev.cast_unsigned() as u64
}

#[cfg(not(target_os = "macos"))]
const fn stat_dev_to_u64(dev: u64) -> u64 {
    dev
}

/// Snapshot of POSIX inode and timestamp metadata used to detect external in-place edits or
/// atomic-rename replacements between initial SHA-256 verification and pre-commit re-verification.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FileIdentity {
    dev: u64,
    ino: u64,
    size: i64,
    mtime: i64,
    mtime_nsec: i64,
    ctime: i64,
    ctime_nsec: i64,
}

impl FileIdentity {
    fn from_stat(st: &FileStat) -> Self {
        Self {
            dev: stat_dev_to_u64(st.st_dev),
            ino: st.st_ino,
            size: st.st_size,
            mtime: st.st_mtime,
            mtime_nsec: st.st_mtime_nsec,
            ctime: st.st_ctime,
            ctime_nsec: st.st_ctime_nsec,
        }
    }
}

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
    identity: FileIdentity,
    mode_bits: u32,
    byte_len: u64,
}

/// Reads a regular file strictly inside `workspace_canon` (`docs/spec.md` Sections `5.4.4` and
/// `5.4.5`).
///
/// Guarantees:
/// - Walks every segment and symbolic-link target strictly through open directory descriptors
///   rooted at `workspace_canon` with `O_NOFOLLOW`, rejecting escaping symlinks, symlink loops,
///   directories, FIFOs, sockets, and devices with [`RpcErrorCode::InvalidPath`].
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

/// Reads bounded working-tree bytes for `ReadGitDiff` (`DiffSection::Unstaged`) strictly inside
/// `workspace_canon`, returning:
/// - `Ok(None)` if `cancelled` becomes `true` before or during reading,
/// - `Ok(Some(DiffBlob::Missing))` when `rel_path` (or an ancestor directory) does not exist on
///   disk, or was replaced by a directory/file mismatch (tracked file replaced by directory, or
///   tracked directory replaced by a non-directory file),
/// - `Ok(Some(DiffBlob::TooLarge { byte_len }))` when the file size exceeds
///   [`MAX_EDITABLE_FILE_LEN`] (`8` mebibytes), without buffering unbounded bytes,
/// - `Ok(Some(DiffBlob::Bytes(bytes)))` for bounded contained regular files **and** contained leaf
///   symbolic links (returning the raw `readlink` target bytes matching Git's `120000` symlink
///   blob representation, including dangling contained symlinks),
/// - `Err(RpcError)` (notably [`RpcErrorCode::InvalidPath`]) for escaping symbolic links, symlink
///   loops, FIFOs, sockets, or devices.
pub fn read_workspace_file_diff_blob(
    workspace_canon: &CanonicalWorkspacePath,
    rel_path: &RelFilePath,
    cancelled: &AtomicBool,
) -> Result<Option<DiffBlob>, RpcError> {
    if cancelled.load(Ordering::Acquire) {
        return Ok(None);
    }

    let root_canon = fs::canonicalize(workspace_canon.as_path())
        .map_err(|err| map_io_error(&err, "resolving workspace root directory"))?;
    if !root_canon.is_dir() {
        return Err(RpcError::new(
            RpcErrorCode::NotADirectory,
            "workspace root is not a directory",
        ));
    }

    let root_fd = open(&root_canon, DIR_OPEN_FLAGS, Mode::empty())
        .map_err(|err| map_errno(err, "opening workspace root directory"))?;
    let mut dir_stack: Vec<(String, OwnedFd)> = Vec::new();
    let mut pending: VecDeque<PendingSegment> = rel_path
        .segments()
        .map(|seg| PendingSegment::Normal(seg.to_owned()))
        .collect();
    let mut symlink_hops: usize = 0;

    while let Some(seg) = pending.pop_front() {
        if cancelled.load(Ordering::Acquire) {
            return Ok(None);
        }
        match seg {
            PendingSegment::CurDir => continue,
            PendingSegment::Parent => {
                if dir_stack.pop().is_none() {
                    return Err(RpcError::new(
                        RpcErrorCode::InvalidPath,
                        "symbolic link target escapes workspace root",
                    ));
                }
                continue;
            },
            PendingSegment::Normal(name) => {
                let is_leaf = pending.is_empty();
                let current_fd: BorrowedFd<'_> = dir_stack
                    .last()
                    .map_or_else(|| root_fd.as_fd(), |(_, fd)| fd.as_fd());

                if !is_leaf {
                    match openat(current_fd, name.as_str(), DIR_NOFOLLOW_FLAGS, Mode::empty()) {
                        Ok(child_fd) => {
                            dir_stack.push((name, child_fd));
                        },
                        Err(Errno::ENOENT) => return Ok(Some(DiffBlob::Missing)),
                        Err(Errno::ELOOP | Errno::ENOTDIR | Errno::EMLINK) => {
                            match readlinkat(current_fd, name.as_str()) {
                                Ok(raw_target) => {
                                    symlink_hops += 1;
                                    if symlink_hops > MAX_SYMLINK_HOPS {
                                        return Err(RpcError::new(
                                            RpcErrorCode::InvalidPath,
                                            "symbolic link loop in workspace path",
                                        ));
                                    }
                                    apply_symlink_target(
                                        &root_canon,
                                        &mut dir_stack,
                                        &mut pending,
                                        Path::new(&raw_target),
                                    )?;
                                },
                                Err(Errno::EINVAL | Errno::ENOENT) => {
                                    // Intermediate ancestor was deleted or replaced by a regular
                                    // file (Git directory/file replacement deletion).
                                    return Ok(Some(DiffBlob::Missing));
                                },
                                Err(err) => {
                                    return Err(map_errno(
                                        err,
                                        "reading workspace directory symbolic link",
                                    ));
                                },
                            }
                        },
                        Err(err) => {
                            return Err(map_errno(err, "opening workspace directory segment"));
                        },
                    }
                } else {
                    match openat(
                        current_fd,
                        name.as_str(),
                        FILE_OPEN_READ_FLAGS,
                        Mode::empty(),
                    ) {
                        Ok(file_fd) => {
                            return read_open_diff_file_fd(file_fd, cancelled);
                        },
                        Err(Errno::ENOENT | Errno::EISDIR) => {
                            return Ok(Some(DiffBlob::Missing));
                        },
                        Err(Errno::ELOOP | Errno::EMLINK) => {
                            // Leaf is a symbolic link: Git stores the raw `readlink` target text
                            // as its `120000` blob, not the target file's bytes. Still verify the
                            // link target stays strictly inside `workspace_canon` and is not a
                            // symlink loop before returning its target bytes.
                            let raw_target = match readlinkat(current_fd, name.as_str()) {
                                Ok(target) => target,
                                Err(Errno::ENOENT) => return Ok(Some(DiffBlob::Missing)),
                                Err(err) => {
                                    return Err(map_errno(
                                        err,
                                        "reading workspace file symbolic link",
                                    ));
                                },
                            };
                            let target_bytes = raw_target.as_os_str().as_bytes().to_vec();
                            symlink_hops += 1;
                            if symlink_hops > MAX_SYMLINK_HOPS {
                                return Err(RpcError::new(
                                    RpcErrorCode::InvalidPath,
                                    "symbolic link loop in workspace path",
                                ));
                            }
                            apply_symlink_target(
                                &root_canon,
                                &mut dir_stack,
                                &mut pending,
                                Path::new(&raw_target),
                            )?;
                            verify_remaining_segments_contained(
                                &root_canon,
                                &root_fd,
                                dir_stack,
                                pending,
                                symlink_hops,
                            )?;
                            let byte_len = u64::try_from(target_bytes.len()).unwrap_or(u64::MAX);
                            if byte_len > MAX_EDITABLE_FILE_LEN {
                                return Ok(Some(DiffBlob::TooLarge { byte_len }));
                            }
                            return Ok(Some(DiffBlob::Bytes(target_bytes)));
                        },
                        Err(err) => {
                            return Err(map_leaf_open_errno(err, "opening workspace file"));
                        },
                    }
                }
            },
        }
    }

    Ok(Some(DiffBlob::Missing))
}

fn read_open_diff_file_fd(
    file_fd: OwnedFd,
    cancelled: &AtomicBool,
) -> Result<Option<DiffBlob>, RpcError> {
    let st = fstat(&file_fd).map_err(|err| map_errno(err, "inspecting workspace file metadata"))?;
    let file_type = SFlag::from_bits_truncate(st.st_mode) & SFlag::S_IFMT;
    if file_type == SFlag::S_IFDIR {
        // Tracked file was replaced on disk by a directory (Git lists the file as deleted).
        return Ok(Some(DiffBlob::Missing));
    }
    if file_type != SFlag::S_IFREG {
        return Err(RpcError::new(
            RpcErrorCode::InvalidPath,
            "workspace path is not a regular file",
        ));
    }

    let byte_len = u64::try_from(st.st_size).map_err(|_| {
        RpcError::new(
            RpcErrorCode::IoError,
            "workspace file reported negative size",
        )
    })?;
    if byte_len > MAX_EDITABLE_FILE_LEN {
        return Ok(Some(DiffBlob::TooLarge { byte_len }));
    }

    let mut file = File::from(file_fd);
    let initial_cap = usize::try_from(byte_len).unwrap_or(0);
    let mut bytes = Vec::with_capacity(initial_cap);
    let mut chunk = [0u8; STREAM_HASH_CHUNK_LEN];
    let max_read = usize::try_from(MAX_EDITABLE_FILE_LEN).unwrap_or(usize::MAX);

    loop {
        if cancelled.load(Ordering::Acquire) {
            return Ok(None);
        }
        let read_len = file
            .read(&mut chunk)
            .map_err(|err| map_io_error(&err, "reading workspace file for diff"))?;
        if read_len == 0 {
            break;
        }
        if bytes.len().saturating_add(read_len) > max_read {
            let reported = file
                .metadata()
                .map(|meta| meta.len())
                .unwrap_or_else(|_| {
                    u64::try_from(bytes.len().saturating_add(read_len)).unwrap_or(u64::MAX)
                })
                .max(MAX_EDITABLE_FILE_LEN.saturating_add(1));
            return Ok(Some(DiffBlob::TooLarge { byte_len: reported }));
        }
        bytes.extend_from_slice(&chunk[..read_len]);
    }

    Ok(Some(DiffBlob::Bytes(bytes)))
}

/// Verifies that `rel_path` does not traverse any symbolic link escaping `workspace_canon` (nor a
/// symlink loop) on disk, while tolerating missing files/ancestors and directory/file replacements
/// needed for `DiffSection::Staged` diffs of deleted or replaced paths.
pub fn verify_workspace_path_no_escaping_symlink(
    workspace_canon: &CanonicalWorkspacePath,
    rel_path: &RelFilePath,
) -> Result<(), RpcError> {
    let root_canon = fs::canonicalize(workspace_canon.as_path())
        .map_err(|err| map_io_error(&err, "resolving workspace root directory"))?;
    if !root_canon.is_dir() {
        return Err(RpcError::new(
            RpcErrorCode::NotADirectory,
            "workspace root is not a directory",
        ));
    }

    let root_fd = open(&root_canon, DIR_OPEN_FLAGS, Mode::empty())
        .map_err(|err| map_errno(err, "opening workspace root directory"))?;
    let pending: VecDeque<PendingSegment> = rel_path
        .segments()
        .map(|seg| PendingSegment::Normal(seg.to_owned()))
        .collect();
    verify_remaining_segments_contained(&root_canon, &root_fd, Vec::new(), pending, 0)
}

fn verify_remaining_segments_contained(
    root_canon: &Path,
    root_fd: &OwnedFd,
    mut dir_stack: Vec<(String, OwnedFd)>,
    mut pending: VecDeque<PendingSegment>,
    mut symlink_hops: usize,
) -> Result<(), RpcError> {
    while let Some(seg) = pending.pop_front() {
        match seg {
            PendingSegment::CurDir => continue,
            PendingSegment::Parent => {
                if dir_stack.pop().is_none() {
                    return Err(RpcError::new(
                        RpcErrorCode::InvalidPath,
                        "symbolic link target escapes workspace root",
                    ));
                }
                continue;
            },
            PendingSegment::Normal(name) => {
                let is_leaf = pending.is_empty();
                let current_fd: BorrowedFd<'_> = dir_stack
                    .last()
                    .map_or_else(|| root_fd.as_fd(), |(_, fd)| fd.as_fd());

                if !is_leaf {
                    match openat(current_fd, name.as_str(), DIR_NOFOLLOW_FLAGS, Mode::empty()) {
                        Ok(child_fd) => {
                            dir_stack.push((name, child_fd));
                        },
                        Err(Errno::ENOENT) => {
                            return verify_dangling_tail_depth(
                                dir_stack.len().saturating_add(1),
                                &pending,
                            );
                        },
                        Err(Errno::ELOOP | Errno::ENOTDIR | Errno::EMLINK) => {
                            match readlinkat(current_fd, name.as_str()) {
                                Ok(raw_target) => {
                                    symlink_hops += 1;
                                    if symlink_hops > MAX_SYMLINK_HOPS {
                                        return Err(RpcError::new(
                                            RpcErrorCode::InvalidPath,
                                            "symbolic link loop in workspace path",
                                        ));
                                    }
                                    apply_symlink_target(
                                        root_canon,
                                        &mut dir_stack,
                                        &mut pending,
                                        Path::new(&raw_target),
                                    )?;
                                },
                                Err(Errno::EINVAL) => return Ok(()),
                                Err(Errno::ENOENT) => {
                                    return verify_dangling_tail_depth(
                                        dir_stack.len().saturating_add(1),
                                        &pending,
                                    );
                                },
                                Err(err) => {
                                    return Err(map_errno(
                                        err,
                                        "reading workspace directory symbolic link",
                                    ));
                                },
                            }
                        },
                        Err(err) => {
                            return Err(map_errno(err, "opening workspace directory segment"));
                        },
                    }
                } else {
                    match readlinkat(current_fd, name.as_str()) {
                        Ok(raw_target) => {
                            symlink_hops += 1;
                            if symlink_hops > MAX_SYMLINK_HOPS {
                                return Err(RpcError::new(
                                    RpcErrorCode::InvalidPath,
                                    "symbolic link loop in workspace path",
                                ));
                            }
                            apply_symlink_target(
                                root_canon,
                                &mut dir_stack,
                                &mut pending,
                                Path::new(&raw_target),
                            )?;
                        },
                        Err(Errno::EINVAL | Errno::ENOENT) => return Ok(()),
                        Err(err) => {
                            return Err(map_errno(err, "inspecting workspace path symbolic link"));
                        },
                    }
                }
            },
        }
    }

    Ok(())
}

/// Rejects dangling symbolic-link tails whose `..` segments would climb above the workspace root
/// (for example `nonexistent/../../outside`).
fn verify_dangling_tail_depth(
    mut depth: usize,
    pending: &VecDeque<PendingSegment>,
) -> Result<(), RpcError> {
    for seg in pending {
        match seg {
            PendingSegment::CurDir => {},
            PendingSegment::Normal(_) => depth = depth.saturating_add(1),
            PendingSegment::Parent => {
                depth = depth.checked_sub(1).ok_or_else(|| {
                    RpcError::new(
                        RpcErrorCode::InvalidPath,
                        "symbolic link target escapes workspace root",
                    )
                })?;
            },
        }
    }
    Ok(())
}

/// Atomically writes `content` to a workspace-contained regular file iff its current on-disk
/// SHA-256 digest equals `expected_sha256` (`docs/spec.md` Sections `5.4.4` and `5.4.5`).
///
/// Guarantees:
/// - Rejects payloads larger than `MAX_EDITABLE_FILE_LEN` prior to touching disk.
/// - Serializes concurrent `atcd` `WriteFile` operations on the same canonical file via `locks`.
/// - Resolves every directory and symlink strictly through pinned workspace directory descriptors
///   (`O_NOFOLLOW`), preventing concurrent ancestor-to-symlink swaps from escaping the workspace.
/// - Streams on-disk bytes through SHA-256 in fixed `64`-KiB chunks under the lock so even large
///   externally modified files return [`WriteFileResult::Conflict`] without touching disk.
/// - Stages, `fchmod`-preserves (`0o777`), and `sync_all`-flushes a sibling temporary file
///   (`O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC`), then re-verifies destination inode/metadata
///   and SHA-256 right before `renameat(2)`, returning [`WriteFileResult::Conflict`] (and unlinking
///   the temporary file) if an external writer modified or replaced the target during staging.
/// - **Residual POSIX limit**: standard POSIX `renameat(2)` does not perform an atomic kernel
///   compare-and-swap on the destination inode or content digest. While pre-commit re-verification
///   eliminates the entire slow write-and-`sync_all` window and `FileWriteLocks` strictly
///   linearizes all `atcd` saves, an uncoordinated external process writing in the microsecond
///   window between the final re-check and `renameat(2)` cannot be prevented by POSIX alone.
pub fn write_workspace_file(
    workspace_canon: &CanonicalWorkspacePath,
    rel_path: &RelFilePath,
    content: &str,
    expected_sha256: Sha256Digest,
    locks: &FileWriteLocks,
) -> Result<WriteFileResult, RpcError> {
    write_workspace_file_with_hook(
        workspace_canon,
        rel_path,
        content,
        expected_sha256,
        locks,
        || {},
    )
}

fn write_workspace_file_with_hook(
    workspace_canon: &CanonicalWorkspacePath,
    rel_path: &RelFilePath,
    content: &str,
    expected_sha256: Sha256Digest,
    locks: &FileWriteLocks,
    mut before_commit_hook: impl FnMut(),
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

            let initial_identity = resolved.identity;
            let preserved_mode = resolved.mode_bits & PRESERVED_PERM_MASK;
            let current_sha256 = hash_open_file(resolved.file_fd)?;
            if let Err(conflict) = check_expected_sha256(current_sha256, expected_sha256) {
                return Ok(Some(conflict));
            }

            let staged =
                stage_temp_file(&resolved.parent_dir_fd, content.as_bytes(), preserved_mode)?;

            before_commit_hook();

            // Re-check destination immediately before `renameat(2)` (after slow disk writes and
            // `sync_all` have finished) so external edits or atomic-rename replacements are
            // detected as conflicts rather than silently overwritten.
            if let Some(conflict) = recheck_target_before_commit(
                &resolved.parent_dir_fd,
                &resolved.file_name,
                initial_identity,
                expected_sha256,
            )? {
                return Ok(Some(conflict));
            }

            staged.commit_over(&resolved.file_name)?;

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

fn recheck_target_before_commit(
    parent_dir_fd: &OwnedFd,
    target_file_name: &str,
    initial_identity: FileIdentity,
    expected_sha256: Sha256Digest,
) -> Result<Option<WriteFileResult>, RpcError> {
    let rechecked_fd = openat(
        parent_dir_fd,
        target_file_name,
        FILE_OPEN_READ_FLAGS,
        Mode::empty(),
    )
    .map_err(|err| map_leaf_open_errno(err, "re-verifying target file before commit"))?;

    let st = fstat(&rechecked_fd)
        .map_err(|err| map_errno(err, "re-checking target metadata before commit"))?;
    let file_type = SFlag::from_bits_truncate(st.st_mode) & SFlag::S_IFMT;
    if file_type != SFlag::S_IFREG {
        return Err(RpcError::new(
            RpcErrorCode::InvalidPath,
            "target file was replaced by a non-regular file before commit",
        ));
    }

    let current_identity = FileIdentity::from_stat(&st);
    if current_identity != initial_identity {
        let current_sha256 = hash_open_file(rechecked_fd)?;
        if let Err(conflict) = check_expected_sha256(current_sha256, expected_sha256) {
            return Ok(Some(conflict));
        }
    }
    Ok(None)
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

struct StagedTempFile<'a> {
    parent_dir_fd: &'a OwnedFd,
    tmp_name: String,
    armed: bool,
}

impl<'a> StagedTempFile<'a> {
    fn commit_over(mut self, target_file_name: &str) -> Result<(), RpcError> {
        renameat(
            self.parent_dir_fd,
            self.tmp_name.as_str(),
            self.parent_dir_fd,
            target_file_name,
        )
        .map_err(|err| map_errno(err, "atomically renaming WriteFile temporary file"))?;
        self.armed = false;
        Ok(())
    }
}

impl Drop for StagedTempFile<'_> {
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

fn stage_temp_file<'a>(
    parent_dir_fd: &'a OwnedFd,
    bytes: &[u8],
    preserved_mode: u32,
) -> Result<StagedTempFile<'a>, RpcError> {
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

    let staged = StagedTempFile {
        parent_dir_fd,
        tmp_name,
        armed: true,
    };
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

    Ok(staged)
}

#[derive(Debug, PartialEq, Eq)]
enum PendingSegment {
    CurDir,
    Parent,
    Normal(String),
}

/// Resolves `rel_path` strictly inside `workspace_canon` using `openat(..., O_NOFOLLOW)` and
/// `readlinkat` from a single pinned workspace root descriptor (`RESOLVE_IN_ROOT` semantics),
/// never reopening checked absolute paths by name and applying `..` strictly after resolving
/// preceding directory and symbolic-link segments.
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

    let root_fd = open(&root_canon, DIR_OPEN_FLAGS, Mode::empty())
        .map_err(|err| map_errno(err, "opening workspace root directory"))?;
    let mut dir_stack: Vec<(String, OwnedFd)> = Vec::new();
    let mut pending: VecDeque<PendingSegment> = rel_path
        .segments()
        .map(|seg| PendingSegment::Normal(seg.to_owned()))
        .collect();
    let mut symlink_hops: usize = 0;

    while let Some(seg) = pending.pop_front() {
        match seg {
            PendingSegment::CurDir => continue,
            PendingSegment::Parent => {
                if dir_stack.pop().is_none() {
                    return Err(RpcError::new(
                        RpcErrorCode::InvalidPath,
                        "symbolic link target escapes workspace root",
                    ));
                }
                continue;
            },
            PendingSegment::Normal(name) => {
                let is_leaf = pending.is_empty();
                let current_fd: BorrowedFd<'_> = dir_stack
                    .last()
                    .map_or_else(|| root_fd.as_fd(), |(_, fd)| fd.as_fd());

                if !is_leaf {
                    match openat(current_fd, name.as_str(), DIR_NOFOLLOW_FLAGS, Mode::empty()) {
                        Ok(child_fd) => {
                            dir_stack.push((name, child_fd));
                        },
                        Err(Errno::ENOENT) => {
                            return Err(RpcError::new(
                                RpcErrorCode::NotFound,
                                "parent directory in workspace path does not exist",
                            ));
                        },
                        Err(Errno::ELOOP | Errno::ENOTDIR | Errno::EMLINK) => {
                            match readlinkat(current_fd, name.as_str()) {
                                Ok(raw_target) => {
                                    symlink_hops += 1;
                                    if symlink_hops > MAX_SYMLINK_HOPS {
                                        return Err(RpcError::new(
                                            RpcErrorCode::InvalidPath,
                                            "symbolic link loop in workspace path",
                                        ));
                                    }
                                    apply_symlink_target(
                                        &root_canon,
                                        &mut dir_stack,
                                        &mut pending,
                                        Path::new(&raw_target),
                                    )?;
                                },
                                Err(Errno::EINVAL) => {
                                    return Err(RpcError::new(
                                        RpcErrorCode::NotADirectory,
                                        "intermediate workspace path component is not a directory",
                                    ));
                                },
                                Err(Errno::ENOENT) => {
                                    return Err(RpcError::new(
                                        RpcErrorCode::NotFound,
                                        "parent directory in workspace path does not exist",
                                    ));
                                },
                                Err(err) => {
                                    return Err(map_errno(
                                        err,
                                        "reading workspace directory symbolic link",
                                    ));
                                },
                            }
                        },
                        Err(err) => {
                            return Err(map_errno(err, "opening workspace directory segment"));
                        },
                    }
                } else {
                    match openat(
                        current_fd,
                        name.as_str(),
                        FILE_OPEN_READ_FLAGS,
                        Mode::empty(),
                    ) {
                        Ok(file_fd) => {
                            let mut canonical_path = root_canon.clone();
                            for (dir_name, _) in &dir_stack {
                                canonical_path.push(dir_name);
                            }
                            canonical_path.push(&name);
                            let parent_dir_fd = dir_stack.pop().map_or(root_fd, |(_, fd)| fd);
                            return verify_regular_file(
                                parent_dir_fd,
                                name,
                                canonical_path,
                                file_fd,
                            );
                        },
                        Err(Errno::ENOENT) => {
                            return Err(RpcError::new(
                                RpcErrorCode::NotFound,
                                "workspace file does not exist",
                            ));
                        },
                        Err(Errno::ELOOP | Errno::EMLINK) => {
                            match readlinkat(current_fd, name.as_str()) {
                                Ok(raw_target) => {
                                    symlink_hops += 1;
                                    if symlink_hops > MAX_SYMLINK_HOPS {
                                        return Err(RpcError::new(
                                            RpcErrorCode::InvalidPath,
                                            "symbolic link loop in workspace path",
                                        ));
                                    }
                                    apply_symlink_target(
                                        &root_canon,
                                        &mut dir_stack,
                                        &mut pending,
                                        Path::new(&raw_target),
                                    )?;
                                },
                                Err(Errno::ENOENT) => {
                                    return Err(RpcError::new(
                                        RpcErrorCode::NotFound,
                                        "workspace file does not exist",
                                    ));
                                },
                                Err(err) => {
                                    return Err(map_errno(
                                        err,
                                        "reading workspace file symbolic link",
                                    ));
                                },
                            }
                        },
                        Err(err) => return Err(map_leaf_open_errno(err, "opening workspace file")),
                    }
                }
            },
        }
    }

    Err(RpcError::new(
        RpcErrorCode::InvalidPath,
        "workspace path resolved to a directory, not a regular file",
    ))
}

/// Prepends symbolic-link target components onto `pending` without lexically collapsing `name/..`,
/// so `..` always applies only after preceding directory and symbolic-link segments are resolved:
/// - Relative targets keep `dir_stack` intact and prepend all `CurDir`, `Parent`, and `Normal`
///   segments onto `pending`.
/// - Absolute targets strip the workspace root prefix (checking solely prefixes prior to any `..`
///   component, including OS-level aliases such as `/tmp` -> `/private/tmp`), clear `dir_stack`
///   back to `root_fd`, and prepend the remaining segments (including `..`) onto `pending`.
fn apply_symlink_target(
    root_canon: &Path,
    dir_stack: &mut Vec<(String, OwnedFd)>,
    pending: &mut VecDeque<PendingSegment>,
    raw_target: &Path,
) -> Result<(), RpcError> {
    let raw_str = raw_target.to_str().ok_or_else(|| {
        RpcError::new(
            RpcErrorCode::InvalidPath,
            "symbolic link target is not valid UTF-8",
        )
    })?;

    let to_prepend = if raw_str.starts_with('/') {
        let segments = strip_workspace_root_from_absolute_target(root_canon, raw_str)?;
        dir_stack.clear();
        segments
    } else {
        parse_relative_symlink_segments(raw_str)
    };

    for seg in to_prepend.into_iter().rev() {
        pending.push_front(seg);
    }
    Ok(())
}

/// Parses a relative symlink target string into ordered [`PendingSegment`] entries without
/// collapsing `name/..` or stripping trailing `/` or `/.` directory indicators.
fn parse_relative_symlink_segments(raw: &str) -> Vec<PendingSegment> {
    let mut segments = Vec::new();
    for part in raw.split('/') {
        match part {
            "" => {},
            "." => segments.push(PendingSegment::CurDir),
            ".." => segments.push(PendingSegment::Parent),
            name => segments.push(PendingSegment::Normal(name.to_owned())),
        }
    }
    if raw.ends_with('/') {
        segments.push(PendingSegment::CurDir);
    }
    segments
}

/// Strips the workspace root prefix from an absolute symlink target without lexically collapsing
/// `..` inside the workspace, preserving all trailing `CurDir`, `Parent`, and `Normal` segments
/// for ordered `openat`/`readlinkat` traversal.
fn strip_workspace_root_from_absolute_target(
    root_canon: &Path,
    raw_target: &str,
) -> Result<Vec<PendingSegment>, RpcError> {
    let raw_parts: Vec<&str> = raw_target
        .split('/')
        .filter(|part| !part.is_empty())
        .collect();
    let root_parts: Vec<&str> = root_canon
        .components()
        .filter_map(|comp| match comp {
            Component::Normal(part) => part.to_str(),
            _ => None,
        })
        .collect();

    // Fast path: direct prefix match against `root_canon` components (zero filesystem calls).
    let tail_start =
        if raw_parts.len() >= root_parts.len() && raw_parts[..root_parts.len()] == root_parts[..] {
            Some(root_parts.len())
        } else {
            // Fallback for OS-level symlinked ancestor prefixes above the workspace root (such as
            // `/tmp` -> `/private/tmp` on macOS): scan prefixes strictly before any `..` segment and
            // stop immediately at the first prefix whose canonical path equals `root_canon`.
            let mut prefix = PathBuf::from("/");
            let mut matched_idx = None;
            for (idx, &part) in raw_parts.iter().enumerate() {
                if part == ".." {
                    break;
                }
                if part == "." {
                    continue;
                }
                prefix.push(part);
                if let Ok(canon) = fs::canonicalize(&prefix)
                    && canon == root_canon
                {
                    matched_idx = Some(idx + 1);
                    break;
                }
            }
            matched_idx
        };

    let Some(start) = tail_start else {
        return Err(RpcError::new(
            RpcErrorCode::InvalidPath,
            "symbolic link resolves outside workspace root",
        ));
    };

    let mut segments = Vec::with_capacity(raw_parts.len().saturating_sub(start) + 1);
    for &part in &raw_parts[start..] {
        match part {
            "." => segments.push(PendingSegment::CurDir),
            ".." => segments.push(PendingSegment::Parent),
            name => segments.push(PendingSegment::Normal(name.to_owned())),
        }
    }
    if raw_target.ends_with('/') {
        segments.push(PendingSegment::CurDir);
    }
    Ok(segments)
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

    let mode_bits = stat_mode_to_u32(st.st_mode);
    let byte_len = u64::try_from(st.st_size).unwrap_or(0);
    let identity = FileIdentity::from_stat(&st);
    Ok(ResolvedWorkspaceFile {
        parent_dir_fd,
        file_name,
        canonical_path,
        file_fd,
        identity,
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
        fs::create_dir_all(ws_dir.join("src/nested"))?;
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

        // 4. In-workspace absolute and relative symlinks (including parent-dir symlinks) succeed;
        //    escaping symlinks, relative `..` escapes, dangling-outside, and loops fail `InvalidPath`.
        symlink(ws_dir.join("src/lib.rs"), ws_dir.join("alias.rs"))?;
        symlink("../lib.rs", ws_dir.join("src/nested/rel_alias.rs"))?;
        symlink("src", ws_dir.join("src_link"))?;
        for valid_link in ["alias.rs", "src/nested/rel_alias.rs", "src_link/lib.rs"] {
            let read_alias = read_workspace_file(&ws, &RelFilePath::try_new(valid_link)?)
                .map_err(|err| format!("read {valid_link} failed: {err:?}"))?;
            assert_eq!(read_alias, read_ok);
        }

        fs::write(outside.join("secret.txt"), "secret")?;
        symlink(outside.join("secret.txt"), ws_dir.join("escape.txt"))?;
        symlink("../outside/secret.txt", ws_dir.join("rel_escape.txt"))?;
        symlink(&outside, ws_dir.join("escape_dir"))?;
        symlink(outside.join("missing"), ws_dir.join("dangling_out"))?;
        symlink(ws_dir.join("missing_in"), ws_dir.join("dangling_in"))?;
        symlink(ws_dir.join("loop_b"), ws_dir.join("loop_a"))?;
        symlink(ws_dir.join("loop_a"), ws_dir.join("loop_b"))?;
        symlink("..", ws_dir.join("src/root_link"))?;

        for bad in [
            "escape.txt",
            "rel_escape.txt",
            "escape_dir/secret.txt",
            "dangling_out",
            "loop_a",
            "src/root_link",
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

    #[test]
    fn write_file_detects_external_modification_and_replacement_during_staging()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = make_test_root("ext-race")?;
        let ws_dir = root.join("ws");
        fs::create_dir_all(&ws_dir)?;
        let ws = canonical_ws(&ws_dir)?;
        let locks = FileWriteLocks::default();
        let target_path = ws_dir.join("doc.txt");
        let rel = RelFilePath::try_new("doc.txt")?;

        // Case 1: external atomic-rename replacement occurs after temp file staging + `sync_all`.
        fs::write(&target_path, "v1")?;
        let v1_sha = sha256_bytes(b"v1");
        let ext_replaced_body = "external atomic rename save";
        let ext_replaced_sha = sha256_bytes(ext_replaced_body.as_bytes());
        let res_rename =
            write_workspace_file_with_hook(&ws, &rel, "daemon stale save", v1_sha, &locks, || {
                let ext_tmp = ws_dir.join(".external.tmp");
                let _ = fs::write(&ext_tmp, ext_replaced_body);
                let _ = fs::rename(&ext_tmp, &target_path);
            })
            .map_err(|err| format!("unexpected error on external replace: {err:?}"))?;
        assert_eq!(res_rename, WriteFileResult::Conflict {
            current_sha256: ext_replaced_sha,
        });
        assert_eq!(fs::read_to_string(&target_path)?, ext_replaced_body);

        // Case 2: external in-place edit (same inode, different size/mtime) occurs during staging.
        let ext_inplace_body = "external in-place edit with new length";
        let ext_inplace_sha = sha256_bytes(ext_inplace_body.as_bytes());
        let res_inplace = write_workspace_file_with_hook(
            &ws,
            &rel,
            "daemon stale save 2",
            ext_replaced_sha,
            &locks,
            || {
                let _ = fs::write(&target_path, ext_inplace_body);
            },
        )
        .map_err(|err| format!("unexpected error on external in-place edit: {err:?}"))?;
        assert_eq!(res_inplace, WriteFileResult::Conflict {
            current_sha256: ext_inplace_sha,
        });
        assert_eq!(fs::read_to_string(&target_path)?, ext_inplace_body);

        // Zero leftover temporary files after aborted commits.
        for entry in fs::read_dir(&ws_dir)? {
            let name = entry?.file_name();
            assert!(
                !name.to_string_lossy().starts_with(".atc-write-"),
                "found leftover temp file {name:?}"
            );
        }

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn symlink_parent_traversal_resolves_preceding_symlink_before_applying_dotdot()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = make_test_root("sym-dotdot")?;
        let ws_dir = root.join("ws");
        let outside = root.join("outside");
        fs::create_dir_all(ws_dir.join("dir/sub"))?;
        fs::create_dir_all(&outside)?;
        let ws = canonical_ws(&ws_dir)?;
        let locks = FileWriteLocks::default();

        // Both root-level `doc.txt` and `dir/doc.txt` exist; `b -> dir/sub`,
        // `rel_alias -> b/../doc.txt`, and `abs_alias -> <ws>/b/../doc.txt`.
        fs::write(ws_dir.join("doc.txt"), "ROOT_DOC")?;
        fs::write(ws_dir.join("dir/doc.txt"), "DIR_DOC_V1")?;
        fs::write(outside.join("secret.txt"), "OUTSIDE")?;
        symlink("dir/sub", ws_dir.join("b"))?;
        symlink("b/../doc.txt", ws_dir.join("rel_alias"))?;
        symlink(
            format!("{}/b/../doc.txt", ws_dir.display()),
            ws_dir.join("abs_alias"),
        )?;
        symlink("b/../../../outside/secret.txt", ws_dir.join("escape_via_b"))?;
        symlink("doc.txt/../doc.txt", ws_dir.join("file_dotdot"))?;
        symlink("dir/doc.txt/.", ws_dir.join("file_trailing_dot"))?;
        symlink("dir/doc.txt/", ws_dir.join("file_trailing_slash"))?;

        // 1. Both relative and absolute `b/../doc.txt` must read `dir/doc.txt`, never root `doc.txt`.
        let dir_v1_sha = sha256_bytes(b"DIR_DOC_V1");
        for alias in ["rel_alias", "abs_alias"] {
            let read = read_workspace_file(&ws, &RelFilePath::try_new(alias)?)
                .map_err(|err| format!("read {alias} failed: {err:?}"))?;
            assert_eq!(read, FileReadResult::Utf8 {
                content: "DIR_DOC_V1".to_owned(),
                sha256: dir_v1_sha,
            });
        }

        // 2. Saving via `rel_alias` updates `dir/doc.txt` and leaves root `doc.txt` untouched.
        let save_rel = write_workspace_file(
            &ws,
            &RelFilePath::try_new("rel_alias")?,
            "DIR_DOC_V2",
            dir_v1_sha,
            &locks,
        )
        .map_err(|err| format!("write via rel_alias failed: {err:?}"))?;
        let dir_v2_sha = sha256_bytes(b"DIR_DOC_V2");
        assert_eq!(save_rel, WriteFileResult::Saved {
            new_sha256: dir_v2_sha,
        });
        assert_eq!(
            fs::read_to_string(ws_dir.join("dir/doc.txt"))?,
            "DIR_DOC_V2"
        );
        assert_eq!(fs::read_to_string(ws_dir.join("doc.txt"))?, "ROOT_DOC");

        // 3. Saving via `abs_alias` updates `dir/doc.txt` again and leaves root `doc.txt` untouched.
        let save_abs = write_workspace_file(
            &ws,
            &RelFilePath::try_new("abs_alias")?,
            "DIR_DOC_V3",
            dir_v2_sha,
            &locks,
        )
        .map_err(|err| format!("write via abs_alias failed: {err:?}"))?;
        assert_eq!(save_abs, WriteFileResult::Saved {
            new_sha256: sha256_bytes(b"DIR_DOC_V3"),
        });
        assert_eq!(
            fs::read_to_string(ws_dir.join("dir/doc.txt"))?,
            "DIR_DOC_V3"
        );
        assert_eq!(fs::read_to_string(ws_dir.join("doc.txt"))?, "ROOT_DOC");

        // 4. Escaping past workspace root after expanding `b` fails with `InvalidPath`;
        //    traversing `..`, `.`, or `/` through a regular file fails with `NotADirectory`.
        let err_escape = read_workspace_file(&ws, &RelFilePath::try_new("escape_via_b")?)
            .expect_err("escape_via_b must fail InvalidPath");
        assert_eq!(err_escape.code, RpcErrorCode::InvalidPath);

        for non_dir in ["file_dotdot", "file_trailing_dot", "file_trailing_slash"] {
            let err = read_workspace_file(&ws, &RelFilePath::try_new(non_dir)?)
                .expect_err(&format!("{non_dir} must fail NotADirectory"));
            assert_eq!(err.code, RpcErrorCode::NotADirectory);
        }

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
