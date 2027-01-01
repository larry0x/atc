use {
    crate::error::DaemonError,
    std::{
        fs::{self, File, OpenOptions},
        io::{Read, Seek, SeekFrom, Write},
        os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
        path::{Path, PathBuf},
    },
};

/// Fixed 8-byte ASCII magic identifying a `RingLog` segment file (`docs/spec.md` Section `3.3`).
pub const SEGMENT_MAGIC: [u8; 8] = *b"ATCRING1";

/// Fixed header byte length $H_{\text{seg}} = 24$ of each segment file (`a.log`, `b.log`).
pub const SEGMENT_HEADER_LEN: usize = 24;

/// Maximum payload byte capacity $S_{\text{seg}} = 4{,}194{,}304$ (`4` mebibytes) of a single segment file.
pub const MAX_SEGMENT_PAYLOAD_LEN: usize = 4_194_304;

/// Maximum on-disk byte size $S_{\text{seg}} + H_{\text{seg}} = 4{,}194{,}328$ of a single segment file.
pub const MAX_SEGMENT_FILE_LEN: u64 = (SEGMENT_HEADER_LEN + MAX_SEGMENT_PAYLOAD_LEN) as u64;

/// Hard upper bound $2(S_{\text{seg}} + H_{\text{seg}}) = 8{,}388{,}656$ bytes consumed on disk by one Terminal tab.
pub const MAX_TAB_SCROLLBACK_DISK_BYTES: u64 = 2 * MAX_SEGMENT_FILE_LEN;

const PRIVATE_DIR_MODE: u32 = 0o700;
const PRIVATE_FILE_MODE: u32 = 0o600;
const CONCURRENT_READ_RETRIES: usize = 16;

/// Identifies one of the two alternating segment files (`a.log` or `b.log`) inside `scrollback/<tab_id>/`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SegmentSlot {
    A,
    B,
}

impl SegmentSlot {
    pub const fn file_name(self) -> &'static str {
        match self {
            Self::A => "a.log",
            Self::B => "b.log",
        }
    }

    pub const fn tmp_file_name(self) -> &'static str {
        match self {
            Self::A => "a.log.tmp",
            Self::B => "b.log.tmp",
        }
    }

    pub const fn other(self) -> Self {
        match self {
            Self::A => Self::B,
            Self::B => Self::A,
        }
    }
}

/// Fixed 24-byte header recorded at offset `0` of every valid `RingLog` segment file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SegmentHeader {
    pub generation: u64,
    pub base_offset: u64,
}

impl SegmentHeader {
    /// Encodes `(SEGMENT_MAGIC, generation_le, base_offset_le)` into `24` bytes.
    pub const fn encode(self) -> [u8; SEGMENT_HEADER_LEN] {
        let mut out = [0_u8; SEGMENT_HEADER_LEN];
        let gen_bytes = self.generation.to_le_bytes();
        let off_bytes = self.base_offset.to_le_bytes();

        let mut i = 0;
        while i < 8 {
            out[i] = SEGMENT_MAGIC[i];
            out[8 + i] = gen_bytes[i];
            out[16 + i] = off_bytes[i];
            i += 1;
        }
        out
    }

    /// Decodes a `24`-byte header buffer, returning `None` if bytes `0..8` do not equal `ATCRING1`.
    pub fn decode(raw: &[u8; SEGMENT_HEADER_LEN]) -> Option<Self> {
        if raw[0..8] != SEGMENT_MAGIC {
            return None;
        }
        let mut gen_bytes = [0_u8; 8];
        gen_bytes.copy_from_slice(&raw[8..16]);
        let mut off_bytes = [0_u8; 8];
        off_bytes.copy_from_slice(&raw[16..24]);

        Some(Self {
            generation: u64::from_le_bytes(gen_bytes),
            base_offset: u64::from_le_bytes(off_bytes),
        })
    }
}

/// Contiguous historical PTY output window retained on disk across `a.log` and `b.log`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetainedScrollback {
    /// Stream byte offset of `bytes[0]` (equals `end_offset` when `bytes.is_empty()`).
    pub start_offset: u64,
    /// Exclusive stream byte offset after the last byte in `bytes` (`start_offset + bytes.len() as u64`).
    pub end_offset: u64,
    /// Raw PTY payload bytes in exact chronological stream order.
    pub bytes: Vec<u8>,
}

/// Crash-tolerant two-segment circular disk scrollback log (`scrollback/<tab_id>/{a.log,b.log}`).
pub struct RingLog {
    dir: PathBuf,
    max_segment_payload_len: usize,
    active_slot: SegmentSlot,
    active_file: File,
    active_header: SegmentHeader,
    active_payload_len: usize,
    older_range: Option<(SegmentSlot, u64, u64)>,
}

impl RingLog {
    /// Opens or recovers the two-segment `RingLog` in `dir` with default `4`-MiB segment capacity ($S_{\text{seg}}$).
    pub fn open(dir: &Path) -> Result<Self, DaemonError> {
        Self::open_with_max_payload(dir, MAX_SEGMENT_PAYLOAD_LEN)
    }

    /// Opens or recovers a `RingLog` with custom `max_segment_payload_len` ($1 \le S \le S_{\text{seg}}$).
    pub fn open_with_max_payload(
        dir: &Path,
        max_segment_payload_len: usize,
    ) -> Result<Self, DaemonError> {
        if max_segment_payload_len == 0 || max_segment_payload_len > MAX_SEGMENT_PAYLOAD_LEN {
            return Err(DaemonError::InvalidConfig {
                reason: format!(
                    "RingLog max_segment_payload_len {max_segment_payload_len} must lie in 1..={MAX_SEGMENT_PAYLOAD_LEN}"
                ),
            });
        }

        ensure_private_scrollback_dir(dir)?;

        // Clean any leftover atomic-rotation temporary files from an earlier crash.
        for slot in [SegmentSlot::A, SegmentSlot::B] {
            let tmp_path = dir.join(slot.tmp_file_name());
            reject_symlink_segment(&tmp_path)?;
            remove_file_if_exists(&tmp_path)?;
        }

        let path_a = dir.join(SegmentSlot::A.file_name());
        let path_b = dir.join(SegmentSlot::B.file_name());

        let inspected_a = inspect_segment_for_recovery(&path_a, max_segment_payload_len)?;
        let inspected_b = inspect_segment_for_recovery(&path_b, max_segment_payload_len)?;

        match (inspected_a, inspected_b) {
            (
                RecoveredSegment::Invalid { existed: ex_a },
                RecoveredSegment::Invalid { existed: ex_b },
            ) => {
                if ex_a {
                    remove_file_if_exists(&path_a)?;
                }
                if ex_b {
                    remove_file_if_exists(&path_b)?;
                }
                let header = SegmentHeader {
                    generation: 0,
                    base_offset: 0,
                };
                let file = create_or_reset_segment(&path_a, header)?;
                Ok(Self {
                    dir: dir.to_path_buf(),
                    max_segment_payload_len,
                    active_slot: SegmentSlot::A,
                    active_file: file,
                    active_header: header,
                    active_payload_len: 0,
                    older_range: None,
                })
            },

            (RecoveredSegment::Valid(seg_a), RecoveredSegment::Invalid { existed: ex_b }) => {
                if ex_b {
                    remove_file_if_exists(&path_b)?;
                }
                let file = open_existing_active_segment(&path_a, seg_a.payload_len)?;
                Ok(Self {
                    dir: dir.to_path_buf(),
                    max_segment_payload_len,
                    active_slot: SegmentSlot::A,
                    active_file: file,
                    active_header: seg_a.header,
                    active_payload_len: seg_a.payload_len,
                    older_range: None,
                })
            },

            (RecoveredSegment::Invalid { existed: ex_a }, RecoveredSegment::Valid(seg_b)) => {
                if ex_a {
                    remove_file_if_exists(&path_a)?;
                }
                let file = open_existing_active_segment(&path_b, seg_b.payload_len)?;
                Ok(Self {
                    dir: dir.to_path_buf(),
                    max_segment_payload_len,
                    active_slot: SegmentSlot::B,
                    active_file: file,
                    active_header: seg_b.header,
                    active_payload_len: seg_b.payload_len,
                    older_range: None,
                })
            },

            (RecoveredSegment::Valid(seg_a), RecoveredSegment::Valid(seg_b)) => {
                if seg_a.header.generation == seg_b.header.generation {
                    // Duplicate generation only occurs via external corruption; keep the segment
                    // covering the higher stream end offset and discard the duplicate.
                    let end_a = seg_a.end_offset();
                    let end_b = seg_b.end_offset();
                    if end_a >= end_b {
                        remove_file_if_exists(&path_b)?;
                        let file = open_existing_active_segment(&path_a, seg_a.payload_len)?;
                        return Ok(Self {
                            dir: dir.to_path_buf(),
                            max_segment_payload_len,
                            active_slot: SegmentSlot::A,
                            active_file: file,
                            active_header: seg_a.header,
                            active_payload_len: seg_a.payload_len,
                            older_range: None,
                        });
                    }
                    remove_file_if_exists(&path_a)?;
                    let file = open_existing_active_segment(&path_b, seg_b.payload_len)?;
                    return Ok(Self {
                        dir: dir.to_path_buf(),
                        max_segment_payload_len,
                        active_slot: SegmentSlot::B,
                        active_file: file,
                        active_header: seg_b.header,
                        active_payload_len: seg_b.payload_len,
                        older_range: None,
                    });
                }

                let (older_slot, older, newer_slot, newer) =
                    if seg_a.header.generation < seg_b.header.generation {
                        (SegmentSlot::A, seg_a, SegmentSlot::B, seg_b)
                    } else {
                        (SegmentSlot::B, seg_b, SegmentSlot::A, seg_a)
                    };

                let older_path = dir.join(older_slot.file_name());
                let newer_path = dir.join(newer_slot.file_name());

                let older_range = if older.header.generation.checked_add(1)
                    == Some(newer.header.generation)
                    && older.end_offset() == newer.header.base_offset
                {
                    truncate_excess_if_needed(&older_path, older.payload_len)?;
                    Some((older_slot, older.header.base_offset, older.end_offset()))
                } else {
                    // Older segment is non-contiguous with newer generation; discard stale older segment.
                    remove_file_if_exists(&older_path)?;
                    None
                };

                let file = open_existing_active_segment(&newer_path, newer.payload_len)?;
                Ok(Self {
                    dir: dir.to_path_buf(),
                    max_segment_payload_len,
                    active_slot: newer_slot,
                    active_file: file,
                    active_header: newer.header,
                    active_payload_len: newer.payload_len,
                    older_range,
                })
            },
        }
    }

    /// Directory path backing this `RingLog`.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Earliest stream byte offset currently retained on disk.
    pub const fn start_offset(&self) -> u64 {
        match self.older_range {
            Some((_, start, _)) => start,
            None => self.active_header.base_offset,
        }
    }

    /// Cumulative stream byte offset after the most recently appended byte ($B_{\text{emitted}}$).
    pub const fn end_offset(&self) -> u64 {
        self.active_header.base_offset + (self.active_payload_len as u64)
    }

    /// Total payload bytes currently retained on disk ($B_{\text{retained}}$).
    pub const fn retained_len(&self) -> u64 {
        self.end_offset() - self.start_offset()
    }

    /// Active segment slot currently receiving appends.
    pub const fn active_slot(&self) -> SegmentSlot {
        self.active_slot
    }

    /// Active segment generation number $g \in \mathbb{N}$.
    pub const fn active_generation(&self) -> u64 {
        self.active_header.generation
    }

    /// Appends raw PTY output bytes to the active segment, rotating across `a.log` and `b.log`
    /// whenever the active segment reaches `max_segment_payload_len`.
    ///
    /// Returns `(chunk_start_offset, new_end_offset)`.
    pub fn append(&mut self, mut bytes: &[u8]) -> Result<(u64, u64), DaemonError> {
        let start_off = self.end_offset();
        if bytes.is_empty() {
            return Ok((start_off, start_off));
        }

        while !bytes.is_empty() {
            if self.active_payload_len == self.max_segment_payload_len {
                self.rotate_segment()?;
            }

            let avail = self.max_segment_payload_len - self.active_payload_len;
            let take = bytes.len().min(avail);
            let active_path = self.dir.join(self.active_slot.file_name());

            self.active_file
                .write_all(&bytes[..take])
                .map_err(|source| DaemonError::PathIo {
                    context: "appending PTY output to RingLog segment",
                    path: active_path,
                    source,
                })?;

            self.active_payload_len += take;
            bytes = &bytes[take..];
        }

        Ok((start_off, self.end_offset()))
    }

    fn rotate_segment(&mut self) -> Result<(), DaemonError> {
        let prev_slot = self.active_slot;
        let prev_start = self.active_header.base_offset;
        let prev_end = self.end_offset();

        let next_slot = prev_slot.other();
        let next_generation = self
            .active_header
            .generation
            .checked_add(1)
            .ok_or_else(|| DaemonError::CorruptPersistedState {
                context: "rotating RingLog segment generation",
                detail: "u64 generation counter overflowed".to_owned(),
            })?;
        let next_header = SegmentHeader {
            generation: next_generation,
            base_offset: prev_end,
        };

        let next_path = self.dir.join(next_slot.file_name());
        let next_file = create_or_reset_segment(&next_path, next_header)?;

        self.active_slot = next_slot;
        self.active_file = next_file;
        self.active_header = next_header;
        self.active_payload_len = 0;
        self.older_range = Some((prev_slot, prev_start, prev_end));
        Ok(())
    }

    /// Reads all retained payload bytes from this `RingLog`'s directory in chronological order.
    pub fn read_retained(&self) -> Result<RetainedScrollback, DaemonError> {
        Self::read_retained_up_to(&self.dir, Some(self.end_offset()))
    }

    /// Reads all retained payload bytes from `dir` read-only without modifying `a.log` or `b.log`.
    pub fn read_retained_from_dir(dir: &Path) -> Result<RetainedScrollback, DaemonError> {
        Self::read_retained_up_to(dir, None)
    }

    /// Reads retained payload bytes from `dir` read-only, optionally clamping the returned window
    /// to end at `max_end_offset` (so live attachment replay stitches cleanly with live chunks).
    pub fn read_retained_up_to(
        dir: &Path,
        max_end_offset: Option<u64>,
    ) -> Result<RetainedScrollback, DaemonError> {
        let meta = match fs::symlink_metadata(dir) {
            Ok(m) => m,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return Ok(RetainedScrollback {
                    start_offset: 0,
                    end_offset: 0,
                    bytes: Vec::new(),
                });
            },
            Err(source) => {
                return Err(DaemonError::PathIo {
                    context: "inspecting RingLog scrollback directory",
                    path: dir.to_path_buf(),
                    source,
                });
            },
        };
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

        let path_a = dir.join(SegmentSlot::A.file_name());
        let path_b = dir.join(SegmentSlot::B.file_name());

        let slot_path = |slot: SegmentSlot| match slot {
            SegmentSlot::A => &path_a,
            SegmentSlot::B => &path_b,
        };

        collect_verified_retained_window(
            dir,
            CONCURRENT_READ_RETRIES,
            max_end_offset,
            |slot| read_segment_readonly(slot_path(slot)),
            |slot| read_segment_header_only(slot_path(slot)),
        )
    }

    /// Inspects `(start_offset, end_offset)` of retained scrollback in `dir` read-only without
    /// reading segment payload bytes (returning `(0, 0)` if `dir` or segments do not exist yet).
    pub fn inspect_retained_range_from_dir(dir: &Path) -> Result<(u64, u64), DaemonError> {
        let Some(segments) = open_ordered_segments_readonly(dir)? else {
            return Ok((0, 0));
        };
        if segments.is_empty() {
            return Ok((0, 0));
        }
        let start = segments[0].header.base_offset;
        let end = segments[segments.len() - 1].end_offset();
        Ok((start, end))
    }

    /// Reads up to `max_bytes` of retained payload starting at `from_offset` (or the oldest
    /// retained byte if `RingLog` has rotated past `from_offset`), optionally clamped at
    /// `max_end_offset`.
    ///
    /// Seeks directly to the requested byte offset inside already-opened segment descriptors
    /// without reading the entire `8`-MiB ring into memory.
    pub fn read_range_from_dir(
        dir: &Path,
        from_offset: u64,
        max_bytes: usize,
        max_end_offset: Option<u64>,
    ) -> Result<RetainedScrollback, DaemonError> {
        let Some(mut segments) = open_ordered_segments_readonly(dir)? else {
            return Ok(RetainedScrollback {
                start_offset: 0,
                end_offset: 0,
                bytes: Vec::new(),
            });
        };
        if segments.is_empty() {
            return Ok(RetainedScrollback {
                start_offset: 0,
                end_offset: 0,
                bytes: Vec::new(),
            });
        }

        let window_start = segments[0].header.base_offset;
        let raw_window_end = segments[segments.len() - 1].end_offset();
        let window_end = match max_end_offset {
            Some(cap) => raw_window_end.min(cap),
            None => raw_window_end,
        };

        let effective_start = from_offset.max(window_start);
        if effective_start >= window_end || max_bytes == 0 {
            return Ok(RetainedScrollback {
                start_offset: effective_start,
                end_offset: effective_start,
                bytes: Vec::new(),
            });
        }

        let effective_end = window_end.min(effective_start.saturating_add(max_bytes as u64));
        let target_len = usize::try_from(effective_end - effective_start).unwrap_or(max_bytes);
        let mut out = Vec::with_capacity(target_len);

        let mut cursor = effective_start;
        for seg in &mut segments {
            if cursor >= effective_end {
                break;
            }
            let seg_start = seg.header.base_offset;
            let seg_end = seg.end_offset();
            if seg_end <= cursor || seg_start >= effective_end {
                continue;
            }
            let read_start = cursor.max(seg_start);
            let read_end = effective_end.min(seg_end);
            let rel_offset = read_start - seg_start;
            let read_len = usize::try_from(read_end - read_start).unwrap_or(0);
            if read_len == 0 {
                continue;
            }
            seg.file
                .seek(SeekFrom::Start(
                    (SEGMENT_HEADER_LEN as u64).saturating_add(rel_offset),
                ))
                .map_err(|source| DaemonError::PathIo {
                    context: "seeking RingLog segment for range read",
                    path: seg.path.clone(),
                    source,
                })?;
            let old_len = out.len();
            out.resize(old_len + read_len, 0);
            let mut filled = 0_usize;
            while filled < read_len {
                let n = seg
                    .file
                    .read(&mut out[old_len + filled..old_len + read_len])
                    .map_err(|source| DaemonError::PathIo {
                        context: "reading RingLog segment range bytes",
                        path: seg.path.clone(),
                        source,
                    })?;
                if n == 0 {
                    out.truncate(old_len + filled);
                    break;
                }
                filled += n;
            }
            cursor = read_start.saturating_add(filled as u64);
            if filled < read_len {
                break;
            }
        }

        let end_offset = effective_start.saturating_add(out.len() as u64);
        Ok(RetainedScrollback {
            start_offset: effective_start,
            end_offset,
            bytes: out,
        })
    }

    /// Computes total on-disk bytes currently consumed by `a.log` and `b.log` inside `dir` ($B_{\text{tab}}$).
    pub fn total_disk_bytes(dir: &Path) -> Result<u64, DaemonError> {
        let mut total = 0_u64;
        for slot in [SegmentSlot::A, SegmentSlot::B] {
            let path = dir.join(slot.file_name());
            match fs::symlink_metadata(&path) {
                Ok(meta) => {
                    if meta.file_type().is_symlink() {
                        return Err(DaemonError::SymlinkStatePath { path });
                    }
                    total = total.saturating_add(meta.len());
                },
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {},
                Err(source) => {
                    return Err(DaemonError::PathIo {
                        context: "measuring RingLog segment file size",
                        path,
                        source,
                    });
                },
            }
        }
        Ok(total)
    }
}

#[derive(Clone, Copy, Debug)]
struct ValidSegmentMeta {
    header: SegmentHeader,
    payload_len: usize,
}

impl ValidSegmentMeta {
    const fn end_offset(self) -> u64 {
        self.header.base_offset + (self.payload_len as u64)
    }
}

enum RecoveredSegment {
    Valid(ValidSegmentMeta),
    Invalid { existed: bool },
}

struct ReadSegmentData {
    header: SegmentHeader,
    payload: Vec<u8>,
}

impl ReadSegmentData {
    fn end_offset(&self) -> u64 {
        self.header.base_offset + (self.payload.len() as u64)
    }
}

fn collect_verified_retained_window<ReadSeg, ReadHdr>(
    dir: &Path,
    max_retries: usize,
    max_end_offset: Option<u64>,
    mut read_seg: ReadSeg,
    mut read_hdr: ReadHdr,
) -> Result<RetainedScrollback, DaemonError>
where
    ReadSeg: FnMut(SegmentSlot) -> Result<Option<ReadSegmentData>, DaemonError>,
    ReadHdr: FnMut(SegmentSlot) -> Result<Option<SegmentHeader>, DaemonError>,
{
    let mut best_verified_single: Option<ReadSegmentData> = None;

    for _ in 0..max_retries {
        let pre_a = read_hdr(SegmentSlot::A)?;
        let pre_b = read_hdr(SegmentSlot::B)?;

        let snap_a = read_seg(SegmentSlot::A)?;
        let snap_b = read_seg(SegmentSlot::B)?;

        let post_a = read_hdr(SegmentSlot::A)?;
        let post_b = read_hdr(SegmentSlot::B)?;

        let snap_hdr_a = snap_a.as_ref().map(|s| s.header);
        let snap_hdr_b = snap_b.as_ref().map(|s| s.header);

        let a_verified = pre_a == snap_hdr_a && snap_hdr_a == post_a;
        let b_verified = pre_b == snap_hdr_b && snap_hdr_b == post_b;

        if a_verified && b_verified {
            return Ok(assemble_retained_window(snap_a, snap_b, max_end_offset));
        }

        if a_verified
            && let Some(seg_a) = snap_a
            && best_verified_single
                .as_ref()
                .is_none_or(|prev| seg_a.header.generation >= prev.header.generation)
        {
            best_verified_single = Some(seg_a);
        }
        if b_verified
            && let Some(seg_b) = snap_b
            && best_verified_single
                .as_ref()
                .is_none_or(|prev| seg_b.header.generation >= prev.header.generation)
        {
            best_verified_single = Some(seg_b);
        }
    }

    if let Some(single) = best_verified_single {
        return Ok(assemble_retained_window(Some(single), None, max_end_offset));
    }

    Err(DaemonError::ScrollbackReadContention {
        dir: dir.to_path_buf(),
        attempts: max_retries,
    })
}

fn assemble_retained_window(
    seg_a: Option<ReadSegmentData>,
    seg_b: Option<ReadSegmentData>,
    max_end_offset: Option<u64>,
) -> RetainedScrollback {
    let ordered: Vec<ReadSegmentData> = match (seg_a, seg_b) {
        (None, None) => Vec::new(),
        (Some(a), None) => vec![a],
        (None, Some(b)) => vec![b],
        (Some(a), Some(b)) => {
            if a.header.generation == b.header.generation {
                if a.end_offset() >= b.end_offset() {
                    vec![a]
                } else {
                    vec![b]
                }
            } else {
                let (older, newer) = if a.header.generation < b.header.generation {
                    (a, b)
                } else {
                    (b, a)
                };
                if older.header.generation.checked_add(1) == Some(newer.header.generation)
                    && older.end_offset() == newer.header.base_offset
                {
                    vec![older, newer]
                } else {
                    vec![newer]
                }
            }
        },
    };

    if ordered.is_empty() {
        return RetainedScrollback {
            start_offset: 0,
            end_offset: 0,
            bytes: Vec::new(),
        };
    }

    let start_offset = ordered[0].header.base_offset;
    let total_len: usize = ordered.iter().map(|s| s.payload.len()).sum();
    let mut combined = Vec::with_capacity(total_len);
    for seg in ordered {
        combined.extend_from_slice(&seg.payload);
    }
    let raw_end = start_offset + (combined.len() as u64);

    if let Some(cap_end) = max_end_offset {
        if cap_end <= start_offset {
            return RetainedScrollback {
                start_offset,
                end_offset: start_offset,
                bytes: Vec::new(),
            };
        }
        if cap_end < raw_end {
            let keep = usize::try_from(cap_end - start_offset).unwrap_or(combined.len());
            combined.truncate(keep);
            return RetainedScrollback {
                start_offset,
                end_offset: start_offset + (combined.len() as u64),
                bytes: combined,
            };
        }
    }

    RetainedScrollback {
        start_offset,
        end_offset: raw_end,
        bytes: combined,
    }
}

fn ensure_private_scrollback_dir(dir: &Path) -> Result<(), DaemonError> {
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
                context: "creating tab scrollback directory",
                path: dir.to_path_buf(),
                source,
            })?;
            let meta = fs::symlink_metadata(dir).map_err(|source| DaemonError::PathIo {
                context: "inspecting created tab scrollback directory",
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
                context: "inspecting tab scrollback directory",
                path: dir.to_path_buf(),
                source,
            });
        },
    }

    fs::set_permissions(dir, fs::Permissions::from_mode(PRIVATE_DIR_MODE)).map_err(|source| {
        DaemonError::PathIo {
            context: "setting mode 0700 on tab scrollback directory",
            path: dir.to_path_buf(),
            source,
        }
    })?;

    let final_meta = fs::symlink_metadata(dir).map_err(|source| DaemonError::PathIo {
        context: "verifying tab scrollback directory owner and permissions",
        path: dir.to_path_buf(),
        source,
    })?;
    let expected_uid = nix::unistd::Uid::effective().as_raw();
    let actual_uid = final_meta.uid();
    let actual_mode = final_meta.mode() & 0o777;
    if actual_uid != expected_uid || actual_mode != PRIVATE_DIR_MODE {
        return Err(DaemonError::InsecureSocketParentDir {
            socket_path: dir.to_path_buf(),
            parent_dir: dir.to_path_buf(),
            expected_uid,
            actual_uid,
            actual_mode,
        });
    }
    Ok(())
}

fn inspect_segment_for_recovery(
    path: &Path,
    max_segment_payload_len: usize,
) -> Result<RecoveredSegment, DaemonError> {
    let meta = match fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok(RecoveredSegment::Invalid { existed: false });
        },
        Err(source) => {
            return Err(DaemonError::PathIo {
                context: "inspecting RingLog segment metadata",
                path: path.to_path_buf(),
                source,
            });
        },
    };

    if meta.file_type().is_symlink() {
        return Err(DaemonError::SymlinkStatePath {
            path: path.to_path_buf(),
        });
    }
    if !meta.file_type().is_file() {
        return Err(DaemonError::CorruptPersistedState {
            context: "inspecting RingLog segment file type",
            detail: format!("'{}' is not a regular file", path.display()),
        });
    }

    let len = meta.len();
    if len < SEGMENT_HEADER_LEN as u64 {
        return Ok(RecoveredSegment::Invalid { existed: true });
    }

    let mut file = File::open(path).map_err(|source| DaemonError::PathIo {
        context: "opening RingLog segment for recovery",
        path: path.to_path_buf(),
        source,
    })?;
    let mut header_buf = [0_u8; SEGMENT_HEADER_LEN];
    if file.read_exact(&mut header_buf).is_err() {
        return Ok(RecoveredSegment::Invalid { existed: true });
    }
    let Some(header) = SegmentHeader::decode(&header_buf) else {
        return Ok(RecoveredSegment::Invalid { existed: true });
    };

    let raw_payload_u64 = len - (SEGMENT_HEADER_LEN as u64);
    let clamped_payload = raw_payload_u64.min(max_segment_payload_len as u64);
    let Ok(payload_len) = usize::try_from(clamped_payload) else {
        return Ok(RecoveredSegment::Invalid { existed: true });
    };
    if header.base_offset.checked_add(clamped_payload).is_none() {
        return Ok(RecoveredSegment::Invalid { existed: true });
    };

    Ok(RecoveredSegment::Valid(ValidSegmentMeta {
        header,
        payload_len,
    }))
}

fn create_or_reset_segment(path: &Path, header: SegmentHeader) -> Result<File, DaemonError> {
    reject_symlink_segment(path)?;

    // Build the fresh segment in a sibling `.tmp` inode, write its `24`-byte header, and
    // atomically `rename(2)` over `path` so any concurrent reader holding an already-opened `File`
    // descriptor continues reading an immutable prior-generation inode with zero torn reads.
    let mut tmp_os = path.as_os_str().to_os_string();
    tmp_os.push(".tmp");
    let tmp_path = PathBuf::from(tmp_os);

    reject_symlink_segment(&tmp_path)?;
    remove_file_if_exists(&tmp_path)?;

    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .mode(PRIVATE_FILE_MODE)
        .open(&tmp_path)
        .map_err(|source| DaemonError::PathIo {
            context: "creating temporary RingLog segment for atomic rotation",
            path: tmp_path.clone(),
            source,
        })?;

    if let Err(source) =
        fs::set_permissions(&tmp_path, fs::Permissions::from_mode(PRIVATE_FILE_MODE))
    {
        if let Err(rm_err) = fs::remove_file(&tmp_path) {
            tracing::debug!(%rm_err, path = %tmp_path.display(), "failed to clean temporary RingLog segment after chmod error");
        }
        return Err(DaemonError::PathIo {
            context: "setting mode 0600 on temporary RingLog segment",
            path: tmp_path,
            source,
        });
    }

    if let Err(source) = file.write_all(&header.encode()).and_then(|()| file.flush()) {
        if let Err(rm_err) = fs::remove_file(&tmp_path) {
            tracing::debug!(%rm_err, path = %tmp_path.display(), "failed to clean temporary RingLog segment after header write error");
        }
        return Err(DaemonError::PathIo {
            context: "writing ATCRING1 segment header to temporary RingLog segment",
            path: tmp_path,
            source,
        });
    }

    if let Err(source) = fs::rename(&tmp_path, path) {
        if let Err(rm_err) = fs::remove_file(&tmp_path) {
            tracing::debug!(%rm_err, path = %tmp_path.display(), "failed to clean temporary RingLog segment after rename error");
        }
        return Err(DaemonError::PathIo {
            context: "atomically renaming rotated RingLog segment into place",
            path: path.to_path_buf(),
            source,
        });
    }

    Ok(file)
}

fn open_existing_active_segment(path: &Path, payload_len: usize) -> Result<File, DaemonError> {
    reject_symlink_segment(path)?;
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .map_err(|source| DaemonError::PathIo {
            context: "opening active RingLog segment",
            path: path.to_path_buf(),
            source,
        })?;

    fs::set_permissions(path, fs::Permissions::from_mode(PRIVATE_FILE_MODE)).map_err(|source| {
        DaemonError::PathIo {
            context: "setting mode 0600 on active RingLog segment",
            path: path.to_path_buf(),
            source,
        }
    })?;

    let expected_file_len = (SEGMENT_HEADER_LEN + payload_len) as u64;
    let current_len = file
        .metadata()
        .map_err(|source| DaemonError::PathIo {
            context: "inspecting active RingLog segment length",
            path: path.to_path_buf(),
            source,
        })?
        .len();
    if current_len > expected_file_len {
        file.set_len(expected_file_len)
            .map_err(|source| DaemonError::PathIo {
                context: "truncating oversized RingLog segment tail",
                path: path.to_path_buf(),
                source,
            })?;
    }

    file.seek(SeekFrom::Start(expected_file_len))
        .map_err(|source| DaemonError::PathIo {
            context: "seeking to end of active RingLog segment",
            path: path.to_path_buf(),
            source,
        })?;
    Ok(file)
}

fn truncate_excess_if_needed(path: &Path, payload_len: usize) -> Result<(), DaemonError> {
    let expected_len = (SEGMENT_HEADER_LEN + payload_len) as u64;
    let meta = fs::symlink_metadata(path).map_err(|source| DaemonError::PathIo {
        context: "inspecting older RingLog segment metadata",
        path: path.to_path_buf(),
        source,
    })?;
    if meta.file_type().is_symlink() {
        return Err(DaemonError::SymlinkStatePath {
            path: path.to_path_buf(),
        });
    }
    if meta.len() > expected_len {
        let file = OpenOptions::new()
            .write(true)
            .open(path)
            .map_err(|source| DaemonError::PathIo {
                context: "opening oversized older RingLog segment",
                path: path.to_path_buf(),
                source,
            })?;
        file.set_len(expected_len)
            .map_err(|source| DaemonError::PathIo {
                context: "truncating oversized older RingLog segment",
                path: path.to_path_buf(),
                source,
            })?;
    }
    Ok(())
}

struct OpenSegmentSnapshot {
    path: PathBuf,
    file: File,
    header: SegmentHeader,
    payload_len: u64,
}

impl OpenSegmentSnapshot {
    const fn end_offset(&self) -> u64 {
        self.header.base_offset.saturating_add(self.payload_len)
    }
}

fn open_segment_snapshot(path: &Path) -> Result<Option<OpenSegmentSnapshot>, DaemonError> {
    let meta = match fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(source) => {
            return Err(DaemonError::PathIo {
                context: "inspecting RingLog segment for range read",
                path: path.to_path_buf(),
                source,
            });
        },
    };
    if meta.file_type().is_symlink() {
        return Err(DaemonError::SymlinkStatePath {
            path: path.to_path_buf(),
        });
    }
    if !meta.file_type().is_file() || meta.len() < SEGMENT_HEADER_LEN as u64 {
        return Ok(None);
    }

    let mut file = match File::open(path) {
        Ok(f) => f,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(source) => {
            return Err(DaemonError::PathIo {
                context: "opening RingLog segment for range read",
                path: path.to_path_buf(),
                source,
            });
        },
    };
    let file_meta = file.metadata().map_err(|source| DaemonError::PathIo {
        context: "inspecting opened RingLog segment metadata",
        path: path.to_path_buf(),
        source,
    })?;
    if file_meta.len() < SEGMENT_HEADER_LEN as u64 {
        return Ok(None);
    }

    let mut header_buf = [0_u8; SEGMENT_HEADER_LEN];
    match file.read_exact(&mut header_buf) {
        Ok(()) => {},
        Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(source) => {
            return Err(DaemonError::PathIo {
                context: "reading RingLog segment header for range read",
                path: path.to_path_buf(),
                source,
            });
        },
    }
    let Some(header) = SegmentHeader::decode(&header_buf) else {
        return Ok(None);
    };

    let payload_len =
        (file_meta.len() - SEGMENT_HEADER_LEN as u64).min(MAX_SEGMENT_PAYLOAD_LEN as u64);
    Ok(Some(OpenSegmentSnapshot {
        path: path.to_path_buf(),
        file,
        header,
        payload_len,
    }))
}

fn open_ordered_segments_readonly(
    dir: &Path,
) -> Result<Option<Vec<OpenSegmentSnapshot>>, DaemonError> {
    let meta = match fs::symlink_metadata(dir) {
        Ok(m) => m,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(source) => {
            return Err(DaemonError::PathIo {
                context: "inspecting RingLog scrollback directory",
                path: dir.to_path_buf(),
                source,
            });
        },
    };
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

    let seg_a = open_segment_snapshot(&dir.join(SegmentSlot::A.file_name()))?;
    let seg_b = open_segment_snapshot(&dir.join(SegmentSlot::B.file_name()))?;
    let ordered = match (seg_a, seg_b) {
        (None, None) => Vec::new(),
        (Some(a), None) => vec![a],
        (None, Some(b)) => vec![b],
        (Some(a), Some(b)) => {
            if a.header.generation == b.header.generation {
                if a.end_offset() >= b.end_offset() {
                    vec![a]
                } else {
                    vec![b]
                }
            } else {
                let (mut older, newer) = if a.header.generation < b.header.generation {
                    (a, b)
                } else {
                    (b, a)
                };
                if older.header.generation.checked_add(1) == Some(newer.header.generation) {
                    // If `older` was still being appended when opened right before rotation into
                    // `newer`, refresh its length from the already-open immutable-generation inode
                    // so we never report a false rotation gap.
                    if older.end_offset() < newer.header.base_offset
                        && let Ok(refreshed_meta) = older.file.metadata()
                        && refreshed_meta.len() >= SEGMENT_HEADER_LEN as u64
                    {
                        older.payload_len = (refreshed_meta.len() - SEGMENT_HEADER_LEN as u64)
                            .min(MAX_SEGMENT_PAYLOAD_LEN as u64);
                    }
                    if older.end_offset() == newer.header.base_offset {
                        vec![older, newer]
                    } else {
                        vec![newer]
                    }
                } else {
                    vec![newer]
                }
            }
        },
    };
    Ok(Some(ordered))
}

fn read_segment_readonly(path: &Path) -> Result<Option<ReadSegmentData>, DaemonError> {
    let meta = match fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(source) => {
            return Err(DaemonError::PathIo {
                context: "inspecting RingLog segment for read",
                path: path.to_path_buf(),
                source,
            });
        },
    };
    if meta.file_type().is_symlink() {
        return Err(DaemonError::SymlinkStatePath {
            path: path.to_path_buf(),
        });
    }
    if !meta.file_type().is_file() || meta.len() < SEGMENT_HEADER_LEN as u64 {
        return Ok(None);
    }

    let mut file = match File::open(path) {
        Ok(f) => f,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(source) => {
            return Err(DaemonError::PathIo {
                context: "opening RingLog segment for read",
                path: path.to_path_buf(),
                source,
            });
        },
    };

    let mut raw = Vec::new();
    file.read_to_end(&mut raw)
        .map_err(|source| DaemonError::PathIo {
            context: "reading RingLog segment bytes",
            path: path.to_path_buf(),
            source,
        })?;
    if raw.len() < SEGMENT_HEADER_LEN {
        return Ok(None);
    }

    let mut header_buf = [0_u8; SEGMENT_HEADER_LEN];
    header_buf.copy_from_slice(&raw[..SEGMENT_HEADER_LEN]);
    let Some(header) = SegmentHeader::decode(&header_buf) else {
        return Ok(None);
    };

    let payload_end = raw.len().min(SEGMENT_HEADER_LEN + MAX_SEGMENT_PAYLOAD_LEN);
    let payload = raw[SEGMENT_HEADER_LEN..payload_end].to_vec();
    if header
        .base_offset
        .checked_add(payload.len() as u64)
        .is_none()
    {
        return Ok(None);
    }

    Ok(Some(ReadSegmentData { header, payload }))
}

fn read_segment_header_only(path: &Path) -> Result<Option<SegmentHeader>, DaemonError> {
    let meta = match fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(source) => {
            return Err(DaemonError::PathIo {
                context: "inspecting RingLog segment header metadata",
                path: path.to_path_buf(),
                source,
            });
        },
    };
    if meta.file_type().is_symlink() {
        return Err(DaemonError::SymlinkStatePath {
            path: path.to_path_buf(),
        });
    }
    if !meta.file_type().is_file() || meta.len() < SEGMENT_HEADER_LEN as u64 {
        return Ok(None);
    }

    let mut file = match File::open(path) {
        Ok(f) => f,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(source) => {
            return Err(DaemonError::PathIo {
                context: "opening RingLog segment header",
                path: path.to_path_buf(),
                source,
            });
        },
    };

    let mut header_buf = [0_u8; SEGMENT_HEADER_LEN];
    if file.read_exact(&mut header_buf).is_err() {
        return Ok(None);
    }
    Ok(SegmentHeader::decode(&header_buf))
}

fn reject_symlink_segment(path: &Path) -> Result<(), DaemonError> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => Err(DaemonError::SymlinkStatePath {
            path: path.to_path_buf(),
        }),
        Ok(_) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(source) => Err(DaemonError::PathIo {
            context: "checking RingLog segment symlink status",
            path: path.to_path_buf(),
            source,
        }),
    }
}

fn remove_file_if_exists(path: &Path) -> Result<(), DaemonError> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(source) => Err(DaemonError::PathIo {
            context: "removing corrupt RingLog segment",
            path: path.to_path_buf(),
            source,
        }),
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        std::time::{SystemTime, UNIX_EPOCH},
    };

    fn make_temp_dir(label: &str) -> Result<PathBuf, Box<dyn core::error::Error>> {
        let nanos = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let dir =
            std::env::temp_dir().join(format!("atc-ring-{label}-{}-{nanos}", std::process::id()));
        fs::create_dir_all(&dir)?;
        Ok(dir)
    }

    #[test]
    fn segment_header_round_trips_and_rejects_bad_magic() {
        let hdr = SegmentHeader {
            generation: 0x0123_4567_89ab_cdef,
            base_offset: 0xfedc_ba98_7654_3210,
        };
        let encoded = hdr.encode();
        assert_eq!(&encoded[0..8], b"ATCRING1");
        assert_eq!(SegmentHeader::decode(&encoded), Some(hdr));

        let mut bad = encoded;
        bad[7] = b'2';
        assert_eq!(SegmentHeader::decode(&bad), None);
    }

    #[test]
    fn small_capacity_rotations_preserve_exact_stream_window_and_reopen_cleanly()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = make_temp_dir("small")?;
        let log_dir = root.join("scrollback");

        let cap = 64_usize;
        let mut ring = RingLog::open_with_max_payload(&log_dir, cap)?;
        assert_eq!(ring.start_offset(), 0);
        assert_eq!(ring.end_offset(), 0);
        assert_eq!(ring.active_slot(), SegmentSlot::A);

        // Stream 300 deterministic bytes in irregular chunk sizes (including chunks > 2*cap)
        // and verify every intermediate retained suffix matches the reference stream!
        let mut reference = Vec::new();
        for chunk_len in [1, 17, 46, 1, 63, 150, 22] {
            let chunk: Vec<u8> = (0..chunk_len)
                .map(|i| ((reference.len() + i) & 0xff) as u8)
                .collect();
            let (s, e) = ring.append(&chunk)?;
            assert_eq!(s, reference.len() as u64);
            reference.extend_from_slice(&chunk);
            assert_eq!(e, reference.len() as u64);

            let retained = ring.read_retained()?;
            assert_eq!(retained.end_offset, reference.len() as u64);
            let emitted = reference.len();
            if emitted >= cap {
                let retained_len = retained.bytes.len();
                assert!(
                    (cap..=2 * cap).contains(&retained_len),
                    "expected retained_len {retained_len} in {cap}..={}",
                    2 * cap
                );
            }
            let expected_start = usize::try_from(retained.start_offset)?;
            assert_eq!(retained.bytes, reference[expected_start..]);
        }

        // Verify `read_retained_up_to` clamps cleanly at an earlier offset boundary.
        let mid_end = ring.end_offset() - 10;
        let clamped = RingLog::read_retained_up_to(&log_dir, Some(mid_end))?;
        assert_eq!(clamped.end_offset, mid_end);
        assert_eq!(
            clamped.bytes,
            reference[usize::try_from(clamped.start_offset)?..usize::try_from(mid_end)?]
        );

        // Close and reopen `RingLog`; state and generation continuity must survive intact.
        let expected_start = ring.start_offset();
        let expected_end = ring.end_offset();
        drop(ring);

        let mut reopened = RingLog::open_with_max_payload(&log_dir, cap)?;
        assert_eq!(reopened.start_offset(), expected_start);
        assert_eq!(reopened.end_offset(), expected_end);
        reopened.append(b"tail")?;
        reference.extend_from_slice(b"tail");
        let after = reopened.read_retained()?;
        assert_eq!(
            after.bytes,
            reference[usize::try_from(after.start_offset)?..]
        );

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn full_4mib_segment_capacity_enforces_spec_disk_bound_and_retained_range()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = make_temp_dir("4mib")?;
        let log_dir = root.join("tab-1");

        let mut ring = RingLog::open(&log_dir)?;
        // Emit `10` MiB (`2.5 * S_seg`) in `1`-MiB chunks to exercise `A -> B -> A` rotation at full `4`-MiB scale.
        let one_mib = vec![b'x'; 1_048_576];
        for step in 1..=10_u64 {
            let mut tagged = one_mib.clone();
            tagged[0] = b'0' + (step as u8);
            tagged[1_048_575] = b'A' + (step as u8);
            ring.append(&tagged)?;

            let disk_bytes = RingLog::total_disk_bytes(&log_dir)?;
            assert!(
                disk_bytes <= MAX_TAB_SCROLLBACK_DISK_BYTES,
                "B_tab = {disk_bytes} exceeded 2*(S_seg + H_seg) = {MAX_TAB_SCROLLBACK_DISK_BYTES}"
            );

            let emitted = ring.end_offset();
            if emitted >= MAX_SEGMENT_PAYLOAD_LEN as u64 {
                let retained = ring.retained_len();
                assert!(
                    (MAX_SEGMENT_PAYLOAD_LEN as u64..=2 * MAX_SEGMENT_PAYLOAD_LEN as u64)
                        .contains(&retained),
                    "B_retained = {retained} fell outside [S_seg, 2*S_seg]"
                );
            }
        }

        assert_eq!(ring.end_offset(), 10 * 1_048_576);
        assert_eq!(ring.retained_len(), 6 * 1_048_576);
        let snap = ring.read_retained()?;
        assert_eq!(snap.start_offset, 4 * 1_048_576);
        assert_eq!(snap.end_offset, 10 * 1_048_576);
        assert_eq!(snap.bytes[0], b'0' + 5);
        assert_eq!(snap.bytes[snap.bytes.len() - 1], b'A' + 10);

        drop(ring);
        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn crash_recovery_tolerates_truncated_headers_corrupt_magic_disjoint_older_and_symlinks()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = make_temp_dir("recover")?;

        // 1. Truncated `< 24`-byte `b.log` from an interrupted rotation keeps `a.log` intact.
        let dir1 = root.join("case1");
        let mut ring1 = RingLog::open_with_max_payload(&dir1, 32)?;
        ring1.append(b"hello-from-segment-a")?;
        drop(ring1);
        fs::write(dir1.join("b.log"), b"ATCRING")?;
        let recovered1 = RingLog::open_with_max_payload(&dir1, 32)?;
        assert_eq!(recovered1.read_retained()?.bytes, b"hello-from-segment-a");
        assert!(!dir1.join("b.log").exists());
        drop(recovered1);

        // 2. Corrupt magic in `a.log` with valid `b.log` keeps `b.log` and removes corrupt `a.log`.
        let dir2 = root.join("case2");
        fs::create_dir_all(&dir2)?;
        fs::write(dir2.join("a.log"), [0xff_u8; 40])?;
        let mut b_bytes = Vec::from(
            SegmentHeader {
                generation: 3,
                base_offset: 96,
            }
            .encode(),
        );
        b_bytes.extend_from_slice(b"valid-b");
        fs::write(dir2.join("b.log"), b_bytes)?;
        let recovered2 = RingLog::open_with_max_payload(&dir2, 32)?;
        let snap2 = recovered2.read_retained()?;
        assert_eq!(snap2.start_offset, 96);
        assert_eq!(snap2.bytes, b"valid-b");
        assert!(!dir2.join("a.log").exists());
        drop(recovered2);

        // 3. Non-contiguous older segment (`generation` gap) is discarded in favor of newer segment.
        let dir3 = root.join("case3");
        fs::create_dir_all(&dir3)?;
        let mut stale_a = Vec::from(
            SegmentHeader {
                generation: 1,
                base_offset: 32,
            }
            .encode(),
        );
        stale_a.extend_from_slice(&[b'a'; 32]);
        fs::write(dir3.join("a.log"), stale_a)?;
        let mut newer_b = Vec::from(
            SegmentHeader {
                generation: 5,
                base_offset: 160,
            }
            .encode(),
        );
        newer_b.extend_from_slice(b"gen5");
        fs::write(dir3.join("b.log"), newer_b)?;
        let recovered3 = RingLog::open_with_max_payload(&dir3, 32)?;
        let snap3 = recovered3.read_retained()?;
        assert_eq!(snap3.start_offset, 160);
        assert_eq!(snap3.bytes, b"gen5");
        drop(recovered3);

        // 4. Symlink at `a.log` must be rejected with `DaemonError::SymlinkStatePath`.
        let dir4 = root.join("case4");
        fs::create_dir_all(&dir4)?;
        let outside = root.join("outside.log");
        fs::write(&outside, b"secret")?;
        std::os::unix::fs::symlink(&outside, dir4.join("a.log"))?;
        assert!(matches!(
            RingLog::open(&dir4),
            Err(DaemonError::SymlinkStatePath { .. })
        ));

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn concurrent_read_never_returns_unverified_mixed_generations() -> Result<(), DaemonError> {
        let dummy_dir = Path::new("/tmp/atc-ring-contention");

        // 1. Two initial torn attempts followed by a stable third attempt returns the full 2-segment window.
        let mut attempt_hdr_calls = 0_usize;
        let stabilized = collect_verified_retained_window(
            dummy_dir,
            4,
            None,
            |slot| match slot {
                SegmentSlot::A => Ok(Some(ReadSegmentData {
                    header: SegmentHeader {
                        generation: 1,
                        base_offset: 0,
                    },
                    payload: b"older-".to_vec(),
                })),
                SegmentSlot::B => Ok(Some(ReadSegmentData {
                    header: SegmentHeader {
                        generation: 2,
                        base_offset: 6,
                    },
                    payload: b"newer".to_vec(),
                })),
            },
            |slot| {
                attempt_hdr_calls += 1;
                // Attempts 1 and 2 (`calls 1..=8`) simulate `SegmentSlot::A` rotating mid-read (`post_a` gen=3).
                let attempt_idx = (attempt_hdr_calls - 1) / 4;
                let phase_in_attempt = (attempt_hdr_calls - 1) % 4;
                match slot {
                    SegmentSlot::A if attempt_idx < 2 && phase_in_attempt == 2 => {
                        Ok(Some(SegmentHeader {
                            generation: 3,
                            base_offset: 12,
                        }))
                    },
                    SegmentSlot::A => Ok(Some(SegmentHeader {
                        generation: 1,
                        base_offset: 0,
                    })),
                    SegmentSlot::B => Ok(Some(SegmentHeader {
                        generation: 2,
                        base_offset: 6,
                    })),
                }
            },
        )?;
        assert_eq!(stabilized.start_offset, 0);
        assert_eq!(stabilized.end_offset, 11);
        assert_eq!(stabilized.bytes, b"older-newer");

        // 2. If `SegmentSlot::A` tears on every attempt while `SegmentSlot::B` is verified,
        //    falls back to the verified single-segment `B` window (never mixing torn `A` bytes!).
        let mut call_idx = 0_usize;
        let single_fallback = collect_verified_retained_window(
            dummy_dir,
            3,
            None,
            |slot| match slot {
                SegmentSlot::A => Ok(Some(ReadSegmentData {
                    header: SegmentHeader {
                        generation: 1,
                        base_offset: 0,
                    },
                    payload: b"TORN-MIXED".to_vec(),
                })),
                SegmentSlot::B => Ok(Some(ReadSegmentData {
                    header: SegmentHeader {
                        generation: 2,
                        base_offset: 10,
                    },
                    payload: b"VERIFIED-B".to_vec(),
                })),
            },
            |slot| {
                call_idx += 1;
                let phase = (call_idx - 1) % 4;
                match slot {
                    SegmentSlot::A if phase == 2 => Ok(Some(SegmentHeader {
                        generation: 99,
                        base_offset: 990,
                    })),
                    SegmentSlot::A => Ok(Some(SegmentHeader {
                        generation: 1,
                        base_offset: 0,
                    })),
                    SegmentSlot::B => Ok(Some(SegmentHeader {
                        generation: 2,
                        base_offset: 10,
                    })),
                }
            },
        )?;
        assert_eq!(single_fallback.start_offset, 10);
        assert_eq!(single_fallback.end_offset, 20);
        assert_eq!(single_fallback.bytes, b"VERIFIED-B");

        // 3. If both segments tear on every single attempt, fails closed with `ScrollbackReadContention`.
        let mut tear_calls = 0_u64;
        let contention = collect_verified_retained_window(
            dummy_dir,
            4,
            None,
            |_slot| {
                Ok(Some(ReadSegmentData {
                    header: SegmentHeader {
                        generation: 1,
                        base_offset: 0,
                    },
                    payload: b"torn".to_vec(),
                }))
            },
            |_slot| {
                tear_calls += 1;
                Ok(Some(SegmentHeader {
                    generation: 100 + tear_calls,
                    base_offset: tear_calls * 64,
                }))
            },
        );
        assert!(matches!(
            contention,
            Err(DaemonError::ScrollbackReadContention { attempts: 4, .. })
        ));
        Ok(())
    }

    #[test]
    fn atomic_rename_rotation_isolates_open_reader_inode_and_cleans_leftover_tmp_files()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = make_temp_dir("atomic-rename")?;
        let log_dir = root.join("scrollback");
        fs::create_dir_all(&log_dir)?;

        // Seed leftover crash `.tmp` files; `RingLog::open` must remove them cleanly.
        let tmp_a = log_dir.join(SegmentSlot::A.tmp_file_name());
        let tmp_b = log_dir.join(SegmentSlot::B.tmp_file_name());
        fs::write(&tmp_a, b"stale-temp-a")?;
        fs::write(&tmp_b, b"stale-temp-b")?;

        let mut ring = RingLog::open_with_max_payload(&log_dir, 32)?;
        assert!(!tmp_a.exists());
        assert!(!tmp_b.exists());

        // Fill generation 0 (`a.log`) completely.
        let gen0_payload = b"00000000000000001111111111111111";
        let _ = ring.append(gen0_payload)?;

        // Open `a.log` as a concurrent reader BEFORE rotating over `a.log`.
        let path_a = log_dir.join(SegmentSlot::A.file_name());
        let mut reader_file = File::open(&path_a)?;
        let old_ino = reader_file.metadata()?.ino();

        // Fill generation 1 (`b.log`) and rotate back into `a.log` (generation 2).
        let _ = ring.append(b"22222222222222223333333333333333")?;
        let _ = ring.append(b"4444444444444444")?;

        let new_ino = fs::symlink_metadata(&path_a)?.ino();
        assert_ne!(
            old_ino, new_ino,
            "atomic rename rotation must replace a.log with a fresh inode"
        );
        assert!(!tmp_a.exists());
        assert!(!tmp_b.exists());

        // The reader holding the prior `File` descriptor must still observe generation 0 intact!
        let mut raw = Vec::new();
        reader_file.read_to_end(&mut raw)?;
        assert_eq!(raw.len(), SEGMENT_HEADER_LEN + gen0_payload.len());
        let mut hdr_bytes = [0_u8; SEGMENT_HEADER_LEN];
        hdr_bytes.copy_from_slice(&raw[..SEGMENT_HEADER_LEN]);
        assert_eq!(
            SegmentHeader::decode(&hdr_bytes),
            Some(SegmentHeader {
                generation: 0,
                base_offset: 0,
            })
        );
        assert_eq!(&raw[SEGMENT_HEADER_LEN..], gen0_payload);

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn range_read_seeks_across_rotated_segments_and_inspects_offsets()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = make_temp_dir("range-read")?;
        let log_dir = root.join("scrollback");
        let mut ring = RingLog::open_with_max_payload(&log_dir, 16)?;

        let all_data: Vec<u8> = (0_u8..42).collect();
        let _ = ring.append(&all_data)?;
        // With 16-byte segments: gen0=[0..16), gen1=[16..32), gen2=[32..42) -> retained=[16..42).
        let (start, end) = RingLog::inspect_retained_range_from_dir(&log_dir)?;
        assert_eq!((start, end), (16, 42));

        // Asking before start clamps to start (`16`) and reads across segment boundary (`16..36`).
        let r1 = RingLog::read_range_from_dir(&log_dir, 4, 20, None)?;
        assert_eq!(r1.start_offset, 16);
        assert_eq!(r1.end_offset, 36);
        assert_eq!(r1.bytes, all_data[16..36]);

        // Asking mid-segment with `max_end_offset` clamp (`30..38`).
        let r2 = RingLog::read_range_from_dir(&log_dir, 30, 100, Some(38))?;
        assert_eq!(r2.start_offset, 30);
        assert_eq!(r2.end_offset, 38);
        assert_eq!(r2.bytes, all_data[30..38]);

        // Asking at or past end returns empty at requested offset.
        let r3 = RingLog::read_range_from_dir(&log_dir, 42, 16, None)?;
        assert_eq!(r3.start_offset, 42);
        assert_eq!(r3.end_offset, 42);
        assert!(r3.bytes.is_empty());

        fs::remove_dir_all(&root)?;
        Ok(())
    }
}
