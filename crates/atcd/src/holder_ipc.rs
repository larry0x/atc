use {
    crate::error::DaemonError,
    nix::{
        errno::Errno,
        fcntl::{FcntlArg, FdFlag, fcntl},
        poll::{PollFd, PollFlags, PollTimeout, poll},
    },
    std::{
        collections::VecDeque,
        io::{ErrorKind, Read, Write},
        os::{
            fd::{AsFd, BorrowedFd},
            unix::net::UnixStream,
        },
        time::Instant,
    },
};

/// Fixed 5-byte frame header (`4`-byte big-endian payload length + `1`-byte frame tag) on `holders/<tab_id>.sock`.
pub const HOLDER_FRAME_HEADER_LEN: usize = 5;

/// Maximum payload byte length (`1` mebibyte) of a single frame over `holders/<tab_id>.sock`.
pub const MAX_HOLDER_FRAME_PAYLOAD_LEN: usize = 1_048_576;

const DECODER_COMPACT_THRESHOLD: usize = 65_536;
const SOCKET_READ_SCRATCH_LEN: usize = 16_384;
const MAX_POLL_SLICE_MS: u128 = 30_000;

/// Encodes `(tag, payload)` into a length-prefixed `[4-byte big-endian length][1-byte tag][payload]` frame.
pub fn encode_raw_frame(tag: u8, payload: &[u8]) -> Result<Vec<u8>, DaemonError> {
    if payload.len() > MAX_HOLDER_FRAME_PAYLOAD_LEN {
        return Err(DaemonError::HolderProtocol {
            context: "encoding holder IPC frame",
            detail: format!(
                "payload length {} exceeds limit {MAX_HOLDER_FRAME_PAYLOAD_LEN}",
                payload.len()
            ),
        });
    }
    let len_u32 = u32::try_from(payload.len()).map_err(|_| DaemonError::HolderProtocol {
        context: "encoding holder IPC frame length",
        detail: "payload length overflowed u32".to_owned(),
    })?;
    let mut frame = Vec::with_capacity(HOLDER_FRAME_HEADER_LEN + payload.len());
    frame.extend_from_slice(&len_u32.to_be_bytes());
    frame.push(tag);
    frame.extend_from_slice(payload);
    Ok(frame)
}

/// Pure incremental length-prefixed frame decoder for `holders/<tab_id>.sock` streams.
#[derive(Debug, Default)]
pub struct FrameDecoder {
    buf: Vec<u8>,
    read_pos: usize,
}

impl FrameDecoder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends raw wire bytes into the decoder buffer, enforcing a bounded unread byte limit.
    pub fn push_bytes(&mut self, chunk: &[u8]) -> Result<(), DaemonError> {
        if self.read_pos > 0 && self.read_pos == self.buf.len() {
            self.buf.clear();
            self.read_pos = 0;
        }
        let unread = self.buf.len() - self.read_pos;
        if unread.saturating_add(chunk.len())
            > MAX_HOLDER_FRAME_PAYLOAD_LEN + HOLDER_FRAME_HEADER_LEN + DECODER_COMPACT_THRESHOLD
        {
            return Err(DaemonError::HolderProtocol {
                context: "buffering incoming holder IPC bytes",
                detail: "unread decoder buffer exceeded maximum frame limit".to_owned(),
            });
        }
        self.buf.extend_from_slice(chunk);
        Ok(())
    }

    /// Decodes the next complete `(tag, payload)` frame if enough bytes have arrived.
    ///
    /// Rejects any header declaring `payload_len > MAX_HOLDER_FRAME_PAYLOAD_LEN` immediately
    /// without waiting for the oversized payload.
    pub fn next_raw_frame(&mut self) -> Result<Option<(u8, Vec<u8>)>, DaemonError> {
        let unread = &self.buf[self.read_pos..];
        if unread.len() < HOLDER_FRAME_HEADER_LEN {
            return Ok(None);
        }
        let declared_len =
            u32::from_be_bytes([unread[0], unread[1], unread[2], unread[3]]) as usize;
        if declared_len > MAX_HOLDER_FRAME_PAYLOAD_LEN {
            return Err(DaemonError::HolderProtocol {
                context: "decoding holder IPC frame header",
                detail: format!(
                    "declared payload length {declared_len} exceeds {MAX_HOLDER_FRAME_PAYLOAD_LEN}"
                ),
            });
        }
        let total = HOLDER_FRAME_HEADER_LEN + declared_len;
        if unread.len() < total {
            return Ok(None);
        }

        let tag = unread[4];
        let payload = unread[HOLDER_FRAME_HEADER_LEN..total].to_vec();
        self.read_pos += total;
        if self.read_pos == self.buf.len() {
            self.buf.clear();
            self.read_pos = 0;
        } else if self.read_pos >= DECODER_COMPACT_THRESHOLD {
            self.buf.drain(..self.read_pos);
            self.read_pos = 0;
        }
        Ok(Some((tag, payload)))
    }
}

/// Result of a bounded non-blocking read pass on [`NonblockingFramedConn`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadOutcome {
    pub chunks_read: usize,
    pub budget_exhausted: bool,
}

/// Non-blocking length-prefixed Unix-socket connection shared across `pty-holder`,
/// `PtyHolderClient`, `atcd serve`, and future `acp-holder` peers.
///
/// Key invariants:
/// 1. **Frame-aligned outbound retention**: Complete frames are appended atomically to `out_buf`
///    and drained solely by the exact byte count accepted by `write(2)`, so `WouldBlock` or poll
///    timeouts never truncate a wire frame or splice subsequent control frames into an unfinished payload.
/// 2. **Decoupled read/write closure**: Write-half errors (`EPIPE` when a disconnecting peer closes
///    its receive side right after transmitting final commands) set `write_broken = true` without
///    halting `read_available_chunks` or `next_raw_frame`.
#[derive(Debug)]
pub struct NonblockingFramedConn {
    stream: UnixStream,
    decoder: FrameDecoder,
    out_buf: VecDeque<u8>,
    max_out_buf_bytes: usize,
    read_closed: bool,
    write_broken: bool,
    outbound_overflow: bool,
    protocol_error: bool,
}

impl NonblockingFramedConn {
    /// Configures `O_NONBLOCK` and `FD_CLOEXEC` on `stream` and initializes bounded outbound buffering.
    pub fn new(stream: UnixStream, max_out_buf_bytes: usize) -> Result<Self, DaemonError> {
        Self::from_parts(
            stream,
            FrameDecoder::new(),
            VecDeque::new(),
            max_out_buf_bytes,
        )
    }

    /// Reconstructs a [`NonblockingFramedConn`] from previously decomposed `(stream, decoder, out_buf)` parts,
    /// preserving any unread incoming wire bytes in `decoder` and any unsent frame tail in `out_buf`.
    pub fn from_parts(
        stream: UnixStream,
        decoder: FrameDecoder,
        out_buf: VecDeque<u8>,
        max_out_buf_bytes: usize,
    ) -> Result<Self, DaemonError> {
        set_unix_stream_cloexec(&stream)?;
        stream
            .set_nonblocking(true)
            .map_err(|source| DaemonError::Io {
                context: "setting O_NONBLOCK on holder IPC UnixStream",
                source,
            })?;
        Ok(Self {
            stream,
            decoder,
            out_buf,
            max_out_buf_bytes,
            read_closed: false,
            write_broken: false,
            outbound_overflow: false,
            protocol_error: false,
        })
    }

    pub fn as_fd(&self) -> BorrowedFd<'_> {
        self.stream.as_fd()
    }

    pub fn has_pending_writes(&self) -> bool {
        !self.write_broken && !self.out_buf.is_empty()
    }

    pub fn is_read_closed(&self) -> bool {
        self.read_closed
    }

    pub fn is_write_broken(&self) -> bool {
        self.write_broken
    }

    pub fn has_outbound_overflow(&self) -> bool {
        self.outbound_overflow
    }

    pub fn has_protocol_error(&self) -> bool {
        self.protocol_error
    }

    pub fn mark_write_broken(&mut self) {
        self.write_broken = true;
        self.out_buf.clear();
    }

    pub fn mark_outbound_overflow(&mut self) {
        self.outbound_overflow = true;
        self.write_broken = true;
        self.out_buf.clear();
    }

    pub fn mark_protocol_error(&mut self) {
        self.protocol_error = true;
    }

    /// Returns `true` if a frame with `payload_len` bytes can be appended without exceeding `max_out_buf_bytes`.
    pub fn can_enqueue_payload(&self, payload_len: usize) -> bool {
        !self.write_broken
            && payload_len <= MAX_HOLDER_FRAME_PAYLOAD_LEN
            && self
                .out_buf
                .len()
                .saturating_add(HOLDER_FRAME_HEADER_LEN + payload_len)
                <= self.max_out_buf_bytes
    }

    /// Atomically appends an encoded `(tag, payload)` frame to `out_buf` if space permits.
    ///
    /// Returns `Ok(false)` without modifying `out_buf` when `write_broken` is set or adding the
    /// frame would exceed `max_out_buf_bytes`.
    pub fn enqueue_frame(&mut self, tag: u8, payload: &[u8]) -> Result<bool, DaemonError> {
        let frame = encode_raw_frame(tag, payload)?;
        if self.write_broken
            || self.out_buf.len().saturating_add(frame.len()) > self.max_out_buf_bytes
        {
            return Ok(false);
        }
        self.out_buf.extend(&frame);
        Ok(true)
    }

    /// Writes as many queued bytes from `out_buf` to the non-blocking socket as the kernel accepts.
    ///
    /// Unfinished bytes remain at the front of `out_buf` on `WouldBlock`. Fatal write errors mark
    /// `write_broken = true` and clear `out_buf`.
    pub fn flush_nonblocking(&mut self) -> Result<(), std::io::Error> {
        while !self.out_buf.is_empty() {
            let (front, _) = self.out_buf.as_slices();
            if front.is_empty() {
                break;
            }
            match self.stream.write(front) {
                Ok(0) => {
                    self.write_broken = true;
                    self.out_buf.clear();
                    return Err(std::io::Error::new(
                        ErrorKind::WriteZero,
                        "holder IPC socket write returned 0 bytes",
                    ));
                },
                Ok(n) => {
                    self.out_buf.drain(..n);
                },
                Err(err) if err.kind() == ErrorKind::WouldBlock => return Ok(()),
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(err) => {
                    self.write_broken = true;
                    self.out_buf.clear();
                    return Err(err);
                },
            }
        }
        Ok(())
    }

    /// Reads at most `max_chunks` slices (`16` KiB each) from the non-blocking socket into `decoder`.
    ///
    /// Intentionally proceeds even if `write_broken` is `true` so final commands sent by a
    /// disconnecting peer prior to closing its socket are never lost.
    pub fn read_available_chunks(&mut self, max_chunks: usize) -> Result<ReadOutcome, DaemonError> {
        if self.read_closed || self.protocol_error || max_chunks == 0 {
            return Ok(ReadOutcome {
                chunks_read: 0,
                budget_exhausted: false,
            });
        }

        let mut scratch = [0_u8; SOCKET_READ_SCRATCH_LEN];
        let mut chunks_read = 0_usize;
        let mut budget_exhausted = false;

        while chunks_read < max_chunks {
            match self.stream.read(&mut scratch) {
                Ok(0) => {
                    self.read_closed = true;
                    break;
                },
                Ok(n) => {
                    chunks_read += 1;
                    // Drain any already-complete frames before pushing when close to buffer cap, or push directly.
                    if let Err(err) = self.decoder.push_bytes(&scratch[..n]) {
                        self.protocol_error = true;
                        return Err(err);
                    }
                    if chunks_read == max_chunks {
                        budget_exhausted = true;
                    }
                },
                Err(err) if err.kind() == ErrorKind::WouldBlock => break,
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(source) => {
                    self.read_closed = true;
                    return Err(DaemonError::Io {
                        context: "reading holder IPC UnixStream",
                        source,
                    });
                },
            }
        }

        Ok(ReadOutcome {
            chunks_read,
            budget_exhausted,
        })
    }

    /// Pops the next complete `(tag, payload)` frame from `decoder`.
    pub fn next_raw_frame(&mut self) -> Result<Option<(u8, Vec<u8>)>, DaemonError> {
        if self.protocol_error {
            return Err(DaemonError::HolderProtocol {
                context: "decoding holder IPC stream",
                detail: "connection already marked with protocol error".to_owned(),
            });
        }
        match self.decoder.next_raw_frame() {
            Ok(frame) => Ok(frame),
            Err(err) => {
                self.protocol_error = true;
                Err(err)
            },
        }
    }

    /// Non-blockingly checks whether the OS socket currently reports `POLLOUT` (or hangup/error so
    /// a subsequent `write` immediately surfaces the broken pipe).
    #[cfg(test)]
    pub fn is_writable_now(&self) -> Result<bool, DaemonError> {
        loop {
            let mut pfd = [PollFd::new(self.stream.as_fd(), PollFlags::POLLOUT)];
            match poll(&mut pfd, PollTimeout::ZERO) {
                Ok(0) => return Ok(false),
                Ok(_) => {
                    let revents = pfd[0].revents().unwrap_or(PollFlags::empty());
                    return Ok(revents
                        .intersects(PollFlags::POLLOUT | PollFlags::POLLHUP | PollFlags::POLLERR));
                },
                Err(Errno::EINTR) => continue,
                Err(source) => {
                    return Err(DaemonError::Nix {
                        context: "polling holder IPC socket writability",
                        source,
                    });
                },
            }
        }
    }

    /// Polls `flags` on the underlying socket until ready (`Ok(true)`) or `deadline` elapses (`Ok(false)`).
    pub fn poll_until(
        &self,
        flags: PollFlags,
        deadline: Option<Instant>,
    ) -> Result<bool, DaemonError> {
        poll_fd_until(self.stream.as_fd(), flags, deadline)
    }

    /// Decomposes the connection into `(stream, decoder, out_buf)`.
    pub fn into_parts(self) -> (UnixStream, FrameDecoder, VecDeque<u8>) {
        (self.stream, self.decoder, self.out_buf)
    }
}

/// Polls `flags` on `fd` until ready (`Ok(true)`) or `deadline` elapses (`Ok(false)`).
pub fn poll_fd_until(
    fd: BorrowedFd<'_>,
    flags: PollFlags,
    deadline: Option<Instant>,
) -> Result<bool, DaemonError> {
    loop {
        let timeout = match deadline {
            None => PollTimeout::NONE,
            Some(dl) => {
                let now = Instant::now();
                if now >= dl {
                    return Ok(false);
                }
                let rem = dl.duration_since(now);
                let ms = rem.as_millis().clamp(1, MAX_POLL_SLICE_MS) as u16;
                PollTimeout::from(ms)
            },
        };
        let mut pfd = [PollFd::new(fd, flags)];
        match poll(&mut pfd, timeout) {
            Ok(0) => {
                if deadline.is_some_and(|dl| Instant::now() >= dl) {
                    return Ok(false);
                }
            },
            Ok(_) => return Ok(true),
            Err(Errno::EINTR) => continue,
            Err(source) => {
                return Err(DaemonError::Nix {
                    context: "polling holder IPC socket",
                    source,
                });
            },
        }
    }
}

fn set_unix_stream_cloexec(stream: &UnixStream) -> Result<(), DaemonError> {
    let raw = fcntl(stream, FcntlArg::F_GETFD).map_err(|source| DaemonError::Nix {
        context: "reading holder IPC UnixStream descriptor flags",
        source,
    })?;
    let next = FdFlag::from_bits_retain(raw) | FdFlag::FD_CLOEXEC;
    fcntl(stream, FcntlArg::F_SETFD(next)).map_err(|source| DaemonError::Nix {
        context: "setting FD_CLOEXEC on holder IPC UnixStream",
        source,
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_decoder_round_trips_fragmented_frames_and_rejects_oversized_headers()
    -> Result<(), DaemonError> {
        let mut wire = Vec::new();
        wire.extend_from_slice(&encode_raw_frame(0x01, b"alpha")?);
        wire.extend_from_slice(&encode_raw_frame(0x02, b"")?);
        wire.extend_from_slice(&encode_raw_frame(0x11, &[0xAB; 4096])?);

        let mut decoder = FrameDecoder::new();
        let mut out = Vec::new();
        for chunk in wire.chunks(7) {
            decoder.push_bytes(chunk)?;
            while let Some(frame) = decoder.next_raw_frame()? {
                out.push(frame);
            }
        }
        assert_eq!(out.len(), 3);
        assert_eq!(out[0], (0x01, b"alpha".to_vec()));
        assert_eq!(out[1], (0x02, Vec::new()));
        assert_eq!(out[2], (0x11, vec![0xAB; 4096]));

        // Oversized payload encoding fails immediately.
        assert!(matches!(
            encode_raw_frame(0x01, &vec![0_u8; MAX_HOLDER_FRAME_PAYLOAD_LEN + 1]),
            Err(DaemonError::HolderProtocol { .. })
        ));

        // Header declaring `MAX_HOLDER_FRAME_PAYLOAD_LEN + 1` fails immediately on the 5-byte header.
        let bad_len = u32::try_from(MAX_HOLDER_FRAME_PAYLOAD_LEN + 1).expect("fits u32");
        let mut bad_hdr = Vec::from(bad_len.to_be_bytes());
        bad_hdr.push(0x01);
        let mut bad_dec = FrameDecoder::new();
        bad_dec.push_bytes(&bad_hdr)?;
        assert!(matches!(
            bad_dec.next_raw_frame(),
            Err(DaemonError::HolderProtocol { .. })
        ));
        Ok(())
    }

    #[test]
    fn nonblocking_conn_retains_partial_frames_and_drains_incoming_after_write_epipe()
    -> Result<(), Box<dyn core::error::Error>> {
        let (left_sock, right_sock) = UnixStream::pair()?;
        let mut sender = NonblockingFramedConn::new(left_sock, 512 * 1024)?;
        let mut receiver = NonblockingFramedConn::new(right_sock, 512 * 1024)?;

        // 1. Saturate kernel socket buffer without reading on `receiver`, then enqueue a control
        //    frame behind the partial write and verify exact frame integrity once `receiver` drains!
        let payload = vec![b'm'; 16_384];
        let mut queued_frames = 0_usize;
        while sender.enqueue_frame(0x01, &payload)? {
            queued_frames += 1;
            sender.flush_nonblocking()?;
            if sender.has_pending_writes() {
                break;
            }
        }
        assert!(queued_frames >= 1);
        // Append a trailing control frame `0x03` behind the partially written `0x01` frame.
        assert!(sender.enqueue_frame(0x03, b"CTRL")?);

        let mut received = Vec::new();
        while received.len() < queued_frames + 1 {
            let _ = sender.flush_nonblocking();
            let _ = receiver.read_available_chunks(8)?;
            while let Some(frame) = receiver.next_raw_frame()? {
                received.push(frame);
            }
        }
        for frame in &received[..queued_frames] {
            assert_eq!(frame.0, 0x01);
            assert_eq!(frame.1.len(), payload.len());
        }
        assert_eq!(received[queued_frames], (0x03, b"CTRL".to_vec()));

        // 2. Half-close / `EPIPE` resilience: `sender` transmits a final frame and immediately drops
        //    while `receiver` has an outbound frame queued (so `receiver.flush_nonblocking()` hits `EPIPE`).
        //    `receiver` MUST still read and decode `sender`'s final frame!
        assert!(receiver.enqueue_frame(0x10, b"outbound-before-peer-drop")?);
        assert!(sender.enqueue_frame(0x03, b"FINAL_BEFORE_DROP")?);
        sender.flush_nonblocking()?;
        // Use `shutdown(Shutdown::Write)` rather than relying solely on `close(2)` refcount drop
        // so concurrent `fork()` calls in sibling tests on macOS (which lacks `SOCK_CLOEXEC`)
        // cannot hold the peer descriptor open and suppress `EPIPE` / `EOF`.
        sender.stream.shutdown(std::net::Shutdown::Write)?;
        receiver.stream.shutdown(std::net::Shutdown::Write)?;
        drop(sender);

        // `receiver` write fails (`write_broken = true`), yet `read_available_chunks` still recovers `FINAL_BEFORE_DROP`.
        let _ = receiver.flush_nonblocking();
        assert!(receiver.is_write_broken());
        let _ = receiver.read_available_chunks(8)?;
        assert_eq!(
            receiver.next_raw_frame()?,
            Some((0x03, b"FINAL_BEFORE_DROP".to_vec()))
        );
        assert!(receiver.is_read_closed());
        Ok(())
    }
}
