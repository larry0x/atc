use {
    crate::{
        error::DaemonError,
        fd_util::set_fd_cloexec,
        holder_ipc::FrameDecoder,
        terminal::flow::{
            HolderCommand, HolderEvent, HolderHello, TerminalWindowSize, decode_holder_event,
            encode_holder_command,
        },
        transport::verify_peer_uid_value,
    },
    std::{io::ErrorKind, path::Path},
    tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{
            UnixStream,
            unix::{OwnedReadHalf, OwnedWriteHalf},
        },
    },
};

const READER_SCRATCH_LEN: usize = 16_384;
const WRITER_COMPACT_THRESHOLD: usize = 65_536;

/// Asynchronous read half of a connected `holders/<tab_id>.sock` session.
///
/// Retains the incremental [`FrameDecoder`] across [`HolderClient::connect`] and
/// [`HolderClient::into_split`] so events coalesced behind `HolderHello` in the initial
/// socket read are never dropped.
#[derive(Debug)]
pub struct HolderReader {
    stream: OwnedReadHalf,
    decoder: FrameDecoder,
    scratch: Vec<u8>,
}

impl HolderReader {
    fn new(stream: OwnedReadHalf) -> Self {
        Self {
            stream,
            decoder: FrameDecoder::new(),
            scratch: vec![0_u8; READER_SCRATCH_LEN],
        }
    }

    /// Reads and decodes the next [`HolderEvent`] frame, returning `Ok(None)` on clean EOF.
    ///
    /// Cancel-safe: dropping the returned future before completion leaves any unread wire bytes
    /// intact in the kernel socket buffer and [`FrameDecoder`].
    pub async fn next_event(&mut self) -> Result<Option<HolderEvent>, DaemonError> {
        loop {
            if let Some((tag, payload)) = self.decoder.next_raw_frame()? {
                return Ok(Some(decode_holder_event(tag, &payload)?));
            }
            match self.stream.read(&mut self.scratch).await {
                Ok(0) => return Ok(None),
                Ok(n) => {
                    self.decoder.push_bytes(&self.scratch[..n])?;
                },
                Err(source) => {
                    return Err(DaemonError::Io {
                        context: "reading HolderEvent from pty-holder socket",
                        source,
                    });
                },
            }
        }
    }

    /// Consumes this reader and returns `(stream, decoder)` without discarding buffered unread bytes.
    pub fn into_parts(self) -> (OwnedReadHalf, FrameDecoder) {
        (self.stream, self.decoder)
    }
}

/// Asynchronous write half of a connected `holders/<tab_id>.sock` session.
///
/// Buffers encoded wire frames internally so interrupted or timed-out writes can be resumed
/// cleanly via [`Self::flush_pending`] without ever tearing or interleaving frames on the wire.
#[derive(Debug)]
pub struct HolderWriter {
    stream: OwnedWriteHalf,
    pending: Vec<u8>,
    written: usize,
}

impl HolderWriter {
    fn new(stream: OwnedWriteHalf) -> Self {
        Self {
            stream,
            pending: Vec::new(),
            written: 0,
        }
    }

    /// Returns `true` when unsent wire bytes remain buffered in this writer.
    pub fn has_pending_bytes(&self) -> bool {
        self.written < self.pending.len()
    }

    /// Returns the number of buffered unsent wire bytes.
    pub fn pending_len(&self) -> usize {
        self.pending.len().saturating_sub(self.written)
    }

    /// Appends an encoded [`HolderCommand`] frame to the outbound buffer without awaiting I/O.
    pub fn queue_command(&mut self, cmd: &HolderCommand) -> Result<(), DaemonError> {
        let frame = encode_holder_command(cmd)?;
        if self.written == self.pending.len() {
            self.pending = frame;
            self.written = 0;
        } else {
            if self.written >= WRITER_COMPACT_THRESHOLD {
                self.pending.drain(..self.written);
                self.written = 0;
            }
            self.pending.extend_from_slice(&frame);
        }
        Ok(())
    }

    /// Non-blockingly writes as many queued bytes as the kernel socket buffer currently accepts.
    ///
    /// Returns `Ok(true)` when the outbound buffer is completely drained, or `Ok(false)` when
    /// the socket returned `WouldBlock` with bytes still queued.
    pub fn try_flush_pending(&mut self) -> Result<bool, DaemonError> {
        while self.written < self.pending.len() {
            match self.stream.try_write(&self.pending[self.written..]) {
                Ok(0) => {
                    return Err(DaemonError::Io {
                        context: "writing HolderCommand to pty-holder socket",
                        source: std::io::Error::new(
                            ErrorKind::WriteZero,
                            "pty-holder socket write returned 0 bytes",
                        ),
                    });
                },
                Ok(n) => {
                    self.written += n;
                },
                Err(err) if err.kind() == ErrorKind::WouldBlock => {
                    return Ok(false);
                },
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(source) => {
                    return Err(DaemonError::Io {
                        context: "writing HolderCommand to pty-holder socket",
                        source,
                    });
                },
            }
        }
        self.pending.clear();
        self.written = 0;
        Ok(true)
    }

    /// Awaits kernel socket writability until all buffered wire bytes have been written.
    ///
    /// Cancel-safe: dropping the returned future preserves the exact unwritten tail in `self`.
    pub async fn flush_pending(&mut self) -> Result<(), DaemonError> {
        while self.written < self.pending.len() {
            match self.stream.write(&self.pending[self.written..]).await {
                Ok(0) => {
                    return Err(DaemonError::Io {
                        context: "writing HolderCommand to pty-holder socket",
                        source: std::io::Error::new(
                            ErrorKind::WriteZero,
                            "pty-holder socket write returned 0 bytes",
                        ),
                    });
                },
                Ok(n) => {
                    self.written += n;
                },
                Err(source) => {
                    return Err(DaemonError::Io {
                        context: "writing HolderCommand to pty-holder socket",
                        source,
                    });
                },
            }
        }
        self.pending.clear();
        self.written = 0;
        Ok(())
    }

    /// Encodes `cmd`, appends it behind any pending frame tail, and flushes the outbound buffer.
    ///
    /// Callers transmitting [`HolderCommand::Input`] must respect `pty-holder`'s advertised
    /// [`crate::terminal::flow::ClientInputFlow`] credit window.
    pub async fn send_command(&mut self, cmd: &HolderCommand) -> Result<(), DaemonError> {
        self.queue_command(cmd)?;
        self.flush_pending().await
    }

    /// Sends a single [`HolderCommand::Input`] frame.
    ///
    /// Callers must ensure `bytes.len()` fits within the available [`crate::terminal::flow::ClientInputFlow`]
    /// credit window so `pty-holder` does not disconnect on a credit violation.
    pub async fn send_input_chunk(&mut self, bytes: &[u8]) -> Result<(), DaemonError> {
        self.send_command(&HolderCommand::Input(bytes.to_vec()))
            .await
    }

    /// Sends [`HolderCommand::Resize`].
    pub async fn send_resize(&mut self, size: TerminalWindowSize) -> Result<(), DaemonError> {
        self.send_command(&HolderCommand::Resize(size)).await
    }

    /// Sends [`HolderCommand::Shutdown`].
    pub async fn send_shutdown(&mut self) -> Result<(), DaemonError> {
        self.send_command(&HolderCommand::Shutdown).await
    }

    /// Consumes this writer and returns `(stream, pending_bytes)` containing any unwritten frame
    /// tail that must be flushed before transmitting subsequent frames on `stream`.
    pub fn into_parts(self) -> (OwnedWriteHalf, Vec<u8>) {
        let remaining = if self.written == 0 {
            self.pending
        } else if self.written < self.pending.len() {
            self.pending[self.written..].to_vec()
        } else {
            Vec::new()
        };
        (self.stream, remaining)
    }
}

/// Asynchronous client connection to a detached `atcd pty-holder` Unix domain socket.
#[derive(Debug)]
pub struct HolderClient {
    reader: HolderReader,
    writer: HolderWriter,
}

impl HolderClient {
    /// Connects non-blockingly to `socket_path`, sets `FD_CLOEXEC`, verifies peer effective UID
    /// matches `geteuid()`, and completes the initial [`HolderHello`] handshake.
    ///
    /// Any events coalesced in the same socket read behind `HolderHello` remain buffered inside
    /// the returned client's [`HolderReader`] and are delivered in order on subsequent calls to
    /// [`Self::next_event`] (including after [`Self::into_split`]).
    pub async fn connect(socket_path: &Path) -> Result<(Self, HolderHello), DaemonError> {
        let stream =
            UnixStream::connect(socket_path)
                .await
                .map_err(|source| DaemonError::PathIo {
                    context: "connecting to pty-holder Unix domain socket",
                    path: socket_path.to_path_buf(),
                    source,
                })?;
        set_fd_cloexec(&stream)?;
        let cred = stream.peer_cred().map_err(|source| DaemonError::Io {
            context: "reading pty-holder peer credentials",
            source,
        })?;
        verify_peer_uid_value(nix::unistd::Uid::effective().as_raw(), cred.uid())?;

        let (read_half, write_half) = stream.into_split();
        let mut reader = HolderReader::new(read_half);
        let writer = HolderWriter::new(write_half);

        match reader.next_event().await? {
            Some(HolderEvent::Hello(hello)) => Ok((Self { reader, writer }, hello)),
            Some(other) => Err(DaemonError::HolderProtocol {
                context: "reading initial HolderHello",
                detail: format!("expected HolderEvent::Hello, received {other:?}"),
            }),
            None => Err(DaemonError::HolderProtocol {
                context: "reading initial HolderHello",
                detail: "pty-holder closed connection before sending HolderHello".to_owned(),
            }),
        }
    }

    /// Splits this connection into lock-free [`HolderReader`] and [`HolderWriter`] halves for
    /// independent asynchronous read and write tasks.
    pub fn into_split(self) -> (HolderReader, HolderWriter) {
        (self.reader, self.writer)
    }

    /// Borrows the read and write halves simultaneously for single-task `tokio::select!` loops.
    pub fn split_mut(&mut self) -> (&mut HolderReader, &mut HolderWriter) {
        (&mut self.reader, &mut self.writer)
    }

    pub fn reader_mut(&mut self) -> &mut HolderReader {
        &mut self.reader
    }

    pub fn writer_mut(&mut self) -> &mut HolderWriter {
        &mut self.writer
    }

    /// Reads the next [`HolderEvent`] from `pty-holder`, returning `Ok(None)` on clean EOF.
    pub async fn next_event(&mut self) -> Result<Option<HolderEvent>, DaemonError> {
        self.reader.next_event().await
    }

    /// Flushes any previously queued outbound command bytes.
    pub async fn flush_pending(&mut self) -> Result<(), DaemonError> {
        self.writer.flush_pending().await
    }

    /// Encodes and writes `cmd` to `pty-holder`.
    pub async fn send_command(&mut self, cmd: &HolderCommand) -> Result<(), DaemonError> {
        self.writer.send_command(cmd).await
    }

    /// Sends a single [`HolderCommand::Input`] frame.
    pub async fn send_input_chunk(&mut self, bytes: &[u8]) -> Result<(), DaemonError> {
        self.writer.send_input_chunk(bytes).await
    }

    /// Sends [`HolderCommand::Resize`].
    pub async fn send_resize(&mut self, size: TerminalWindowSize) -> Result<(), DaemonError> {
        self.writer.send_resize(size).await
    }

    /// Sends [`HolderCommand::Shutdown`].
    pub async fn send_shutdown(&mut self) -> Result<(), DaemonError> {
        self.writer.send_shutdown().await
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            holder_ipc::{MAX_HOLDER_FRAME_PAYLOAD_LEN, encode_raw_frame},
            terminal::flow::{decode_holder_command, encode_holder_event},
            transport::bind_private_unix_listener,
        },
        atc_protocol::TabId,
        core::time::Duration,
        std::{fs, path::PathBuf},
        tokio::net::UnixListener,
    };

    fn sample_hello(tab_id: TabId) -> HolderHello {
        HolderHello {
            tab_id,
            holder_pid: 4242,
            shell_pid: 4243,
            ring_start_offset: 0,
            ring_end_offset: 12,
            current_title: "Terminal".to_owned(),
            child_exit_code: None,
            pty_input_closed: false,
            input_queue_capacity: 1_048_576,
            input_queue_available: 1_048_576,
        }
    }

    #[tokio::test]
    async fn connect_and_into_split_preserve_events_coalesced_behind_hello()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = PathBuf::from(format!("/tmp/atc-hc-coalesce-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&root, fs::Permissions::from_mode(0o700))?;
        }
        let sock_path = root.join("holder.sock");
        let std_listener = bind_private_unix_listener(&sock_path)?;
        std_listener.set_nonblocking(true)?;
        let listener = UnixListener::from_std(std_listener)?;

        let tab_id = TabId::from_bytes([0x41; 16]);
        let expected_hello = sample_hello(tab_id);
        let server_hello = expected_hello.clone();

        let server_task = tokio::spawn(async move {
            let (mut peer, _) = listener.accept().await.map_err(|source| DaemonError::Io {
                context: "accepting mock holder client",
                source,
            })?;
            let mut coalesced = Vec::new();
            coalesced.extend_from_slice(&encode_holder_event(&HolderEvent::Hello(server_hello))?);
            coalesced.extend_from_slice(&encode_holder_event(&HolderEvent::Output {
                stream_offset: 12,
                data: b"buffered-behind-hello".to_vec(),
            })?);
            coalesced.extend_from_slice(&encode_holder_event(&HolderEvent::TitleChanged {
                title: "coalesced-title".to_owned(),
            })?);
            peer.write_all(&coalesced)
                .await
                .map_err(|source| DaemonError::Io {
                    context: "writing coalesced mock holder events",
                    source,
                })?;

            // Read back Resize + Shutdown sent from the split writer half.
            let mut dec = FrameDecoder::new();
            let mut buf = [0_u8; 256];
            let mut cmds = Vec::new();
            while cmds.len() < 2 {
                let n = peer
                    .read(&mut buf)
                    .await
                    .map_err(|source| DaemonError::Io {
                        context: "reading mock holder commands",
                        source,
                    })?;
                if n == 0 {
                    break;
                }
                dec.push_bytes(&buf[..n])?;
                while let Some((tag, payload)) = dec.next_raw_frame()? {
                    cmds.push(decode_holder_command(tag, &payload)?);
                }
            }
            Ok::<Vec<HolderCommand>, DaemonError>(cmds)
        });

        let (client, hello) = HolderClient::connect(&sock_path).await?;
        assert_eq!(hello, expected_hello);

        let (mut reader, mut writer) = client.into_split();
        assert_eq!(
            reader.next_event().await?,
            Some(HolderEvent::Output {
                stream_offset: 12,
                data: b"buffered-behind-hello".to_vec(),
            })
        );
        assert_eq!(
            reader.next_event().await?,
            Some(HolderEvent::TitleChanged {
                title: "coalesced-title".to_owned(),
            })
        );

        let resize = TerminalWindowSize {
            cols: 120,
            rows: 40,
            pixel_w: 1200,
            pixel_h: 800,
        };
        writer.send_resize(resize).await?;
        writer.send_shutdown().await?;

        let received_cmds = server_task.await??;
        assert_eq!(received_cmds, vec![
            HolderCommand::Resize(resize),
            HolderCommand::Shutdown,
        ]);
        assert_eq!(reader.next_event().await?, None);

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[tokio::test]
    async fn connect_rejects_oversized_header_and_non_hello_first_frame()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = PathBuf::from(format!("/tmp/atc-hc-proto-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&root, fs::Permissions::from_mode(0o700))?;
        }
        let sock_path = root.join("holder.sock");
        let std_listener = bind_private_unix_listener(&sock_path)?;
        std_listener.set_nonblocking(true)?;
        let listener = UnixListener::from_std(std_listener)?;

        // Case 1: first frame is not Hello.
        let accept1 = tokio::spawn(async move {
            let (mut peer1, _) = listener.accept().await.map_err(|source| DaemonError::Io {
                context: "accepting mock holder peer 1",
                source,
            })?;
            peer1
                .write_all(&encode_holder_event(&HolderEvent::ChildExited {
                    exit_code: 0,
                })?)
                .await
                .map_err(|source| DaemonError::Io {
                    context: "writing non-Hello initial frame",
                    source,
                })?;
            drop(peer1);

            // Case 2: header declares payload exceeding MAX_HOLDER_FRAME_PAYLOAD_LEN.
            let (mut peer2, _) = listener.accept().await.map_err(|source| DaemonError::Io {
                context: "accepting mock holder peer 2",
                source,
            })?;
            let bad_len = u32::try_from(MAX_HOLDER_FRAME_PAYLOAD_LEN + 1).expect("fits u32");
            let mut bad_hdr = Vec::from(bad_len.to_be_bytes());
            bad_hdr.push(0x10);
            peer2
                .write_all(&bad_hdr)
                .await
                .map_err(|source| DaemonError::Io {
                    context: "writing oversized header frame",
                    source,
                })?;
            Ok::<(), DaemonError>(())
        });

        assert!(matches!(
            HolderClient::connect(&sock_path).await,
            Err(DaemonError::HolderProtocol { .. })
        ));
        assert!(matches!(
            HolderClient::connect(&sock_path).await,
            Err(DaemonError::HolderProtocol { .. })
        ));
        accept1.await??;

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[tokio::test]
    async fn writer_preserves_frame_boundaries_after_timeout_cancellation()
    -> Result<(), Box<dyn core::error::Error>> {
        let (client_sock, mut server_sock) = UnixStream::pair()?;
        let (read_half, write_half) = client_sock.into_split();
        let _reader = HolderReader::new(read_half);
        let mut writer = HolderWriter::new(write_half);

        // Saturate the socket send buffer by sending 64-KiB Input frames without reading on server.
        let big_chunk = vec![b'q'; 65_536];
        let mut queued_input_frames = 0_usize;
        for _ in 0..32 {
            queued_input_frames += 1;
            let res = tokio::time::timeout(
                Duration::from_millis(25),
                writer.send_input_chunk(&big_chunk),
            )
            .await;
            if res.is_err() {
                // Timed out mid-frame: pending buffer must retain the exact remaining tail.
                assert!(writer.has_pending_bytes());
                break;
            }
            res??;
        }
        assert!(
            writer.has_pending_bytes(),
            "expected UnixStream send buffer to saturate when peer does not read"
        );

        // Queue a trailing Shutdown frame behind the interrupted partial Input frame.
        writer.queue_command(&HolderCommand::Shutdown)?;

        // Drain on server concurrently while writer flushes the pending buffer to completion.
        let reader_task = tokio::spawn(async move {
            let mut dec = FrameDecoder::new();
            let mut buf = [0_u8; 16_384];
            let mut decoded = Vec::new();
            while decoded.len() < queued_input_frames + 1 {
                let n = server_sock
                    .read(&mut buf)
                    .await
                    .map_err(|source| DaemonError::Io {
                        context: "reading framed commands from test socketpair",
                        source,
                    })?;
                if n == 0 {
                    break;
                }
                dec.push_bytes(&buf[..n])?;
                while let Some((tag, payload)) = dec.next_raw_frame()? {
                    decoded.push(decode_holder_command(tag, &payload)?);
                }
            }
            Ok::<Vec<HolderCommand>, DaemonError>(decoded)
        });

        writer.flush_pending().await?;
        assert!(!writer.has_pending_bytes());

        let decoded = reader_task.await??;
        assert_eq!(decoded.len(), queued_input_frames + 1);
        for cmd in &decoded[..queued_input_frames] {
            assert_eq!(cmd, &HolderCommand::Input(big_chunk.clone()));
        }
        assert_eq!(decoded[queued_input_frames], HolderCommand::Shutdown);

        // Sanity-check raw frame encoder matches `encode_holder_command`.
        assert_eq!(
            encode_holder_command(&HolderCommand::Shutdown)?,
            encode_raw_frame(crate::terminal::flow::CMD_TAG_SHUTDOWN, &[])?
        );
        Ok(())
    }

    #[tokio::test]
    async fn into_parts_preserves_buffered_reader_frames_and_pending_writer_bytes()
    -> Result<(), Box<dyn core::error::Error>> {
        let (client_sock, mut server_sock) = UnixStream::pair()?;
        let (read_half, write_half) = client_sock.into_split();
        let mut reader = HolderReader::new(read_half);
        let mut writer = HolderWriter::new(write_half);

        // Coalesce two events into one socket write so the second remains buffered inside `decoder`.
        let mut wire = Vec::new();
        wire.extend_from_slice(&encode_holder_event(&HolderEvent::TitleChanged {
            title: "first".to_owned(),
        })?);
        wire.extend_from_slice(&encode_holder_event(&HolderEvent::TitleChanged {
            title: "second".to_owned(),
        })?);
        server_sock.write_all(&wire).await?;

        assert_eq!(
            reader.next_event().await?,
            Some(HolderEvent::TitleChanged {
                title: "first".to_owned(),
            })
        );
        let (_raw_read, mut decoder) = reader.into_parts();
        let (tag, payload) = decoder
            .next_raw_frame()?
            .expect("second coalesced event must remain buffered in FrameDecoder");
        assert_eq!(
            decode_holder_event(tag, &payload)?,
            HolderEvent::TitleChanged {
                title: "second".to_owned(),
            }
        );

        // Queue a Shutdown frame without flushing so `into_parts()` returns the exact wire tail.
        writer.queue_command(&HolderCommand::Shutdown)?;
        let (_raw_write, pending) = writer.into_parts();
        assert_eq!(pending, encode_holder_command(&HolderCommand::Shutdown)?);
        Ok(())
    }
}
