use {
    crate::{
        acp::flow::{
            AcpHolderCommand, AcpHolderEvent, AcpHolderHello, AcpHolderRequestId,
            decode_acp_holder_event, encode_acp_holder_command,
        },
        error::DaemonError,
        fd_util::set_fd_cloexec,
        holder_ipc::FrameDecoder,
        transport::verify_peer_uid_value,
    },
    atc_protocol::{PromptBlock, UtcTimestamp},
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

/// Asynchronous read half of a connected `holders/<tab_id>.sock` ACP holder session.
///
/// Retains the incremental [`FrameDecoder`] across [`AcpHolderClient::connect`] and
/// [`AcpHolderClient::into_split`] so events coalesced behind [`AcpHolderHello`] in the initial
/// socket read are never dropped.
#[derive(Debug)]
pub struct AcpHolderReader {
    stream: OwnedReadHalf,
    decoder: FrameDecoder,
    scratch: Vec<u8>,
}

impl AcpHolderReader {
    fn new(stream: OwnedReadHalf) -> Self {
        Self {
            stream,
            decoder: FrameDecoder::new(),
            scratch: vec![0_u8; READER_SCRATCH_LEN],
        }
    }

    /// Reads and decodes the next [`AcpHolderEvent`] frame, returning `Ok(None)` on clean EOF.
    ///
    /// Cancel-safe: dropping the returned future before completion leaves any unread wire bytes
    /// intact in the kernel socket buffer and [`FrameDecoder`].
    pub async fn next_event(&mut self) -> Result<Option<AcpHolderEvent>, DaemonError> {
        loop {
            if let Some((tag, payload)) = self.decoder.next_raw_frame()? {
                return Ok(Some(decode_acp_holder_event(tag, &payload)?));
            }
            match self.stream.read(&mut self.scratch).await {
                Ok(0) => return Ok(None),
                Ok(n) => {
                    self.decoder.push_bytes(&self.scratch[..n])?;
                },
                Err(source) => {
                    return Err(DaemonError::Io {
                        context: "reading AcpHolderEvent from acp-holder socket",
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

/// Asynchronous write half of a connected `holders/<tab_id>.sock` ACP holder session.
///
/// Buffers encoded wire frames internally so interrupted or timed-out writes can be resumed
/// cleanly via [`Self::flush_pending`] without ever tearing or interleaving frames on the wire.
#[derive(Debug)]
pub struct AcpHolderWriter {
    stream: OwnedWriteHalf,
    pending: Vec<u8>,
    written: usize,
}

impl AcpHolderWriter {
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

    /// Appends an encoded [`AcpHolderCommand`] frame to the outbound buffer without awaiting I/O.
    pub fn queue_command(&mut self, cmd: &AcpHolderCommand) -> Result<(), DaemonError> {
        let frame = encode_acp_holder_command(cmd)?;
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
                        context: "writing AcpHolderCommand to acp-holder socket",
                        source: std::io::Error::new(
                            ErrorKind::WriteZero,
                            "acp-holder socket write returned 0 bytes",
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
                        context: "writing AcpHolderCommand to acp-holder socket",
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
                        context: "writing AcpHolderCommand to acp-holder socket",
                        source: std::io::Error::new(
                            ErrorKind::WriteZero,
                            "acp-holder socket write returned 0 bytes",
                        ),
                    });
                },
                Ok(n) => {
                    self.written += n;
                },
                Err(source) => {
                    return Err(DaemonError::Io {
                        context: "writing AcpHolderCommand to acp-holder socket",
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
    pub async fn send_command(&mut self, cmd: &AcpHolderCommand) -> Result<(), DaemonError> {
        self.queue_command(cmd)?;
        self.flush_pending().await
    }

    /// Sends [`AcpHolderCommand::SendPrompt`].
    pub async fn send_prompt(
        &mut self,
        request_id: AcpHolderRequestId,
        blocks: &[PromptBlock],
        submitted_at_utc: &UtcTimestamp,
    ) -> Result<(), DaemonError> {
        self.send_command(&AcpHolderCommand::SendPrompt {
            request_id,
            blocks: blocks.to_vec(),
            submitted_at_utc: submitted_at_utc.clone(),
        })
        .await
    }

    /// Sends [`AcpHolderCommand::CancelTurn`].
    pub async fn send_cancel_turn(
        &mut self,
        request_id: AcpHolderRequestId,
    ) -> Result<(), DaemonError> {
        self.send_command(&AcpHolderCommand::CancelTurn { request_id })
            .await
    }

    /// Sends [`AcpHolderCommand::GetState`].
    pub async fn send_get_state(
        &mut self,
        request_id: AcpHolderRequestId,
    ) -> Result<(), DaemonError> {
        self.send_command(&AcpHolderCommand::GetState { request_id })
            .await
    }

    /// Sends [`AcpHolderCommand::Shutdown`].
    pub async fn send_shutdown(&mut self) -> Result<(), DaemonError> {
        self.send_command(&AcpHolderCommand::Shutdown).await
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

/// Asynchronous client connection to a detached `atcd acp-holder` Unix domain socket.
#[derive(Debug)]
pub struct AcpHolderClient {
    reader: AcpHolderReader,
    writer: AcpHolderWriter,
}

impl AcpHolderClient {
    /// Connects non-blockingly to `socket_path`, sets `FD_CLOEXEC`, verifies peer effective UID
    /// matches `geteuid()`, and completes the initial [`AcpHolderHello`] handshake.
    ///
    /// Any events coalesced in the same socket read behind [`AcpHolderHello`] remain buffered
    /// inside the returned client's [`AcpHolderReader`] and are delivered in order on subsequent
    /// calls to [`Self::next_event`] (including after [`Self::into_split`]).
    pub async fn connect(socket_path: &Path) -> Result<(Self, AcpHolderHello), DaemonError> {
        let stream =
            UnixStream::connect(socket_path)
                .await
                .map_err(|source| DaemonError::PathIo {
                    context: "connecting to acp-holder Unix domain socket",
                    path: socket_path.to_path_buf(),
                    source,
                })?;
        set_fd_cloexec(&stream)?;
        let cred = stream.peer_cred().map_err(|source| DaemonError::Io {
            context: "reading acp-holder peer credentials",
            source,
        })?;
        verify_peer_uid_value(nix::unistd::Uid::effective().as_raw(), cred.uid())?;

        let (read_half, write_half) = stream.into_split();
        let mut reader = AcpHolderReader::new(read_half);
        let writer = AcpHolderWriter::new(write_half);

        match reader.next_event().await? {
            Some(AcpHolderEvent::Hello(hello)) => Ok((Self { reader, writer }, hello)),
            Some(other) => Err(DaemonError::HolderProtocol {
                context: "reading initial AcpHolderHello",
                detail: format!("expected AcpHolderEvent::Hello, received {other:?}"),
            }),
            None => Err(DaemonError::HolderProtocol {
                context: "reading initial AcpHolderHello",
                detail: "acp-holder closed connection before sending AcpHolderHello".to_owned(),
            }),
        }
    }

    /// Splits this connection into lock-free [`AcpHolderReader`] and [`AcpHolderWriter`] halves
    /// for independent asynchronous read and write tasks.
    pub fn into_split(self) -> (AcpHolderReader, AcpHolderWriter) {
        (self.reader, self.writer)
    }

    /// Borrows the read and write halves simultaneously for single-task `tokio::select!` loops.
    pub fn split_mut(&mut self) -> (&mut AcpHolderReader, &mut AcpHolderWriter) {
        (&mut self.reader, &mut self.writer)
    }

    pub fn reader_mut(&mut self) -> &mut AcpHolderReader {
        &mut self.reader
    }

    pub fn writer_mut(&mut self) -> &mut AcpHolderWriter {
        &mut self.writer
    }

    /// Reads the next [`AcpHolderEvent`] from `acp-holder`, returning `Ok(None)` on clean EOF.
    pub async fn next_event(&mut self) -> Result<Option<AcpHolderEvent>, DaemonError> {
        self.reader.next_event().await
    }

    /// Flushes any previously queued outbound command bytes.
    pub async fn flush_pending(&mut self) -> Result<(), DaemonError> {
        self.writer.flush_pending().await
    }

    /// Encodes and writes `cmd` to `acp-holder`.
    pub async fn send_command(&mut self, cmd: &AcpHolderCommand) -> Result<(), DaemonError> {
        self.writer.send_command(cmd).await
    }

    /// Sends [`AcpHolderCommand::SendPrompt`].
    pub async fn send_prompt(
        &mut self,
        request_id: AcpHolderRequestId,
        blocks: &[PromptBlock],
        submitted_at_utc: &UtcTimestamp,
    ) -> Result<(), DaemonError> {
        self.writer
            .send_prompt(request_id, blocks, submitted_at_utc)
            .await
    }

    /// Sends [`AcpHolderCommand::CancelTurn`].
    pub async fn send_cancel_turn(
        &mut self,
        request_id: AcpHolderRequestId,
    ) -> Result<(), DaemonError> {
        self.writer.send_cancel_turn(request_id).await
    }

    /// Sends [`AcpHolderCommand::GetState`].
    pub async fn send_get_state(
        &mut self,
        request_id: AcpHolderRequestId,
    ) -> Result<(), DaemonError> {
        self.writer.send_get_state(request_id).await
    }

    /// Sends [`AcpHolderCommand::Shutdown`].
    pub async fn send_shutdown(&mut self) -> Result<(), DaemonError> {
        self.writer.send_shutdown().await
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            acp::flow::{
                ACP_CMD_TAG_SHUTDOWN, ACP_EVT_TAG_HELLO, decode_acp_holder_command,
                encode_acp_holder_event,
            },
            holder_ipc::{MAX_HOLDER_FRAME_PAYLOAD_LEN, encode_raw_frame},
            transport::bind_private_unix_listener,
        },
        atc_protocol::{
            ActivityStatus, AgentTabSnapshot, AgentUpdate, HarnessKind, NEW_AGENT_TAB_TITLE, TabId,
        },
        core::time::Duration,
        std::{
            fs,
            os::unix::fs::PermissionsExt,
            path::PathBuf,
            sync::atomic::{AtomicU64, Ordering},
        },
        tokio::net::UnixListener,
    };

    static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

    fn sample_ts(offset_ms: i64) -> UtcTimestamp {
        UtcTimestamp::from_unix_millis(1_798_800_000_000 + offset_ms).expect("valid timestamp")
    }

    fn sample_snapshot(tab_id: TabId) -> AgentTabSnapshot {
        AgentTabSnapshot {
            tab_id,
            title: NEW_AGENT_TAB_TITLE.to_owned(),
            status: ActivityStatus::Idle,
            prompt_count: 0,
            entries: Vec::new(),
        }
    }

    fn sample_hello(tab_id: TabId) -> AcpHolderHello {
        AcpHolderHello {
            tab_id,
            harness: HarnessKind::Agy,
            holder_pid: 4242,
            harness_pid: 4243,
            acp_session_id: "sess-client-test".to_owned(),
            snapshot: sample_snapshot(tab_id),
            harness_exited: false,
        }
    }

    struct TempSockDir {
        root: PathBuf,
    }

    impl TempSockDir {
        fn new(label: &str) -> Result<Self, std::io::Error> {
            let seq = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
            let root = PathBuf::from(format!("/tmp/atc-ac-{label}-{}-{seq}", std::process::id()));
            let _ = fs::remove_dir_all(&root);
            fs::create_dir_all(&root)?;
            fs::set_permissions(&root, fs::Permissions::from_mode(0o700))?;
            Ok(Self { root })
        }

        fn path(&self) -> &Path {
            &self.root
        }
    }

    impl Drop for TempSockDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.root);
        }
    }

    #[tokio::test]
    async fn connect_and_into_split_preserve_events_coalesced_behind_hello()
    -> Result<(), Box<dyn core::error::Error>> {
        let dir = TempSockDir::new("coalesce")?;
        let sock_path = dir.path().join("holder.sock");
        let std_listener = bind_private_unix_listener(&sock_path)?;
        std_listener.set_nonblocking(true)?;
        let listener = UnixListener::from_std(std_listener)?;

        let tab_id = TabId::from_bytes([0x51; 16]);
        let expected_hello = sample_hello(tab_id);
        let server_hello = expected_hello.clone();
        let snapshot_evt = sample_snapshot(tab_id);
        let server_snapshot = snapshot_evt.clone();

        let server_task = tokio::spawn(async move {
            let (mut peer, _) = listener.accept().await.map_err(|source| DaemonError::Io {
                context: "accepting mock acp-holder client",
                source,
            })?;
            let mut coalesced = Vec::new();
            coalesced.extend_from_slice(&encode_acp_holder_event(&AcpHolderEvent::Hello(
                server_hello,
            ))?);
            coalesced.extend_from_slice(&encode_acp_holder_event(&AcpHolderEvent::AgentUpdated {
                updated_at_utc: sample_ts(10),
                update: AgentUpdate::TitleChanged {
                    title: "Coalesced Agent Title".to_owned(),
                },
            })?);
            coalesced.extend_from_slice(&encode_acp_holder_event(
                &AcpHolderEvent::CommandResult {
                    request_id: AcpHolderRequestId::new(1),
                    result: Ok(()),
                },
            )?);
            coalesced.extend_from_slice(&encode_acp_holder_event(
                &AcpHolderEvent::StateSnapshot {
                    request_id: AcpHolderRequestId::new(2),
                    snapshot: server_snapshot,
                },
            )?);
            peer.write_all(&coalesced)
                .await
                .map_err(|source| DaemonError::Io {
                    context: "writing coalesced mock ACP holder events",
                    source,
                })?;

            // Read back SendPrompt, CancelTurn, GetState, and Shutdown sent from split writer.
            let mut dec = FrameDecoder::new();
            let mut buf = [0_u8; 1024];
            let mut cmds = Vec::new();
            while cmds.len() < 4 {
                let n = peer
                    .read(&mut buf)
                    .await
                    .map_err(|source| DaemonError::Io {
                        context: "reading mock ACP holder commands",
                        source,
                    })?;
                if n == 0 {
                    break;
                }
                dec.push_bytes(&buf[..n])?;
                while let Some((tag, payload)) = dec.next_raw_frame()? {
                    cmds.push(decode_acp_holder_command(tag, &payload)?);
                }
            }
            Ok::<Vec<AcpHolderCommand>, DaemonError>(cmds)
        });

        let (client, hello) = AcpHolderClient::connect(&sock_path).await?;
        assert_eq!(hello, expected_hello);

        let (mut reader, mut writer) = client.into_split();
        assert_eq!(
            reader.next_event().await?,
            Some(AcpHolderEvent::AgentUpdated {
                updated_at_utc: sample_ts(10),
                update: AgentUpdate::TitleChanged {
                    title: "Coalesced Agent Title".to_owned(),
                },
            })
        );
        assert_eq!(
            reader.next_event().await?,
            Some(AcpHolderEvent::CommandResult {
                request_id: AcpHolderRequestId::new(1),
                result: Ok(()),
            })
        );
        assert_eq!(
            reader.next_event().await?,
            Some(AcpHolderEvent::StateSnapshot {
                request_id: AcpHolderRequestId::new(2),
                snapshot: snapshot_evt,
            })
        );

        let blocks = vec![PromptBlock::Text {
            text: "Hello ACP".to_owned(),
        }];
        writer
            .send_prompt(AcpHolderRequestId::new(1), &blocks, &sample_ts(20))
            .await?;
        writer.send_cancel_turn(AcpHolderRequestId::new(2)).await?;
        writer.send_get_state(AcpHolderRequestId::new(3)).await?;
        writer.send_shutdown().await?;

        let received_cmds = server_task.await??;
        assert_eq!(received_cmds, vec![
            AcpHolderCommand::SendPrompt {
                request_id: AcpHolderRequestId::new(1),
                blocks,
                submitted_at_utc: sample_ts(20),
            },
            AcpHolderCommand::CancelTurn {
                request_id: AcpHolderRequestId::new(2),
            },
            AcpHolderCommand::GetState {
                request_id: AcpHolderRequestId::new(3),
            },
            AcpHolderCommand::Shutdown,
        ]);
        assert_eq!(reader.next_event().await?, None);
        Ok(())
    }

    #[tokio::test]
    async fn connect_rejects_non_hello_eof_and_oversized_header()
    -> Result<(), Box<dyn core::error::Error>> {
        let dir = TempSockDir::new("proto")?;
        let sock_path = dir.path().join("holder.sock");
        let std_listener = bind_private_unix_listener(&sock_path)?;
        std_listener.set_nonblocking(true)?;
        let listener = UnixListener::from_std(std_listener)?;

        let server = tokio::spawn(async move {
            // Case 1: first frame is not Hello.
            let (mut peer1, _) = listener.accept().await.map_err(|source| DaemonError::Io {
                context: "accepting mock peer 1",
                source,
            })?;
            peer1
                .write_all(&encode_acp_holder_event(&AcpHolderEvent::HarnessExited {
                    exit_code: Some(0),
                    signal: None,
                })?)
                .await
                .map_err(|source| DaemonError::Io {
                    context: "writing non-Hello initial frame",
                    source,
                })?;
            drop(peer1);

            // Case 2: EOF before Hello.
            let (peer2, _) = listener.accept().await.map_err(|source| DaemonError::Io {
                context: "accepting mock peer 2",
                source,
            })?;
            drop(peer2);

            // Case 3: header declares payload exceeding MAX_HOLDER_FRAME_PAYLOAD_LEN.
            let (mut peer3, _) = listener.accept().await.map_err(|source| DaemonError::Io {
                context: "accepting mock peer 3",
                source,
            })?;
            let bad_len = u32::try_from(MAX_HOLDER_FRAME_PAYLOAD_LEN + 1).expect("fits u32");
            let mut bad_hdr = Vec::from(bad_len.to_be_bytes());
            bad_hdr.push(ACP_EVT_TAG_HELLO);
            peer3
                .write_all(&bad_hdr)
                .await
                .map_err(|source| DaemonError::Io {
                    context: "writing oversized header frame",
                    source,
                })?;
            Ok::<(), DaemonError>(())
        });

        assert!(matches!(
            AcpHolderClient::connect(&sock_path).await,
            Err(DaemonError::HolderProtocol { .. })
        ));
        assert!(matches!(
            AcpHolderClient::connect(&sock_path).await,
            Err(DaemonError::HolderProtocol { .. })
        ));
        assert!(matches!(
            AcpHolderClient::connect(&sock_path).await,
            Err(DaemonError::HolderProtocol { .. })
        ));
        server.await??;
        Ok(())
    }

    #[tokio::test]
    async fn writer_preserves_frame_boundaries_after_timeout_cancellation()
    -> Result<(), Box<dyn core::error::Error>> {
        let (client_sock, mut server_sock) = UnixStream::pair()?;
        let (read_half, write_half) = client_sock.into_split();
        let _reader = AcpHolderReader::new(read_half);
        let mut writer = AcpHolderWriter::new(write_half);

        // Saturate the socket send buffer with large SendPrompt frames while peer does not read.
        let big_text = "x".repeat(65_536);
        let big_blocks = vec![PromptBlock::Text { text: big_text }];
        let ts = sample_ts(100);
        let mut queued_prompts = 0_u64;
        for i in 1_u64..=32 {
            queued_prompts = i;
            let res = tokio::time::timeout(
                Duration::from_millis(25),
                writer.send_prompt(AcpHolderRequestId::new(i), &big_blocks, &ts),
            )
            .await;
            if res.is_err() {
                assert!(writer.has_pending_bytes());
                break;
            }
            res??;
        }
        assert!(
            writer.has_pending_bytes(),
            "expected UnixStream send buffer to saturate when peer does not read"
        );

        // Queue CancelTurn, GetState, and Shutdown behind the interrupted partial frame tail.
        let cancel_id = AcpHolderRequestId::new(queued_prompts + 1);
        let state_id = AcpHolderRequestId::new(queued_prompts + 2);
        writer.queue_command(&AcpHolderCommand::CancelTurn {
            request_id: cancel_id,
        })?;
        writer.queue_command(&AcpHolderCommand::GetState {
            request_id: state_id,
        })?;
        writer.queue_command(&AcpHolderCommand::Shutdown)?;

        let expected_total = usize::try_from(queued_prompts).expect("fits usize") + 3;
        let reader_task = tokio::spawn(async move {
            let mut dec = FrameDecoder::new();
            let mut buf = [0_u8; 16_384];
            let mut decoded = Vec::new();
            while decoded.len() < expected_total {
                let n = server_sock
                    .read(&mut buf)
                    .await
                    .map_err(|source| DaemonError::Io {
                        context: "reading framed ACP commands from test socketpair",
                        source,
                    })?;
                if n == 0 {
                    break;
                }
                dec.push_bytes(&buf[..n])?;
                while let Some((tag, payload)) = dec.next_raw_frame()? {
                    decoded.push(decode_acp_holder_command(tag, &payload)?);
                }
            }
            Ok::<Vec<AcpHolderCommand>, DaemonError>(decoded)
        });

        writer.flush_pending().await?;
        assert!(!writer.has_pending_bytes());
        assert_eq!(writer.pending_len(), 0);

        let decoded = reader_task.await??;
        assert_eq!(decoded.len(), expected_total);
        for i in 1_u64..=queued_prompts {
            let idx = usize::try_from(i - 1).expect("fits usize");
            assert_eq!(decoded[idx], AcpHolderCommand::SendPrompt {
                request_id: AcpHolderRequestId::new(i),
                blocks: big_blocks.clone(),
                submitted_at_utc: ts.clone(),
            });
        }
        let tail_start = usize::try_from(queued_prompts).expect("fits usize");
        assert_eq!(decoded[tail_start], AcpHolderCommand::CancelTurn {
            request_id: cancel_id,
        });
        assert_eq!(decoded[tail_start + 1], AcpHolderCommand::GetState {
            request_id: state_id,
        });
        assert_eq!(decoded[tail_start + 2], AcpHolderCommand::Shutdown);

        assert_eq!(
            encode_acp_holder_command(&AcpHolderCommand::Shutdown)?,
            encode_raw_frame(ACP_CMD_TAG_SHUTDOWN, &[])?
        );
        Ok(())
    }

    #[tokio::test]
    async fn into_parts_preserves_buffered_reader_frames_and_pending_writer_bytes()
    -> Result<(), Box<dyn core::error::Error>> {
        let (client_sock, mut server_sock) = UnixStream::pair()?;
        let (read_half, write_half) = client_sock.into_split();
        let mut reader = AcpHolderReader::new(read_half);
        let mut writer = AcpHolderWriter::new(write_half);

        let mut wire = Vec::new();
        wire.extend_from_slice(&encode_acp_holder_event(&AcpHolderEvent::CommandResult {
            request_id: AcpHolderRequestId::new(1),
            result: Ok(()),
        })?);
        wire.extend_from_slice(&encode_acp_holder_event(&AcpHolderEvent::HarnessExited {
            exit_code: Some(0),
            signal: None,
        })?);
        server_sock.write_all(&wire).await?;

        assert_eq!(
            reader.next_event().await?,
            Some(AcpHolderEvent::CommandResult {
                request_id: AcpHolderRequestId::new(1),
                result: Ok(()),
            })
        );
        let (_raw_read, mut decoder) = reader.into_parts();
        let (tag, payload) = decoder
            .next_raw_frame()?
            .expect("second coalesced event must remain buffered in FrameDecoder");
        assert_eq!(
            decode_acp_holder_event(tag, &payload)?,
            AcpHolderEvent::HarnessExited {
                exit_code: Some(0),
                signal: None,
            }
        );

        writer.queue_command(&AcpHolderCommand::Shutdown)?;
        assert!(writer.has_pending_bytes());
        assert_eq!(writer.pending_len(), 5);
        let (_raw_write, pending) = writer.into_parts();
        assert_eq!(
            pending,
            encode_acp_holder_command(&AcpHolderCommand::Shutdown)?
        );
        Ok(())
    }

    #[tokio::test]
    async fn try_flush_pending_drains_or_reports_would_block_cleanly()
    -> Result<(), Box<dyn core::error::Error>> {
        let (client_sock, mut server_sock) = UnixStream::pair()?;
        let (_read_half, write_half) = client_sock.into_split();
        let mut writer = AcpHolderWriter::new(write_half);

        writer.queue_command(&AcpHolderCommand::GetState {
            request_id: AcpHolderRequestId::new(9),
        })?;
        assert!(writer.try_flush_pending()?);
        assert!(!writer.has_pending_bytes());

        let mut buf = [0_u8; 256];
        let n = server_sock.read(&mut buf).await?;
        let mut dec = FrameDecoder::new();
        dec.push_bytes(&buf[..n])?;
        let (tag, payload) = dec.next_raw_frame()?.expect("decoded GetState frame");
        assert_eq!(
            decode_acp_holder_command(tag, &payload)?,
            AcpHolderCommand::GetState {
                request_id: AcpHolderRequestId::new(9),
            }
        );
        Ok(())
    }
}
