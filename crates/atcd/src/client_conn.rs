use {
    atc_protocol::{
        ClientFrame, FrameDecoder, ServerControl, TabId, encode_server_control,
        encode_terminal_output,
    },
    core::time::Duration,
    std::{
        collections::HashMap,
        sync::{
            Arc, Mutex, PoisonError,
            atomic::{AtomicBool, Ordering},
        },
    },
    tokio::{
        io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
        sync::{mpsc, oneshot, watch},
        task::JoinSet,
    },
};

const CLIENT_READ_SCRATCH_LEN: usize = 16_384;
const CONTROL_CHANNEL_CAPACITY: usize = 1_024;
const TERMINAL_CHANNEL_CAPACITY: usize = 64;

/// Maximum wall-clock duration allowed for a gracefully dropped client writer (for example, a
/// half-closed client receiving final async RPC responses) to drain queued replies and send `FIN`.
pub const DEFAULT_GRACEFUL_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// Unique per-daemon identifier assigned to each accepted client connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ClientId(u64);

impl ClientId {
    pub const fn new(raw: u64) -> Self {
        Self(raw)
    }

    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

/// Inbound event emitted by a client reader/writer task pair to the coordinator actor.
#[derive(Debug)]
pub enum ClientConnEvent {
    Frame {
        client_id: ClientId,
        frame: ClientFrame,
    },
    /// Inbound `0x03` terminal input frame paired with a per-client backpressure gate: dropping or
    /// signaling `backpressure_ack` allows the client reader to decode subsequent frames.
    TerminalInput {
        client_id: ClientId,
        tab_id: TabId,
        data: Vec<u8>,
        backpressure_ack: oneshot::Sender<()>,
    },
    /// Emitted once after [`ClientChannel::arm_terminal_writable_notify`] when the writer drains
    /// a `0x02` terminal frame and frees capacity on `terminal_tx`.
    TerminalWritable {
        client_id: ClientId,
    },
    ReadEof {
        client_id: ClientId,
    },
    ProtocolError {
        client_id: ClientId,
        detail: String,
    },
    WriteFailed {
        client_id: ClientId,
    },
}

/// Outcome of attempting to enqueue a `0x02` terminal output frame onto a client writer channel.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TerminalSendStatus {
    Queued,
    Full,
    Closed,
}

/// Reason [`ClientChannel::try_reserve_terminal`] could not reserve a `0x02` channel slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TerminalReserveError {
    Full,
    Closed,
}

#[derive(Debug)]
struct TerminalGenerationTable {
    next_generation: u64,
    active: HashMap<TabId, u64>,
}

impl TerminalGenerationTable {
    fn new() -> Self {
        Self {
            next_generation: 1,
            active: HashMap::new(),
        }
    }

    fn allocate_generation(&mut self) -> u64 {
        let generation = self.next_generation;
        self.next_generation = self.next_generation.wrapping_add(1);
        if self.next_generation == 0 {
            self.next_generation = 1;
        }
        generation
    }
}

#[derive(Debug)]
struct QueuedTerminalFrame {
    tab_id: TabId,
    generation: u64,
    bytes: Vec<u8>,
}

fn current_active_generation(
    generations: &Mutex<TerminalGenerationTable>,
    tab_id: TabId,
) -> Option<u64> {
    let guard = generations.lock().unwrap_or_else(PoisonError::into_inner);
    guard.active.get(&tab_id).copied()
}

fn is_frame_generation_current(
    generations: &Mutex<TerminalGenerationTable>,
    tab_id: TabId,
    frame_generation: u64,
) -> bool {
    let guard = generations.lock().unwrap_or_else(PoisonError::into_inner);
    guard.active.get(&tab_id) == Some(&frame_generation)
}

/// Reserved slot on a client's bounded `0x02` terminal output channel.
pub struct TerminalOutputPermit<'a> {
    permit: mpsc::Permit<'a, QueuedTerminalFrame>,
    terminal_generations: &'a Mutex<TerminalGenerationTable>,
}

impl TerminalOutputPermit<'_> {
    /// Encodes and commits one `0x02` terminal output frame onto the reserved channel slot,
    /// stamping it with the tab's current attachment generation (or dropping it cleanly if the
    /// tab is no longer attached).
    pub fn send(self, tab_id: TabId, stream_offset: u64, data: &[u8]) -> bool {
        let Some(generation) = current_active_generation(self.terminal_generations, tab_id) else {
            return true;
        };
        let mut encoded = Vec::new();
        if let Err(err) = encode_terminal_output(tab_id, stream_offset, data, &mut encoded) {
            tracing::warn!(%err, "failed to encode 0x02 terminal output frame");
            return false;
        }
        self.permit.send(QueuedTerminalFrame {
            tab_id,
            generation,
            bytes: encoded,
        });
        true
    }
}

/// Failure reason returned by [`ClientChannel::try_send_control_detailed`].
#[derive(Debug)]
pub enum ControlSendError {
    Encode(atc_protocol::ProtocolError),
    ChannelFullOrClosed,
}

/// Coordinator-side handle for transmitting prioritized `0x01` control frames and `0x02` terminal
/// output frames to a single client writer task, or cancelling its reader task.
#[derive(Debug)]
pub struct ClientChannel {
    control_tx: mpsc::Sender<Vec<u8>>,
    terminal_tx: mpsc::Sender<QueuedTerminalFrame>,
    terminal_generations: Arc<Mutex<TerminalGenerationTable>>,
    terminal_writable_notify: Arc<AtomicBool>,
    cancel_tx: watch::Sender<bool>,
}

impl ClientChannel {
    /// Starts (or restarts) a terminal attachment generation for `tab_id`, immediately invalidating
    /// any stale queued `0x02` frames for `tab_id` still waiting in `terminal_rx` (including any
    /// queued `stream_offset == 0` frame from a prior attachment).
    pub fn begin_terminal_attachment(&self, tab_id: TabId) -> u64 {
        let mut table = self
            .terminal_generations
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let generation = table.allocate_generation();
        table.active.insert(tab_id, generation);
        generation
    }

    /// Ends the active terminal attachment for `tab_id`, removing its entry so closed/detached
    /// tabs retain zero memory while immediately invalidating any queued `0x02` frames.
    pub fn end_terminal_attachment(&self, tab_id: TabId) {
        let mut table = self
            .terminal_generations
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        table.active.remove(&tab_id);
    }

    #[cfg(test)]
    pub(crate) fn active_terminal_attachment_count(&self) -> usize {
        self.terminal_generations
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .active
            .len()
    }

    /// Non-blockingly queues a `0x01` JSON [`ServerControl`] frame for high-priority transmission,
    /// distinguishing wire encoding failures (such as exceeding `MAX_FRAME_PAYLOAD_LEN`) from
    /// saturated or closed writer channels.
    pub fn try_send_control_detailed(
        &self,
        control: &ServerControl,
    ) -> Result<(), ControlSendError> {
        let mut encoded = Vec::new();
        if let Err(err) = encode_server_control(control, &mut encoded) {
            tracing::warn!(%err, "failed to encode ServerControl frame");
            return Err(ControlSendError::Encode(err));
        }
        self.control_tx
            .try_send(encoded)
            .map_err(|_| ControlSendError::ChannelFullOrClosed)
    }

    /// Non-blockingly queues a `0x01` JSON [`ServerControl`] frame for high-priority transmission.
    ///
    /// Returns `false` if encoding failed, the client writer has already disconnected, or its
    /// bounded control queue (`1,024` frames) is saturated (signaling the coordinator to
    /// disconnect the slow peer).
    pub fn try_send_control(&self, control: &ServerControl) -> bool {
        self.try_send_control_detailed(control).is_ok()
    }

    /// Non-blockingly queues a `0x02` binary terminal output frame (preempted by `0x01` control
    /// frames in the client writer's `biased` `select!` loop).
    pub fn try_send_terminal_output(
        &self,
        tab_id: TabId,
        stream_offset: u64,
        data: &[u8],
    ) -> TerminalSendStatus {
        let Some(generation) = current_active_generation(&self.terminal_generations, tab_id) else {
            return TerminalSendStatus::Queued;
        };
        let mut encoded = Vec::new();
        if let Err(err) = encode_terminal_output(tab_id, stream_offset, data, &mut encoded) {
            tracing::warn!(%err, "failed to encode 0x02 terminal output frame");
            return TerminalSendStatus::Closed;
        }
        match self.terminal_tx.try_send(QueuedTerminalFrame {
            tab_id,
            generation,
            bytes: encoded,
        }) {
            Ok(()) => TerminalSendStatus::Queued,
            Err(mpsc::error::TrySendError::Full(_)) => TerminalSendStatus::Full,
            Err(mpsc::error::TrySendError::Closed(_)) => TerminalSendStatus::Closed,
        }
    }

    /// Non-blockingly reserves one slot on the `0x02` terminal output channel so callers pop from
    /// [`crate::terminal::attach::TerminalSubscription`] solely when capacity is guaranteed.
    pub fn try_reserve_terminal(&self) -> Result<TerminalOutputPermit<'_>, TerminalReserveError> {
        match self.terminal_tx.try_reserve() {
            Ok(permit) => Ok(TerminalOutputPermit {
                permit,
                terminal_generations: &self.terminal_generations,
            }),
            Err(mpsc::error::TrySendError::Full(())) => Err(TerminalReserveError::Full),
            Err(mpsc::error::TrySendError::Closed(())) => Err(TerminalReserveError::Closed),
        }
    }

    /// Requests a one-shot [`ClientConnEvent::TerminalWritable`] notification when the writer task
    /// next drains a `0x02` terminal frame. Returns `true` if capacity is already available now.
    pub fn arm_terminal_writable_notify(&self) -> bool {
        self.terminal_writable_notify.store(true, Ordering::Release);
        if self.terminal_tx.capacity() > 0 {
            self.terminal_writable_notify
                .store(false, Ordering::Release);
            return true;
        }
        false
    }

    /// Signals both the reader and writer tasks to abort immediately without waiting to flush
    /// queued frames (used for protocol errors, slow-client eviction, and daemon shutdown).
    ///
    /// By contrast, simply dropping [`ClientChannel`] without calling [`Self::abort`] performs a
    /// bounded graceful flush (up to [`DEFAULT_GRACEFUL_DRAIN_TIMEOUT`]) of all queued `0x01`
    /// control frames before sending `FIN` (used for half-closed clients awaiting delayed async
    /// RPC responses).
    pub fn abort(&self) {
        self.cancel_tx.send_replace(true);
    }

    /// Returns a receiver that resolves via [`wait_until_aborted`] when [`Self::abort`] is called.
    pub(crate) fn subscribe_abort(&self) -> watch::Receiver<bool> {
        self.cancel_tx.subscribe()
    }
}

/// Spawns paired asynchronous reader and writer tasks for one accepted client stream into `tasks`.
///
/// Design invariants:
/// - **Control preemption**: the writer task uses `tokio::select! { biased; ... }` so queued `0x01`
///   control frames (`Hello`, `Response`, `Event`) always transmit ahead of `0x02` terminal chunks.
/// - **Bounded half-close resilience**: when the reader reaches clean `EOF` on a frame boundary, it
///   emits [`ClientConnEvent::ReadEof`] without aborting the writer, allowing the coordinator to
///   finish in-flight asynchronous RPCs and flush their `0x01` responses within
///   [`DEFAULT_GRACEFUL_DRAIN_TIMEOUT`] before reclaiming stalled sockets.
pub fn spawn_client_io_tasks<R, W>(
    client_id: ClientId,
    reader: R,
    writer: W,
    event_tx: mpsc::Sender<ClientConnEvent>,
    tasks: &mut JoinSet<()>,
) -> ClientChannel
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    spawn_client_io_tasks_with_drain_timeout(
        client_id,
        reader,
        writer,
        event_tx,
        DEFAULT_GRACEFUL_DRAIN_TIMEOUT,
        tasks,
    )
}

/// Variant of [`spawn_client_io_tasks`] accepting an explicit graceful-drain timeout (for tests).
pub fn spawn_client_io_tasks_with_drain_timeout<R, W>(
    client_id: ClientId,
    reader: R,
    writer: W,
    event_tx: mpsc::Sender<ClientConnEvent>,
    graceful_drain_timeout: Duration,
    tasks: &mut JoinSet<()>,
) -> ClientChannel
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let (control_tx, control_rx) = mpsc::channel::<Vec<u8>>(CONTROL_CHANNEL_CAPACITY);
    let (terminal_tx, terminal_rx) =
        mpsc::channel::<QueuedTerminalFrame>(TERMINAL_CHANNEL_CAPACITY);
    let terminal_generations = Arc::new(Mutex::new(TerminalGenerationTable::new()));
    let terminal_writable_notify = Arc::new(AtomicBool::new(false));
    let (cancel_tx, cancel_rx) = watch::channel(false);

    tasks.spawn(run_client_reader(
        client_id,
        reader,
        event_tx.clone(),
        cancel_rx.clone(),
    ));
    tasks.spawn(run_client_writer(
        client_id,
        writer,
        control_rx,
        terminal_rx,
        Arc::clone(&terminal_generations),
        Arc::clone(&terminal_writable_notify),
        event_tx,
        cancel_rx,
        graceful_drain_timeout,
    ));

    ClientChannel {
        control_tx,
        terminal_tx,
        terminal_generations,
        terminal_writable_notify,
        cancel_tx,
    }
}

async fn run_client_reader<R>(
    client_id: ClientId,
    mut reader: R,
    event_tx: mpsc::Sender<ClientConnEvent>,
    mut cancel_rx: watch::Receiver<bool>,
) where
    R: AsyncRead + Unpin,
{
    let mut decoder = FrameDecoder::new();
    let mut scratch = vec![0_u8; CLIENT_READ_SCRATCH_LEN];

    loop {
        if *cancel_rx.borrow() {
            break;
        }

        let read_res = tokio::select! {
            biased;
            _ = cancel_rx.wait_for(|&cancelled| cancelled) => break,
            res = reader.read(&mut scratch) => res,
        };

        match read_res {
            Ok(0) => {
                let evt = if decoder.buffered_len() > 0 {
                    ClientConnEvent::ProtocolError {
                        client_id,
                        detail: format!(
                            "client closed stream mid-frame with {} trailing byte(s)",
                            decoder.buffered_len()
                        ),
                    }
                } else {
                    ClientConnEvent::ReadEof { client_id }
                };
                let _ = send_or_cancel(&event_tx, &mut cancel_rx, evt).await;
                break;
            },
            Ok(n) => {
                decoder.extend_from_slice(&scratch[..n]);
                loop {
                    match decoder.decode_client_frame() {
                        Ok(Some(ClientFrame::TerminalInput { tab_id, data })) => {
                            let (ack_tx, ack_rx) = oneshot::channel();
                            if !send_or_cancel(
                                &event_tx,
                                &mut cancel_rx,
                                ClientConnEvent::TerminalInput {
                                    client_id,
                                    tab_id,
                                    data,
                                    backpressure_ack: ack_tx,
                                },
                            )
                            .await
                            {
                                return;
                            }
                            tokio::select! {
                                biased;
                                _ = cancel_rx.wait_for(|&cancelled| cancelled) => return,
                                _ = ack_rx => {},
                            }
                        },
                        Ok(Some(frame)) => {
                            if !send_or_cancel(&event_tx, &mut cancel_rx, ClientConnEvent::Frame {
                                client_id,
                                frame,
                            })
                            .await
                            {
                                return;
                            }
                        },
                        Ok(None) => break,
                        Err(err) => {
                            let _ = send_or_cancel(
                                &event_tx,
                                &mut cancel_rx,
                                ClientConnEvent::ProtocolError {
                                    client_id,
                                    detail: err.to_string(),
                                },
                            )
                            .await;
                            return;
                        },
                    }
                }
            },
            Err(err) => {
                let _ = send_or_cancel(&event_tx, &mut cancel_rx, ClientConnEvent::ProtocolError {
                    client_id,
                    detail: format!("client read error: {err}"),
                })
                .await;
                break;
            },
        }
    }
}

async fn send_or_cancel(
    event_tx: &mpsc::Sender<ClientConnEvent>,
    cancel_rx: &mut watch::Receiver<bool>,
    event: ClientConnEvent,
) -> bool {
    tokio::select! {
        biased;
        _ = cancel_rx.wait_for(|&cancelled| cancelled) => false,
        res = event_tx.send(event) => res.is_ok(),
    }
}

/// Resolves solely when `abort_rx` observes `true`; if the sender is dropped while still `false`
/// (a graceful `ClientChannel` drop), pends indefinitely so in-flight work (for example, an
/// already-accepted async RPC or the writer's receive loop draining queued `0x01` control frames)
/// can run to completion.
pub(crate) async fn wait_until_aborted(abort_rx: &mut watch::Receiver<bool>) {
    if *abort_rx.borrow() {
        return;
    }
    loop {
        match abort_rx.changed().await {
            Ok(()) if *abort_rx.borrow() => return,
            Ok(()) => continue,
            Err(_) => {
                if *abort_rx.borrow() {
                    return;
                }
                core::future::pending::<()>().await;
            },
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WriterInterrupt {
    Aborted,
    DrainTimedOut,
}

/// Resolves immediately as [`WriterInterrupt::Aborted`] when [`ClientChannel::abort`] sets
/// `abort_rx` to `true`, or arms `drain_deadline` (`now + graceful_drain_timeout`) and resolves
/// as [`WriterInterrupt::DrainTimedOut`] once `cancel_tx` is dropped gracefully — even if
/// `writer.write_all` or `writer.shutdown` was already stalled before `ClientChannel` dropped.
async fn wait_abort_or_drain_deadline(
    abort_rx: &mut watch::Receiver<bool>,
    drain_deadline: &mut Option<tokio::time::Instant>,
    graceful_drain_timeout: Duration,
) -> WriterInterrupt {
    if *abort_rx.borrow() {
        return WriterInterrupt::Aborted;
    }
    if let Some(dl) = *drain_deadline {
        if tokio::time::Instant::now() < dl {
            tokio::time::sleep_until(dl).await;
        }
        return WriterInterrupt::DrainTimedOut;
    }
    loop {
        match abort_rx.changed().await {
            Ok(()) if *abort_rx.borrow() => return WriterInterrupt::Aborted,
            Ok(()) => continue,
            Err(_) => {
                if *abort_rx.borrow() {
                    return WriterInterrupt::Aborted;
                }
                let dl = *drain_deadline
                    .get_or_insert_with(|| tokio::time::Instant::now() + graceful_drain_timeout);
                if tokio::time::Instant::now() < dl {
                    tokio::time::sleep_until(dl).await;
                }
                return WriterInterrupt::DrainTimedOut;
            },
        }
    }
}

enum NextWriteFrame {
    Control(Vec<u8>),
    Terminal(QueuedTerminalFrame),
}

#[allow(clippy::too_many_arguments)]
async fn run_client_writer<W>(
    client_id: ClientId,
    mut writer: W,
    mut control_rx: mpsc::Receiver<Vec<u8>>,
    mut terminal_rx: mpsc::Receiver<QueuedTerminalFrame>,
    terminal_generations: Arc<Mutex<TerminalGenerationTable>>,
    terminal_writable_notify: Arc<AtomicBool>,
    event_tx: mpsc::Sender<ClientConnEvent>,
    mut abort_rx: watch::Receiver<bool>,
    graceful_drain_timeout: Duration,
) where
    W: AsyncWrite + Unpin,
{
    let mut terminal_closed = false;
    let mut drain_deadline: Option<tokio::time::Instant> = None;

    loop {
        if *abort_rx.borrow() {
            return;
        }

        let next_frame = tokio::select! {
            biased;
            () = wait_until_aborted(&mut abort_rx) => return,
            ctrl = control_rx.recv() => {
                match ctrl {
                    Some(bytes) => NextWriteFrame::Control(bytes),
                    None => break,
                }
            }
            term = terminal_rx.recv(), if !terminal_closed => {
                match term {
                    Some(frame) => NextWriteFrame::Terminal(frame),
                    None => {
                        terminal_closed = true;
                        continue;
                    }
                }
            }
        };

        let next_bytes = match next_frame {
            NextWriteFrame::Control(bytes) => bytes,
            NextWriteFrame::Terminal(frame) => {
                if terminal_writable_notify.swap(false, Ordering::AcqRel) {
                    let sent = tokio::select! {
                        biased;
                        _ = wait_abort_or_drain_deadline(
                            &mut abort_rx,
                            &mut drain_deadline,
                            graceful_drain_timeout,
                        ) => return,
                        res = event_tx.send(ClientConnEvent::TerminalWritable { client_id }) => res.is_ok(),
                    };
                    if !sent {
                        return;
                    }
                }

                if !is_frame_generation_current(
                    &terminal_generations,
                    frame.tab_id,
                    frame.generation,
                ) {
                    continue;
                }

                frame.bytes
            },
        };

        // Once the coordinator drops `ClientChannel` (graceful close), arm a bounded drain
        // deadline so a peer that stopped reading cannot pin this writer task indefinitely.
        if control_rx.is_closed() {
            drain_deadline
                .get_or_insert_with(|| tokio::time::Instant::now() + graceful_drain_timeout);
        }

        let write_res = tokio::select! {
            biased;
            interrupt = wait_abort_or_drain_deadline(
                &mut abort_rx,
                &mut drain_deadline,
                graceful_drain_timeout,
            ) => {
                if interrupt == WriterInterrupt::DrainTimedOut {
                    tracing::debug!(
                        client_id = client_id.as_u64(),
                        "timed out draining final queued frames to stalled half-closed client"
                    );
                }
                return;
            }
            res = writer.write_all(&next_bytes) => res,
        };
        if let Err(err) = write_res {
            tracing::debug!(client_id = client_id.as_u64(), %err, "client socket write failed");
            if let Err(send_err) = event_tx
                .send(ClientConnEvent::WriteFailed { client_id })
                .await
            {
                tracing::debug!(
                    client_id = client_id.as_u64(),
                    %send_err,
                    "coordinator closed before receiving client write failure"
                );
            }
            return;
        }
    }

    drain_deadline.get_or_insert_with(|| tokio::time::Instant::now() + graceful_drain_timeout);
    let shutdown_res = tokio::select! {
        biased;
        interrupt = wait_abort_or_drain_deadline(
            &mut abort_rx,
            &mut drain_deadline,
            graceful_drain_timeout,
        ) => {
            if interrupt == WriterInterrupt::DrainTimedOut {
                tracing::debug!(
                    client_id = client_id.as_u64(),
                    "timed out shutting down writer for stalled half-closed client"
                );
            }
            return;
        }
        res = writer.shutdown() => res,
    };
    if let Err(err) = shutdown_res {
        tracing::debug!(client_id = client_id.as_u64(), %err, "client socket shutdown failed");
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        atc_protocol::{
            BootId, ClientControl, MachineName, PROTOCOL_VERSION, RequestId, RequestOp,
            ResponseBody, ServerFrame, encode_client_control,
        },
        core::time::Duration,
    };

    #[tokio::test]
    async fn writer_prioritizes_control_frames_ahead_of_terminal_chunks()
    -> Result<(), Box<dyn core::error::Error>> {
        let (server_io, mut client_io) = tokio::io::duplex(64 * 1_024);
        let (server_r, server_w) = tokio::io::split(server_io);
        let (event_tx, _event_rx) = mpsc::channel(16);
        let mut tasks = JoinSet::new();

        // Queue terminal chunks and a control frame BEFORE the writer task gets polled.
        let channel =
            spawn_client_io_tasks(ClientId::new(1), server_r, server_w, event_tx, &mut tasks);
        let tab_id = TabId::from_bytes([0x33; 16]);
        let _ = channel.begin_terminal_attachment(tab_id);
        assert_eq!(
            channel.try_send_terminal_output(tab_id, 0, b"term-1"),
            TerminalSendStatus::Queued
        );
        assert_eq!(
            channel.try_send_terminal_output(tab_id, 6, b"term-2"),
            TerminalSendStatus::Queued
        );

        let hello = ServerControl::Hello {
            protocol_version: PROTOCOL_VERSION,
            machine_name: MachineName::try_new("test-box")?,
            boot_id: BootId::try_new("boot-123")?,
        };
        assert!(channel.try_send_control(&hello));
        drop(channel);

        let mut raw = Vec::new();
        client_io.read_to_end(&mut raw).await?;

        let mut dec = FrameDecoder::new();
        dec.extend_from_slice(&raw);
        let first = dec.decode_server_frame()?.expect("first frame");
        assert_eq!(first, ServerFrame::Control(hello));

        while let Some(res) = tasks.join_next().await {
            res?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn half_closed_client_receives_delayed_async_response_before_writer_closes()
    -> Result<(), Box<dyn core::error::Error>> {
        let (server_io, client_io) = tokio::io::duplex(64 * 1_024);
        let (server_r, server_w) = tokio::io::split(server_io);
        let (mut client_r, mut client_w) = tokio::io::split(client_io);

        let (event_tx, mut event_rx) = mpsc::channel(16);
        let mut tasks = JoinSet::new();
        let channel =
            spawn_client_io_tasks(ClientId::new(2), server_r, server_w, event_tx, &mut tasks);

        // Client transmits a request and immediately half-closes its write side (`FIN`).
        let mut req_bytes = Vec::new();
        encode_client_control(
            &ClientControl::Request {
                id: RequestId::new(7),
                op: RequestOp::ListHarnesses,
            },
            &mut req_bytes,
        )?;
        client_w.write_all(&req_bytes).await?;
        client_w.shutdown().await?;

        // Coordinator receives both the Request frame and ReadEof.
        let ev1 = tokio::time::timeout(Duration::from_secs(2), event_rx.recv())
            .await?
            .expect("frame event");
        assert!(matches!(ev1, ClientConnEvent::Frame { .. }));
        let ev2 = tokio::time::timeout(Duration::from_secs(2), event_rx.recv())
            .await?
            .expect("eof event");
        assert!(matches!(ev2, ClientConnEvent::ReadEof { .. }));

        // Delayed async RPC finishes AFTER `ReadEof`, enqueues Response, then drops `channel`.
        let resp = ServerControl::Response {
            id: RequestId::new(7),
            result: Ok(ResponseBody::Ack),
        };
        assert!(channel.try_send_control(&resp));
        drop(channel);

        let mut raw = Vec::new();
        client_r.read_to_end(&mut raw).await?;
        let mut dec = FrameDecoder::new();
        dec.extend_from_slice(&raw);
        assert_eq!(dec.decode_server_frame()?, Some(ServerFrame::Control(resp)));
        assert_eq!(dec.decode_server_frame()?, None);

        while let Some(res) = tasks.join_next().await {
            res?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn abort_unblocks_stalled_writer_immediately() -> Result<(), Box<dyn core::error::Error>>
    {
        // Tiny 64-byte duplex buffer with nobody reading on `client_io` stalls `write_all`.
        let (server_io, _client_io) = tokio::io::duplex(64);
        let (server_r, server_w) = tokio::io::split(server_io);
        let (event_tx, _event_rx) = mpsc::channel(16);
        let mut tasks = JoinSet::new();

        let channel =
            spawn_client_io_tasks(ClientId::new(3), server_r, server_w, event_tx, &mut tasks);
        let tab_id = TabId::from_bytes([0x44; 16]);
        let _ = channel.begin_terminal_attachment(tab_id);
        assert_eq!(
            channel.try_send_terminal_output(tab_id, 0, &[b'Z'; 4_096]),
            TerminalSendStatus::Queued
        );
        tokio::task::yield_now().await;

        channel.abort();
        drop(channel);

        tokio::time::timeout(Duration::from_secs(1), async {
            while let Some(res) = tasks.join_next().await {
                res.expect("client I/O task should exit cleanly on abort");
            }
        })
        .await?;
        Ok(())
    }

    #[tokio::test]
    async fn graceful_drop_reclaims_stalled_half_closed_writer_at_drain_deadline()
    -> Result<(), Box<dyn core::error::Error>> {
        // Peer drops its write side (`ReadEof`) and stops reading while a large control reply is
        // queued onto a tiny 64-byte duplex buffer. Graceful `drop(channel)` must still finish
        // within the configured drain timeout instead of hanging forever.
        let (server_io, client_io) = tokio::io::duplex(64);
        let (server_r, server_w) = tokio::io::split(server_io);
        let (_client_r, mut client_w) = tokio::io::split(client_io);
        client_w.shutdown().await?;

        let (event_tx, _event_rx) = mpsc::channel(16);
        let mut tasks = JoinSet::new();
        let channel = spawn_client_io_tasks_with_drain_timeout(
            ClientId::new(4),
            server_r,
            server_w,
            event_tx,
            Duration::from_millis(80),
            &mut tasks,
        );

        let large_reply = ServerControl::Response {
            id: RequestId::new(1),
            result: Err(atc_protocol::RpcError::new(
                atc_protocol::RpcErrorCode::IoError,
                &"x".repeat(4_096),
            )),
        };
        assert!(channel.try_send_control(&large_reply));
        // Graceful close (no `abort()`): writer must exit once the 80-ms drain deadline elapses.
        drop(channel);

        tokio::time::timeout(Duration::from_secs(1), async {
            while let Some(res) = tasks.join_next().await {
                res.expect("stalled graceful writer should exit cleanly at drain deadline");
            }
        })
        .await?;
        Ok(())
    }

    struct StallingWriter {
        write_started: Option<tokio::sync::oneshot::Sender<()>>,
    }

    impl AsyncWrite for StallingWriter {
        fn poll_write(
            mut self: core::pin::Pin<&mut Self>,
            _cx: &mut core::task::Context<'_>,
            _buf: &[u8],
        ) -> core::task::Poll<std::io::Result<usize>> {
            if let Some(tx) = self.write_started.take() {
                assert!(tx.send(()).is_ok());
            }
            core::task::Poll::Pending
        }

        fn poll_flush(
            self: core::pin::Pin<&mut Self>,
            _cx: &mut core::task::Context<'_>,
        ) -> core::task::Poll<std::io::Result<()>> {
            core::task::Poll::Pending
        }

        fn poll_shutdown(
            self: core::pin::Pin<&mut Self>,
            _cx: &mut core::task::Context<'_>,
        ) -> core::task::Poll<std::io::Result<()>> {
            core::task::Poll::Pending
        }
    }

    #[tokio::test]
    async fn graceful_drop_arms_drain_deadline_while_write_is_already_stalled()
    -> Result<(), Box<dyn core::error::Error>> {
        // Reproduces the race where the writer is ALREADY blocked inside `writer.write_all`
        // while `ClientChannel` is still alive (`drain_deadline == None`), and the coordinator
        // subsequently drops `ClientChannel` gracefully on `ReadEof` (without calling `abort()`).
        let (server_r, mut client_w) = tokio::io::duplex(64);
        client_w.shutdown().await?;

        let (write_started_tx, write_started_rx) = tokio::sync::oneshot::channel();
        let stalling_writer = StallingWriter {
            write_started: Some(write_started_tx),
        };

        let (event_tx, _event_rx) = mpsc::channel(16);
        let mut tasks = JoinSet::new();
        let channel = spawn_client_io_tasks_with_drain_timeout(
            ClientId::new(5),
            server_r,
            stalling_writer,
            event_tx,
            Duration::from_millis(80),
            &mut tasks,
        );

        let reply = ServerControl::Response {
            id: RequestId::new(2),
            result: Ok(ResponseBody::Ack),
        };
        assert!(channel.try_send_control(&reply));

        // Prove the writer is actively inside `write_all` BEFORE `channel` is dropped.
        tokio::time::timeout(Duration::from_secs(1), write_started_rx).await??;

        // Graceful close (no `abort()`): `cancel_tx` drops while `write_all` is stalled, which
        // must arm the 80-ms drain deadline and reclaim the writer task cleanly.
        drop(channel);

        tokio::time::timeout(Duration::from_secs(1), async {
            while let Some(res) = tasks.join_next().await {
                res.expect("already-stalled graceful writer should exit cleanly at drain deadline");
            }
        })
        .await?;
        Ok(())
    }

    #[tokio::test]
    async fn oversized_control_frame_reports_encode_error_without_closing_channel()
    -> Result<(), Box<dyn core::error::Error>> {
        let (server_r, _client_w) = tokio::io::duplex(64);
        let (server_w, mut client_r) = tokio::io::duplex(64 * 1024);
        let (event_tx, _event_rx) = mpsc::channel(16);
        let mut tasks = JoinSet::new();
        let channel =
            spawn_client_io_tasks(ClientId::new(6), server_r, server_w, event_tx, &mut tasks);

        let oversized = ServerControl::Response {
            id: RequestId::new(7),
            result: Err(atc_protocol::RpcError::new(
                atc_protocol::RpcErrorCode::IoError,
                &"x".repeat(atc_protocol::MAX_FRAME_PAYLOAD_LEN + 1),
            )),
        };
        assert!(matches!(
            channel.try_send_control_detailed(&oversized),
            Err(ControlSendError::Encode(
                atc_protocol::ProtocolError::Frame(
                    atc_protocol::FrameError::PayloadTooLarge { .. }
                )
            ))
        ));

        // Channel remains healthy so a bounded error response delivers cleanly.
        let fallback = ServerControl::Response {
            id: RequestId::new(7),
            result: Err(atc_protocol::RpcError::new(
                atc_protocol::RpcErrorCode::IoError,
                "bounded error fallback",
            )),
        };
        assert!(channel.try_send_control(&fallback));

        let mut buf = vec![0_u8; 4_096];
        let mut decoder = FrameDecoder::new();
        let mut decoded = None;
        for _ in 0..4 {
            let n = tokio::time::timeout(Duration::from_secs(1), client_r.read(&mut buf)).await??;
            assert!(n > 0);
            decoder.extend_from_slice(&buf[..n]);
            if let Some(frame) = decoder.decode_server_frame()? {
                decoded = Some(frame);
                break;
            }
        }
        assert_eq!(decoded, Some(atc_protocol::ServerFrame::Control(fallback)));

        channel.abort();
        while tasks.join_next().await.is_some() {}
        Ok(())
    }

    #[tokio::test]
    async fn reattach_drops_queued_old_offset_zero_and_followup_frames_before_wire()
    -> Result<(), Box<dyn core::error::Error>> {
        let (server_io, mut client_io) = tokio::io::duplex(64 * 1_024);
        let (server_r, server_w) = tokio::io::split(server_io);
        let (event_tx, _event_rx) = mpsc::channel(16);
        let mut tasks = JoinSet::new();

        // Queue old and reattached frames BEFORE the writer task is polled so old offset-0 and
        // follow-up frames sit in `terminal_rx` when `begin_terminal_attachment` runs.
        let channel =
            spawn_client_io_tasks(ClientId::new(7), server_r, server_w, event_tx, &mut tasks);
        let tab_id = TabId::from_bytes([0x88; 16]);

        let gen1 = channel.begin_terminal_attachment(tab_id);
        assert_eq!(gen1, 1);
        assert_eq!(
            channel.try_send_terminal_output(tab_id, 0, b"OLD_0"),
            TerminalSendStatus::Queued
        );
        assert_eq!(
            channel.try_send_terminal_output(tab_id, 5, b"OLD_5"),
            TerminalSendStatus::Queued
        );

        // Re-attach: bump attachment generation, emit `Response(TerminalAttached)`, then queue new stream.
        let gen2 = channel.begin_terminal_attachment(tab_id);
        assert_eq!(gen2, 2);
        let attached_resp = ServerControl::Response {
            id: RequestId::new(42),
            result: Ok(ResponseBody::TerminalAttached { ring_offset: 10 }),
        };
        assert!(channel.try_send_control(&attached_resp));
        assert_eq!(
            channel.try_send_terminal_output(tab_id, 0, b"NEW_0"),
            TerminalSendStatus::Queued
        );
        assert_eq!(
            channel.try_send_terminal_output(tab_id, 5, b"NEW_5"),
            TerminalSendStatus::Queued
        );

        let mut dec = FrameDecoder::new();
        let mut buf = vec![0_u8; 4_096];
        let mut frames = Vec::new();
        while frames.len() < 3 {
            let n =
                tokio::time::timeout(Duration::from_secs(1), client_io.read(&mut buf)).await??;
            assert!(n > 0);
            dec.extend_from_slice(&buf[..n]);
            while let Some(frame) = dec.decode_server_frame()? {
                frames.push(frame);
            }
        }

        // Send a trailing control sentinel and close gracefully to verify zero stale frames remain.
        let sentinel = ServerControl::Response {
            id: RequestId::new(43),
            result: Ok(ResponseBody::Ack),
        };
        assert!(channel.try_send_control(&sentinel));
        drop(channel);

        let mut tail = Vec::new();
        client_io.read_to_end(&mut tail).await?;
        dec.extend_from_slice(&tail);
        while let Some(frame) = dec.decode_server_frame()? {
            frames.push(frame);
        }

        assert_eq!(frames, vec![
            ServerFrame::Control(attached_resp),
            ServerFrame::TerminalOutput {
                tab_id,
                stream_offset: 0,
                data: b"NEW_0".to_vec(),
            },
            ServerFrame::TerminalOutput {
                tab_id,
                stream_offset: 5,
                data: b"NEW_5".to_vec(),
            },
            ServerFrame::Control(sentinel),
        ]);

        while let Some(res) = tasks.join_next().await {
            res?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn detach_drops_queued_terminal_output_frames_before_wire()
    -> Result<(), Box<dyn core::error::Error>> {
        let (server_io, mut client_io) = tokio::io::duplex(64 * 1_024);
        let (server_r, server_w) = tokio::io::split(server_io);
        let (event_tx, _event_rx) = mpsc::channel(16);
        let mut tasks = JoinSet::new();

        let channel =
            spawn_client_io_tasks(ClientId::new(8), server_r, server_w, event_tx, &mut tasks);
        let tab_id = TabId::from_bytes([0x99; 16]);

        let _ = channel.begin_terminal_attachment(tab_id);
        assert_eq!(
            channel.try_send_terminal_output(tab_id, 0, b"STALE_BEFORE_DETACH"),
            TerminalSendStatus::Queued
        );
        assert_eq!(
            channel.try_send_terminal_output(tab_id, 19, b"STALE_2"),
            TerminalSendStatus::Queued
        );

        channel.end_terminal_attachment(tab_id);
        let detach_ack = ServerControl::Response {
            id: RequestId::new(99),
            result: Ok(ResponseBody::Ack),
        };
        assert!(channel.try_send_control(&detach_ack));
        // Any late send after detach is also dropped cleanly.
        assert_eq!(
            channel.try_send_terminal_output(tab_id, 26, b"STALE_AFTER_DETACH"),
            TerminalSendStatus::Queued
        );

        // Wait for `detach_ack` and let the writer drain `terminal_rx` before closing.
        let mut dec = FrameDecoder::new();
        let mut buf = vec![0_u8; 4_096];
        let mut frames = Vec::new();
        while frames.is_empty() {
            let n =
                tokio::time::timeout(Duration::from_secs(1), client_io.read(&mut buf)).await??;
            assert!(n > 0);
            dec.extend_from_slice(&buf[..n]);
            while let Some(frame) = dec.decode_server_frame()? {
                frames.push(frame);
            }
        }
        // Let the writer run and discard the queued stale frames in `terminal_rx`.
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        drop(channel);

        let mut tail = Vec::new();
        client_io.read_to_end(&mut tail).await?;
        dec.extend_from_slice(&tail);
        while let Some(frame) = dec.decode_server_frame()? {
            frames.push(frame);
        }

        assert_eq!(frames, vec![ServerFrame::Control(detach_ack)]);

        while let Some(res) = tasks.join_next().await {
            res?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn ended_attachments_reclaim_entries_and_detach_reattach_drops_stale_frames()
    -> Result<(), Box<dyn core::error::Error>> {
        let (server_io, mut client_io) = tokio::io::duplex(64 * 1_024);
        let (server_r, server_w) = tokio::io::split(server_io);
        let (event_tx, _event_rx) = mpsc::channel(16);
        let mut tasks = JoinSet::new();

        let channel =
            spawn_client_io_tasks(ClientId::new(9), server_r, server_w, event_tx, &mut tasks);

        // Opening and closing many distinct tabs must leave zero retained entries in the table.
        for idx in 1_u8..=32 {
            let tab_id = TabId::from_bytes([idx; 16]);
            let _ = channel.begin_terminal_attachment(tab_id);
            assert_eq!(channel.active_terminal_attachment_count(), 1);
            channel.end_terminal_attachment(tab_id);
            assert_eq!(channel.active_terminal_attachment_count(), 0);
        }

        // Detaching (removing the entry) and immediately re-attaching the SAME `tab_id` must
        // allocate a strictly newer generation so queued pre-detach frames are still dropped.
        let tab_id = TabId::from_bytes([0xab; 16]);
        let gen1 = channel.begin_terminal_attachment(tab_id);
        assert_eq!(
            channel.try_send_terminal_output(tab_id, 0, b"PRE_DETACH_0"),
            TerminalSendStatus::Queued
        );
        assert_eq!(
            channel.try_send_terminal_output(tab_id, 12, b"PRE_DETACH_12"),
            TerminalSendStatus::Queued
        );

        channel.end_terminal_attachment(tab_id);
        assert_eq!(channel.active_terminal_attachment_count(), 0);

        let gen2 = channel.begin_terminal_attachment(tab_id);
        assert!(gen2 > gen1);
        assert_eq!(channel.active_terminal_attachment_count(), 1);

        let attached_resp = ServerControl::Response {
            id: RequestId::new(100),
            result: Ok(ResponseBody::TerminalAttached { ring_offset: 25 }),
        };
        assert!(channel.try_send_control(&attached_resp));
        assert_eq!(
            channel.try_send_terminal_output(tab_id, 0, b"POST_REATTACH_0"),
            TerminalSendStatus::Queued
        );

        let mut dec = FrameDecoder::new();
        let mut buf = vec![0_u8; 4_096];
        let mut frames = Vec::new();
        while frames.len() < 2 {
            let n =
                tokio::time::timeout(Duration::from_secs(1), client_io.read(&mut buf)).await??;
            assert!(n > 0);
            dec.extend_from_slice(&buf[..n]);
            while let Some(frame) = dec.decode_server_frame()? {
                frames.push(frame);
            }
        }

        let sentinel = ServerControl::Response {
            id: RequestId::new(101),
            result: Ok(ResponseBody::Ack),
        };
        assert!(channel.try_send_control(&sentinel));
        drop(channel);

        let mut tail = Vec::new();
        client_io.read_to_end(&mut tail).await?;
        dec.extend_from_slice(&tail);
        while let Some(frame) = dec.decode_server_frame()? {
            frames.push(frame);
        }

        assert_eq!(frames, vec![
            ServerFrame::Control(attached_resp),
            ServerFrame::TerminalOutput {
                tab_id,
                stream_offset: 0,
                data: b"POST_REATTACH_0".to_vec(),
            },
            ServerFrame::Control(sentinel),
        ]);

        while let Some(res) = tasks.join_next().await {
            res?;
        }
        Ok(())
    }
}
