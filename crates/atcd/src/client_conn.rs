use {
    crate::{
        error::DaemonError,
        paths::AtcdPaths,
        ring_log::RingLog,
        terminal_attach::{MAX_TERMINAL_OUTPUT_FRAME_DATA_LEN, TerminalSubscription},
    },
    atc_protocol::{
        ClientFrame, FRAME_HEADER_LEN, FrameDecoder, MAX_FRAME_PAYLOAD_LEN, ProtocolError,
        ServerControl, TabId, encode_server_control, encode_terminal_output,
    },
    core::time::Duration,
    nix::fcntl::{FcntlArg, FdFlag, fcntl},
    std::{
        collections::{BTreeMap, BTreeSet, VecDeque},
        io::{ErrorKind, Read, Write},
        net::TcpStream,
        os::{
            fd::{AsFd, BorrowedFd},
            unix::net::UnixStream,
        },
        time::Instant,
    },
};

/// Maximum `16`-KiB socket read slices drained from one client per `poll(2)` turn.
pub const MAX_CLIENT_READ_CHUNKS_PER_TURN: usize = 32;

/// Maximum decoded [`ClientFrame`]s processed from one client per `poll(2)` turn.
pub const MAX_CLIENT_FRAMES_PER_TURN: usize = 32;

const SOCKET_READ_CHUNK_LEN: usize = 16_384;
const MAX_DECODER_BUFFER_BYTES: usize =
    FRAME_HEADER_LEN + MAX_FRAME_PAYLOAD_LEN + SOCKET_READ_CHUNK_LEN;
const MAX_CLIENT_CONTROL_QUEUE_LEN: usize = 4_096;
const MAX_CLIENT_OUT_BUF_BYTES: usize = 16 * 1_048_576 + 65_536;
const TERMINAL_PUMP_OUT_BUF_LOW_WATER: usize = 65_536;
const HALF_CLOSE_FLUSH_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_HALF_CLOSE_ASYNC_WAIT: Duration = Duration::from_secs(30);

/// Distinct coordinator-local identifier of an accepted client connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ClientId(u64);

impl ClientId {
    pub const fn new(raw: u64) -> Self {
        Self(raw)
    }

    pub const fn get(self) -> u64 {
        self.0
    }
}

/// Verified non-blocking client stream (`UnixStream` on `atcd.sock` or Tailnet/loopback `TcpStream`).
#[derive(Debug)]
pub enum ClientTransport {
    Unix(UnixStream),
    Tcp(TcpStream),
}

impl ClientTransport {
    /// Configures `FD_CLOEXEC` and `O_NONBLOCK` on an accepted `UnixStream`.
    pub fn from_unix(stream: UnixStream) -> Result<Self, DaemonError> {
        set_fd_cloexec(&stream)?;
        stream
            .set_nonblocking(true)
            .map_err(|source| DaemonError::Io {
                context: "setting O_NONBLOCK on accepted Unix client stream",
                source,
            })?;
        Ok(Self::Unix(stream))
    }

    /// Configures `FD_CLOEXEC`, `O_NONBLOCK`, and `TCP_NODELAY` on an accepted `TcpStream`.
    pub fn from_tcp(stream: TcpStream) -> Result<Self, DaemonError> {
        set_fd_cloexec(&stream)?;
        stream
            .set_nonblocking(true)
            .map_err(|source| DaemonError::Io {
                context: "setting O_NONBLOCK on accepted TCP client stream",
                source,
            })?;
        stream.set_nodelay(true).map_err(|source| DaemonError::Io {
            context: "setting TCP_NODELAY on accepted TCP client stream",
            source,
        })?;
        Ok(Self::Tcp(stream))
    }

    pub fn as_fd(&self) -> BorrowedFd<'_> {
        match self {
            Self::Unix(stream) => stream.as_fd(),
            Self::Tcp(stream) => stream.as_fd(),
        }
    }

    fn read_bytes(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Self::Unix(stream) => stream.read(buf),
            Self::Tcp(stream) => stream.read(buf),
        }
    }

    fn write_bytes(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            Self::Unix(stream) => stream.write(buf),
            Self::Tcp(stream) => stream.write(buf),
        }
    }
}

/// Summary of a bounded non-blocking read pass on [`ClientConnection`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClientReadOutcome {
    pub chunks_read: usize,
    pub budget_exhausted: bool,
}

/// Multiplexed non-blocking client connection state (`0x01`–`0x04` frames).
pub struct ClientConnection {
    id: ClientId,
    transport: ClientTransport,
    decoder: FrameDecoder,
    decoder_may_have_complete_frame: bool,
    control_queue: VecDeque<ServerControl>,
    out_buf: VecDeque<u8>,
    frame_encode_scratch: Vec<u8>,
    subscriptions: BTreeMap<TabId, TerminalSubscription>,
    round_robin_cursor: Option<TabId>,
    blocked_on_input_tabs: BTreeSet<TabId>,
    handshake_completed: bool,
    subscribed_to_events: bool,
    read_closed: bool,
    read_closed_at: Option<Instant>,
    half_close_flush_deadline: Option<Instant>,
    pending_async_requests: usize,
    write_broken: bool,
    waiting_for_pollout: bool,
    protocol_error: bool,
}

impl ClientConnection {
    pub fn new(id: ClientId, transport: ClientTransport) -> Self {
        Self {
            id,
            transport,
            decoder: FrameDecoder::new(),
            decoder_may_have_complete_frame: false,
            control_queue: VecDeque::new(),
            out_buf: VecDeque::new(),
            frame_encode_scratch: Vec::with_capacity(1024),
            subscriptions: BTreeMap::new(),
            round_robin_cursor: None,
            blocked_on_input_tabs: BTreeSet::new(),
            handshake_completed: false,
            subscribed_to_events: false,
            read_closed: false,
            read_closed_at: None,
            half_close_flush_deadline: None,
            pending_async_requests: 0,
            write_broken: false,
            waiting_for_pollout: false,
            protocol_error: false,
        }
    }

    pub const fn id(&self) -> ClientId {
        self.id
    }

    pub fn as_fd(&self) -> BorrowedFd<'_> {
        self.transport.as_fd()
    }

    pub const fn is_handshake_completed(&self) -> bool {
        self.handshake_completed
    }

    pub fn mark_handshake_completed(&mut self) {
        self.handshake_completed = true;
    }

    pub const fn is_subscribed_to_events(&self) -> bool {
        self.subscribed_to_events
    }

    pub fn mark_subscribed_to_events(&mut self) {
        self.subscribed_to_events = true;
    }

    pub const fn is_read_closed(&self) -> bool {
        self.read_closed
    }

    pub const fn has_protocol_error(&self) -> bool {
        self.protocol_error
    }

    pub fn mark_protocol_error(&mut self) {
        self.protocol_error = true;
        self.decoder_may_have_complete_frame = false;
    }

    pub fn wants_poll_in(&self) -> bool {
        !self.read_closed
            && !self.protocol_error
            && self.blocked_on_input_tabs.is_empty()
            && !self.decoder_may_have_complete_frame
            && self.decoder.buffered_len() < MAX_DECODER_BUFFER_BYTES
    }

    pub fn wants_poll_out(&self) -> bool {
        !self.write_broken && !self.out_buf.is_empty()
    }

    /// Returns `true` strictly when buffered wire bytes may still contain a complete unparsed frame.
    ///
    /// Partial incomplete frames clear `decoder_may_have_complete_frame` immediately on `Ok(None)`
    /// so `poll(2)` sleeps on `POLLIN` at `0%` CPU instead of spinning with `PollTimeout::ZERO`.
    pub fn needs_immediate_decode_poll(&self) -> bool {
        !self.protocol_error
            && self.blocked_on_input_tabs.is_empty()
            && self.decoder_may_have_complete_frame
    }

    /// Returns `true` when additional `0x01` or `0x02` frames can be encoded and written right now
    /// without waiting for `POLLOUT`.
    pub fn can_pump_outbound_now(&self) -> bool {
        if self.protocol_error || self.write_broken || self.waiting_for_pollout {
            return false;
        }
        if !self.control_queue.is_empty() {
            return true;
        }
        self.out_buf.len() < TERMINAL_PUMP_OUT_BUF_LOW_WATER
            && self
                .subscriptions
                .values()
                .any(TerminalSubscription::has_sendable_chunk)
    }

    /// Earliest half-close timer deadline for `poll(2)` timeout calculation, if any.
    pub fn next_timer_deadline(&self) -> Option<Instant> {
        if !self.read_closed {
            return None;
        }
        if self.pending_async_requests > 0 {
            return self.read_closed_at.map(|t| t + MAX_HALF_CLOSE_ASYNC_WAIT);
        }
        if !self.control_queue.is_empty() || !self.out_buf.is_empty() {
            return self.half_close_flush_deadline;
        }
        None
    }

    /// Determines whether this client connection has finished or failed and should be removed.
    ///
    /// Half-closed clients (`shutdown(Shutdown::Write)`) remain alive while off-thread RPC tasks
    /// (`pending_async_requests > 0`) complete and while their `0x01` responses flush.
    pub fn should_close(&self, now: Instant) -> bool {
        if self.protocol_error || self.write_broken {
            return true;
        }
        if !self.read_closed {
            return false;
        }
        if self.needs_immediate_decode_poll() {
            return false;
        }
        if self.pending_async_requests > 0 {
            return self.read_closed_at.is_some_and(|closed_at| {
                now.duration_since(closed_at) >= MAX_HALF_CLOSE_ASYNC_WAIT
            });
        }
        if self.control_queue.is_empty() && self.out_buf.is_empty() {
            return true;
        }
        self.half_close_flush_deadline
            .is_some_and(|deadline| now >= deadline)
    }

    pub fn on_async_request_reserved(&mut self) {
        self.pending_async_requests = self.pending_async_requests.saturating_add(1);
    }

    pub fn on_async_request_finished(&mut self, now: Instant) {
        self.pending_async_requests = self.pending_async_requests.saturating_sub(1);
        if self.read_closed {
            self.half_close_flush_deadline = Some(now + HALF_CLOSE_FLUSH_TIMEOUT);
        }
    }

    /// Enqueues a high-priority `0x01` JSON [`ServerControl`] message ahead of `0x02` terminal chunks.
    pub fn enqueue_control(&mut self, msg: ServerControl) {
        if self.write_broken || self.protocol_error {
            return;
        }
        if self.control_queue.len() >= MAX_CLIENT_CONTROL_QUEUE_LEN {
            self.mark_protocol_error();
            return;
        }
        self.control_queue.push_back(msg);
    }

    pub fn attach_terminal(&mut self, tab_id: TabId, subscription: TerminalSubscription) {
        if !self.read_closed && !self.write_broken && !self.protocol_error {
            self.subscriptions.insert(tab_id, subscription);
        }
    }

    pub fn detach_terminal(&mut self, tab_id: TabId) -> bool {
        let existed = self.subscriptions.remove(&tab_id).is_some();
        if self.round_robin_cursor == Some(tab_id) {
            self.round_robin_cursor = None;
        }
        existed
    }

    pub fn push_terminal_live_output(&mut self, tab_id: TabId, stream_offset: u64, data: &[u8]) {
        if let Some(sub) = self.subscriptions.get_mut(&tab_id) {
            sub.push_live_output(stream_offset, data);
        }
    }

    pub fn notify_terminal_holder_reattached(&mut self, tab_id: TabId, new_ring_end_offset: u64) {
        if let Some(sub) = self.subscriptions.get_mut(&tab_id) {
            sub.notify_holder_reattached(new_ring_end_offset);
        }
    }

    pub fn record_terminal_ack(&mut self, tab_id: TabId, consumed_offset: u64) {
        if let Some(sub) = self.subscriptions.get_mut(&tab_id) {
            sub.record_ack(consumed_offset);
        }
    }

    pub fn block_on_input_tab(&mut self, tab_id: TabId) {
        self.blocked_on_input_tabs.insert(tab_id);
    }

    pub fn unblock_input_tab(&mut self, tab_id: TabId) {
        if self.blocked_on_input_tabs.remove(&tab_id)
            && self.blocked_on_input_tabs.is_empty()
            && self.decoder.buffered_len() > 0
        {
            self.decoder_may_have_complete_frame = true;
        }
    }

    /// Reads up to `max_chunks` slices (`16` KiB each) from the non-blocking client socket.
    pub fn read_available_chunks(&mut self, max_chunks: usize, now: Instant) -> ClientReadOutcome {
        if !self.wants_poll_in() || max_chunks == 0 {
            return ClientReadOutcome {
                chunks_read: 0,
                budget_exhausted: false,
            };
        }

        let mut scratch = [0_u8; SOCKET_READ_CHUNK_LEN];
        let mut chunks_read = 0_usize;
        let mut budget_exhausted = false;

        while chunks_read < max_chunks {
            match self.transport.read_bytes(&mut scratch) {
                Ok(0) => {
                    self.read_closed = true;
                    self.read_closed_at.get_or_insert(now);
                    self.half_close_flush_deadline = Some(now + HALF_CLOSE_FLUSH_TIMEOUT);
                    self.subscriptions.clear();
                    self.round_robin_cursor = None;
                    break;
                },
                Ok(n) => {
                    chunks_read += 1;
                    self.decoder.extend_from_slice(&scratch[..n]);
                    self.decoder_may_have_complete_frame = true;
                    if chunks_read == max_chunks {
                        budget_exhausted = true;
                    }
                },
                Err(err) if err.kind() == ErrorKind::WouldBlock => break,
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(_) => {
                    self.read_closed = true;
                    self.write_broken = true;
                    self.subscriptions.clear();
                    break;
                },
            }
        }

        ClientReadOutcome {
            chunks_read,
            budget_exhausted,
        }
    }

    /// Decodes at most **one** [`ClientFrame`] from `decoder` so per-frame `0x03` backpressure can
    /// pause decoding immediately before reading subsequent frames.
    pub fn poll_next_frame(&mut self) -> Result<Option<ClientFrame>, ProtocolError> {
        if self.protocol_error || !self.blocked_on_input_tabs.is_empty() {
            return Ok(None);
        }
        match self.decoder.decode_client_frame() {
            Ok(Some(frame)) => {
                self.decoder_may_have_complete_frame = self.decoder.buffered_len() > 0;
                Ok(Some(frame))
            },
            Ok(None) => {
                self.decoder_may_have_complete_frame = false;
                Ok(None)
            },
            Err(err) => {
                self.mark_protocol_error();
                Err(err)
            },
        }
    }

    /// Flushes `0x01` control messages strictly ahead of round-robin `0x02` `TerminalOutput` frames.
    pub fn pump_outbound(&mut self, paths: &AtcdPaths) {
        if self.protocol_error || self.write_broken {
            return;
        }

        // 1. Drain high-priority `0x01` JSON control frames into `out_buf` first.
        while let Some(front_ctrl) = self.control_queue.front() {
            self.frame_encode_scratch.clear();
            if encode_server_control(front_ctrl, &mut self.frame_encode_scratch).is_err() {
                self.mark_protocol_error();
                return;
            }
            if !self.out_buf.is_empty()
                && self
                    .out_buf
                    .len()
                    .saturating_add(self.frame_encode_scratch.len())
                    > MAX_CLIENT_OUT_BUF_BYTES
            {
                break;
            }
            if self.frame_encode_scratch.len() > MAX_CLIENT_OUT_BUF_BYTES {
                self.mark_protocol_error();
                return;
            }
            self.out_buf.extend(&self.frame_encode_scratch);
            let _ = self.control_queue.pop_front();
        }

        // 2. Attempt non-blocking socket flush (clears `waiting_for_pollout` if bytes drain).
        self.flush_out_buf_nonblocking();
        if self.write_broken || self.waiting_for_pollout || !self.control_queue.is_empty() {
            return;
        }

        // 3. Emit round-robin `0x02` `TerminalOutput` chunks solely while `control_queue` is empty
        //    and `out_buf` remains below the `64`-KiB low-water mark.
        while self.out_buf.len() < TERMINAL_PUMP_OUT_BUF_LOW_WATER && !self.subscriptions.is_empty()
        {
            let ordered_tabs = self.ordered_subscription_tab_ids();
            let mut emitted_in_pass = false;

            for tab_id in ordered_tabs {
                if self.out_buf.len() >= TERMINAL_PUMP_OUT_BUF_LOW_WATER {
                    break;
                }
                let Some(sub) = self.subscriptions.get_mut(&tab_id) else {
                    continue;
                };
                if sub.needs_ring_refill() {
                    let scrollback_dir = paths.tab_scrollback_dir(tab_id);
                    let _ = sub.refill_from_ring_if_needed(|max_end| {
                        RingLog::read_retained_up_to(&scrollback_dir, max_end)
                    });
                }
                if let Some((stream_offset, chunk)) =
                    sub.pop_outbound_chunk(MAX_TERMINAL_OUTPUT_FRAME_DATA_LEN)
                {
                    self.frame_encode_scratch.clear();
                    if encode_terminal_output(
                        tab_id,
                        stream_offset,
                        &chunk,
                        &mut self.frame_encode_scratch,
                    )
                    .is_err()
                    {
                        self.mark_protocol_error();
                        return;
                    }
                    self.out_buf.extend(&self.frame_encode_scratch);
                    self.round_robin_cursor = Some(tab_id);
                    emitted_in_pass = true;
                }
            }

            if !emitted_in_pass {
                break;
            }
        }

        self.flush_out_buf_nonblocking();
    }

    fn ordered_subscription_tab_ids(&self) -> Vec<TabId> {
        let mut ids = Vec::with_capacity(self.subscriptions.len());
        match self.round_robin_cursor {
            Some(cursor) => {
                for &tab_id in self.subscriptions.keys().filter(|&&id| id > cursor) {
                    ids.push(tab_id);
                }
                for &tab_id in self.subscriptions.keys().filter(|&&id| id <= cursor) {
                    ids.push(tab_id);
                }
            },
            None => {
                ids.extend(self.subscriptions.keys().copied());
            },
        }
        ids
    }

    fn flush_out_buf_nonblocking(&mut self) {
        if self.out_buf.is_empty() {
            self.waiting_for_pollout = false;
            return;
        }

        while !self.out_buf.is_empty() {
            let (front, _) = self.out_buf.as_slices();
            if front.is_empty() {
                break;
            }
            match self.transport.write_bytes(front) {
                Ok(0) => {
                    self.write_broken = true;
                    self.waiting_for_pollout = false;
                    self.out_buf.clear();
                    self.control_queue.clear();
                    self.subscriptions.clear();
                    return;
                },
                Ok(n) => {
                    self.out_buf.drain(..n);
                    self.waiting_for_pollout = false;
                },
                Err(err) if err.kind() == ErrorKind::WouldBlock => {
                    self.waiting_for_pollout = true;
                    return;
                },
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(_) => {
                    self.write_broken = true;
                    self.waiting_for_pollout = false;
                    self.out_buf.clear();
                    self.control_queue.clear();
                    self.subscriptions.clear();
                    return;
                },
            }
        }
        self.waiting_for_pollout = false;
    }
}

fn set_fd_cloexec<F: AsFd>(fd: F) -> Result<(), DaemonError> {
    let raw_flags = fcntl(&fd, FcntlArg::F_GETFD).map_err(|source| DaemonError::Nix {
        context: "reading client socket FD flags",
        source,
    })?;
    let next_flags = FdFlag::from_bits_retain(raw_flags) | FdFlag::FD_CLOEXEC;
    fcntl(&fd, FcntlArg::F_SETFD(next_flags)).map_err(|source| DaemonError::Nix {
        context: "setting FD_CLOEXEC on client socket",
        source,
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        atc_protocol::{
            ClientControl, PROTOCOL_VERSION, RequestId, RequestOp, ResponseBody, ServerFrame,
        },
        std::path::PathBuf,
    };

    #[test]
    fn partial_frames_do_not_request_zero_timeout_spin_and_half_close_waits_for_async_rpc()
    -> Result<(), Box<dyn core::error::Error>> {
        let (mut peer, server_sock) = UnixStream::pair()?;
        let mut conn =
            ClientConnection::new(ClientId::new(1), ClientTransport::from_unix(server_sock)?);

        let hello_wire = ClientFrame::Control(ClientControl::Hello {
            protocol_version: PROTOCOL_VERSION,
            auth_token: None,
        })
        .encode_to_vec()?;
        let req_wire = ClientFrame::Control(ClientControl::Request {
            id: RequestId::new(7),
            op: RequestOp::ListHarnesses,
        })
        .encode_to_vec()?;

        // 1. Write only 3 bytes of the 5-byte header: `poll_next_frame` returns `Ok(None)` and
        //    `needs_immediate_decode_poll()` MUST be `false` so `poll(2)` sleeps instead of spinning!
        peer.write_all(&hello_wire[..3])?;
        let now = Instant::now();
        let _ = conn.read_available_chunks(4, now);
        assert!(conn.needs_immediate_decode_poll());
        assert_eq!(conn.poll_next_frame()?, None);
        assert!(
            !conn.needs_immediate_decode_poll(),
            "incomplete partial frame must clear immediate decode flag"
        );

        // 2. Write remainder of `Hello` + complete `Request` + half-close (`shutdown(Shutdown::Write)`).
        peer.write_all(&hello_wire[3..])?;
        peer.write_all(&req_wire)?;
        peer.shutdown(std::net::Shutdown::Write)?;

        let _ = conn.read_available_chunks(4, now);
        assert!(conn.is_read_closed());

        // Decoding `Hello` leaves `req_wire` in `decoder`, so `needs_immediate_decode_poll()` stays `true`!
        let f1 = conn.poll_next_frame()?.expect("hello frame");
        assert!(matches!(
            f1,
            ClientFrame::Control(ClientControl::Hello { .. })
        ));
        assert!(conn.needs_immediate_decode_poll());

        // Decoding `Request` drains `decoder`; reserve an async request and flush `Hello` reply.
        let f2 = conn.poll_next_frame()?.expect("request frame");
        assert!(matches!(
            f2,
            ClientFrame::Control(ClientControl::Request { .. })
        ));
        assert!(!conn.needs_immediate_decode_poll());

        conn.on_async_request_reserved();
        let dummy_paths = AtcdPaths::from_roots(
            PathBuf::from("/tmp"),
            PathBuf::from("/tmp/cfg"),
            PathBuf::from("/tmp/st"),
        );
        conn.enqueue_control(ServerControl::Response {
            id: RequestId::new(0),
            result: Ok(ResponseBody::Ack),
        });
        conn.pump_outbound(&dummy_paths);

        // Even though `read_closed` is `true` and `out_buf` is now empty, `should_close` MUST
        // remain `false` while `pending_async_requests == 1`!
        assert!(!conn.should_close(now + Duration::from_secs(3)));

        // Once the off-thread task finishes and its response flushes, `should_close` becomes `true`.
        let done_at = now + Duration::from_secs(3);
        conn.on_async_request_finished(done_at);
        conn.enqueue_control(ServerControl::Response {
            id: RequestId::new(7),
            result: Ok(ResponseBody::Harnesses {
                harnesses: Vec::new(),
            }),
        });
        conn.pump_outbound(&dummy_paths);
        assert!(conn.should_close(done_at));

        drop(conn);
        let mut received_wire = Vec::new();
        peer.read_to_end(&mut received_wire)?;
        let mut dec = FrameDecoder::new();
        dec.extend_from_slice(&received_wire);
        let r1 = dec.decode_server_frame()?.expect("ack");
        let r2 = dec.decode_server_frame()?.expect("harnesses");
        assert!(matches!(r1, ServerFrame::Control(_)));
        assert!(matches!(
            r2,
            ServerFrame::Control(ServerControl::Response {
                id,
                result: Ok(ResponseBody::Harnesses { .. })
            }) if id == RequestId::new(7)
        ));
        Ok(())
    }
}
