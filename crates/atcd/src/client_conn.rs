use {
    crate::{
        error::DaemonError,
        terminal_attach::{MAX_TERMINAL_OUTPUT_FRAME_DATA_LEN, TerminalSubscription},
    },
    atc_protocol::{
        ClientFrame, FRAME_HEADER_LEN, FrameDecoder, MAX_FRAME_PAYLOAD_LEN, ServerControl, TabId,
        encode_server_control, encode_terminal_output,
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

/// Upper bound (`32` mebibytes) on queued outbound `0x01` JSON control bytes for one client
/// connection (accommodating a `16`-mebibyte response plus bursts of broadcast events while
/// preventing unbounded memory growth on dead TCP peers).
pub const MAX_CLIENT_CONTROL_QUEUE_BYTES: usize = 32 * 1_048_576;

/// Low-water mark (`64` kibibytes) on `out_buf` below which `0x02` terminal output chunks are
/// generated just-in-time when zero `0x01` control frames are queued.
const TERMINAL_OUT_BUF_LOW_WATER_BYTES: usize = 64 * 1_024;

/// Maximum `0x02` terminal frames generated in one outbound pump pass per client connection.
const MAX_TERMINAL_FRAMES_PER_PUMP: usize = 8;

/// Read scratch size (`16` kibibytes) per non-blocking socket `read(2)` syscall.
const CLIENT_READ_SCRATCH_LEN: usize = 16 * 1_024;

/// Grace duration (`2` seconds) granted to flush pending `0x01` responses to a peer that
/// cleanly half-closed its write side (`shutdown(Shutdown::Write)`).
const HALF_CLOSE_FLUSH_TIMEOUT: Duration = Duration::from_secs(2);

/// Upper safety bound (`30` seconds) for a half-closed client awaiting off-thread RPC execution.
const MAX_HALF_CLOSE_ASYNC_WAIT: Duration = Duration::from_secs(30);

/// Underlying verified non-blocking socket of a connected `atc` client.
#[derive(Debug)]
pub enum ClientTransport {
    Unix(UnixStream),
    Tcp(TcpStream),
}

impl ClientTransport {
    pub fn new_unix(stream: UnixStream) -> Result<Self, DaemonError> {
        set_cloexec(&stream)?;
        stream
            .set_nonblocking(true)
            .map_err(|source| DaemonError::Io {
                context: "setting O_NONBLOCK on accepted Unix client stream",
                source,
            })?;
        Ok(Self::Unix(stream))
    }

    pub fn new_tcp(stream: TcpStream) -> Result<Self, DaemonError> {
        set_cloexec(&stream)?;
        stream.set_nodelay(true).map_err(|source| DaemonError::Io {
            context: "setting TCP_NODELAY on accepted TCP client stream",
            source,
        })?;
        stream
            .set_nonblocking(true)
            .map_err(|source| DaemonError::Io {
                context: "setting O_NONBLOCK on accepted TCP client stream",
                source,
            })?;
        Ok(Self::Tcp(stream))
    }

    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Self::Unix(stream) => stream.read(buf),
            Self::Tcp(stream) => stream.read(buf),
        }
    }

    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            Self::Unix(stream) => stream.write(buf),
            Self::Tcp(stream) => stream.write(buf),
        }
    }
}

impl AsFd for ClientTransport {
    fn as_fd(&self) -> BorrowedFd<'_> {
        match self {
            Self::Unix(stream) => stream.as_fd(),
            Self::Tcp(stream) => stream.as_fd(),
        }
    }
}

/// Handshake progression of a client connection (`docs/spec.md` Section `5.3`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HandshakePhase {
    AwaitingHello,
    Ready,
}

/// Multiplexed non-blocking client connection speaking `atc-protocol` (`0x01`–`0x04`).
///
/// Priority scheduling guarantees that `0x01` JSON control frames (`Hello`, `Response`, `Event`)
/// always drain ahead of `0x02` `TerminalOutput` frames and that attached Terminal tabs share
/// bandwidth round-robin without starving one another.
#[derive(Debug)]
pub struct ClientConnection {
    transport: ClientTransport,
    phase: HandshakePhase,
    decoder: FrameDecoder,
    decoder_may_have_complete_frame: bool,
    control_queue: VecDeque<Vec<u8>>,
    control_queued_bytes: usize,
    out_buf: VecDeque<u8>,
    subscriptions: BTreeMap<TabId, TerminalSubscription>,
    rr_last_tab: Option<TabId>,
    blocked_on_input_tabs: BTreeSet<TabId>,
    pending_async_requests: usize,
    read_closed: bool,
    write_broken: bool,
    protocol_error: bool,
    half_close_deadline: Option<Instant>,
    half_close_max_deadline: Option<Instant>,
}

impl ClientConnection {
    pub fn new(transport: ClientTransport) -> Self {
        Self {
            transport,
            phase: HandshakePhase::AwaitingHello,
            decoder: FrameDecoder::new(),
            decoder_may_have_complete_frame: false,
            control_queue: VecDeque::new(),
            control_queued_bytes: 0,
            out_buf: VecDeque::new(),
            subscriptions: BTreeMap::new(),
            rr_last_tab: None,
            blocked_on_input_tabs: BTreeSet::new(),
            pending_async_requests: 0,
            read_closed: false,
            write_broken: false,
            protocol_error: false,
            half_close_deadline: None,
            half_close_max_deadline: None,
        }
    }

    pub fn as_fd(&self) -> BorrowedFd<'_> {
        self.transport.as_fd()
    }

    pub const fn handshake_phase(&self) -> HandshakePhase {
        self.phase
    }

    pub fn is_handshake_ready(&self) -> bool {
        self.phase == HandshakePhase::Ready
    }

    pub fn complete_handshake(&mut self) {
        self.phase = HandshakePhase::Ready;
    }

    pub fn mark_protocol_error(&mut self) {
        self.protocol_error = true;
    }

    pub const fn has_protocol_error(&self) -> bool {
        self.protocol_error
    }

    pub fn is_input_backpressured(&self) -> bool {
        !self.blocked_on_input_tabs.is_empty()
    }

    pub fn add_input_backpressure(&mut self, tab_id: TabId) {
        if !self.read_closed {
            self.blocked_on_input_tabs.insert(tab_id);
        }
    }

    pub fn remove_input_backpressure(&mut self, tab_id: TabId) -> bool {
        self.blocked_on_input_tabs.remove(&tab_id)
    }

    pub fn increment_pending_async_requests(&mut self) {
        self.pending_async_requests = self.pending_async_requests.saturating_add(1);
    }

    pub fn decrement_pending_async_requests(&mut self, now: Instant) {
        self.pending_async_requests = self.pending_async_requests.saturating_sub(1);
        if self.read_closed {
            self.half_close_deadline = Some(now + HALF_CLOSE_FLUSH_TIMEOUT);
        }
    }

    /// Returns `true` solely when bytes left in `decoder` after a completed frame have not yet
    /// been tested for another complete frame (for example across per-turn frame budgets or after
    /// per-tab input backpressure clears).
    ///
    /// Incomplete partial frames that already returned `Ok(None)` from `FrameDecoder` clear this
    /// flag immediately so `poll(2)` sleeps until new socket bytes arrive.
    pub fn needs_immediate_decode_poll(&self) -> bool {
        !self.protocol_error
            && !self.write_broken
            && !self.read_closed
            && !self.is_input_backpressured()
            && self.decoder_may_have_complete_frame
    }

    pub const fn is_read_closed(&self) -> bool {
        self.read_closed
    }

    pub fn wants_pollin(&self) -> bool {
        !self.read_closed
            && !self.protocol_error
            && !self.write_broken
            && !self.is_input_backpressured()
    }

    pub fn wants_pollout(&self) -> bool {
        if self.write_broken || self.protocol_error {
            return false;
        }
        if !self.out_buf.is_empty() || !self.control_queue.is_empty() {
            return true;
        }
        !self.read_closed
            && self
                .subscriptions
                .values()
                .any(TerminalSubscription::has_ready_output)
    }

    pub fn should_close(&self, now: Instant) -> bool {
        if self.protocol_error || self.write_broken {
            return true;
        }
        if self.read_closed {
            if self
                .half_close_max_deadline
                .is_some_and(|deadline| now >= deadline)
            {
                return true;
            }
            if self.pending_async_requests > 0 {
                return false;
            }
            if self.out_buf.is_empty() && self.control_queue.is_empty() {
                return true;
            }
            if self
                .half_close_deadline
                .is_some_and(|deadline| now >= deadline)
            {
                return true;
            }
        }
        false
    }

    /// Enqueues a `0x01` [`ServerControl`] frame onto the high-priority control queue.
    pub fn enqueue_control(&mut self, control: &ServerControl) -> Result<(), DaemonError> {
        if self.write_broken || self.protocol_error {
            return Ok(());
        }
        let mut encoded = Vec::new();
        encode_server_control(control, &mut encoded).map_err(|source| {
            self.protocol_error = true;
            DaemonError::InvalidPersistedProtocolValue {
                context: "encoding ServerControl wire frame",
                source,
            }
        })?;

        if self
            .control_queued_bytes
            .saturating_add(self.out_buf.len())
            .saturating_add(encoded.len())
            > MAX_CLIENT_CONTROL_QUEUE_BYTES
        {
            self.write_broken = true;
            self.control_queue.clear();
            self.control_queued_bytes = 0;
            self.out_buf.clear();
            return Ok(());
        }

        self.control_queued_bytes += encoded.len();
        self.control_queue.push_back(encoded);
        Ok(())
    }

    pub fn insert_subscription(&mut self, tab_id: TabId, subscription: TerminalSubscription) {
        if !self.read_closed {
            self.subscriptions.insert(tab_id, subscription);
        }
    }

    pub fn remove_subscription(&mut self, tab_id: TabId) {
        self.subscriptions.remove(&tab_id);
        if self.rr_last_tab == Some(tab_id) {
            self.rr_last_tab = None;
        }
    }

    pub fn observe_terminal_ack(&mut self, tab_id: TabId, consumed_offset: u64) {
        if let Some(sub) = self.subscriptions.get_mut(&tab_id) {
            sub.observe_ack(consumed_offset);
        }
    }

    pub fn push_live_terminal_output(
        &mut self,
        tab_id: TabId,
        raw_stream_offset: u64,
        data: &[u8],
    ) {
        if let Some(sub) = self.subscriptions.get_mut(&tab_id) {
            sub.push_live_output(raw_stream_offset, data);
        }
    }

    pub fn notify_holder_reconnected(&mut self, tab_id: TabId, new_ring_end_offset: u64) {
        if let Some(sub) = self.subscriptions.get_mut(&tab_id) {
            sub.notify_holder_reconnected(new_ring_end_offset);
        }
    }

    /// Decodes the next single [`ClientFrame`] from `decoder`, reading at most `*remaining_read_chunks`
    /// non-blocking `16`-KiB socket slices until either one complete frame is decoded, the socket
    /// returns `WouldBlock` / `EOF`, or `*remaining_read_chunks` reaches `0`.
    ///
    /// Decoding one frame at a time ensures that when a `0x03` `TerminalInput` frame triggers
    /// per-tab input backpressure, subsequent frames stay untouched in `decoder` and the OS socket
    /// receive buffer with zero dropped bytes.
    pub fn poll_next_frame(&mut self, remaining_read_chunks: &mut usize) -> Option<ClientFrame> {
        if self.protocol_error || self.write_broken || self.is_input_backpressured() {
            return None;
        }

        match self.decoder.decode_client_frame() {
            Ok(Some(frame)) => {
                self.decoder_may_have_complete_frame = self.decoder.buffered_len() > 0;
                return Some(frame);
            },
            Ok(None) => {
                self.decoder_may_have_complete_frame = false;
            },
            Err(_) => {
                self.protocol_error = true;
                self.decoder_may_have_complete_frame = false;
                return None;
            },
        }

        let mut scratch = [0_u8; CLIENT_READ_SCRATCH_LEN];
        while !self.read_closed && *remaining_read_chunks > 0 {
            match self.transport.read(&mut scratch) {
                Ok(0) => {
                    self.read_closed = true;
                    self.decoder_may_have_complete_frame = false;
                    self.subscriptions.clear();
                    self.rr_last_tab = None;
                    self.blocked_on_input_tabs.clear();
                    if self.decoder.buffered_len() > 0 {
                        self.protocol_error = true;
                    } else {
                        let now = Instant::now();
                        self.half_close_deadline = Some(now + HALF_CLOSE_FLUSH_TIMEOUT);
                        self.half_close_max_deadline = Some(now + MAX_HALF_CLOSE_ASYNC_WAIT);
                    }
                    return None;
                },
                Ok(n) => {
                    *remaining_read_chunks -= 1;
                    self.decoder.extend_from_slice(&scratch[..n]);
                    match self.decoder.decode_client_frame() {
                        Ok(Some(frame)) => {
                            self.decoder_may_have_complete_frame = self.decoder.buffered_len() > 0;
                            return Some(frame);
                        },
                        Ok(None) => {
                            self.decoder_may_have_complete_frame = false;
                            if self.decoder.buffered_len()
                                > MAX_FRAME_PAYLOAD_LEN + FRAME_HEADER_LEN + CLIENT_READ_SCRATCH_LEN
                            {
                                self.protocol_error = true;
                                return None;
                            }
                        },
                        Err(_) => {
                            self.protocol_error = true;
                            self.decoder_may_have_complete_frame = false;
                            return None;
                        },
                    }
                },
                Err(err) if err.kind() == ErrorKind::WouldBlock => return None,
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(_) => {
                    self.read_closed = true;
                    self.write_broken = true;
                    self.decoder_may_have_complete_frame = false;
                    return None;
                },
            }
        }
        None
    }

    /// Flushes high-priority `0x01` control frames followed by round-robin `0x02` terminal chunks
    /// to the underlying non-blocking socket.
    ///
    /// Returns `true` if additional ready frames remain unsent while the socket is still writable
    /// (meaning per-pump frame budget was reached and the event loop should re-poll immediately).
    pub fn pump_outbound(
        &mut self,
        mut refill_spilled: impl FnMut(TabId, &mut TerminalSubscription),
    ) -> bool {
        if self.write_broken || self.protocol_error {
            return false;
        }

        // 1. Drain any already-encoded bytes sitting in `out_buf`.
        if !self.flush_out_buf_to_socket() {
            return false;
        }

        // 2. Priority 1: move queued `0x01` control frames into `out_buf` and flush to socket.
        while let Some(ctrl_frame) = self.control_queue.pop_front() {
            self.control_queued_bytes = self.control_queued_bytes.saturating_sub(ctrl_frame.len());
            self.out_buf.extend(&ctrl_frame);
            if !self.flush_out_buf_to_socket() {
                return false;
            }
        }

        if self.read_closed || self.subscriptions.is_empty() {
            return false;
        }

        // 3. Priority 2: when `control_queue` is empty and `out_buf` is below low-water mark,
        //    emit round-robin `0x02` terminal output frames within each subscription's `0x04` window.
        let mut emitted_frames = 0_usize;
        while self.out_buf.len() < TERMINAL_OUT_BUF_LOW_WATER_BYTES
            && emitted_frames < MAX_TERMINAL_FRAMES_PER_PUMP
        {
            let Some((tab_id, chunk)) =
                self.pop_next_round_robin_terminal_chunk(&mut refill_spilled)
            else {
                break;
            };
            let mut encoded = Vec::with_capacity(32 + chunk.data.len());
            if encode_terminal_output(tab_id, chunk.stream_offset, &chunk.data, &mut encoded)
                .is_err()
            {
                self.protocol_error = true;
                return false;
            }
            self.out_buf.extend(&encoded);
            emitted_frames += 1;
            if !self.flush_out_buf_to_socket() {
                return false;
            }
        }

        emitted_frames == MAX_TERMINAL_FRAMES_PER_PUMP
            && self.out_buf.len() < TERMINAL_OUT_BUF_LOW_WATER_BYTES
            && self
                .subscriptions
                .values()
                .any(TerminalSubscription::has_ready_output)
    }

    fn pop_next_round_robin_terminal_chunk(
        &mut self,
        refill_spilled: &mut impl FnMut(TabId, &mut TerminalSubscription),
    ) -> Option<(TabId, crate::terminal_attach::TerminalOutputChunk)> {
        let tab_ids: Vec<TabId> = self.subscriptions.keys().copied().collect();
        if tab_ids.is_empty() {
            return None;
        }

        let start_idx = match self.rr_last_tab {
            Some(last) => tab_ids.iter().position(|&id| id > last).unwrap_or(0),
            None => 0,
        };

        for offset in 0..tab_ids.len() {
            let tab_id = tab_ids[(start_idx + offset) % tab_ids.len()];
            if let Some(sub) = self.subscriptions.get_mut(&tab_id) {
                if sub.available_window_bytes() > 0 && sub.needs_ring_refill() {
                    refill_spilled(tab_id, sub);
                }
                if let Some(chunk) = sub.pop_next_output_chunk(MAX_TERMINAL_OUTPUT_FRAME_DATA_LEN) {
                    self.rr_last_tab = Some(tab_id);
                    return Some((tab_id, chunk));
                }
            }
        }
        None
    }

    /// Writes as many bytes from `out_buf` to `transport` as the kernel accepts without blocking.
    ///
    /// Returns `true` if `out_buf` is now completely empty, or `false` if the socket hit `WouldBlock`
    /// or a fatal write error.
    fn flush_out_buf_to_socket(&mut self) -> bool {
        while !self.out_buf.is_empty() {
            let (front, _) = self.out_buf.as_slices();
            if front.is_empty() {
                break;
            }
            match self.transport.write(front) {
                Ok(0) => {
                    self.write_broken = true;
                    self.control_queue.clear();
                    self.control_queued_bytes = 0;
                    self.out_buf.clear();
                    return false;
                },
                Ok(n) => {
                    self.out_buf.drain(..n);
                },
                Err(err) if err.kind() == ErrorKind::WouldBlock => {
                    return false;
                },
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(_) => {
                    self.write_broken = true;
                    self.control_queue.clear();
                    self.control_queued_bytes = 0;
                    self.out_buf.clear();
                    return false;
                },
            }
        }
        true
    }
}

pub fn set_cloexec<F: AsFd>(fd: F) -> Result<(), DaemonError> {
    let raw = fcntl(&fd, FcntlArg::F_GETFD).map_err(|source| DaemonError::Nix {
        context: "reading file descriptor flags via fcntl(F_GETFD)",
        source,
    })?;
    let next = FdFlag::from_bits_retain(raw) | FdFlag::FD_CLOEXEC;
    fcntl(&fd, FcntlArg::F_SETFD(next)).map_err(|source| DaemonError::Nix {
        context: "setting FD_CLOEXEC via fcntl(F_SETFD)",
        source,
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        atc_protocol::{PROTOCOL_VERSION, RequestId, ResponseBody, ServerFrame},
    };

    #[test]
    fn priority_control_frames_preempt_unacked_or_flooding_terminal_output()
    -> Result<(), Box<dyn core::error::Error>> {
        let (server_sock, mut client_sock) = UnixStream::pair()?;
        let mut conn = ClientConnection::new(ClientTransport::new_unix(server_sock)?);
        conn.complete_handshake();

        let tab_id = TabId::from_bytes([0x42; 16]);
        // Attach a subscription with 64 KiB of replay and a 4 KiB `0x04` flow-control window.
        let sub = TerminalSubscription::new(0, vec![b'X'; 65_536], 65_536, 4_096, 1_048_576);
        conn.insert_subscription(tab_id, sub);

        // First pump emits exactly 4,096 bytes of `0x02` output (filling the 4 KiB flow-control window).
        let _ = conn.pump_outbound(|_, _| {});

        // Now enqueue a `0x01` control response while `0x02` output is paused on flow control!
        conn.enqueue_control(&ServerControl::Response {
            id: RequestId::new(77),
            result: Ok(ResponseBody::Ack),
        })?;
        let _ = conn.pump_outbound(|_, _| {});

        client_sock.set_nonblocking(true)?;
        let mut raw = vec![0_u8; 16_384];
        let n = client_sock.read(&mut raw)?;
        let mut dec = FrameDecoder::new();
        dec.extend_from_slice(&raw[..n]);

        let f1 = dec.decode_server_frame()?.expect("frame 1");
        assert!(matches!(
            f1,
            ServerFrame::TerminalOutput { stream_offset: 0, data, .. } if data.len() == 4_096
        ));

        let f2 = dec.decode_server_frame()?.expect("frame 2");
        assert_eq!(
            f2,
            ServerFrame::Control(ServerControl::Response {
                id: RequestId::new(77),
                result: Ok(ResponseBody::Ack),
            })
        );
        assert_eq!(dec.decode_server_frame()?, None);

        // Verify half-close after sending a valid `Hello` frame preserves queued response until read.
        let hello_wire = ClientFrame::Control(atc_protocol::ClientControl::Hello {
            protocol_version: PROTOCOL_VERSION,
            auth_token: None,
        })
        .encode_to_vec()?;
        client_sock.write_all(&hello_wire)?;
        client_sock.shutdown(std::net::Shutdown::Write)?;

        let mut rem_chunks = 8_usize;
        let first_decoded = conn.poll_next_frame(&mut rem_chunks);
        assert!(first_decoded.is_some());
        assert_eq!(conn.poll_next_frame(&mut rem_chunks), None);
        assert!(conn.is_read_closed());
        assert!(!conn.protocol_error);
        Ok(())
    }

    #[test]
    fn partial_frames_clear_immediate_decode_flag_while_buffered_second_frame_retains_it()
    -> Result<(), Box<dyn core::error::Error>> {
        let (server_sock, mut client_sock) = UnixStream::pair()?;
        let mut conn = ClientConnection::new(ClientTransport::new_unix(server_sock)?);

        let hello_wire = ClientFrame::Control(atc_protocol::ClientControl::Hello {
            protocol_version: PROTOCOL_VERSION,
            auth_token: None,
        })
        .encode_to_vec()?;
        let snap_wire = ClientFrame::Control(atc_protocol::ClientControl::Request {
            id: RequestId::new(1),
            op: atc_protocol::RequestOp::GetSnapshot,
        })
        .encode_to_vec()?;

        // 1. Send only 3 bytes of the 5-byte frame header: must NOT trigger a zero-timeout spin.
        client_sock.write_all(&hello_wire[..3])?;
        let mut rem_chunks = 8_usize;
        assert_eq!(conn.poll_next_frame(&mut rem_chunks), None);
        assert!(
            !conn.needs_immediate_decode_poll(),
            "3-byte partial header must not request immediate zero-timeout poll"
        );

        // 2. Send header + half payload: still incomplete, must NOT request immediate poll.
        let mid = 5 + (hello_wire.len() - 5) / 2;
        client_sock.write_all(&hello_wire[3..mid])?;
        let mut rem_chunks = 8_usize;
        assert_eq!(conn.poll_next_frame(&mut rem_chunks), None);
        assert!(
            !conn.needs_immediate_decode_poll(),
            "partial frame payload must not request immediate zero-timeout poll"
        );

        // 3. Complete frame 1 and append complete frame 2 in a single socket write.
        let mut combined = Vec::from(&hello_wire[mid..]);
        combined.extend_from_slice(&snap_wire);
        client_sock.write_all(&combined)?;

        let mut rem_chunks = 8_usize;
        assert!(conn.poll_next_frame(&mut rem_chunks).is_some());
        assert!(
            conn.needs_immediate_decode_poll(),
            "unconsumed bytes after frame 1 must request immediate decode pass"
        );

        // While paused on input backpressure, immediate poll is suppressed; once unpaused, restored!
        let tab_id = TabId::from_bytes([0x11; 16]);
        conn.add_input_backpressure(tab_id);
        assert!(!conn.needs_immediate_decode_poll());
        assert!(conn.remove_input_backpressure(tab_id));
        assert!(conn.needs_immediate_decode_poll());

        // Decoding frame 2 drains `decoder`, clearing `needs_immediate_decode_poll`.
        assert!(conn.poll_next_frame(&mut rem_chunks).is_some());
        assert!(!conn.needs_immediate_decode_poll());
        Ok(())
    }

    #[test]
    fn half_closed_client_waits_for_pending_async_requests_before_closing()
    -> Result<(), Box<dyn core::error::Error>> {
        let (server_sock, mut client_sock) = UnixStream::pair()?;
        let mut conn = ClientConnection::new(ClientTransport::new_unix(server_sock)?);

        let hello_wire = ClientFrame::Control(atc_protocol::ClientControl::Hello {
            protocol_version: PROTOCOL_VERSION,
            auth_token: None,
        })
        .encode_to_vec()?;
        let req_wire = ClientFrame::Control(atc_protocol::ClientControl::Request {
            id: RequestId::new(9),
            op: atc_protocol::RequestOp::ListHarnesses,
        })
        .encode_to_vec()?;

        client_sock.write_all(&hello_wire)?;
        client_sock.write_all(&req_wire)?;
        client_sock.shutdown(std::net::Shutdown::Write)?;

        let mut rem = 8_usize;
        assert!(conn.poll_next_frame(&mut rem).is_some());
        conn.complete_handshake();
        conn.enqueue_control(&ServerControl::Hello {
            protocol_version: PROTOCOL_VERSION,
            machine_name: atc_protocol::MachineName::try_new("m1")?,
            boot_id: "b1".to_owned(),
        })?;

        assert!(conn.poll_next_frame(&mut rem).is_some());
        conn.increment_pending_async_requests();

        // Hit EOF (`read_closed = true`) and flush `Hello` so `out_buf` and `control_queue` are empty.
        assert_eq!(conn.poll_next_frame(&mut rem), None);
        assert!(conn.is_read_closed());
        let _ = conn.pump_outbound(|_, _| {});
        assert!(
            !conn.should_close(Instant::now()),
            "half-closed client must stay open while off-thread RPC response is pending"
        );

        // Once the off-thread RPC finishes and enqueues its response, flush it before closing.
        let finish_now = Instant::now();
        conn.decrement_pending_async_requests(finish_now);
        conn.enqueue_control(&ServerControl::Response {
            id: RequestId::new(9),
            result: Ok(ResponseBody::Harnesses {
                harnesses: Vec::new(),
            }),
        })?;
        assert!(!conn.should_close(finish_now));
        let _ = conn.pump_outbound(|_, _| {});
        assert!(conn.should_close(Instant::now()));
        Ok(())
    }
}
