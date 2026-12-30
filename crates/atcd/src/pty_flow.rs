use {
    crate::{error::DaemonError, holder_ipc::encode_raw_frame},
    atc_protocol::TabId,
    nix::pty::Winsize as NixWinsize,
    rustix::termios::Winsize as RustixWinsize,
    serde::{Deserialize, Serialize},
    std::collections::VecDeque,
};

/// Bounded byte capacity $C_{\text{in}} = 1{,}048{,}576$ (`1` mebibyte) of `pty-holder`'s input buffer.
pub const MAX_PTY_INPUT_QUEUE_BYTES: usize = 1_048_576;

/// Bounded byte capacity $C_{\text{out}} = 4 C_{\text{in}}$ (`4` mebibytes) of `pty-holder`'s outbound
/// coordinator event buffer (accommodating `2x` `ONLCR` echo expansion plus frame headers).
pub const MAX_HOLDER_OUTBOUND_EVENT_BYTES: usize = 4 * MAX_PTY_INPUT_QUEUE_BYTES;

pub const CMD_TAG_INPUT: u8 = 0x01;
pub const CMD_TAG_RESIZE: u8 = 0x02;
pub const CMD_TAG_SHUTDOWN: u8 = 0x03;

pub const EVT_TAG_HELLO: u8 = 0x10;
pub const EVT_TAG_OUTPUT: u8 = 0x11;
pub const EVT_TAG_TITLE_CHANGED: u8 = 0x12;
pub const EVT_TAG_CHILD_EXITED: u8 = 0x13;
pub const EVT_TAG_INPUT_CONSUMED: u8 = 0x14;
pub const EVT_TAG_PTY_INPUT_CLOSED: u8 = 0x15;

/// Character-cell and pixel dimensions applied to a POSIX PTY via `TIOCSWINSZ`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TerminalWindowSize {
    pub cols: u16,
    pub rows: u16,
    pub pixel_w: u16,
    pub pixel_h: u16,
}

impl Default for TerminalWindowSize {
    fn default() -> Self {
        Self {
            cols: 80,
            rows: 24,
            pixel_w: 0,
            pixel_h: 0,
        }
    }
}

impl TerminalWindowSize {
    pub fn to_nix_winsize(self) -> NixWinsize {
        NixWinsize {
            ws_row: self.rows.max(1),
            ws_col: self.cols.max(1),
            ws_xpixel: self.pixel_w,
            ws_ypixel: self.pixel_h,
        }
    }

    pub fn to_rustix_winsize(self) -> RustixWinsize {
        RustixWinsize {
            ws_row: self.rows.max(1),
            ws_col: self.cols.max(1),
            ws_xpixel: self.pixel_w,
            ws_ypixel: self.pixel_h,
        }
    }
}

/// Initial handshake metadata sent immediately by `atcd pty-holder` whenever `atcd serve` connects or reattaches.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HolderHello {
    pub tab_id: TabId,
    pub holder_pid: i32,
    pub shell_pid: u32,
    pub ring_start_offset: u64,
    pub ring_end_offset: u64,
    pub current_title: String,
    pub child_exit_code: Option<i32>,
    pub pty_input_closed: bool,
    pub input_queue_capacity: u32,
    pub input_queue_available: u32,
}

/// Commands sent from `atcd serve` to `atcd pty-holder` over `holders/<tab_id>.sock`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HolderCommand {
    Input(Vec<u8>),
    Resize(TerminalWindowSize),
    Shutdown,
}

/// Events streamed from `atcd pty-holder` to `atcd serve` over `holders/<tab_id>.sock`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HolderEvent {
    Hello(HolderHello),
    Output {
        stream_offset: u64,
        data: Vec<u8>,
    },
    TitleChanged {
        title: String,
    },
    ChildExited {
        exit_code: i32,
    },
    /// Replenishes flow-control credit when `bytes` (`> 0`) drain from `pty-holder`'s input buffer into `pty_master`.
    InputConsumed {
        bytes: u32,
    },
    /// Notification emitted when the subsidiary PTY input side closes (carrying any queued or in-flight `undelivered_bytes`).
    PtyInputClosed {
        undelivered_bytes: u32,
    },
}

/// Pure `(tag, payload)` encoder for [`HolderCommand`].
pub fn encode_holder_command_parts(cmd: &HolderCommand) -> (u8, Vec<u8>) {
    match cmd {
        HolderCommand::Input(bytes) => (CMD_TAG_INPUT, bytes.clone()),
        HolderCommand::Resize(size) => {
            let mut payload = Vec::with_capacity(8);
            payload.extend_from_slice(&size.cols.to_be_bytes());
            payload.extend_from_slice(&size.rows.to_be_bytes());
            payload.extend_from_slice(&size.pixel_w.to_be_bytes());
            payload.extend_from_slice(&size.pixel_h.to_be_bytes());
            (CMD_TAG_RESIZE, payload)
        },
        HolderCommand::Shutdown => (CMD_TAG_SHUTDOWN, Vec::new()),
    }
}

/// Pure wire-frame encoder for [`HolderCommand`].
pub fn encode_holder_command(cmd: &HolderCommand) -> Result<Vec<u8>, DaemonError> {
    let (tag, payload) = encode_holder_command_parts(cmd);
    encode_raw_frame(tag, &payload)
}

/// Pure frame decoder for a single `(tag, payload)` [`HolderCommand`].
pub fn decode_holder_command(tag: u8, payload: &[u8]) -> Result<HolderCommand, DaemonError> {
    match tag {
        CMD_TAG_INPUT => Ok(HolderCommand::Input(payload.to_vec())),
        CMD_TAG_RESIZE => {
            if payload.len() != 8 {
                return Err(DaemonError::HolderProtocol {
                    context: "decoding HolderCommand::Resize",
                    detail: format!("expected 8-byte payload, got {} bytes", payload.len()),
                });
            }
            let cols = u16::from_be_bytes([payload[0], payload[1]]);
            let rows = u16::from_be_bytes([payload[2], payload[3]]);
            let pixel_w = u16::from_be_bytes([payload[4], payload[5]]);
            let pixel_h = u16::from_be_bytes([payload[6], payload[7]]);
            Ok(HolderCommand::Resize(TerminalWindowSize {
                cols,
                rows,
                pixel_w,
                pixel_h,
            }))
        },
        CMD_TAG_SHUTDOWN => {
            if !payload.is_empty() {
                return Err(DaemonError::HolderProtocol {
                    context: "decoding HolderCommand::Shutdown",
                    detail: format!("expected empty payload, got {} bytes", payload.len()),
                });
            }
            Ok(HolderCommand::Shutdown)
        },
        other => Err(DaemonError::HolderProtocol {
            context: "decoding HolderCommand tag",
            detail: format!("unknown command tag 0x{other:02x}"),
        }),
    }
}

/// Pure `(tag, payload)` encoder for [`HolderEvent`].
pub fn encode_holder_event_parts(event: &HolderEvent) -> Result<(u8, Vec<u8>), DaemonError> {
    match event {
        HolderEvent::Hello(hello) => {
            let json = serde_json::to_vec(hello).map_err(|source| DaemonError::Json {
                context: "serializing HolderHello",
                source,
            })?;
            Ok((EVT_TAG_HELLO, json))
        },
        HolderEvent::Output {
            stream_offset,
            data,
        } => {
            let mut payload = Vec::with_capacity(8 + data.len());
            payload.extend_from_slice(&stream_offset.to_be_bytes());
            payload.extend_from_slice(data);
            Ok((EVT_TAG_OUTPUT, payload))
        },
        HolderEvent::TitleChanged { title } => {
            Ok((EVT_TAG_TITLE_CHANGED, title.as_bytes().to_vec()))
        },
        HolderEvent::ChildExited { exit_code } => {
            Ok((EVT_TAG_CHILD_EXITED, exit_code.to_be_bytes().to_vec()))
        },
        HolderEvent::InputConsumed { bytes } => {
            Ok((EVT_TAG_INPUT_CONSUMED, bytes.to_be_bytes().to_vec()))
        },
        HolderEvent::PtyInputClosed { undelivered_bytes } => Ok((
            EVT_TAG_PTY_INPUT_CLOSED,
            undelivered_bytes.to_be_bytes().to_vec(),
        )),
    }
}

/// Pure wire-frame encoder for [`HolderEvent`].
pub fn encode_holder_event(event: &HolderEvent) -> Result<Vec<u8>, DaemonError> {
    let (tag, payload) = encode_holder_event_parts(event)?;
    encode_raw_frame(tag, &payload)
}

/// Pure frame decoder for a single `(tag, payload)` [`HolderEvent`].
pub fn decode_holder_event(tag: u8, payload: &[u8]) -> Result<HolderEvent, DaemonError> {
    match tag {
        EVT_TAG_HELLO => {
            let hello: HolderHello =
                serde_json::from_slice(payload).map_err(|source| DaemonError::Json {
                    context: "deserializing HolderHello",
                    source,
                })?;
            Ok(HolderEvent::Hello(hello))
        },
        EVT_TAG_OUTPUT => {
            if payload.len() < 8 {
                return Err(DaemonError::HolderProtocol {
                    context: "decoding HolderEvent::Output",
                    detail: format!("expected at least 8 bytes, got {}", payload.len()),
                });
            }
            let mut off_bytes = [0_u8; 8];
            off_bytes.copy_from_slice(&payload[..8]);
            let stream_offset = u64::from_be_bytes(off_bytes);
            Ok(HolderEvent::Output {
                stream_offset,
                data: payload[8..].to_vec(),
            })
        },
        EVT_TAG_TITLE_CHANGED => {
            let title = core::str::from_utf8(payload)
                .map_err(|err| DaemonError::HolderProtocol {
                    context: "decoding HolderEvent::TitleChanged UTF-8",
                    detail: err.to_string(),
                })?
                .to_owned();
            Ok(HolderEvent::TitleChanged { title })
        },
        EVT_TAG_CHILD_EXITED => {
            if payload.len() != 4 {
                return Err(DaemonError::HolderProtocol {
                    context: "decoding HolderEvent::ChildExited",
                    detail: format!("expected 4-byte payload, got {} bytes", payload.len()),
                });
            }
            let exit_code = i32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
            Ok(HolderEvent::ChildExited { exit_code })
        },
        EVT_TAG_INPUT_CONSUMED => {
            if payload.len() != 4 {
                return Err(DaemonError::HolderProtocol {
                    context: "decoding HolderEvent::InputConsumed",
                    detail: format!("expected 4-byte payload, got {} bytes", payload.len()),
                });
            }
            let bytes = u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
            if bytes == 0 {
                return Err(DaemonError::HolderProtocol {
                    context: "decoding HolderEvent::InputConsumed",
                    detail: "consumed byte count must be non-zero".to_owned(),
                });
            }
            Ok(HolderEvent::InputConsumed { bytes })
        },
        EVT_TAG_PTY_INPUT_CLOSED => {
            if payload.len() != 4 {
                return Err(DaemonError::HolderProtocol {
                    context: "decoding HolderEvent::PtyInputClosed",
                    detail: format!("expected 4-byte payload, got {} bytes", payload.len()),
                });
            }
            let undelivered_bytes =
                u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
            Ok(HolderEvent::PtyInputClosed { undelivered_bytes })
        },
        other => Err(DaemonError::HolderProtocol {
            context: "decoding HolderEvent tag",
            detail: format!("unknown event tag 0x{other:02x}"),
        }),
    }
}

#[derive(Debug)]
enum HolderInputSide {
    Open { queue: VecDeque<u8> },
    Closed,
}

/// Pure server-side (`pty-holder`) input buffer and credit-accounting state machine.
///
/// Makes invalid combinations (such as queued input bytes coexisting with a closed input side or
/// stale pre-handshake credit counters leaking into a newly attached coordinator) unrepresentable.
#[derive(Debug)]
pub struct HolderInputFlow {
    capacity: usize,
    side: HolderInputSide,
    pending_consumed: u32,
    pending_closed_notice: Option<u32>,
}

impl HolderInputFlow {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            side: HolderInputSide::Open {
                queue: VecDeque::new(),
            },
            pending_consumed: 0,
            pending_closed_notice: None,
        }
    }

    /// Snapshots `(pty_input_closed, input_queue_available)` for [`HolderHello`] and atomically
    /// resets per-connection pending event accumulators for the newly attached coordinator.
    pub fn on_coordinator_attached(&mut self) -> (bool, u32) {
        self.pending_consumed = 0;
        self.pending_closed_notice = None;
        match &self.side {
            HolderInputSide::Open { queue } => {
                let avail = self.capacity.saturating_sub(queue.len());
                (false, u32::try_from(avail).unwrap_or(u32::MAX))
            },
            HolderInputSide::Closed => (true, 0),
        }
    }

    pub fn capacity_u32(&self) -> u32 {
        u32::try_from(self.capacity).unwrap_or(u32::MAX)
    }

    pub fn has_queued_input(&self) -> bool {
        matches!(&self.side, HolderInputSide::Open { queue } if !queue.is_empty())
    }

    pub fn front_queued_slice(&self) -> &[u8] {
        match &self.side {
            HolderInputSide::Open { queue } => queue.as_slices().0,
            HolderInputSide::Closed => &[],
        }
    }

    /// Accepts an incoming [`HolderCommand::Input`] payload.
    ///
    /// - While `Open`: enforces `data.len() <= available_capacity`, returning a protocol violation
    ///   error if the peer exceeded its advertised credit window (never silently dropping text).
    /// - While `Closed`: records `data.len()` as undelivered in-flight bytes to report via
    ///   [`HolderEvent::PtyInputClosed`] without disconnecting the peer.
    pub fn accept_input(&mut self, data: &[u8]) -> Result<(), DaemonError> {
        if data.is_empty() {
            return Ok(());
        }
        match &mut self.side {
            HolderInputSide::Open { queue } => {
                let avail = self.capacity.saturating_sub(queue.len());
                if data.len() > avail {
                    return Err(DaemonError::HolderProtocol {
                        context: "enforcing PTY input flow-control window",
                        detail: format!(
                            "peer sent {} input byte(s) exceeding available credit window of {avail} byte(s)",
                            data.len()
                        ),
                    });
                }
                queue.extend(data);
                Ok(())
            },
            HolderInputSide::Closed => {
                let n = u32::try_from(data.len()).unwrap_or(u32::MAX);
                self.pending_closed_notice =
                    Some(self.pending_closed_notice.unwrap_or(0).saturating_add(n));
                Ok(())
            },
        }
    }

    /// Records `written_bytes` drained into `pty_master` and schedules credit replenishment.
    pub fn record_written_to_pty(&mut self, written_bytes: usize) {
        if written_bytes == 0 {
            return;
        }
        if let HolderInputSide::Open { queue } = &mut self.side {
            let drained = written_bytes.min(queue.len());
            queue.drain(..drained);
            let add = u32::try_from(drained).unwrap_or(u32::MAX);
            self.pending_consumed = self.pending_consumed.saturating_add(add);
        }
    }

    /// Transitions the input side to `Closed` idempotently, moving any unwritten queued bytes into
    /// a pending [`HolderEvent::PtyInputClosed`] notification.
    pub fn close_input_side(&mut self) {
        if let HolderInputSide::Open { queue } =
            core::mem::replace(&mut self.side, HolderInputSide::Closed)
        {
            let undelivered = u32::try_from(queue.len()).unwrap_or(u32::MAX);
            self.pending_closed_notice = Some(
                self.pending_closed_notice
                    .unwrap_or(0)
                    .saturating_add(undelivered),
            );
        }
    }

    /// Drains pending flow-control notifications (`InputConsumed` followed by `PtyInputClosed` in
    /// causal order) to emit to the active coordinator.
    pub fn take_pending_events(&mut self, out: &mut Vec<HolderEvent>) {
        if self.pending_consumed > 0 {
            out.push(HolderEvent::InputConsumed {
                bytes: self.pending_consumed,
            });
            self.pending_consumed = 0;
        }
        if let Some(undelivered_bytes) = self.pending_closed_notice.take() {
            out.push(HolderEvent::PtyInputClosed { undelivered_bytes });
        }
    }
}

/// Pure client-side representation of `pty-holder`'s input channel.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClientPtyInputState {
    Open { available_window: usize },
    Closed { latched_undelivered_bytes: usize },
}

/// Pure client-side (`PtyHolderClient` / `atcd serve`) credit-window tracker.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientInputFlow {
    capacity: usize,
    state: ClientPtyInputState,
}

impl ClientInputFlow {
    pub fn from_hello(hello: &HolderHello) -> Self {
        let capacity =
            usize::try_from(hello.input_queue_capacity).unwrap_or(MAX_PTY_INPUT_QUEUE_BYTES);
        let is_closed = hello.pty_input_closed || hello.child_exit_code.is_some();
        let state = if is_closed {
            ClientPtyInputState::Closed {
                latched_undelivered_bytes: 0,
            }
        } else {
            let avail = usize::try_from(hello.input_queue_available)
                .unwrap_or(0)
                .min(capacity);
            ClientPtyInputState::Open {
                available_window: avail,
            }
        };
        Self { capacity, state }
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn available_window(&self) -> usize {
        match self.state {
            ClientPtyInputState::Open { available_window } => available_window,
            ClientPtyInputState::Closed { .. } => 0,
        }
    }

    pub fn is_closed(&self) -> bool {
        matches!(self.state, ClientPtyInputState::Closed { .. })
    }

    /// Applies an incoming [`HolderEvent`] to the client's tracked flow-control window.
    pub fn observe_event(&mut self, event: &HolderEvent) {
        match event {
            HolderEvent::Hello(hello) => {
                *self = Self::from_hello(hello);
            },
            HolderEvent::InputConsumed { bytes } => {
                if let ClientPtyInputState::Open { available_window } = &mut self.state {
                    *available_window = available_window
                        .saturating_add(*bytes as usize)
                        .min(self.capacity);
                }
            },
            HolderEvent::PtyInputClosed { undelivered_bytes } => {
                let added = *undelivered_bytes as usize;
                match &mut self.state {
                    ClientPtyInputState::Open { .. } => {
                        self.state = ClientPtyInputState::Closed {
                            latched_undelivered_bytes: added,
                        };
                    },
                    ClientPtyInputState::Closed {
                        latched_undelivered_bytes,
                    } => {
                        *latched_undelivered_bytes =
                            latched_undelivered_bytes.saturating_add(added);
                    },
                }
            },
            HolderEvent::ChildExited { .. } => {
                if matches!(self.state, ClientPtyInputState::Open { .. }) {
                    self.state = ClientPtyInputState::Closed {
                        latched_undelivered_bytes: 0,
                    };
                }
            },
            HolderEvent::Output { .. } | HolderEvent::TitleChanged { .. } => {},
        }
    }

    /// If the PTY input side is closed, consumes and returns any latched undelivered byte count
    /// reported by `pty-holder` (leaving the tracker in `Closed { latched_undelivered_bytes: 0 }`).
    pub fn take_closed_undelivered(&mut self) -> Option<usize> {
        match &mut self.state {
            ClientPtyInputState::Open { .. } => None,
            ClientPtyInputState::Closed {
                latched_undelivered_bytes,
            } => Some(core::mem::replace(latched_undelivered_bytes, 0)),
        }
    }

    /// Reserves up to `requested.min(max_chunk).min(available_window)` bytes for an outbound `Input` frame.
    ///
    /// Returns `Err(latched_undelivered_bytes)` if the PTY input side is closed.
    pub fn reserve_chunk(&mut self, requested: usize, max_chunk: usize) -> Result<usize, usize> {
        match &mut self.state {
            ClientPtyInputState::Closed {
                latched_undelivered_bytes,
            } => Err(core::mem::replace(latched_undelivered_bytes, 0)),
            ClientPtyInputState::Open { available_window } => {
                let grant = requested.min(*available_window).min(max_chunk);
                *available_window -= grant;
                Ok(grant)
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use {super::*, crate::holder_ipc::FrameDecoder};

    #[test]
    fn holder_commands_and_events_round_trip_across_fragmented_frames() -> Result<(), DaemonError> {
        let cmds = [
            HolderCommand::Input(b"ls -la\n".to_vec()),
            HolderCommand::Resize(TerminalWindowSize {
                cols: 132,
                rows: 43,
                pixel_w: 1056,
                pixel_h: 688,
            }),
            HolderCommand::Shutdown,
        ];

        let mut wire = Vec::new();
        for cmd in &cmds {
            wire.extend_from_slice(&encode_holder_command(cmd)?);
        }

        let mut dec = FrameDecoder::new();
        let mut decoded_cmds = Vec::new();
        for chunk in wire.chunks(3) {
            dec.push_bytes(chunk)?;
            while let Some((tag, payload)) = dec.next_raw_frame()? {
                decoded_cmds.push(decode_holder_command(tag, &payload)?);
            }
        }
        assert_eq!(decoded_cmds, cmds);

        let evts = [
            HolderEvent::Hello(HolderHello {
                tab_id: TabId::from_bytes([0x55; 16]),
                holder_pid: 9001,
                shell_pid: 9002,
                ring_start_offset: 0,
                ring_end_offset: 128,
                current_title: "zsh".to_owned(),
                child_exit_code: None,
                pty_input_closed: false,
                input_queue_capacity: 1_048_576,
                input_queue_available: 1_048_576,
            }),
            HolderEvent::Output {
                stream_offset: 128,
                data: b"hello\r\n".to_vec(),
            },
            HolderEvent::TitleChanged {
                title: "cargo test".to_owned(),
            },
            HolderEvent::InputConsumed { bytes: 65_536 },
            HolderEvent::PtyInputClosed {
                undelivered_bytes: 512,
            },
            HolderEvent::ChildExited { exit_code: 0 },
        ];

        let mut evt_wire = Vec::new();
        for evt in &evts {
            evt_wire.extend_from_slice(&encode_holder_event(evt)?);
        }
        let mut evt_dec = FrameDecoder::new();
        let mut decoded_evts = Vec::new();
        for chunk in evt_wire.chunks(7) {
            evt_dec.push_bytes(chunk)?;
            while let Some((tag, payload)) = evt_dec.next_raw_frame()? {
                decoded_evts.push(decode_holder_event(tag, &payload)?);
            }
        }
        assert_eq!(decoded_evts, evts);
        Ok(())
    }

    #[test]
    fn pure_holder_and_client_flow_machines_conserve_credits_across_reconnect_and_close()
    -> Result<(), DaemonError> {
        let mut holder = HolderInputFlow::new(1024);

        // 1. Attach Coordinator 1: full 1024-byte credit window.
        let (closed1, avail1) = holder.on_coordinator_attached();
        assert!(!closed1);
        assert_eq!(avail1, 1024);

        let hello1 = HolderHello {
            tab_id: TabId::from_bytes([0x11; 16]),
            holder_pid: 10,
            shell_pid: 11,
            ring_start_offset: 0,
            ring_end_offset: 0,
            current_title: "Terminal".to_owned(),
            child_exit_code: None,
            pty_input_closed: closed1,
            input_queue_capacity: holder.capacity_u32(),
            input_queue_available: avail1,
        };
        let mut client1 = ClientInputFlow::from_hello(&hello1);
        assert_eq!(client1.available_window(), 1024);

        // 2. Client reserves 800 bytes in two chunks; holder accepts 800 bytes and drains 300 bytes.
        assert_eq!(client1.reserve_chunk(600, 500), Ok(500));
        assert_eq!(client1.reserve_chunk(300, 500), Ok(300));
        assert_eq!(client1.available_window(), 224);

        holder.accept_input(&[b'a'; 500])?;
        holder.accept_input(&[b'b'; 300])?;
        // Exceeding remaining 224-byte credit window is rejected as a protocol violation.
        assert!(matches!(
            holder.accept_input(&[b'x'; 225]),
            Err(DaemonError::HolderProtocol { .. })
        ));

        holder.record_written_to_pty(300);
        let mut evts = Vec::new();
        holder.take_pending_events(&mut evts);
        assert_eq!(evts, vec![HolderEvent::InputConsumed { bytes: 300 }]);
        for evt in &evts {
            client1.observe_event(evt);
        }
        // Client window (224 + 300 = 524) equals `1024 - 500` queued in holder!
        assert_eq!(client1.available_window(), 524);

        // 3. Coordinator 1 disconnects; 200 more bytes drain while disconnected (`300` left in queue),
        //    then Coordinator 2 attaches: pre-attach `200`-byte `pending_consumed` MUST NOT leak!
        holder.record_written_to_pty(200);
        let (closed2, avail2) = holder.on_coordinator_attached();
        assert!(!closed2);
        assert_eq!(avail2, 724);
        evts.clear();
        holder.take_pending_events(&mut evts);
        assert!(evts.is_empty());

        let mut client2 = ClientInputFlow::from_hello(&HolderHello {
            pty_input_closed: closed2,
            input_queue_available: avail2,
            ..hello1.clone()
        });
        assert_eq!(client2.available_window(), 724);

        // 4. Subsidiary PTY writes 100 bytes then closes while 200 bytes remain queued, and an
        //    in-flight 50-byte `Input` arrives right after closure.
        holder.record_written_to_pty(100);
        holder.close_input_side();
        holder.accept_input(&[b'z'; 50])?;
        holder.take_pending_events(&mut evts);
        assert_eq!(evts, vec![
            HolderEvent::InputConsumed { bytes: 100 },
            HolderEvent::PtyInputClosed {
                undelivered_bytes: 250,
            },
        ]);
        for evt in &evts {
            client2.observe_event(evt);
        }
        assert!(client2.is_closed());
        assert_eq!(client2.available_window(), 0);
        assert_eq!(client2.reserve_chunk(10, 10), Err(250));
        // Subsequent calls after latched undelivered bytes were consumed report `Err(0)`.
        assert_eq!(client2.reserve_chunk(10, 10), Err(0));

        // 5. Coordinator 3 reattaching after PTY input closed while child is still alive (`child_exit_code == None`)
        //    immediately observes `pty_input_closed == true` and rejects input without waiting!
        let (closed3, avail3) = holder.on_coordinator_attached();
        assert!(closed3);
        assert_eq!(avail3, 0);
        let mut client3 = ClientInputFlow::from_hello(&HolderHello {
            child_exit_code: None,
            pty_input_closed: closed3,
            input_queue_available: avail3,
            ..hello1
        });
        assert!(client3.is_closed());
        assert_eq!(client3.reserve_chunk(5, 5), Err(0));
        Ok(())
    }
}
