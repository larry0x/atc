//! Pure, sans-I/O per-machine connection, handshake, resynchronization, backoff,
//! RPC correlation, and terminal flow-control state machine.

use {
    crate::config::{MachineConfig, MachineEndpoint},
    atc_protocol::{
        BootId, ClientControl, ClientFrame, DaemonEvent, DaemonSnapshot, MAX_FRAME_PAYLOAD_LEN,
        MachineName, PROTOCOL_VERSION, RequestId, RequestOp, ResponseBody, RpcError, SeqNo,
        SequencedSnapshot, ServerControl, ServerFrame, TabDetails, TabId,
    },
    core::time::Duration,
    std::{collections::BTreeMap, time::Instant},
    thiserror::Error,
};

/// Initial reconnect backoff delay (`500` milliseconds) per Section `5.4.1` of `docs/spec.md`.
pub const BACKOFF_INITIAL: Duration = Duration::from_millis(500);

/// Maximum reconnect backoff ceiling (`10` seconds) per Section `5.4.1` of `docs/spec.md`.
pub const BACKOFF_MAX: Duration = Duration::from_secs(10);

/// Unacknowledged byte threshold (`64` kibibytes) before emitting a `0x04` `TerminalAck` frame,
/// pairing with `atcd`'s `256`-kibibyte flow-control window.
pub const TERMINAL_ACK_THRESHOLD_BYTES: u64 = 64 * 1024;

/// Maximum raw payload byte length carried inside a `0x03` `TerminalInput` frame
/// (`MAX_FRAME_PAYLOAD_LEN` minus the `16`-byte binary `TabId` header).
pub const MAX_TERMINAL_INPUT_DATA_LEN: usize = MAX_FRAME_PAYLOAD_LEN - 16;

const BACKOFF_INITIAL_MS: u64 = 500;
const BACKOFF_MAX_MS: u64 = 10_000;

/// Computes bounded exponential reconnect backoff for consecutive failed connection `attempt`.
///
/// Schedule:
/// - `attempt <= 1` -> `500 ms`
/// - `attempt == 2` -> `1_000 ms`
/// - `attempt == 3` -> `2_000 ms`
/// - `attempt == 4` -> `4_000 ms`
/// - `attempt == 5` -> `8_000 ms`
/// - `attempt >= 6` -> `10_000 ms` ([`BACKOFF_MAX`])
///
/// Overflow-safe across the entire `u32` domain (`0..=u32::MAX`).
pub const fn compute_reconnect_backoff(attempt: u32) -> Duration {
    let exponent = attempt.saturating_sub(1);
    if exponent >= 5 {
        return BACKOFF_MAX;
    }
    let millis = BACKOFF_INITIAL_MS << exponent;
    if millis >= BACKOFF_MAX_MS {
        BACKOFF_MAX
    } else {
        Duration::from_millis(millis)
    }
}

/// Local transport or lifecycle failure reported for an in-flight caller RPC request.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum BridgeRpcError {
    #[error("machine disconnected before RPC response arrived: {reason}")]
    Disconnected { reason: String },
}

/// Typed errors returned by the pure multi-machine client bridge state machine.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum BridgeError {
    #[error("duplicate machine name '{name}' in bridge configuration")]
    DuplicateMachineName { name: MachineName },

    #[error("unknown configured machine '{machine}'")]
    UnknownMachine { machine: MachineName },

    #[error("machine '{machine}' is not online")]
    MachineNotOnline { machine: MachineName },

    #[error(
        "machine '{machine}' received transport-connected notification while not awaiting transport"
    )]
    UnexpectedTransportConnected { machine: MachineName },

    #[error(
        "`GetSnapshot` is managed internally by the bridge handshake and resynchronization state machine"
    )]
    ReservedInternalOperation,

    #[error("tab '{tab_id}' on machine '{machine}' does not exist in the active snapshot")]
    TabNotFound { machine: MachineName, tab_id: TabId },

    #[error("tab '{tab_id}' on machine '{machine}' is not a terminal tab")]
    NotATerminalTab { machine: MachineName, tab_id: TabId },

    #[error("terminal tab '{tab_id}' on machine '{machine}' is not currently attached")]
    TerminalNotAttached { machine: MachineName, tab_id: TabId },

    #[error(
        "terminal input payload of {len} bytes exceeds maximum {max_len} bytes for frame `0x03`"
    )]
    TerminalInputTooLarge { len: usize, max_len: usize },
}

/// Validated metadata reported by `atcd` in `ServerControl::Hello`.
///
/// The client's authoritative unique display label and identity key remains the
/// configured `MachineName` from `config.toml`; `server_machine_name` is stored
/// solely as daemon metadata alongside `boot_id` for reboot detection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServerHelloMeta {
    pub protocol_version: u32,
    pub server_machine_name: MachineName,
    pub boot_id: BootId,
}

/// Sub-state while a machine connection is dialing or performing its initial handshake.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HandshakeStep {
    /// Worker is dialing the configured Unix domain socket or TCP endpoint.
    DialingTransport,
    /// Transport is open and `ClientControl::Hello` has been emitted.
    AwaitingHello,
    /// `ServerControl::Hello` succeeded and initial `RequestOp::GetSnapshot` has been emitted.
    AwaitingInitialSnapshot {
        hello: ServerHelloMeta,
        snapshot_request_id: RequestId,
    },
}

/// Algebraic lifecycle phase of a single configured machine connection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MachinePhase {
    Connecting {
        step: HandshakeStep,
        last_error: Option<String>,
    },
    Online {
        hello: ServerHelloMeta,
        sequenced: SequencedSnapshot,
        resync_request_id: Option<RequestId>,
    },
    Offline {
        attempt: u32,
        next_retry_at: Instant,
        last_error: Option<String>,
    },
}

/// Per-tab `0x02`/`0x04` binary terminal stream flow-control accounting.
///
/// `ring_offset` records the raw `RingLog` watermark returned by
/// `ResponseBody::TerminalAttached`, while the per-attachment `0x02`/`0x04` wire
/// coordinate space (`received_end_offset`, `consumed_offset`, and
/// `last_acked_offset`) always starts at `0` (matching `atcd`'s
/// `TerminalSubscription`).
///
/// Because `atcd`'s multiplexed writer prioritizes `0x01` control frames
/// (`Response(TerminalAttached)`) ahead of queued `0x02` output frames from an
/// earlier attachment, `awaiting_stream_start` begins `true` and discards any
/// stale non-zero-offset `0x02` frames until the new attachment's first
/// `stream_offset == 0` frame arrives.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TerminalFlowState {
    pub ring_offset: u64,
    pub awaiting_stream_start: bool,
    pub received_end_offset: u64,
    pub consumed_offset: u64,
    pub last_acked_offset: u64,
}

impl TerminalFlowState {
    /// Initializes flow tracking recording `ring_offset` metadata with zero-based wire offsets
    /// awaiting the new attachment's initial `stream_offset == 0` frame.
    pub const fn new(ring_offset: u64) -> Self {
        Self {
            ring_offset,
            awaiting_stream_start: true,
            received_end_offset: 0,
            consumed_offset: 0,
            last_acked_offset: 0,
        }
    }
}

/// Side-effect command emitted by [`MachineConnection`] for the async transport worker.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MachineAction {
    /// Dial the configured daemon endpoint (`unix://` or `tcp://`).
    Connect { endpoint: MachineEndpoint },
    /// Encode and transmit a [`ClientFrame`] (`0x01`, `0x03`, or `0x04`) over the active stream.
    SendFrame(ClientFrame),
    /// Close the active transport connection immediately.
    Disconnect,
}

/// Domain notification emitted by [`MachineConnection`] after applying a state transition.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MachineEvent {
    /// Machine completed `Hello` plus initial `GetSnapshot` and transitioned into [`MachinePhase::Online`].
    BecameOnline {
        hello: ServerHelloMeta,
        seq: SeqNo,
        reboot_detected: bool,
    },
    /// Machine replaced its in-memory snapshot after an in-session `GetSnapshot` resynchronization.
    SnapshotResynced { seq: SeqNo },
    /// Machine applied one strictly consecutive [`DaemonEvent`] to its [`SequencedSnapshot`].
    DaemonEventApplied { seq: SeqNo, event: DaemonEvent },
    /// Machine detected a sequence gap or reducer mismatch and emitted single-flight `GetSnapshot`.
    ResyncRequested {
        expected_seq: Option<SeqNo>,
        received_seq: SeqNo,
        reason: String,
    },
    /// Machine transitioned into [`MachinePhase::Offline`] with scheduled exponential backoff.
    WentOffline {
        attempt: u32,
        next_retry_at: Instant,
        reason: String,
    },
    /// Correlated response arrived for an in-flight caller RPC request.
    RpcResponse {
        request_id: RequestId,
        result: Result<ResponseBody, RpcError>,
    },
    /// In-flight caller RPC failed locally because the connection dropped before response arrival.
    RpcFailed {
        request_id: RequestId,
        error: BridgeRpcError,
    },
    /// Non-fatal diagnostic emitted when a response carries an unrecognized `RequestId`.
    UnexpectedRpcResponse { request_id: RequestId },
    /// Binary `0x02` terminal output frame received while `Online`.
    TerminalOutput {
        tab_id: TabId,
        stream_offset: u64,
        data: Vec<u8>,
        gap_detected: bool,
    },
}

/// Deterministic output produced by a single [`MachineConnection`] transition.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MachineTransition {
    pub actions: Vec<MachineAction>,
    pub events: Vec<MachineEvent>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PendingRpcKind {
    CreateTerminalTab,
    AttachTerminalTab { tab_id: TabId },
    DetachTerminalTab { tab_id: TabId },
    CloseTerminalTab { tab_id: TabId },
    Other,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PendingRpc {
    kind: PendingRpcKind,
}

/// Pure per-machine connection, replica, resync, backoff, RPC, and terminal flow state machine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MachineConnection {
    name: MachineName,
    endpoint: MachineEndpoint,
    phase: MachinePhase,
    consecutive_failures: u32,
    last_boot_id: Option<BootId>,
    next_request_id: u64,
    pending_rpcs: BTreeMap<RequestId, PendingRpc>,
    terminal_flows: BTreeMap<TabId, TerminalFlowState>,
}

impl MachineConnection {
    /// Creates a new [`MachineConnection`] starting in `Connecting { step: DialingTransport }`.
    pub fn new(config: &MachineConfig) -> Self {
        Self {
            name: config.name.clone(),
            endpoint: config.endpoint.clone(),
            phase: MachinePhase::Connecting {
                step: HandshakeStep::DialingTransport,
                last_error: None,
            },
            consecutive_failures: 0,
            last_boot_id: None,
            next_request_id: 1,
            pending_rpcs: BTreeMap::new(),
            terminal_flows: BTreeMap::new(),
        }
    }

    /// Returns the authoritative client-configured [`MachineName`] from `config.toml`.
    pub const fn name(&self) -> &MachineName {
        &self.name
    }

    /// Returns the configured [`MachineEndpoint`] (`unix://` or `tcp://`).
    pub const fn endpoint(&self) -> &MachineEndpoint {
        &self.endpoint
    }

    /// Returns the current algebraic [`MachinePhase`].
    pub const fn phase(&self) -> &MachinePhase {
        &self.phase
    }

    /// Returns `true` strictly when this machine is in [`MachinePhase::Online`].
    pub const fn is_online(&self) -> bool {
        matches!(self.phase, MachinePhase::Online { .. })
    }

    /// Returns `true` strictly when this machine is in [`MachinePhase::Offline`].
    pub const fn is_offline(&self) -> bool {
        matches!(self.phase, MachinePhase::Offline { .. })
    }

    /// Returns the consecutive failed-attempt count (resets to `0` strictly upon reaching `Online`).
    pub const fn consecutive_failures(&self) -> u32 {
        self.consecutive_failures
    }

    /// Returns the most recently observed [`BootId`] from an `Online` session, if any.
    pub fn last_boot_id(&self) -> Option<&BootId> {
        self.last_boot_id.as_ref()
    }

    /// Returns the validated [`ServerHelloMeta`] once `ServerControl::Hello` has succeeded.
    pub fn hello_meta(&self) -> Option<&ServerHelloMeta> {
        match &self.phase {
            MachinePhase::Connecting {
                step: HandshakeStep::AwaitingInitialSnapshot { hello, .. },
                ..
            }
            | MachinePhase::Online { hello, .. } => Some(hello),
            MachinePhase::Connecting { .. } | MachinePhase::Offline { .. } => None,
        }
    }

    /// Returns the live [`SequencedSnapshot`] when `Online`, or `None` while `Connecting`/`Offline`.
    pub fn sequenced_snapshot(&self) -> Option<&SequencedSnapshot> {
        match &self.phase {
            MachinePhase::Online { sequenced, .. } => Some(sequenced),
            MachinePhase::Connecting { .. } | MachinePhase::Offline { .. } => None,
        }
    }

    /// Returns the scheduled retry deadline when `Offline`, or `None` otherwise.
    pub const fn next_retry_at(&self) -> Option<Instant> {
        match self.phase {
            MachinePhase::Offline { next_retry_at, .. } => Some(next_retry_at),
            MachinePhase::Connecting { .. } | MachinePhase::Online { .. } => None,
        }
    }

    /// Returns the tracked per-tab terminal flow state for `tab_id`, if currently attached.
    pub fn terminal_flow(&self, tab_id: TabId) -> Option<&TerminalFlowState> {
        self.terminal_flows.get(&tab_id)
    }

    /// Returns the count of currently in-flight caller RPC requests.
    pub fn pending_rpc_count(&self) -> usize {
        self.pending_rpcs.len()
    }

    /// Emits `MachineAction::Connect` if the machine is currently awaiting its initial dial.
    pub fn initial_connect_action(&self) -> Option<MachineAction> {
        match self.phase {
            MachinePhase::Connecting {
                step: HandshakeStep::DialingTransport,
                ..
            } => Some(MachineAction::Connect {
                endpoint: self.endpoint.clone(),
            }),
            MachinePhase::Connecting { .. }
            | MachinePhase::Online { .. }
            | MachinePhase::Offline { .. } => None,
        }
    }

    /// Transitions `Offline` -> `Connecting { step: DialingTransport }` iff `now >= next_retry_at`.
    pub fn poll_retry(&mut self, now: Instant) -> Option<MachineAction> {
        let should_retry = matches!(
            self.phase,
            MachinePhase::Offline { next_retry_at, .. } if now >= next_retry_at
        );
        if !should_retry {
            return None;
        }
        self.retry_now()
    }

    /// Transitions `Offline` -> `Connecting { step: DialingTransport }` immediately regardless of timer.
    pub fn retry_now(&mut self) -> Option<MachineAction> {
        let prev_error = match &mut self.phase {
            MachinePhase::Offline { last_error, .. } => last_error.take(),
            MachinePhase::Connecting { .. } | MachinePhase::Online { .. } => return None,
        };
        self.phase = MachinePhase::Connecting {
            step: HandshakeStep::DialingTransport,
            last_error: prev_error,
        };
        Some(MachineAction::Connect {
            endpoint: self.endpoint.clone(),
        })
    }

    /// Handles transport connection establishment, advancing `DialingTransport` -> `AwaitingHello`
    /// and emitting `ClientControl::Hello`.
    pub fn on_transport_connected(&mut self) -> Result<MachineTransition, BridgeError> {
        let prev_error = match &mut self.phase {
            MachinePhase::Connecting {
                step: HandshakeStep::DialingTransport,
                last_error,
            } => last_error.take(),
            MachinePhase::Connecting { .. }
            | MachinePhase::Online { .. }
            | MachinePhase::Offline { .. } => {
                return Err(BridgeError::UnexpectedTransportConnected {
                    machine: self.name.clone(),
                });
            },
        };

        self.phase = MachinePhase::Connecting {
            step: HandshakeStep::AwaitingHello,
            last_error: prev_error,
        };
        Ok(MachineTransition {
            actions: vec![MachineAction::SendFrame(ClientFrame::Control(
                ClientControl::Hello {
                    protocol_version: PROTOCOL_VERSION,
                    auth_token: None,
                },
            ))],
            events: Vec::new(),
        })
    }

    /// Handles a decoded [`ServerFrame`] (`0x01` control/event or `0x02` terminal output).
    pub fn on_server_frame(&mut self, frame: ServerFrame, now: Instant) -> MachineTransition {
        match &self.phase {
            MachinePhase::Offline { .. } => MachineTransition::default(),
            MachinePhase::Connecting {
                step: HandshakeStep::DialingTransport,
                ..
            } => self.enter_offline(
                "received server frame before transport connected",
                now,
                true,
            ),
            MachinePhase::Connecting {
                step: HandshakeStep::AwaitingHello,
                ..
            } => self.handle_frame_awaiting_hello(frame, now),
            MachinePhase::Connecting {
                step: HandshakeStep::AwaitingInitialSnapshot { .. },
                ..
            } => self.handle_frame_awaiting_initial_snapshot(frame, now),
            MachinePhase::Online { .. } => self.handle_frame_online(frame, now),
        }
    }

    /// Handles a transport dial failure, I/O error, or peer EOF.
    ///
    /// Fails all pending caller RPCs, clears per-tab terminal flow state, increments the
    /// consecutive failure counter, schedules exponential backoff, and enters [`MachinePhase::Offline`].
    /// Calling this when already `Offline` is an idempotent no-op so trailing EOF notifications after
    /// a client-initiated protocol disconnect never double-count backoff attempts.
    pub fn on_transport_disconnected(&mut self, reason: &str, now: Instant) -> MachineTransition {
        if self.is_offline() {
            return MachineTransition::default();
        }
        let transport_was_open = !matches!(self.phase, MachinePhase::Connecting {
            step: HandshakeStep::DialingTransport,
            ..
        });
        self.enter_offline(reason, now, transport_was_open)
    }

    /// Allocates a monotonic [`RequestId`], records correlation metadata, and emits a `0x01` request frame.
    ///
    /// Succeeds strictly while `Online`, and rejects caller-issued `RequestOp::GetSnapshot` because
    /// snapshot synchronization is owned by the bridge handshake/resync state machine.
    pub fn send_request(
        &mut self,
        op: RequestOp,
    ) -> Result<(RequestId, MachineAction), BridgeError> {
        if !self.is_online() {
            return Err(BridgeError::MachineNotOnline {
                machine: self.name.clone(),
            });
        }
        if matches!(op, RequestOp::GetSnapshot) {
            return Err(BridgeError::ReservedInternalOperation);
        }

        let kind = classify_pending_rpc(&op);
        let request_id = self.allocate_request_id();
        self.pending_rpcs.insert(request_id, PendingRpc { kind });
        let action = MachineAction::SendFrame(ClientFrame::Control(ClientControl::Request {
            id: request_id,
            op,
        }));
        Ok((request_id, action))
    }

    /// Explicitly requests a single-flight `GetSnapshot` resynchronization while `Online`.
    ///
    /// Returns `Ok(None)` if a resynchronization request is already in flight.
    pub fn request_resync(&mut self) -> Result<Option<MachineAction>, BridgeError> {
        match &self.phase {
            MachinePhase::Online {
                resync_request_id: Some(_),
                ..
            } => return Ok(None),
            MachinePhase::Online {
                resync_request_id: None,
                ..
            } => {},
            MachinePhase::Connecting { .. } | MachinePhase::Offline { .. } => {
                return Err(BridgeError::MachineNotOnline {
                    machine: self.name.clone(),
                });
            },
        }

        let req_id = self.allocate_request_id();
        if let MachinePhase::Online {
            resync_request_id, ..
        } = &mut self.phase
        {
            *resync_request_id = Some(req_id);
        }
        Ok(Some(MachineAction::SendFrame(ClientFrame::Control(
            ClientControl::Request {
                id: req_id,
                op: RequestOp::GetSnapshot,
            },
        ))))
    }

    /// Advances the consumed byte watermark for an attached Terminal tab monotonically and emits a
    /// `0x04` `TerminalAck` frame when `force_ack` is `true` or when unacknowledged bytes reach
    /// [`TERMINAL_ACK_THRESHOLD_BYTES`].
    pub fn record_terminal_consumed(
        &mut self,
        tab_id: TabId,
        consumed_offset: u64,
        force_ack: bool,
    ) -> Result<Option<MachineAction>, BridgeError> {
        if !self.is_online() {
            return Err(BridgeError::MachineNotOnline {
                machine: self.name.clone(),
            });
        }
        let Some(flow) = self.terminal_flows.get_mut(&tab_id) else {
            return Err(BridgeError::TerminalNotAttached {
                machine: self.name.clone(),
                tab_id,
            });
        };

        let clamped = consumed_offset.min(flow.received_end_offset);
        flow.consumed_offset = flow.consumed_offset.max(clamped);
        let unacked = flow.consumed_offset.saturating_sub(flow.last_acked_offset);
        if force_ack || unacked >= TERMINAL_ACK_THRESHOLD_BYTES {
            flow.last_acked_offset = flow.consumed_offset;
            Ok(Some(MachineAction::SendFrame(ClientFrame::TerminalAck {
                tab_id,
                consumed_offset: flow.consumed_offset,
            })))
        } else {
            Ok(None)
        }
    }

    /// Validates that this machine is `Online` and `tab_id` refers to an open or attached Terminal
    /// tab, emitting a `0x03` `TerminalInput` frame.
    pub fn send_terminal_input(
        &self,
        tab_id: TabId,
        data: &[u8],
    ) -> Result<MachineAction, BridgeError> {
        let MachinePhase::Online { sequenced, .. } = &self.phase else {
            return Err(BridgeError::MachineNotOnline {
                machine: self.name.clone(),
            });
        };

        if !self.terminal_flows.contains_key(&tab_id) {
            match sequenced
                .snapshot()
                .tabs
                .iter()
                .find(|tab| tab.tab_id == tab_id)
            {
                Some(tab) if matches!(tab.details, TabDetails::Terminal) => {},
                Some(_) => {
                    return Err(BridgeError::NotATerminalTab {
                        machine: self.name.clone(),
                        tab_id,
                    });
                },
                None => {
                    return Err(BridgeError::TabNotFound {
                        machine: self.name.clone(),
                        tab_id,
                    });
                },
            }
        }

        if data.len() > MAX_TERMINAL_INPUT_DATA_LEN {
            return Err(BridgeError::TerminalInputTooLarge {
                len: data.len(),
                max_len: MAX_TERMINAL_INPUT_DATA_LEN,
            });
        }

        Ok(MachineAction::SendFrame(ClientFrame::TerminalInput {
            tab_id,
            data: data.to_vec(),
        }))
    }

    fn handle_frame_awaiting_hello(
        &mut self,
        frame: ServerFrame,
        now: Instant,
    ) -> MachineTransition {
        let ServerFrame::Control(ServerControl::Hello {
            protocol_version,
            machine_name,
            boot_id,
        }) = frame
        else {
            return self.enter_offline(
                "protocol violation: expected ServerControl::Hello as first server frame",
                now,
                true,
            );
        };

        if protocol_version != PROTOCOL_VERSION {
            return self.enter_offline(
                &format!(
                    "protocol version mismatch: client requires {PROTOCOL_VERSION}, daemon reported {protocol_version}"
                ),
                now,
                true,
            );
        }

        let hello = ServerHelloMeta {
            protocol_version,
            server_machine_name: machine_name,
            boot_id,
        };
        let snapshot_request_id = self.allocate_request_id();
        self.phase = MachinePhase::Connecting {
            step: HandshakeStep::AwaitingInitialSnapshot {
                hello,
                snapshot_request_id,
            },
            last_error: None,
        };
        MachineTransition {
            actions: vec![MachineAction::SendFrame(ClientFrame::Control(
                ClientControl::Request {
                    id: snapshot_request_id,
                    op: RequestOp::GetSnapshot,
                },
            ))],
            events: Vec::new(),
        }
    }

    fn handle_frame_awaiting_initial_snapshot(
        &mut self,
        frame: ServerFrame,
        now: Instant,
    ) -> MachineTransition {
        let expected_id = match &self.phase {
            MachinePhase::Connecting {
                step:
                    HandshakeStep::AwaitingInitialSnapshot {
                        snapshot_request_id,
                        ..
                    },
                ..
            } => *snapshot_request_id,
            _ => return MachineTransition::default(),
        };

        let ServerFrame::Control(ServerControl::Response { id, result }) = frame else {
            return self.enter_offline(
                "protocol violation: unexpected server frame while awaiting initial GetSnapshot response",
                now,
                true,
            );
        };

        if id != expected_id {
            return self.enter_offline(
                &format!(
                    "protocol violation: expected initial GetSnapshot response id {expected_id}, received {id}"
                ),
                now,
                true,
            );
        }

        let (seq, snapshot) = match result {
            Ok(ResponseBody::Snapshot { seq, snapshot }) => (seq, snapshot),
            Ok(_) => {
                return self.enter_offline(
                    "protocol violation: initial GetSnapshot returned non-Snapshot response body",
                    now,
                    true,
                );
            },
            Err(rpc_err) => {
                return self.enter_offline(
                    &format!(
                        "initial GetSnapshot RPC failed ({:?}): {}",
                        rpc_err.code, rpc_err.message
                    ),
                    now,
                    true,
                );
            },
        };

        let sequenced = match SequencedSnapshot::try_new(seq, snapshot) {
            Ok(sequenced) => sequenced,
            Err(err) => {
                return self.enter_offline(
                    &format!("initial snapshot failed invariant validation: {err}"),
                    now,
                    true,
                );
            },
        };

        let hello = match &self.phase {
            MachinePhase::Connecting {
                step: HandshakeStep::AwaitingInitialSnapshot { hello, .. },
                ..
            } => hello.clone(),
            _ => return MachineTransition::default(),
        };

        let reboot_detected = self
            .last_boot_id
            .as_ref()
            .is_some_and(|prev| *prev != hello.boot_id);
        self.last_boot_id = Some(hello.boot_id.clone());
        self.consecutive_failures = 0;
        prune_terminal_flows(&mut self.terminal_flows, sequenced.snapshot());
        self.phase = MachinePhase::Online {
            hello: hello.clone(),
            sequenced,
            resync_request_id: None,
        };

        MachineTransition {
            actions: Vec::new(),
            events: vec![MachineEvent::BecameOnline {
                hello,
                seq,
                reboot_detected,
            }],
        }
    }

    fn handle_frame_online(&mut self, frame: ServerFrame, now: Instant) -> MachineTransition {
        match frame {
            ServerFrame::Control(ServerControl::Hello { .. }) => self.enter_offline(
                "protocol violation: unexpected duplicate ServerControl::Hello while Online",
                now,
                true,
            ),
            ServerFrame::Control(ServerControl::Event { seq, event }) => {
                self.handle_online_event(seq, event)
            },
            ServerFrame::Control(ServerControl::Response { id, result }) => {
                self.handle_online_response(id, result, now)
            },
            ServerFrame::TerminalOutput {
                tab_id,
                stream_offset,
                data,
            } => self.handle_online_terminal_output(tab_id, stream_offset, data),
        }
    }

    fn handle_online_event(&mut self, seq: SeqNo, event: DaemonEvent) -> MachineTransition {
        let apply_outcome = {
            let MachinePhase::Online {
                sequenced,
                resync_request_id,
                ..
            } = &mut self.phase
            else {
                return MachineTransition::default();
            };

            if resync_request_id.is_some() {
                return MachineTransition::default();
            }

            match sequenced.apply(seq, &event) {
                Ok(()) => Ok(()),
                Err(err) => Err((sequenced.seq().next(), err.to_string())),
            }
        };

        match apply_outcome {
            Ok(()) => {
                if let DaemonEvent::TabRemoved { tab_id } = &event {
                    self.terminal_flows.remove(tab_id);
                }
                MachineTransition {
                    actions: Vec::new(),
                    events: vec![MachineEvent::DaemonEventApplied { seq, event }],
                }
            },
            Err((expected_seq, reason)) => {
                let req_id = self.allocate_request_id();
                if let MachinePhase::Online {
                    resync_request_id, ..
                } = &mut self.phase
                {
                    *resync_request_id = Some(req_id);
                }
                MachineTransition {
                    actions: vec![MachineAction::SendFrame(ClientFrame::Control(
                        ClientControl::Request {
                            id: req_id,
                            op: RequestOp::GetSnapshot,
                        },
                    ))],
                    events: vec![MachineEvent::ResyncRequested {
                        expected_seq,
                        received_seq: seq,
                        reason,
                    }],
                }
            },
        }
    }

    fn handle_online_response(
        &mut self,
        id: RequestId,
        result: Result<ResponseBody, RpcError>,
        now: Instant,
    ) -> MachineTransition {
        let is_internal_resync = matches!(
            self.phase,
            MachinePhase::Online {
                resync_request_id: Some(pending_id),
                ..
            } if pending_id == id
        );

        if is_internal_resync {
            return self.handle_resync_response(result, now);
        }

        let Some(pending) = self.pending_rpcs.remove(&id) else {
            return MachineTransition {
                actions: Vec::new(),
                events: vec![MachineEvent::UnexpectedRpcResponse { request_id: id }],
            };
        };

        self.apply_rpc_terminal_flow_bookkeeping(pending.kind, &result);

        MachineTransition {
            actions: Vec::new(),
            events: vec![MachineEvent::RpcResponse {
                request_id: id,
                result,
            }],
        }
    }

    fn handle_resync_response(
        &mut self,
        result: Result<ResponseBody, RpcError>,
        now: Instant,
    ) -> MachineTransition {
        let (seq, snapshot) = match result {
            Ok(ResponseBody::Snapshot { seq, snapshot }) => (seq, snapshot),
            Ok(_) => {
                return self.enter_offline(
                    "protocol violation: resync GetSnapshot returned non-Snapshot response body",
                    now,
                    true,
                );
            },
            Err(rpc_err) => {
                return self.enter_offline(
                    &format!(
                        "resync GetSnapshot RPC failed ({:?}): {}",
                        rpc_err.code, rpc_err.message
                    ),
                    now,
                    true,
                );
            },
        };

        let new_sequenced = match SequencedSnapshot::try_new(seq, snapshot) {
            Ok(sequenced) => sequenced,
            Err(err) => {
                return self.enter_offline(
                    &format!("resync snapshot failed invariant validation: {err}"),
                    now,
                    true,
                );
            },
        };

        prune_terminal_flows(&mut self.terminal_flows, new_sequenced.snapshot());
        if let MachinePhase::Online {
            sequenced,
            resync_request_id,
            ..
        } = &mut self.phase
        {
            *sequenced = new_sequenced;
            *resync_request_id = None;
        }

        MachineTransition {
            actions: Vec::new(),
            events: vec![MachineEvent::SnapshotResynced { seq }],
        }
    }

    fn apply_rpc_terminal_flow_bookkeeping(
        &mut self,
        kind: PendingRpcKind,
        result: &Result<ResponseBody, RpcError>,
    ) {
        match (kind, result) {
            (
                PendingRpcKind::AttachTerminalTab { tab_id },
                Ok(ResponseBody::TerminalAttached { ring_offset }),
            ) => {
                self.terminal_flows
                    .insert(tab_id, TerminalFlowState::new(*ring_offset));
            },
            (PendingRpcKind::CreateTerminalTab, Ok(ResponseBody::Tab(tab)))
                if matches!(tab.details, TabDetails::Terminal) =>
            {
                // `atcd` automatically attaches the requesting client stream on `CreateTerminalTab`.
                self.terminal_flows
                    .entry(tab.tab_id)
                    .or_insert_with(|| TerminalFlowState::new(0));
            },
            (
                PendingRpcKind::DetachTerminalTab { tab_id }
                | PendingRpcKind::CloseTerminalTab { tab_id },
                Ok(ResponseBody::Ack),
            ) => {
                self.terminal_flows.remove(&tab_id);
            },
            _ => {},
        }
    }

    fn handle_online_terminal_output(
        &mut self,
        tab_id: TabId,
        stream_offset: u64,
        data: Vec<u8>,
    ) -> MachineTransition {
        let Some(flow) = self.terminal_flows.get_mut(&tab_id) else {
            // `atcd` strictly orders `0x01` `Response(Tab)` / `Response(TerminalAttached)`
            // ahead of `0x02` output frames, so any `0x02` frame absent from `terminal_flows`
            // is an unattached or stale post-detach/post-close frame and must not re-attach.
            return MachineTransition::default();
        };

        let end_offset = stream_offset.saturating_add(data.len() as u64);
        if flow.awaiting_stream_start {
            if stream_offset != 0 {
                // `atcd`'s writer prioritizes `0x01` `Response(TerminalAttached)` ahead of
                // queued `0x02` frames from a previous attachment; discard stale non-zero-offset
                // frames until the new attachment's initial `stream_offset == 0` frame arrives.
                return MachineTransition::default();
            }
            flow.awaiting_stream_start = false;
            flow.received_end_offset = end_offset;
            return MachineTransition {
                actions: Vec::new(),
                events: vec![MachineEvent::TerminalOutput {
                    tab_id,
                    stream_offset,
                    data,
                    gap_detected: false,
                }],
            };
        }

        let gap_detected = stream_offset > flow.received_end_offset;
        flow.received_end_offset = flow.received_end_offset.max(end_offset);
        MachineTransition {
            actions: Vec::new(),
            events: vec![MachineEvent::TerminalOutput {
                tab_id,
                stream_offset,
                data,
                gap_detected,
            }],
        }
    }

    fn enter_offline(
        &mut self,
        reason: &str,
        now: Instant,
        emit_disconnect: bool,
    ) -> MachineTransition {
        let mut actions = Vec::new();
        let mut events = Vec::new();

        if emit_disconnect {
            actions.push(MachineAction::Disconnect);
        }

        let reason_owned = reason.to_owned();
        let drained_rpcs = core::mem::take(&mut self.pending_rpcs);
        for (request_id, _) in drained_rpcs {
            events.push(MachineEvent::RpcFailed {
                request_id,
                error: BridgeRpcError::Disconnected {
                    reason: reason_owned.clone(),
                },
            });
        }

        self.terminal_flows.clear();
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        let attempt = self.consecutive_failures;
        let delay = compute_reconnect_backoff(attempt);
        let next_retry_at = now.checked_add(delay).unwrap_or(now);

        self.phase = MachinePhase::Offline {
            attempt,
            next_retry_at,
            last_error: Some(reason_owned.clone()),
        };

        events.push(MachineEvent::WentOffline {
            attempt,
            next_retry_at,
            reason: reason_owned,
        });

        MachineTransition { actions, events }
    }

    fn allocate_request_id(&mut self) -> RequestId {
        loop {
            let id = RequestId::new(self.next_request_id);
            self.next_request_id = self.next_request_id.wrapping_add(1);
            if self.next_request_id == 0 {
                self.next_request_id = 1;
            }
            if !self.is_request_id_in_use(id) {
                return id;
            }
        }
    }

    fn is_request_id_in_use(&self, id: RequestId) -> bool {
        if self.pending_rpcs.contains_key(&id) {
            return true;
        }
        match self.phase {
            MachinePhase::Connecting {
                step:
                    HandshakeStep::AwaitingInitialSnapshot {
                        snapshot_request_id,
                        ..
                    },
                ..
            } => snapshot_request_id == id,
            MachinePhase::Online {
                resync_request_id: Some(resync_id),
                ..
            } => resync_id == id,
            MachinePhase::Connecting { .. }
            | MachinePhase::Online {
                resync_request_id: None,
                ..
            }
            | MachinePhase::Offline { .. } => false,
        }
    }
}

const fn classify_pending_rpc(op: &RequestOp) -> PendingRpcKind {
    match op {
        RequestOp::CreateTerminalTab { .. } => PendingRpcKind::CreateTerminalTab,
        RequestOp::AttachTerminalTab { tab_id } => {
            PendingRpcKind::AttachTerminalTab { tab_id: *tab_id }
        },
        RequestOp::DetachTerminalTab { tab_id } => {
            PendingRpcKind::DetachTerminalTab { tab_id: *tab_id }
        },
        RequestOp::CloseTerminalTab { tab_id } => {
            PendingRpcKind::CloseTerminalTab { tab_id: *tab_id }
        },
        _ => PendingRpcKind::Other,
    }
}

fn prune_terminal_flows(
    terminal_flows: &mut BTreeMap<TabId, TerminalFlowState>,
    snapshot: &DaemonSnapshot,
) {
    terminal_flows.retain(|tab_id, _| {
        snapshot
            .tabs
            .iter()
            .any(|tab| tab.tab_id == *tab_id && matches!(tab.details, TabDetails::Terminal))
    });
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        atc_protocol::{
            ActivityStatus, AgentTabMeta, HarnessKind, HomeSubPath, RpcErrorCode, TabRecord,
            UtcTimestamp, WorkspaceId, WorkspaceRecord,
        },
        proptest::prelude::*,
    };

    fn sample_config(name: &str) -> Result<MachineConfig, Box<dyn core::error::Error>> {
        Ok(MachineConfig {
            name: MachineName::try_new(name)?,
            endpoint: MachineEndpoint::parse("tcp://100.64.0.12:7640")?,
        })
    }

    fn ts(ms: i64) -> Result<UtcTimestamp, atc_protocol::ProtocolError> {
        UtcTimestamp::from_unix_millis(1_798_600_000_000 + ms)
    }

    fn make_workspace(
        id_byte: u8,
        sub_path: &str,
        ms: i64,
    ) -> Result<WorkspaceRecord, atc_protocol::ProtocolError> {
        Ok(WorkspaceRecord {
            workspace_id: WorkspaceId::from_bytes([id_byte; 16]),
            sub_path: HomeSubPath::try_new(sub_path)?,
            git_summary: None,
            created_at_utc: ts(ms)?,
            updated_at_utc: ts(ms)?,
        })
    }

    fn make_terminal_tab(
        tab_byte: u8,
        ws_byte: u8,
        title: &str,
        ms: i64,
    ) -> Result<TabRecord, atc_protocol::ProtocolError> {
        let stamp = ts(ms)?;
        Ok(TabRecord {
            tab_id: TabId::from_bytes([tab_byte; 16]),
            workspace_id: WorkspaceId::from_bytes([ws_byte; 16]),
            title: title.to_owned(),
            details: TabDetails::Terminal,
            created_at_utc: stamp.clone(),
            updated_at_utc: stamp,
        })
    }

    fn make_agent_tab(
        tab_byte: u8,
        ws_byte: u8,
        ms: i64,
    ) -> Result<TabRecord, atc_protocol::ProtocolError> {
        let stamp = ts(ms)?;
        Ok(TabRecord {
            tab_id: TabId::from_bytes([tab_byte; 16]),
            workspace_id: WorkspaceId::from_bytes([ws_byte; 16]),
            title: atc_protocol::NEW_AGENT_TAB_TITLE.to_owned(),
            details: TabDetails::Agent(AgentTabMeta {
                harness: HarnessKind::Agy,
                acp_session_id: Some("sess-1".to_owned()),
                status: ActivityStatus::Idle,
                prompt_count: 0,
                status_updated_seq: SeqNo::ZERO,
                status_updated_at_utc: stamp.clone(),
            }),
            created_at_utc: stamp.clone(),
            updated_at_utc: stamp,
        })
    }

    fn bring_online(
        conn: &mut MachineConnection,
        server_name: &str,
        boot_id: &str,
        seq: SeqNo,
        snapshot: DaemonSnapshot,
        now: Instant,
    ) -> Result<MachineTransition, Box<dyn core::error::Error>> {
        let connected = conn.on_transport_connected()?;
        assert_eq!(connected.actions, vec![MachineAction::SendFrame(
            ClientFrame::Control(ClientControl::Hello {
                protocol_version: PROTOCOL_VERSION,
                auth_token: None,
            })
        )]);

        let hello_tx = conn.on_server_frame(
            ServerFrame::Control(ServerControl::Hello {
                protocol_version: PROTOCOL_VERSION,
                machine_name: MachineName::try_new(server_name)?,
                boot_id: BootId::try_new(boot_id)?,
            }),
            now,
        );
        let Some(MachineAction::SendFrame(ClientFrame::Control(ClientControl::Request {
            id: snap_req_id,
            op: RequestOp::GetSnapshot,
        }))) = hello_tx.actions.first()
        else {
            return Err("expected initial GetSnapshot action".into());
        };

        Ok(conn.on_server_frame(
            ServerFrame::Control(ServerControl::Response {
                id: *snap_req_id,
                result: Ok(ResponseBody::Snapshot { seq, snapshot }),
            }),
            now,
        ))
    }

    #[test]
    fn backoff_schedule_matches_spec_exact_values_and_ceiling() {
        assert_eq!(compute_reconnect_backoff(0), Duration::from_millis(500));
        assert_eq!(compute_reconnect_backoff(1), Duration::from_millis(500));
        assert_eq!(compute_reconnect_backoff(2), Duration::from_millis(1_000));
        assert_eq!(compute_reconnect_backoff(3), Duration::from_millis(2_000));
        assert_eq!(compute_reconnect_backoff(4), Duration::from_millis(4_000));
        assert_eq!(compute_reconnect_backoff(5), Duration::from_millis(8_000));
        assert_eq!(compute_reconnect_backoff(6), Duration::from_secs(10));
        assert_eq!(compute_reconnect_backoff(7), Duration::from_secs(10));
        assert_eq!(compute_reconnect_backoff(u32::MAX), Duration::from_secs(10));
    }

    #[test]
    fn backoff_does_not_reset_on_failed_handshake_and_resets_only_after_online()
    -> Result<(), Box<dyn core::error::Error>> {
        let mut conn = MachineConnection::new(&sample_config("host-alpha")?);
        let t0 = Instant::now();

        // Attempt 1: dial failure -> 500 ms backoff.
        let tx1 = conn.on_transport_disconnected("connection refused", t0);
        assert!(tx1.actions.is_empty());
        assert_eq!(conn.consecutive_failures(), 1);
        assert_eq!(conn.next_retry_at(), Some(t0 + Duration::from_millis(500)));

        // Too early to retry.
        assert_eq!(conn.poll_retry(t0 + Duration::from_millis(499)), None);
        assert!(conn.is_offline());

        // Attempt 2: retry fires, transport connects, daemon immediately closes before Hello -> 1000 ms (NOT reset!).
        let t1 = t0 + Duration::from_millis(500);
        assert!(matches!(
            conn.poll_retry(t1),
            Some(MachineAction::Connect { .. })
        ));
        let _ = conn.on_transport_connected()?;
        let tx2 = conn.on_transport_disconnected("peer reset", t1);
        assert_eq!(tx2.actions, vec![MachineAction::Disconnect]);
        assert_eq!(conn.consecutive_failures(), 2);
        assert_eq!(
            conn.next_retry_at(),
            Some(t1 + Duration::from_millis(1_000))
        );

        // Trailing duplicate EOF while already Offline must be an idempotent no-op.
        let dup = conn.on_transport_disconnected("duplicate eof", t1);
        assert_eq!(dup, MachineTransition::default());
        assert_eq!(conn.consecutive_failures(), 2);

        // Attempt 3: transport connects, Hello succeeds, GetSnapshot fails with RpcError -> 2000 ms.
        let t2 = t1 + Duration::from_millis(1_000);
        assert!(conn.poll_retry(t2).is_some());
        let _ = conn.on_transport_connected()?;
        let hello_tx = conn.on_server_frame(
            ServerFrame::Control(ServerControl::Hello {
                protocol_version: PROTOCOL_VERSION,
                machine_name: MachineName::try_new("daemon-real-name")?,
                boot_id: BootId::try_new("boot-1")?,
            }),
            t2,
        );
        let Some(MachineAction::SendFrame(ClientFrame::Control(ClientControl::Request {
            id: snap_id,
            ..
        }))) = hello_tx.actions.first()
        else {
            return Err("expected GetSnapshot request".into());
        };
        let fail_tx = conn.on_server_frame(
            ServerFrame::Control(ServerControl::Response {
                id: *snap_id,
                result: Err(RpcError::new(RpcErrorCode::IoError, "db locked")),
            }),
            t2,
        );
        assert_eq!(fail_tx.actions, vec![MachineAction::Disconnect]);
        assert_eq!(conn.consecutive_failures(), 3);
        assert_eq!(
            conn.next_retry_at(),
            Some(t2 + Duration::from_millis(2_000))
        );

        // Attempt 4: succeeds and reaches Online -> consecutive_failures resets to 0.
        let t3 = t2 + Duration::from_millis(2_000);
        assert!(conn.poll_retry(t3).is_some());
        let online_tx = bring_online(
            &mut conn,
            "daemon-real-name",
            "boot-1",
            SeqNo::new(4),
            DaemonSnapshot::default(),
            t3,
        )?;
        assert!(conn.is_online());
        assert_eq!(conn.consecutive_failures(), 0);
        assert_eq!(online_tx.events.len(), 1);

        // Next disconnect starts fresh at attempt 1 -> 500 ms.
        let t4 = t3 + Duration::from_secs(30);
        let _ = conn.on_transport_disconnected("network drop", t4);
        assert_eq!(conn.consecutive_failures(), 1);
        assert_eq!(conn.next_retry_at(), Some(t4 + Duration::from_millis(500)));
        Ok(())
    }

    #[test]
    fn handshake_preserves_config_name_rejects_wrong_version_and_detects_reboot()
    -> Result<(), Box<dyn core::error::Error>> {
        let mut conn = MachineConnection::new(&sample_config("configured-label")?);
        let t0 = Instant::now();

        // Wrong protocol version disconnects with backoff.
        let _ = conn.on_transport_connected()?;
        let bad_ver = conn.on_server_frame(
            ServerFrame::Control(ServerControl::Hello {
                protocol_version: PROTOCOL_VERSION + 1,
                machine_name: MachineName::try_new("server-hostname")?,
                boot_id: BootId::try_new("boot-a")?,
            }),
            t0,
        );
        assert_eq!(bad_ver.actions, vec![MachineAction::Disconnect]);
        assert!(conn.is_offline());
        assert!(matches!(bad_ver.events.as_slice(), [
            MachineEvent::WentOffline { attempt: 1, .. }
        ]));

        // Reconnect with matching version succeeds and preserves configured name.
        let t1 = t0 + Duration::from_millis(500);
        assert!(conn.poll_retry(t1).is_some());
        let first_online = bring_online(
            &mut conn,
            "server-hostname",
            "boot-a",
            SeqNo::new(1),
            DaemonSnapshot::default(),
            t1,
        )?;
        assert_eq!(conn.name().as_str(), "configured-label");
        assert_eq!(
            conn.hello_meta(),
            Some(&ServerHelloMeta {
                protocol_version: PROTOCOL_VERSION,
                server_machine_name: MachineName::try_new("server-hostname")?,
                boot_id: BootId::try_new("boot-a")?,
            })
        );
        assert!(matches!(first_online.events.as_slice(), [
            MachineEvent::BecameOnline {
                reboot_detected: false,
                ..
            }
        ]));

        // Same-boot reconnect reports reboot_detected == false.
        let _ = conn.on_transport_disconnected("drop", t1);
        let t2 = t1 + Duration::from_millis(500);
        assert!(conn.poll_retry(t2).is_some());
        let same_boot = bring_online(
            &mut conn,
            "server-hostname",
            "boot-a",
            SeqNo::new(2),
            DaemonSnapshot::default(),
            t2,
        )?;
        assert!(matches!(same_boot.events.as_slice(), [
            MachineEvent::BecameOnline {
                reboot_detected: false,
                ..
            }
        ]));

        // Different boot_id after reconnect reports reboot_detected == true.
        let _ = conn.on_transport_disconnected("reboot", t2);
        let t3 = t2 + Duration::from_millis(500);
        assert!(conn.poll_retry(t3).is_some());
        let rebooted = bring_online(
            &mut conn,
            "server-hostname",
            "boot-b",
            SeqNo::new(1),
            DaemonSnapshot::default(),
            t3,
        )?;
        assert!(matches!(rebooted.events.as_slice(), [
            MachineEvent::BecameOnline {
                reboot_detected: true,
                ..
            }
        ]));
        assert_eq!(conn.last_boot_id().map(BootId::as_str), Some("boot-b"));
        Ok(())
    }

    #[test]
    fn sequence_gap_triggers_single_flight_resync_and_ignores_intermediate_events()
    -> Result<(), Box<dyn core::error::Error>> {
        let mut conn = MachineConnection::new(&sample_config("host-alpha")?);
        let now = Instant::now();
        let ws1 = make_workspace(1, "workspace/atc", 100)?;
        let ws2 = make_workspace(2, "workspace/other", 200)?;

        let _ = bring_online(
            &mut conn,
            "host-alpha",
            "boot-1",
            SeqNo::new(10),
            DaemonSnapshot {
                configured_harnesses: vec![HarnessKind::Agy],
                workspaces: vec![ws1.clone()],
                tabs: Vec::new(),
            },
            now,
        )?;

        // Skipped sequence (12 instead of 11) emits single-flight GetSnapshot.
        let gap_tx = conn.on_server_frame(
            ServerFrame::Control(ServerControl::Event {
                seq: SeqNo::new(12),
                event: DaemonEvent::WorkspaceUpserted {
                    workspace: ws2.clone(),
                },
            }),
            now,
        );
        let Some(MachineAction::SendFrame(ClientFrame::Control(ClientControl::Request {
            id: resync_id,
            op: RequestOp::GetSnapshot,
        }))) = gap_tx.actions.first()
        else {
            return Err("expected single-flight resync GetSnapshot".into());
        };
        assert!(matches!(
            gap_tx.events.as_slice(),
            [MachineEvent::ResyncRequested {
                expected_seq: Some(exp),
                received_seq: rec,
                ..
            }] if *exp == SeqNo::new(11) && *rec == SeqNo::new(12)
        ));

        // Intermediate events while resync is pending must NOT issue duplicate GetSnapshot.
        let dup_gap = conn.on_server_frame(
            ServerFrame::Control(ServerControl::Event {
                seq: SeqNo::new(13),
                event: DaemonEvent::WorkspaceUpserted {
                    workspace: ws2.clone(),
                },
            }),
            now,
        );
        assert_eq!(dup_gap, MachineTransition::default());
        assert_eq!(conn.request_resync()?, None);

        // Resync snapshot response is consumed internally (never leaked as RpcResponse).
        let resync_tx = conn.on_server_frame(
            ServerFrame::Control(ServerControl::Response {
                id: *resync_id,
                result: Ok(ResponseBody::Snapshot {
                    seq: SeqNo::new(15),
                    snapshot: DaemonSnapshot {
                        configured_harnesses: vec![HarnessKind::Agy],
                        workspaces: vec![ws1, ws2],
                        tabs: Vec::new(),
                    },
                }),
            }),
            now,
        );
        assert_eq!(resync_tx.events, vec![MachineEvent::SnapshotResynced {
            seq: SeqNo::new(15),
        }]);
        assert_eq!(
            conn.sequenced_snapshot().map(SequencedSnapshot::seq),
            Some(SeqNo::new(15))
        );

        // Regressed sequence (<= local_seq) also triggers single-flight resync.
        let regressed = conn.on_server_frame(
            ServerFrame::Control(ServerControl::Event {
                seq: SeqNo::new(15),
                event: DaemonEvent::WorkspaceRemoved {
                    workspace_id: WorkspaceId::from_bytes([2; 16]),
                },
            }),
            now,
        );
        assert_eq!(regressed.actions.len(), 1);
        assert!(matches!(
            regressed.events.as_slice(),
            [MachineEvent::ResyncRequested {
                expected_seq: Some(exp),
                received_seq: rec,
                ..
            }] if *exp == SeqNo::new(16) && *rec == SeqNo::new(15)
        ));
        Ok(())
    }

    #[test]
    fn rpc_correlation_handles_success_errors_unknown_ids_and_disconnect_failures()
    -> Result<(), Box<dyn core::error::Error>> {
        let mut conn = MachineConnection::new(&sample_config("host-alpha")?);
        let now = Instant::now();

        // Cannot send caller RPC before Online.
        assert_eq!(
            conn.send_request(RequestOp::ListHarnesses),
            Err(BridgeError::MachineNotOnline {
                machine: MachineName::try_new("host-alpha")?,
            })
        );

        let _ = bring_online(
            &mut conn,
            "host-alpha",
            "boot-1",
            SeqNo::new(1),
            DaemonSnapshot::default(),
            now,
        )?;

        // Raw GetSnapshot is reserved for internal bridge sync.
        assert_eq!(
            conn.send_request(RequestOp::GetSnapshot),
            Err(BridgeError::ReservedInternalOperation)
        );

        let (req1, _) = conn.send_request(RequestOp::ListHarnesses)?;
        let (req2, _) = conn.send_request(RequestOp::CloseWorkspace {
            workspace_id: WorkspaceId::from_bytes([9; 16]),
        })?;
        let (req3, _) = conn.send_request(RequestOp::ListHarnesses)?;
        assert!(req1 < req2 && req2 < req3);
        assert_eq!(conn.pending_rpc_count(), 3);

        // Normal Ok response.
        let r1 = conn.on_server_frame(
            ServerFrame::Control(ServerControl::Response {
                id: req1,
                result: Ok(ResponseBody::Harnesses {
                    harnesses: Vec::new(),
                }),
            }),
            now,
        );
        assert_eq!(r1.events, vec![MachineEvent::RpcResponse {
            request_id: req1,
            result: Ok(ResponseBody::Harnesses {
                harnesses: Vec::new(),
            }),
        }]);

        // RpcError response.
        let rpc_err = RpcError::new(RpcErrorCode::NotFound, "missing workspace");
        let r2 = conn.on_server_frame(
            ServerFrame::Control(ServerControl::Response {
                id: req2,
                result: Err(rpc_err.clone()),
            }),
            now,
        );
        assert_eq!(r2.events, vec![MachineEvent::RpcResponse {
            request_id: req2,
            result: Err(rpc_err),
        }]);

        // Unrecognized RequestId emits non-fatal UnexpectedRpcResponse without panicking or dropping Online.
        let unknown = conn.on_server_frame(
            ServerFrame::Control(ServerControl::Response {
                id: RequestId::new(99_999),
                result: Ok(ResponseBody::Ack),
            }),
            now,
        );
        assert_eq!(unknown.events, vec![MachineEvent::UnexpectedRpcResponse {
            request_id: RequestId::new(99_999),
        }]);
        assert!(conn.is_online());

        // Disconnect fails all remaining pending caller requests deterministically.
        let drop_tx = conn.on_transport_disconnected("socket closed", now);
        assert_eq!(conn.pending_rpc_count(), 0);
        assert!(matches!(
            drop_tx.events.as_slice(),
            [
                MachineEvent::RpcFailed {
                    request_id,
                    error: BridgeRpcError::Disconnected { reason },
                },
                MachineEvent::WentOffline { attempt: 1, .. }
            ] if *request_id == req3 && reason == "socket closed"
        ));
        Ok(())
    }

    #[test]
    fn terminal_flow_tracks_attach_ack_threshold_monotonicity_gaps_and_pruning()
    -> Result<(), Box<dyn core::error::Error>> {
        let mut conn = MachineConnection::new(&sample_config("host-alpha")?);
        let now = Instant::now();
        let ws = make_workspace(1, "workspace/atc", 100)?;
        let term_tab = make_terminal_tab(10, 1, "Terminal", 100)?;
        let term_tab2 = make_terminal_tab(11, 1, "Terminal 2", 110)?;
        let agent_tab = make_agent_tab(20, 1, 120)?;

        // `0x02` before Online is a protocol violation.
        let _ = conn.on_transport_connected()?;
        let premature = conn.on_server_frame(
            ServerFrame::TerminalOutput {
                tab_id: term_tab.tab_id,
                stream_offset: 0,
                data: b"bad".to_vec(),
            },
            now,
        );
        assert_eq!(premature.actions, vec![MachineAction::Disconnect]);
        assert!(conn.is_offline());

        let t1 = now + Duration::from_millis(500);
        assert!(conn.poll_retry(t1).is_some());
        let _ = bring_online(
            &mut conn,
            "host-alpha",
            "boot-1",
            SeqNo::new(5),
            DaemonSnapshot {
                configured_harnesses: vec![HarnessKind::Agy],
                workspaces: vec![ws.clone()],
                tabs: vec![term_tab.clone(), term_tab2.clone(), agent_tab.clone()],
            },
            t1,
        )?;

        // Reattach registers `ring_offset = 1_000_000` metadata while wire offsets start at `0`.
        let (attach_req, _) = conn.send_request(RequestOp::AttachTerminalTab {
            tab_id: term_tab.tab_id,
        })?;
        let _ = conn.on_server_frame(
            ServerFrame::Control(ServerControl::Response {
                id: attach_req,
                result: Ok(ResponseBody::TerminalAttached {
                    ring_offset: 1_000_000,
                }),
            }),
            t1,
        );
        assert_eq!(
            conn.terminal_flow(term_tab.tab_id),
            Some(&TerminalFlowState {
                ring_offset: 1_000_000,
                awaiting_stream_start: true,
                received_end_offset: 0,
                consumed_offset: 0,
                last_acked_offset: 0,
            })
        );

        // First `0x02` frame starts at wire `stream_offset = 0` -> `gap_detected == false`.
        let out1 = conn.on_server_frame(
            ServerFrame::TerminalOutput {
                tab_id: term_tab.tab_id,
                stream_offset: 0,
                data: b"hello".to_vec(),
            },
            t1,
        );
        assert_eq!(out1.events, vec![MachineEvent::TerminalOutput {
            tab_id: term_tab.tab_id,
            stream_offset: 0,
            data: b"hello".to_vec(),
            gap_detected: false,
        }]);
        assert_eq!(
            conn.terminal_flow(term_tab.tab_id)
                .map(|f| f.received_end_offset),
            Some(5)
        );

        // `consumed_offset > received_end_offset` clamps strictly to `received_end_offset`.
        assert_eq!(
            conn.record_terminal_consumed(term_tab.tab_id, u64::MAX, false)?,
            None
        );
        assert_eq!(
            conn.terminal_flow(term_tab.tab_id)
                .map(|f| f.consumed_offset),
            Some(5)
        );

        // Deliver contiguous bytes bringing `received_end_offset` to `64 KiB` (`65_536`).
        let fill_len = (TERMINAL_ACK_THRESHOLD_BYTES - 5) as usize;
        let out_fill = conn.on_server_frame(
            ServerFrame::TerminalOutput {
                tab_id: term_tab.tab_id,
                stream_offset: 5,
                data: vec![b'x'; fill_len],
            },
            t1,
        );
        assert!(matches!(out_fill.events.as_slice(), [
            MachineEvent::TerminalOutput {
                gap_detected: false,
                ..
            }
        ]));
        assert_eq!(
            conn.terminal_flow(term_tab.tab_id)
                .map(|f| f.received_end_offset),
            Some(TERMINAL_ACK_THRESHOLD_BYTES)
        );

        // Ack threshold is strictly `64 KiB` (`65_536` bytes) in zero-based wire coordinates.
        assert_eq!(
            conn.record_terminal_consumed(
                term_tab.tab_id,
                TERMINAL_ACK_THRESHOLD_BYTES - 1,
                false,
            )?,
            None
        );
        // Regressing `consumed_offset` is clamped monotonically and must NOT move backward.
        assert_eq!(
            conn.record_terminal_consumed(term_tab.tab_id, 100, false)?,
            None
        );
        assert_eq!(
            conn.terminal_flow(term_tab.tab_id)
                .map(|f| f.consumed_offset),
            Some(TERMINAL_ACK_THRESHOLD_BYTES - 1)
        );

        // Reaching exact `64 KiB` threshold emits `0x04` `TerminalAck { consumed_offset: 65_536 }`.
        let ack =
            conn.record_terminal_consumed(term_tab.tab_id, TERMINAL_ACK_THRESHOLD_BYTES, false)?;
        assert_eq!(
            ack,
            Some(MachineAction::SendFrame(ClientFrame::TerminalAck {
                tab_id: term_tab.tab_id,
                consumed_offset: TERMINAL_ACK_THRESHOLD_BYTES,
            }))
        );

        // Skipped offset -> `gap_detected == true`, advancing `received_end_offset` to `70_005`.
        let out2 = conn.on_server_frame(
            ServerFrame::TerminalOutput {
                tab_id: term_tab.tab_id,
                stream_offset: 70_000,
                data: b"world".to_vec(),
            },
            t1,
        );
        assert!(matches!(out2.events.as_slice(), [
            MachineEvent::TerminalOutput {
                gap_detected: true,
                ..
            }
        ]));

        // Force ack with `consumed_offset > received_end_offset` clamps strictly to `70_005`.
        let forced = conn.record_terminal_consumed(term_tab.tab_id, u64::MAX, true)?;
        assert_eq!(
            forced,
            Some(MachineAction::SendFrame(ClientFrame::TerminalAck {
                tab_id: term_tab.tab_id,
                consumed_offset: 70_005,
            }))
        );

        // `0x03` terminal input validates Terminal vs Agent vs unknown tab.
        assert_eq!(
            conn.send_terminal_input(term_tab.tab_id, b"ls\n")?,
            MachineAction::SendFrame(ClientFrame::TerminalInput {
                tab_id: term_tab.tab_id,
                data: b"ls\n".to_vec(),
            })
        );
        assert_eq!(
            conn.send_terminal_input(agent_tab.tab_id, b"no"),
            Err(BridgeError::NotATerminalTab {
                machine: MachineName::try_new("host-alpha")?,
                tab_id: agent_tab.tab_id,
            })
        );
        assert_eq!(
            conn.send_terminal_input(TabId::from_bytes([99; 16]), b"no"),
            Err(BridgeError::TabNotFound {
                machine: MachineName::try_new("host-alpha")?,
                tab_id: TabId::from_bytes([99; 16]),
            })
        );

        // Attach second terminal tab, then prune via `TabRemoved` and via resync snapshot.
        let (attach2, _) = conn.send_request(RequestOp::AttachTerminalTab {
            tab_id: term_tab2.tab_id,
        })?;
        let _ = conn.on_server_frame(
            ServerFrame::Control(ServerControl::Response {
                id: attach2,
                result: Ok(ResponseBody::TerminalAttached { ring_offset: 0 }),
            }),
            t1,
        );
        assert!(conn.terminal_flow(term_tab2.tab_id).is_some());

        // `TabRemoved` cleans up flow state for `term_tab2`.
        let _ = conn.on_server_frame(
            ServerFrame::Control(ServerControl::Event {
                seq: SeqNo::new(6),
                event: DaemonEvent::TabRemoved {
                    tab_id: term_tab2.tab_id,
                },
            }),
            t1,
        );
        assert!(conn.terminal_flow(term_tab2.tab_id).is_none());

        // Resync snapshot without `term_tab` prunes its flow state as well.
        let Some(MachineAction::SendFrame(ClientFrame::Control(ClientControl::Request {
            id: resync_id,
            ..
        }))) = conn.request_resync()?
        else {
            return Err("expected resync request".into());
        };
        let _ = conn.on_server_frame(
            ServerFrame::Control(ServerControl::Response {
                id: resync_id,
                result: Ok(ResponseBody::Snapshot {
                    seq: SeqNo::new(10),
                    snapshot: DaemonSnapshot {
                        configured_harnesses: vec![HarnessKind::Agy],
                        workspaces: vec![ws],
                        tabs: vec![agent_tab],
                    },
                }),
            }),
            t1,
        );
        assert!(conn.terminal_flow(term_tab.tab_id).is_none());
        Ok(())
    }

    #[test]
    fn detach_and_close_terminal_tab_responses_clear_flow_state()
    -> Result<(), Box<dyn core::error::Error>> {
        let mut conn = MachineConnection::new(&sample_config("host-alpha")?);
        let now = Instant::now();
        let ws = make_workspace(1, "workspace/atc", 100)?;
        let t1 = make_terminal_tab(10, 1, "Terminal 1", 100)?;
        let t2 = make_terminal_tab(11, 1, "Terminal 2", 110)?;

        let _ = bring_online(
            &mut conn,
            "host-alpha",
            "boot-1",
            SeqNo::new(1),
            DaemonSnapshot {
                configured_harnesses: Vec::new(),
                workspaces: vec![ws],
                tabs: vec![t1.clone(), t2.clone()],
            },
            now,
        )?;

        for tab_id in [t1.tab_id, t2.tab_id] {
            let (req, _) = conn.send_request(RequestOp::AttachTerminalTab { tab_id })?;
            let _ = conn.on_server_frame(
                ServerFrame::Control(ServerControl::Response {
                    id: req,
                    result: Ok(ResponseBody::TerminalAttached { ring_offset: 0 }),
                }),
                now,
            );
            assert!(conn.terminal_flow(tab_id).is_some());
        }

        let (detach_req, _) =
            conn.send_request(RequestOp::DetachTerminalTab { tab_id: t1.tab_id })?;
        let _ = conn.on_server_frame(
            ServerFrame::Control(ServerControl::Response {
                id: detach_req,
                result: Ok(ResponseBody::Ack),
            }),
            now,
        );
        assert!(conn.terminal_flow(t1.tab_id).is_none());
        assert!(conn.terminal_flow(t2.tab_id).is_some());

        // A trailing `0x02` frame arriving after `DetachTerminalTab` `Ack` while `t1` remains
        // open in the snapshot must be dropped cleanly without ghost re-attaching `t1`.
        let trailing = conn.on_server_frame(
            ServerFrame::TerminalOutput {
                tab_id: t1.tab_id,
                stream_offset: 0,
                data: b"trailing bytes after detach".to_vec(),
            },
            now,
        );
        assert_eq!(trailing, MachineTransition::default());
        assert!(conn.terminal_flow(t1.tab_id).is_none());

        let (close_req, _) =
            conn.send_request(RequestOp::CloseTerminalTab { tab_id: t2.tab_id })?;
        let _ = conn.on_server_frame(
            ServerFrame::Control(ServerControl::Response {
                id: close_req,
                result: Ok(ResponseBody::Ack),
            }),
            now,
        );
        assert!(conn.terminal_flow(t2.tab_id).is_none());
        Ok(())
    }

    #[test]
    fn create_terminal_tab_auto_registers_flow_and_stale_output_is_ignored()
    -> Result<(), Box<dyn core::error::Error>> {
        let mut conn = MachineConnection::new(&sample_config("host-alpha")?);
        let now = Instant::now();
        let ws = make_workspace(1, "workspace/atc", 100)?;
        let term_tab = make_terminal_tab(30, 1, "Terminal", 150)?;

        let _ = bring_online(
            &mut conn,
            "host-alpha",
            "boot-1",
            SeqNo::new(1),
            DaemonSnapshot {
                configured_harnesses: Vec::new(),
                workspaces: vec![ws.clone()],
                tabs: Vec::new(),
            },
            now,
        )?;

        let (create_req, _) = conn.send_request(RequestOp::CreateTerminalTab {
            workspace_id: ws.workspace_id,
            cols: 80,
            rows: 24,
            pixel_w: 640,
            pixel_h: 384,
        })?;
        // Per `atcd` ordering: `TabUpserted` arrives first, then `Response(Tab)`, then `0x02`.
        let _ = conn.on_server_frame(
            ServerFrame::Control(ServerControl::Event {
                seq: SeqNo::new(2),
                event: DaemonEvent::TabUpserted {
                    tab: term_tab.clone(),
                },
            }),
            now,
        );
        let _ = conn.on_server_frame(
            ServerFrame::Control(ServerControl::Response {
                id: create_req,
                result: Ok(ResponseBody::Tab(term_tab.clone())),
            }),
            now,
        );
        assert_eq!(
            conn.terminal_flow(term_tab.tab_id),
            Some(&TerminalFlowState::new(0))
        );

        let out = conn.on_server_frame(
            ServerFrame::TerminalOutput {
                tab_id: term_tab.tab_id,
                stream_offset: 0,
                data: b"prompt$ ".to_vec(),
            },
            now,
        );
        assert_eq!(out.events, vec![MachineEvent::TerminalOutput {
            tab_id: term_tab.tab_id,
            stream_offset: 0,
            data: b"prompt$ ".to_vec(),
            gap_detected: false,
        }]);

        // Stale `0x02` for an unknown/removed tab must be ignored without leaking into `terminal_flows`.
        let unknown_tab = TabId::from_bytes([0xee; 16]);
        let stale = conn.on_server_frame(
            ServerFrame::TerminalOutput {
                tab_id: unknown_tab,
                stream_offset: 0,
                data: b"stale".to_vec(),
            },
            now,
        );
        assert_eq!(stale, MachineTransition::default());
        assert!(conn.terminal_flow(unknown_tab).is_none());
        Ok(())
    }

    #[test]
    fn reducer_invariant_mismatch_and_failed_resync_handle_in_flight_rpcs_cleanly()
    -> Result<(), Box<dyn core::error::Error>> {
        let mut conn = MachineConnection::new(&sample_config("host-alpha")?);
        let now = Instant::now();
        let ws = make_workspace(1, "workspace/atc", 100)?;
        let term = make_terminal_tab(10, 1, "Terminal", 100)?;

        let _ = bring_online(
            &mut conn,
            "host-alpha",
            "boot-1",
            SeqNo::new(5),
            DaemonSnapshot {
                configured_harnesses: Vec::new(),
                workspaces: vec![ws.clone()],
                tabs: vec![term],
            },
            now,
        )?;

        let (caller_req, _) = conn.send_request(RequestOp::ListHarnesses)?;

        // Consecutive seq == 6, but `WorkspaceRemoved` violates open-tab invariant -> triggers resync.
        let invariant_tx = conn.on_server_frame(
            ServerFrame::Control(ServerControl::Event {
                seq: SeqNo::new(6),
                event: DaemonEvent::WorkspaceRemoved {
                    workspace_id: ws.workspace_id,
                },
            }),
            now,
        );
        let Some(MachineAction::SendFrame(ClientFrame::Control(ClientControl::Request {
            id: resync_id,
            op: RequestOp::GetSnapshot,
        }))) = invariant_tx.actions.first()
        else {
            return Err("expected resync GetSnapshot on reducer invariant violation".into());
        };
        assert_eq!(
            conn.sequenced_snapshot().map(SequencedSnapshot::seq),
            Some(SeqNo::new(5))
        );

        // If the resync `GetSnapshot` returns an error, the machine disconnects, fails the caller
        // RPC cleanly, and NEVER leaks `resync_id` as a caller failure.
        let failed_resync = conn.on_server_frame(
            ServerFrame::Control(ServerControl::Response {
                id: *resync_id,
                result: Err(RpcError::new(RpcErrorCode::IoError, "snapshot too large")),
            }),
            now,
        );
        assert_eq!(failed_resync.actions, vec![MachineAction::Disconnect]);
        assert!(conn.is_offline());
        assert!(matches!(
            failed_resync.events.as_slice(),
            [
                MachineEvent::RpcFailed { request_id, .. },
                MachineEvent::WentOffline { attempt: 1, .. }
            ] if *request_id == caller_req
        ));
        Ok(())
    }

    #[test]
    fn protocol_violations_and_invalid_lifecycle_calls_are_rejected_safely()
    -> Result<(), Box<dyn core::error::Error>> {
        let mut conn = MachineConnection::new(&sample_config("host-alpha")?);
        let now = Instant::now();

        // Duplicate `on_transport_connected` while already `AwaitingHello` returns typed error.
        let _ = conn.on_transport_connected()?;
        assert_eq!(
            conn.on_transport_connected(),
            Err(BridgeError::UnexpectedTransportConnected {
                machine: MachineName::try_new("host-alpha")?,
            })
        );

        // Unexpected `Event` while `AwaitingHello` transitions to `Offline` with `Disconnect`.
        let bad = conn.on_server_frame(
            ServerFrame::Control(ServerControl::Event {
                seq: SeqNo::new(1),
                event: DaemonEvent::TabRemoved {
                    tab_id: TabId::from_bytes([1; 16]),
                },
            }),
            now,
        );
        assert_eq!(bad.actions, vec![MachineAction::Disconnect]);
        assert!(conn.is_offline());

        // `ServerFrame` arriving while already `Offline` is an idempotent no-op.
        let ignored = conn.on_server_frame(
            ServerFrame::Control(ServerControl::Hello {
                protocol_version: PROTOCOL_VERSION,
                machine_name: MachineName::try_new("host-alpha")?,
                boot_id: BootId::try_new("boot-1")?,
            }),
            now,
        );
        assert_eq!(ignored, MachineTransition::default());
        assert_eq!(conn.consecutive_failures(), 1);

        // Reconnect and verify duplicate `Hello` while `Online` disconnects cleanly.
        let t1 = now + Duration::from_millis(500);
        assert!(conn.poll_retry(t1).is_some());
        let _ = bring_online(
            &mut conn,
            "host-alpha",
            "boot-1",
            SeqNo::new(1),
            DaemonSnapshot::default(),
            t1,
        )?;
        let dup_hello = conn.on_server_frame(
            ServerFrame::Control(ServerControl::Hello {
                protocol_version: PROTOCOL_VERSION,
                machine_name: MachineName::try_new("host-alpha")?,
                boot_id: BootId::try_new("boot-1")?,
            }),
            t1,
        );
        assert_eq!(dup_hello.actions, vec![MachineAction::Disconnect]);
        assert!(conn.is_offline());
        Ok(())
    }

    #[test]
    fn reattach_discards_stale_queued_output_until_new_zero_offset_stream_starts()
    -> Result<(), Box<dyn core::error::Error>> {
        let mut conn = MachineConnection::new(&sample_config("host-alpha")?);
        let now = Instant::now();
        let ws = make_workspace(1, "workspace/atc", 100)?;
        let term_tab = make_terminal_tab(40, 1, "Busy Terminal", 100)?;
        let tab_id = term_tab.tab_id;

        let _ = bring_online(
            &mut conn,
            "host-alpha",
            "boot-1",
            SeqNo::new(1),
            DaemonSnapshot {
                configured_harnesses: Vec::new(),
                workspaces: vec![ws],
                tabs: vec![term_tab],
            },
            now,
        )?;

        // Initial attach: receive output up to offset 100_000 and acknowledge 65_536.
        let (attach1, _) = conn.send_request(RequestOp::AttachTerminalTab { tab_id })?;
        let _ = conn.on_server_frame(
            ServerFrame::Control(ServerControl::Response {
                id: attach1,
                result: Ok(ResponseBody::TerminalAttached { ring_offset: 0 }),
            }),
            now,
        );
        let chunk_a = conn.on_server_frame(
            ServerFrame::TerminalOutput {
                tab_id,
                stream_offset: 0,
                data: vec![b'A'; 65_536],
            },
            now,
        );
        assert_eq!(chunk_a.events.len(), 1);
        let chunk_b = conn.on_server_frame(
            ServerFrame::TerminalOutput {
                tab_id,
                stream_offset: 65_536,
                data: vec![b'B'; 34_464],
            },
            now,
        );
        assert_eq!(chunk_b.events.len(), 1);
        assert_eq!(
            conn.terminal_flow(tab_id).map(|f| f.received_end_offset),
            Some(100_000)
        );
        assert_eq!(
            conn.record_terminal_consumed(tab_id, 65_536, false)?,
            Some(MachineAction::SendFrame(ClientFrame::TerminalAck {
                tab_id,
                consumed_offset: 65_536,
            }))
        );

        // Re-attach the busy terminal tab: `TerminalAttached` preempts stale queued `0x02` frames.
        let (attach2, _) = conn.send_request(RequestOp::AttachTerminalTab { tab_id })?;
        let _ = conn.on_server_frame(
            ServerFrame::Control(ServerControl::Response {
                id: attach2,
                result: Ok(ResponseBody::TerminalAttached {
                    ring_offset: 100_000,
                }),
            }),
            now,
        );
        assert_eq!(
            conn.terminal_flow(tab_id),
            Some(&TerminalFlowState {
                ring_offset: 100_000,
                awaiting_stream_start: true,
                received_end_offset: 0,
                consumed_offset: 0,
                last_acked_offset: 0,
            })
        );

        // Stale queued old-stream `0x02` frames arriving AFTER `TerminalAttached` must be discarded.
        for stale_offset in [100_000_u64, 104_096, 500_000] {
            let stale_tx = conn.on_server_frame(
                ServerFrame::TerminalOutput {
                    tab_id,
                    stream_offset: stale_offset,
                    data: b"stale old stream".to_vec(),
                },
                now,
            );
            assert_eq!(stale_tx, MachineTransition::default());
            assert_eq!(
                conn.terminal_flow(tab_id),
                Some(&TerminalFlowState {
                    ring_offset: 100_000,
                    awaiting_stream_start: true,
                    received_end_offset: 0,
                    consumed_offset: 0,
                    last_acked_offset: 0,
                })
            );
            assert_eq!(
                conn.record_terminal_consumed(tab_id, u64::MAX, false)?,
                None
            );
            assert_eq!(
                conn.terminal_flow(tab_id).map(|f| f.consumed_offset),
                Some(0)
            );
        }

        // New attachment's first `0x02` frame at `stream_offset == 0` starts the new stream cleanly.
        let fresh_payload = vec![b'C'; 65_536];
        let fresh_tx = conn.on_server_frame(
            ServerFrame::TerminalOutput {
                tab_id,
                stream_offset: 0,
                data: fresh_payload.clone(),
            },
            now,
        );
        assert_eq!(fresh_tx.events, vec![MachineEvent::TerminalOutput {
            tab_id,
            stream_offset: 0,
            data: fresh_payload,
            gap_detected: false,
        }]);
        assert_eq!(
            conn.terminal_flow(tab_id),
            Some(&TerminalFlowState {
                ring_offset: 100_000,
                awaiting_stream_start: false,
                received_end_offset: 65_536,
                consumed_offset: 0,
                last_acked_offset: 0,
            })
        );
        assert_eq!(
            conn.record_terminal_consumed(tab_id, 65_536, false)?,
            Some(MachineAction::SendFrame(ClientFrame::TerminalAck {
                tab_id,
                consumed_offset: 65_536,
            }))
        );
        Ok(())
    }

    proptest! {
        #[test]
        fn backoff_is_bounded_monotonic_and_overflow_safe_for_all_u32(
            a in any::<u32>(),
            b in any::<u32>(),
        ) {
            let da = compute_reconnect_backoff(a);
            let db = compute_reconnect_backoff(b);
            prop_assert!(da >= BACKOFF_INITIAL);
            prop_assert!(da <= BACKOFF_MAX);
            prop_assert!(db >= BACKOFF_INITIAL);
            prop_assert!(db <= BACKOFF_MAX);
            if a <= b {
                prop_assert!(da <= db);
            } else {
                prop_assert!(da >= db);
            }
        }

        #[test]
        fn terminal_consumed_offset_is_strictly_monotonic_and_ack_threshold_holds(
            ring_offset in 0_u64..10_000_000,
            stale_offsets in prop::collection::vec(1_u64..10_000_000, 0..6),
            steps in prop::collection::vec((0_u64..128_000, any::<u64>(), any::<bool>()), 1..40),
        ) {
            let config = MachineConfig {
                name: MachineName::try_new("prop-host")
                    .map_err(|e| TestCaseError::fail(e.to_string()))?,
                endpoint: MachineEndpoint::parse("tcp://100.64.0.9:7640")
                    .map_err(|e| TestCaseError::fail(e.to_string()))?,
            };
            let mut conn = MachineConnection::new(&config);
            let now = Instant::now();
            let ws = make_workspace(1, "proj", 0)
                .map_err(|e| TestCaseError::fail(e.to_string()))?;
            let tab = make_terminal_tab(2, 1, "Terminal", 0)
                .map_err(|e| TestCaseError::fail(e.to_string()))?;
            let tab_id = tab.tab_id;

            let _ = bring_online(
                &mut conn,
                "prop-host",
                "boot-prop",
                SeqNo::new(1),
                DaemonSnapshot {
                    configured_harnesses: Vec::new(),
                    workspaces: vec![ws],
                    tabs: vec![tab],
                },
                now,
            )
            .map_err(|e| TestCaseError::fail(e.to_string()))?;

            let (attach_id, _) = conn
                .send_request(RequestOp::AttachTerminalTab { tab_id })
                .map_err(|e| TestCaseError::fail(e.to_string()))?;
            let _ = conn.on_server_frame(
                ServerFrame::Control(ServerControl::Response {
                    id: attach_id,
                    result: Ok(ResponseBody::TerminalAttached { ring_offset }),
                }),
                now,
            );

            // Stale non-zero-offset `0x02` frames prior to the new stream's `stream_offset == 0`
            // boundary must be discarded without advancing offsets or clearing `awaiting_stream_start`.
            for stale_offset in stale_offsets {
                let stale_tx = conn.on_server_frame(
                    ServerFrame::TerminalOutput {
                        tab_id,
                        stream_offset: stale_offset,
                        data: b"stale".to_vec(),
                    },
                    now,
                );
                prop_assert_eq!(stale_tx, MachineTransition::default());
                let flow = conn
                    .terminal_flow(tab_id)
                    .ok_or_else(|| TestCaseError::fail("missing terminal flow state"))?;
                prop_assert!(flow.awaiting_stream_start);
                prop_assert_eq!(flow.received_end_offset, 0);
            }

            // Start the new attachment's stream at `stream_offset == 0`.
            let start_tx = conn.on_server_frame(
                ServerFrame::TerminalOutput {
                    tab_id,
                    stream_offset: 0,
                    data: Vec::new(),
                },
                now,
            );
            prop_assert_eq!(start_tx.events.len(), 1);
            let flow = conn
                .terminal_flow(tab_id)
                .ok_or_else(|| TestCaseError::fail("missing terminal flow state"))?;
            prop_assert!(!flow.awaiting_stream_start);

            let mut expected_received: u64 = 0;
            let mut expected_consumed: u64 = 0;
            let mut expected_acked: u64 = 0;
            for (advance_bytes, raw_candidate, force_ack) in steps {
                if advance_bytes > 0 {
                    // Advance wire received offset via `0x02` frame after stream start.
                    let next_end = expected_received.saturating_add(advance_bytes);
                    let _ = conn.on_server_frame(
                        ServerFrame::TerminalOutput {
                            tab_id,
                            stream_offset: next_end,
                            data: Vec::new(),
                        },
                        now,
                    );
                    expected_received = next_end;
                }

                // Mix candidates both inside `0..=expected_received` and exceeding `expected_received`.
                let candidate = if raw_candidate & 1 == 0 && expected_received > 0 {
                    raw_candidate % (expected_received + 1)
                } else {
                    raw_candidate
                };

                let maybe_ack = conn
                    .record_terminal_consumed(tab_id, candidate, force_ack)
                    .map_err(|e| TestCaseError::fail(e.to_string()))?;
                let clamped = candidate.min(expected_received);
                expected_consumed = expected_consumed.max(clamped);
                let unacked = expected_consumed.saturating_sub(expected_acked);
                if force_ack || unacked >= TERMINAL_ACK_THRESHOLD_BYTES {
                    expected_acked = expected_consumed;
                    prop_assert_eq!(
                        maybe_ack,
                        Some(MachineAction::SendFrame(ClientFrame::TerminalAck {
                            tab_id,
                            consumed_offset: expected_acked,
                        }))
                    );
                } else {
                    prop_assert_eq!(maybe_ack, None);
                }

                let flow = conn
                    .terminal_flow(tab_id)
                    .ok_or_else(|| TestCaseError::fail("missing terminal flow state"))?;
                prop_assert_eq!(flow.ring_offset, ring_offset);
                prop_assert!(!flow.awaiting_stream_start);
                prop_assert_eq!(flow.received_end_offset, expected_received);
                prop_assert_eq!(flow.consumed_offset, expected_consumed);
                prop_assert_eq!(flow.last_acked_offset, expected_acked);
                prop_assert!(flow.last_acked_offset <= flow.consumed_offset);
                prop_assert!(flow.consumed_offset <= flow.received_end_offset);
            }
        }
    }
}
