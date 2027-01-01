//! Asynchronous multi-machine Unix domain socket and TCP bridge worker.
//!
//! Drives one independent connection lifecycle per configured `[[machines]]` entry on top of
//! [`ClientBridgeState`] and [`atc_protocol::FrameDecoder`] with:
//! - Strict connection-generation isolation (`conn_id: u64`) so late EOFs or frames from a torn
//!   down socket never corrupt a subsequent reconnect.
//! - Bounded prioritized outbound queues (`tokio::select! { biased; ... }`) ensuring `0x01`
//!   control frames and `0x04` terminal flow-control acks always transmit ahead of `0x03`
//!   terminal input frames.
//! - Zero busy-spinning retry scheduling sleeping accurately until
//!   [`ClientBridgeState::next_retry_deadline`].
//! - Idempotent graceful shutdown stopping all dial, reader, and writer tasks and resolving
//!   in-flight caller RPCs cleanly with [`BridgeCallError::WorkerStopped`].

use {
    crate::{
        bridge::{
            BridgeAction, BridgeError, BridgeEvent, BridgeRpcError, BridgeTransition,
            ClientBridgeState, MachineAction, MachineEvent, MachinePhase, ServerHelloMeta,
        },
        config::{MachineConfig, MachineEndpoint, TcpHost},
    },
    atc_protocol::{
        ActivityStatus, AgentListItem, AgentsSortOrder, ClientFrame, DaemonEvent, DaemonSnapshot,
        FrameDecoder, MachineName, RequestId, RequestOp, ResponseBody, RpcError, SeqNo,
        SequencedSnapshot, ServerFrame, SpacesSortOrder, TabDetails, TabId, WorkspaceId,
        WorkspaceListItem, sort_agents, sort_workspaces,
    },
    core::{fmt, time::Duration},
    std::{
        collections::{BTreeMap, HashMap, HashSet, VecDeque},
        net::SocketAddr,
        sync::Arc,
        time::Instant,
    },
    thiserror::Error,
    tokio::{
        io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
        net::{TcpStream, UnixStream},
        sync::{mpsc, oneshot, watch},
        task::JoinSet,
    },
};

const DEFAULT_DIAL_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_COMMAND_CHANNEL_CAPACITY: usize = 256;
const DEFAULT_UPDATE_CHANNEL_CAPACITY: usize = 1_024;
const DEFAULT_CONTROL_OUTBOUND_CAPACITY: usize = 256;
const DEFAULT_TERMINAL_INPUT_OUTBOUND_CAPACITY: usize = 64;
const DEFAULT_MAX_OUTSTANDING_SEND_REQUESTS: usize = 64;
const DEFAULT_MAX_PENDING_TERMINAL_UPDATES_PER_MACHINE: usize = 512;
const DEFAULT_MAX_PENDING_TERMINAL_BYTES_PER_MACHINE: usize = 4 * 1_024 * 1_024;
const INTERNAL_TRANSPORT_EVENT_CAPACITY: usize = 1_024;
const READER_SCRATCH_BUFFER_LEN: usize = 32 * 1_024;

/// Configuration for spawning the asynchronous multi-machine bridge worker.
#[derive(Clone)]
pub struct BridgeWorkerConfig {
    /// Maximum time allowed for a single Unix or TCP socket connect attempt.
    pub dial_timeout: Duration,
    /// Maximum time allowed for the initial `Hello` + `GetSnapshot` handshake after a socket
    /// connects before closing the stalled connection and entering the exponential-backoff retry
    /// path.
    pub handshake_timeout: Duration,
    /// Bounded capacity of the UI-to-worker command channel.
    pub command_channel_capacity: usize,
    /// Bounded capacity of the worker-to-UI [`BridgeUpdate`] notification channel.
    pub update_channel_capacity: usize,
    /// Per-connection bounded queue capacity for `0x01` control and `0x04` terminal-ack frames.
    pub control_outbound_capacity: usize,
    /// Per-connection bounded queue capacity for `0x03` terminal-input frames.
    pub terminal_input_outbound_capacity: usize,
    /// Maximum total combined count of in-flight [`BridgeHandle::send_request`] calls and
    /// buffered `RpcResponse`/`RpcFailed` updates awaiting delivery to a slow update receiver.
    pub max_outstanding_send_requests: usize,
    /// Maximum count of buffered `TerminalOutput` frames per machine while the update channel is
    /// full before disconnecting only the offending machine.
    pub max_pending_terminal_updates_per_machine: usize,
    /// Maximum total payload bytes of buffered `TerminalOutput` frames per machine while the
    /// update channel is full before disconnecting only the offending machine.
    pub max_pending_terminal_bytes_per_machine: usize,
    /// Optional lightweight wakeup callback invoked whenever a [`BridgeUpdate`] is enqueued,
    /// allowing GPUI or another frontend to wake its UI thread without coupling this module to
    /// `gpui`.
    pub on_update: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl Default for BridgeWorkerConfig {
    fn default() -> Self {
        Self {
            dial_timeout: DEFAULT_DIAL_TIMEOUT,
            handshake_timeout: DEFAULT_HANDSHAKE_TIMEOUT,
            command_channel_capacity: DEFAULT_COMMAND_CHANNEL_CAPACITY,
            update_channel_capacity: DEFAULT_UPDATE_CHANNEL_CAPACITY,
            control_outbound_capacity: DEFAULT_CONTROL_OUTBOUND_CAPACITY,
            terminal_input_outbound_capacity: DEFAULT_TERMINAL_INPUT_OUTBOUND_CAPACITY,
            max_outstanding_send_requests: DEFAULT_MAX_OUTSTANDING_SEND_REQUESTS,
            max_pending_terminal_updates_per_machine:
                DEFAULT_MAX_PENDING_TERMINAL_UPDATES_PER_MACHINE,
            max_pending_terminal_bytes_per_machine: DEFAULT_MAX_PENDING_TERMINAL_BYTES_PER_MACHINE,
            on_update: None,
        }
    }
}

impl fmt::Debug for BridgeWorkerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BridgeWorkerConfig")
            .field("dial_timeout", &self.dial_timeout)
            .field("handshake_timeout", &self.handshake_timeout)
            .field("command_channel_capacity", &self.command_channel_capacity)
            .field("update_channel_capacity", &self.update_channel_capacity)
            .field("control_outbound_capacity", &self.control_outbound_capacity)
            .field(
                "terminal_input_outbound_capacity",
                &self.terminal_input_outbound_capacity,
            )
            .field(
                "max_outstanding_send_requests",
                &self.max_outstanding_send_requests,
            )
            .field(
                "max_pending_terminal_updates_per_machine",
                &self.max_pending_terminal_updates_per_machine,
            )
            .field(
                "max_pending_terminal_bytes_per_machine",
                &self.max_pending_terminal_bytes_per_machine,
            )
            .field("on_update", &self.on_update.as_ref().map(|_| "<callback>"))
            .finish()
    }
}

/// Typed error returned by [`BridgeHandle`] operations.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum BridgeCallError {
    /// Daemon rejected the RPC with a structured [`RpcError`].
    #[error("daemon returned RPC error ({:?}): {}", .0.code, .0.message)]
    Rpc(RpcError),

    /// Client-side bridge precondition failed (unknown machine, offline machine, invalid tab, etc.).
    #[error(transparent)]
    Bridge(#[from] BridgeError),

    /// Outstanding [`BridgeHandle::send_request`] plus unread reply queue reached
    /// [`BridgeWorkerConfig::max_outstanding_send_requests`]; drain the update channel or use
    /// [`BridgeHandle::call`].
    #[error("outstanding send_request reply queue is full")]
    SendRequestQueueFull,

    /// Per-connection outbound `0x03` terminal input queue is saturated; the daemon connection
    /// remains online so callers can retry or apply local backpressure without disrupting RPCs.
    #[error("outbound terminal input queue is full for machine '{machine}'")]
    TerminalInputQueueFull { machine: MachineName },

    /// Machine connection dropped or outbound control backpressure tripped before completion.
    #[error("machine disconnected before operation completed: {reason}")]
    Disconnected { reason: String },

    /// Bridge worker was shut down before completing the operation.
    #[error("bridge worker stopped before completing operation")]
    WorkerStopped,
}

/// Typed notification streamed from the async bridge worker to the UI thread.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BridgeUpdate {
    BecameOnline {
        machine: MachineName,
        hello: ServerHelloMeta,
        seq: SeqNo,
        snapshot: DaemonSnapshot,
        reboot_detected: bool,
    },
    SnapshotResynced {
        machine: MachineName,
        seq: SeqNo,
        snapshot: DaemonSnapshot,
    },
    DaemonEventApplied {
        machine: MachineName,
        seq: SeqNo,
        event: DaemonEvent,
    },
    ResyncRequested {
        machine: MachineName,
        expected_seq: Option<SeqNo>,
        received_seq: SeqNo,
        reason: String,
    },
    WentOffline {
        machine: MachineName,
        attempt: u32,
        next_retry_at: Instant,
        reason: String,
    },
    RpcResponse {
        machine: MachineName,
        request_id: RequestId,
        result: Result<ResponseBody, RpcError>,
    },
    RpcFailed {
        machine: MachineName,
        request_id: RequestId,
        error: BridgeRpcError,
    },
    UnexpectedRpcResponse {
        machine: MachineName,
        request_id: RequestId,
    },
    TerminalOutput {
        machine: MachineName,
        tab_id: TabId,
        stream_offset: u64,
        data: Vec<u8>,
        gap_detected: bool,
    },
    /// Emitted once capacity frees on the bounded update channel after one or more
    /// snapshot-restorable updates (`BecameOnline`, `SnapshotResynced`, `DaemonEventApplied`,
    /// `ResyncRequested`, `WentOffline`, `UnexpectedRpcResponse`) were dropped due to a slow
    /// consumer; callers should refresh state via [`BridgeHandle::snapshot_view`].
    ///
    /// Non-restorable updates (`TerminalOutput`, `RpcResponse`, and `RpcFailed`) are never
    /// dropped into `Lagged` and instead use a reliable bounded FIFO delivery path.
    Lagged { dropped_count: u64 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum UpdateDeliveryClass {
    RpcReliable,
    TerminalReliable,
    SnapshotRestorable,
}

impl BridgeUpdate {
    const fn delivery_class(&self) -> UpdateDeliveryClass {
        match self {
            Self::RpcResponse { .. } | Self::RpcFailed { .. } => UpdateDeliveryClass::RpcReliable,
            Self::TerminalOutput { .. } => UpdateDeliveryClass::TerminalReliable,
            Self::BecameOnline { .. }
            | Self::SnapshotResynced { .. }
            | Self::DaemonEventApplied { .. }
            | Self::ResyncRequested { .. }
            | Self::WentOffline { .. }
            | Self::UnexpectedRpcResponse { .. }
            | Self::Lagged { .. } => UpdateDeliveryClass::SnapshotRestorable,
        }
    }
}

/// Point-in-time read-only view of one configured machine inside [`BridgeViewSnapshot`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BridgeMachineView {
    pub name: MachineName,
    pub endpoint: MachineEndpoint,
    pub phase: MachinePhase,
    pub is_online: bool,
    pub can_create_workspace: bool,
}

impl BridgeMachineView {
    /// Returns this machine's live [`SequencedSnapshot`] when `Online`, or `None` otherwise.
    pub fn sequenced_snapshot(&self) -> Option<&SequencedSnapshot> {
        match &self.phase {
            MachinePhase::Online { sequenced, .. } => Some(sequenced),
            MachinePhase::Connecting { .. } | MachinePhase::Offline { .. } => None,
        }
    }
}

/// Point-in-time multi-machine replica view returned by [`BridgeHandle::snapshot_view`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BridgeViewSnapshot {
    pub machines: Vec<BridgeMachineView>,
}

impl BridgeViewSnapshot {
    fn from_bridge_state(state: &ClientBridgeState) -> Self {
        let machines = state
            .machines()
            .iter()
            .map(|conn| {
                let is_online = conn.is_online();
                BridgeMachineView {
                    name: conn.name().clone(),
                    endpoint: conn.endpoint().clone(),
                    phase: conn.phase().clone(),
                    is_online,
                    can_create_workspace: is_online,
                }
            })
            .collect();
        Self { machines }
    }

    /// Looks up one configured machine view by its authoritative configured [`MachineName`].
    pub fn machine(&self, name: &MachineName) -> Option<&BridgeMachineView> {
        self.machines.iter().find(|entry| &entry.name == name)
    }

    /// Returns `true` strictly when `name` is configured and currently `Online`.
    pub fn is_machine_online(&self, name: &MachineName) -> bool {
        self.machine(name).is_some_and(|entry| entry.is_online)
    }

    /// Returns `true` strictly when creating a workspace on `name` is currently permitted.
    pub fn can_create_workspace(&self, name: &MachineName) -> bool {
        self.machine(name)
            .is_some_and(|entry| entry.can_create_workspace)
    }

    /// Returns the live [`SequencedSnapshot`] for `name` when `Online`, or `None` otherwise.
    pub fn machine_snapshot(&self, name: &MachineName) -> Option<&SequencedSnapshot> {
        self.machine(name)
            .and_then(BridgeMachineView::sequenced_snapshot)
    }

    /// Zero-clone borrowed projection of all open workspaces across all currently `Online`
    /// machines, sorted deterministically by `order` via [`atc_protocol::sort_workspaces`].
    pub fn sorted_workspaces(&self, order: SpacesSortOrder) -> Vec<WorkspaceListItem<'_>> {
        let total = self
            .machines
            .iter()
            .filter_map(BridgeMachineView::sequenced_snapshot)
            .map(|sequenced| sequenced.snapshot().workspaces.len())
            .sum();
        let mut items = Vec::with_capacity(total);

        for entry in &self.machines {
            let Some(sequenced) = entry.sequenced_snapshot() else {
                continue;
            };
            let machine_name = &entry.name;
            for workspace in &sequenced.snapshot().workspaces {
                items.push(WorkspaceListItem {
                    machine_name,
                    workspace,
                });
            }
        }

        sort_workspaces(order, &mut items);
        items
    }

    /// Zero-clone borrowed projection of all open `Agent` tabs across all currently `Online`
    /// machines, sorted deterministically by `order` via [`atc_protocol::sort_agents`].
    pub fn sorted_agents(&self, order: AgentsSortOrder) -> Vec<AgentListItem<'_>> {
        let mut items = Vec::new();

        for entry in &self.machines {
            let Some(sequenced) = entry.sequenced_snapshot() else {
                continue;
            };
            let machine_name = &entry.name;
            let snapshot = sequenced.snapshot();
            for tab in &snapshot.tabs {
                if !matches!(tab.details, TabDetails::Agent(_)) {
                    continue;
                }
                if let Some(workspace) = snapshot
                    .workspaces
                    .iter()
                    .find(|ws| ws.workspace_id == tab.workspace_id)
                {
                    items.push(AgentListItem {
                        machine_name,
                        workspace_sub_path: &workspace.sub_path,
                        tab,
                    });
                }
            }
        }

        sort_agents(order, &mut items);
        items
    }

    /// Computes the deterministic rolled-up [`ActivityStatus`] for `workspace_id` on `machine`.
    pub fn workspace_activity_status(
        &self,
        machine: &MachineName,
        workspace_id: WorkspaceId,
    ) -> Option<ActivityStatus> {
        let snapshot = self.machine_snapshot(machine)?.snapshot();
        if !snapshot
            .workspaces
            .iter()
            .any(|ws| ws.workspace_id == workspace_id)
        {
            return None;
        }
        Some(snapshot.workspace_activity_status(workspace_id))
    }
}

/// Namespace entrypoint mirroring [`spawn_bridge_worker`].
#[derive(Clone, Copy, Debug)]
pub struct BridgeWorker;

impl BridgeWorker {
    /// Spawns the asynchronous multi-machine bridge worker on the current `tokio` runtime.
    pub fn spawn(
        machines: &[MachineConfig],
        config: BridgeWorkerConfig,
    ) -> Result<(BridgeHandle, mpsc::Receiver<BridgeUpdate>), BridgeError> {
        spawn_bridge_worker(machines, config)
    }
}

/// Spawns the asynchronous multi-machine bridge worker on the caller's active `tokio` runtime.
///
/// Validates machine configuration synchronously via [`ClientBridgeState::from_machines`] before
/// spawning the coordinator actor task, returning a clonable [`BridgeHandle`] and a bounded
/// [`BridgeUpdate`] receiver.
pub fn spawn_bridge_worker(
    machines: &[MachineConfig],
    config: BridgeWorkerConfig,
) -> Result<(BridgeHandle, mpsc::Receiver<BridgeUpdate>), BridgeError> {
    let state = ClientBridgeState::from_machines(machines)?;

    let cmd_cap = config.command_channel_capacity.max(1);
    let update_cap = config.update_channel_capacity.max(1);
    let (cmd_tx, cmd_rx) = mpsc::channel::<WorkerCommand>(cmd_cap);
    let (update_tx, update_rx) = mpsc::channel::<BridgeUpdate>(update_cap);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (done_tx, done_rx) = watch::channel(false);

    let actor = WorkerActor::new(state, config, cmd_rx, update_tx, shutdown_rx);
    tokio::spawn(async move {
        let _done_guard = ShutdownDoneGuard(done_tx);
        actor.run().await;
    });

    let handle = BridgeHandle {
        cmd_tx,
        shutdown: Arc::new(ShutdownController {
            shutdown_tx,
            done_rx,
        }),
    };
    Ok((handle, update_rx))
}

#[derive(Debug)]
struct ShutdownController {
    shutdown_tx: watch::Sender<bool>,
    done_rx: watch::Receiver<bool>,
}

struct ShutdownDoneGuard(watch::Sender<bool>);

impl Drop for ShutdownDoneGuard {
    fn drop(&mut self) {
        self.0.send_replace(true);
    }
}

/// Clonable, thread-safe UI-to-worker command handle for communicating with a running bridge worker.
#[derive(Clone, Debug)]
pub struct BridgeHandle {
    cmd_tx: mpsc::Sender<WorkerCommand>,
    shutdown: Arc<ShutdownController>,
}

impl BridgeHandle {
    /// Sends an RPC request to `machine`, correlates `(machine, request_id)` inside the worker,
    /// and resolves directly with the daemon's [`ResponseBody`] or a typed [`BridgeCallError`].
    ///
    /// Responses and disconnect failures for requests initiated via `call` resolve solely through
    /// the returned future without emitting redundant [`BridgeUpdate::RpcResponse`] or
    /// [`BridgeUpdate::RpcFailed`] notifications.
    pub async fn call(
        &self,
        machine: &MachineName,
        op: RequestOp,
    ) -> Result<ResponseBody, BridgeCallError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.send_command(WorkerCommand::Call {
            machine: machine.clone(),
            op,
            reply_tx,
        })
        .await?;
        reply_rx
            .await
            .unwrap_or(Err(BridgeCallError::WorkerStopped))
    }

    /// Sends an RPC request to `machine` and immediately returns its correlated [`RequestId`] once
    /// enqueued on the active outbound transport (or [`BridgeCallError::Disconnected`] if outbound
    /// dispatch fails).
    ///
    /// The daemon's reply arrives asynchronously on [`BridgeUpdate::RpcResponse`] (or
    /// [`BridgeUpdate::RpcFailed`] if the transport disconnects before the response arrives).
    pub async fn send_request(
        &self,
        machine: &MachineName,
        op: RequestOp,
    ) -> Result<RequestId, BridgeCallError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.send_command(WorkerCommand::SendRequest {
            machine: machine.clone(),
            op,
            reply_tx,
        })
        .await?;
        reply_rx
            .await
            .unwrap_or(Err(BridgeCallError::WorkerStopped))
    }

    /// Requests a single-flight `GetSnapshot` resynchronization on `machine`.
    ///
    /// Returns `Ok(true)` if a new `GetSnapshot` request was emitted, or `Ok(false)` if one was
    /// already in flight.
    pub async fn request_resync(&self, machine: &MachineName) -> Result<bool, BridgeCallError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.send_command(WorkerCommand::RequestResync {
            machine: machine.clone(),
            reply_tx,
        })
        .await?;
        reply_rx
            .await
            .unwrap_or(Err(BridgeCallError::WorkerStopped))
    }

    /// Validates and transmits a `0x03` binary terminal input frame for `tab_id` on `machine`.
    pub async fn send_terminal_input(
        &self,
        machine: &MachineName,
        tab_id: TabId,
        data: Vec<u8>,
    ) -> Result<(), BridgeCallError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.send_command(WorkerCommand::SendTerminalInput {
            machine: machine.clone(),
            tab_id,
            data,
            reply_tx,
        })
        .await?;
        reply_rx
            .await
            .unwrap_or(Err(BridgeCallError::WorkerStopped))
    }

    /// Advances the consumed byte watermark for an attached Terminal tab on `machine` and emits
    /// a prioritized `0x04` `TerminalAck` frame when `force_ack` is `true` or unacknowledged bytes
    /// reach [`crate::bridge::TERMINAL_ACK_THRESHOLD_BYTES`].
    ///
    /// Returns `Ok(true)` if a `0x04` frame was emitted, or `Ok(false)` otherwise.
    pub async fn record_terminal_consumed(
        &self,
        machine: &MachineName,
        tab_id: TabId,
        consumed_offset: u64,
        force_ack: bool,
    ) -> Result<bool, BridgeCallError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.send_command(WorkerCommand::RecordTerminalConsumed {
            machine: machine.clone(),
            tab_id,
            consumed_offset,
            force_ack,
            reply_tx,
        })
        .await?;
        reply_rx
            .await
            .unwrap_or(Err(BridgeCallError::WorkerStopped))
    }

    /// Returns a point-in-time [`BridgeViewSnapshot`] of all configured machines and their live
    /// replicas without locking shared state across the UI thread.
    pub async fn snapshot_view(&self) -> Result<BridgeViewSnapshot, BridgeCallError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.send_command(WorkerCommand::SnapshotView { reply_tx })
            .await?;
        reply_rx.await.map_err(|_| BridgeCallError::WorkerStopped)
    }

    /// Idempotently shuts down the bridge worker, aborting all per-machine dial, reader, and
    /// writer tasks, failing any in-flight [`Self::call`] futures with
    /// [`BridgeCallError::WorkerStopped`], and awaiting full task join before returning.
    pub async fn shutdown(&self) {
        self.shutdown.shutdown_tx.send_replace(true);
        let mut done_rx = self.shutdown.done_rx.clone();
        if done_rx.wait_for(|&done| done).await.is_err() {
            // `done_tx` dropped only once the worker task has exited.
        }
    }

    async fn send_command(&self, cmd: WorkerCommand) -> Result<(), BridgeCallError> {
        if *self.shutdown.shutdown_tx.borrow() {
            return Err(BridgeCallError::WorkerStopped);
        }
        self.cmd_tx
            .send(cmd)
            .await
            .map_err(|_| BridgeCallError::WorkerStopped)
    }
}

enum WorkerCommand {
    Call {
        machine: MachineName,
        op: RequestOp,
        reply_tx: oneshot::Sender<Result<ResponseBody, BridgeCallError>>,
    },
    SendRequest {
        machine: MachineName,
        op: RequestOp,
        reply_tx: oneshot::Sender<Result<RequestId, BridgeCallError>>,
    },
    RequestResync {
        machine: MachineName,
        reply_tx: oneshot::Sender<Result<bool, BridgeCallError>>,
    },
    SendTerminalInput {
        machine: MachineName,
        tab_id: TabId,
        data: Vec<u8>,
        reply_tx: oneshot::Sender<Result<(), BridgeCallError>>,
    },
    RecordTerminalConsumed {
        machine: MachineName,
        tab_id: TabId,
        consumed_offset: u64,
        force_ack: bool,
        reply_tx: oneshot::Sender<Result<bool, BridgeCallError>>,
    },
    SnapshotView {
        reply_tx: oneshot::Sender<BridgeViewSnapshot>,
    },
}

impl WorkerCommand {
    fn fail_worker_stopped(self) {
        match self {
            Self::Call { reply_tx, .. } => {
                send_reply(reply_tx, Err(BridgeCallError::WorkerStopped));
            },
            Self::SendRequest { reply_tx, .. } => {
                send_reply(reply_tx, Err(BridgeCallError::WorkerStopped));
            },
            Self::RequestResync { reply_tx, .. } => {
                send_reply(reply_tx, Err(BridgeCallError::WorkerStopped));
            },
            Self::SendTerminalInput { reply_tx, .. } => {
                send_reply(reply_tx, Err(BridgeCallError::WorkerStopped));
            },
            Self::RecordTerminalConsumed { reply_tx, .. } => {
                send_reply(reply_tx, Err(BridgeCallError::WorkerStopped));
            },
            Self::SnapshotView { reply_tx } => {
                drop(reply_tx);
            },
        }
    }
}

fn send_reply<T>(tx: oneshot::Sender<T>, value: T) {
    if tx.send(value).is_err() {
        tracing::debug!("bridge caller dropped oneshot reply receiver before response");
    }
}

enum ConnectedStream {
    Unix(UnixStream),
    Tcp(TcpStream),
}

enum TransportEvent {
    Connected {
        machine: MachineName,
        conn_id: u64,
        stream: ConnectedStream,
    },
    Frame {
        machine: MachineName,
        conn_id: u64,
        frame: ServerFrame,
    },
    Disconnected {
        machine: MachineName,
        conn_id: u64,
        reason: String,
    },
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct TerminalBufferUsage {
    frames: usize,
    bytes: usize,
}

enum ActiveTransport {
    Dialing {
        conn_id: u64,
        cancel_tx: watch::Sender<bool>,
    },
    Connected {
        conn_id: u64,
        control_tx: mpsc::Sender<Vec<u8>>,
        input_tx: mpsc::Sender<Vec<u8>>,
        cancel_tx: watch::Sender<bool>,
        handshake_deadline: Option<Instant>,
    },
}

impl ActiveTransport {
    const fn conn_id(&self) -> u64 {
        match self {
            Self::Dialing { conn_id, .. } | Self::Connected { conn_id, .. } => *conn_id,
        }
    }

    const fn handshake_deadline(&self) -> Option<Instant> {
        match self {
            Self::Connected {
                handshake_deadline, ..
            } => *handshake_deadline,
            Self::Dialing { .. } => None,
        }
    }

    fn cancel(&self) {
        match self {
            Self::Dialing { cancel_tx, .. } | Self::Connected { cancel_tx, .. } => {
                cancel_tx.send_replace(true);
            },
        }
    }
}

enum DispatchError {
    TerminalInputQueueFull { machine: MachineName },
    Disconnected { reason: String },
}

impl From<DispatchError> for BridgeCallError {
    fn from(err: DispatchError) -> Self {
        match err {
            DispatchError::TerminalInputQueueFull { machine } => {
                Self::TerminalInputQueueFull { machine }
            },
            DispatchError::Disconnected { reason } => Self::Disconnected { reason },
        }
    }
}

struct WorkerActor {
    state: ClientBridgeState,
    config: BridgeWorkerConfig,
    cmd_rx: mpsc::Receiver<WorkerCommand>,
    update_tx: mpsc::Sender<BridgeUpdate>,
    pending_rpc_updates: VecDeque<BridgeUpdate>,
    pending_terminal_updates: VecDeque<BridgeUpdate>,
    pending_terminal_usage: BTreeMap<MachineName, TerminalBufferUsage>,
    max_outstanding_send_requests: usize,
    max_pending_terminal_updates_per_machine: usize,
    max_pending_terminal_bytes_per_machine: usize,
    dropped_updates: u64,
    shutdown_rx: watch::Receiver<bool>,
    transport_tx: mpsc::Sender<TransportEvent>,
    transport_rx: mpsc::Receiver<TransportEvent>,
    transport_tasks: JoinSet<()>,
    active_transports: BTreeMap<MachineName, ActiveTransport>,
    next_conn_id: u64,
    in_flight_calls:
        HashMap<(MachineName, RequestId), oneshot::Sender<Result<ResponseBody, BridgeCallError>>>,
    in_flight_send_requests: HashSet<(MachineName, RequestId)>,
}

impl WorkerActor {
    fn new(
        state: ClientBridgeState,
        config: BridgeWorkerConfig,
        cmd_rx: mpsc::Receiver<WorkerCommand>,
        update_tx: mpsc::Sender<BridgeUpdate>,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Self {
        let max_outstanding_send_requests = config.max_outstanding_send_requests.max(1);
        let max_pending_terminal_updates_per_machine =
            config.max_pending_terminal_updates_per_machine.max(1);
        let max_pending_terminal_bytes_per_machine =
            config.max_pending_terminal_bytes_per_machine.max(1);
        let (transport_tx, transport_rx) =
            mpsc::channel::<TransportEvent>(INTERNAL_TRANSPORT_EVENT_CAPACITY);
        Self {
            state,
            config,
            cmd_rx,
            update_tx,
            pending_rpc_updates: VecDeque::new(),
            pending_terminal_updates: VecDeque::new(),
            pending_terminal_usage: BTreeMap::new(),
            max_outstanding_send_requests,
            max_pending_terminal_updates_per_machine,
            max_pending_terminal_bytes_per_machine,
            dropped_updates: 0,
            shutdown_rx,
            transport_tx,
            transport_rx,
            transport_tasks: JoinSet::new(),
            active_transports: BTreeMap::new(),
            next_conn_id: 1,
            in_flight_calls: HashMap::new(),
            in_flight_send_requests: HashSet::new(),
        }
    }

    async fn run(mut self) {
        for action in self.state.initial_connect_actions() {
            self.dispatch_action(action);
        }

        loop {
            if *self.shutdown_rx.borrow() {
                break;
            }

            self.dispatch_due_timers();

            let next_timer = self.next_timer_deadline();
            let has_pending_delivery = !self.pending_rpc_updates.is_empty()
                || !self.pending_terminal_updates.is_empty()
                || self.dropped_updates > 0;

            tokio::select! {
                biased;
                () = wait_cancelled(&mut self.shutdown_rx) => {
                    tracing::debug!("bridge worker received shutdown signal");
                    break;
                }
                () = sleep_until_optional_instant(next_timer) => {
                    self.dispatch_due_timers();
                }
                permit = self.update_tx.clone().reserve_owned(), if has_pending_delivery => {
                    match permit {
                        Ok(permit) => {
                            if let Some(next) = self.pending_rpc_updates.pop_front() {
                                drop(permit.send(next));
                                self.notify_on_update();
                            } else if let Some(next) = self.pop_pending_terminal_update() {
                                drop(permit.send(next));
                                self.notify_on_update();
                            } else if self.dropped_updates > 0 {
                                let dropped_count = core::mem::take(&mut self.dropped_updates);
                                drop(permit.send(BridgeUpdate::Lagged { dropped_count }));
                                self.notify_on_update();
                            }
                        },
                        Err(_) => {
                            self.clear_pending_updates();
                        },
                    }
                }
                Some(join_res) = self.transport_tasks.join_next(), if !self.transport_tasks.is_empty() => {
                    if let Err(err) = join_res
                        && !err.is_cancelled()
                    {
                        tracing::warn!(%err, "bridge transport task terminated abnormally");
                    }
                }
                Some(transport_evt) = self.transport_rx.recv() => {
                    self.handle_transport_event(transport_evt);
                }
                maybe_cmd = self.cmd_rx.recv() => {
                    let Some(cmd) = maybe_cmd else {
                        tracing::debug!("all BridgeHandle clones dropped; stopping bridge worker");
                        break;
                    };
                    self.handle_command(cmd);
                }
            }
        }

        self.shutdown_cleanup().await;
    }

    async fn shutdown_cleanup(mut self) {
        self.clear_pending_updates();
        self.in_flight_send_requests.clear();

        for (_, transport) in core::mem::take(&mut self.active_transports) {
            transport.cancel();
        }
        self.transport_tasks.abort_all();

        for (_, reply_tx) in self.in_flight_calls.drain() {
            send_reply(reply_tx, Err(BridgeCallError::WorkerStopped));
        }

        self.cmd_rx.close();
        while let Some(cmd) = self.cmd_rx.recv().await {
            cmd.fail_worker_stopped();
        }

        while let Some(join_res) = self.transport_tasks.join_next().await {
            if let Err(err) = join_res
                && !err.is_cancelled()
            {
                tracing::debug!(%err, "bridge transport task finished with error during shutdown");
            }
        }
        tracing::debug!("bridge worker shutdown complete");
    }

    fn next_timer_deadline(&self) -> Option<Instant> {
        let handshake_min = self
            .active_transports
            .values()
            .filter_map(ActiveTransport::handshake_deadline)
            .min();
        match (self.state.next_retry_deadline(), handshake_min) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        }
    }

    fn dispatch_due_timers(&mut self) {
        self.dispatch_due_handshake_timeouts();
        self.dispatch_due_retries();
    }

    fn dispatch_due_handshake_timeouts(&mut self) {
        let now = Instant::now();
        let expired: Vec<(MachineName, u64)> = self
            .active_transports
            .iter()
            .filter_map(|(machine, active)| match active {
                ActiveTransport::Connected {
                    conn_id,
                    handshake_deadline: Some(deadline),
                    ..
                } if *deadline <= now => Some((machine.clone(), *conn_id)),
                _ => None,
            })
            .collect();

        let timeout_ms = self.config.handshake_timeout.as_millis();
        for (machine, conn_id) in expired {
            if !self.is_current_connection(&machine, conn_id)
                || self.state.is_machine_online(&machine)
            {
                continue;
            }
            let reason = format!(
                "initial daemon handshake (Hello + GetSnapshot) timed out after {timeout_ms} ms"
            );
            tracing::warn!(
                machine = machine.as_str(),
                conn_id,
                timeout_ms,
                "daemon handshake timed out; closing connection"
            );
            self.teardown_transport(&machine);
            if let Ok(transition) =
                self.state
                    .on_transport_disconnected(&machine, &reason, Instant::now())
            {
                self.apply_transition(transition);
            }
        }
    }

    fn dispatch_due_retries(&mut self) {
        while let Some(deadline) = self.state.next_retry_deadline() {
            let now = Instant::now();
            if deadline > now {
                break;
            }
            let actions = self.state.poll_retries(now);
            if actions.is_empty() {
                break;
            }
            for action in actions {
                self.dispatch_action(action);
            }
        }
    }

    fn handle_command(&mut self, cmd: WorkerCommand) {
        match cmd {
            WorkerCommand::Call {
                machine,
                op,
                reply_tx,
            } => match self.state.send_request(&machine, op) {
                Ok((request_id, action)) => {
                    self.in_flight_calls.insert((machine, request_id), reply_tx);
                    // If dispatch fails, `dispatch_action` transitions the machine offline and
                    // `apply_transition` resolves `reply_tx` with `BridgeCallError::Disconnected`.
                    self.dispatch_action(action);
                },
                Err(err) => {
                    send_reply(reply_tx, Err(BridgeCallError::Bridge(err)));
                },
            },
            WorkerCommand::SendRequest {
                machine,
                op,
                reply_tx,
            } => {
                let _ = self.flush_pending_updates();
                if self.in_flight_send_requests.len() + self.pending_rpc_updates.len()
                    >= self.max_outstanding_send_requests
                {
                    send_reply(reply_tx, Err(BridgeCallError::SendRequestQueueFull));
                    return;
                }
                match self.state.send_request(&machine, op) {
                    Ok((request_id, action)) => {
                        let outcome = match self.dispatch_action_checked(action) {
                            Ok(()) => {
                                self.in_flight_send_requests.insert((machine, request_id));
                                Ok(request_id)
                            },
                            Err(err) => Err(BridgeCallError::from(err)),
                        };
                        send_reply(reply_tx, outcome);
                    },
                    Err(err) => {
                        send_reply(reply_tx, Err(BridgeCallError::Bridge(err)));
                    },
                }
            },
            WorkerCommand::RequestResync { machine, reply_tx } => {
                match self.state.request_resync(&machine) {
                    Ok(Some(action)) => {
                        let outcome = match self.dispatch_action_checked(action) {
                            Ok(()) => Ok(true),
                            Err(err) => Err(BridgeCallError::from(err)),
                        };
                        send_reply(reply_tx, outcome);
                    },
                    Ok(None) => {
                        send_reply(reply_tx, Ok(false));
                    },
                    Err(err) => {
                        send_reply(reply_tx, Err(BridgeCallError::Bridge(err)));
                    },
                }
            },
            WorkerCommand::SendTerminalInput {
                machine,
                tab_id,
                data,
                reply_tx,
            } => match self.state.send_terminal_input(&machine, tab_id, &data) {
                Ok(action) => {
                    let outcome = match self.dispatch_action_checked(action) {
                        Ok(()) => Ok(()),
                        Err(err) => Err(BridgeCallError::from(err)),
                    };
                    send_reply(reply_tx, outcome);
                },
                Err(err) => {
                    send_reply(reply_tx, Err(BridgeCallError::Bridge(err)));
                },
            },
            WorkerCommand::RecordTerminalConsumed {
                machine,
                tab_id,
                consumed_offset,
                force_ack,
                reply_tx,
            } => match self.state.record_terminal_consumed(
                &machine,
                tab_id,
                consumed_offset,
                force_ack,
            ) {
                Ok(Some(action)) => {
                    let outcome = match self.dispatch_action_checked(action) {
                        Ok(()) => Ok(true),
                        Err(err) => Err(BridgeCallError::from(err)),
                    };
                    send_reply(reply_tx, outcome);
                },
                Ok(None) => {
                    send_reply(reply_tx, Ok(false));
                },
                Err(err) => {
                    send_reply(reply_tx, Err(BridgeCallError::Bridge(err)));
                },
            },
            WorkerCommand::SnapshotView { reply_tx } => {
                send_reply(reply_tx, BridgeViewSnapshot::from_bridge_state(&self.state));
            },
        }
    }

    fn handle_transport_event(&mut self, event: TransportEvent) {
        match event {
            TransportEvent::Connected {
                machine,
                conn_id,
                stream,
            } => {
                let is_matching_dial = matches!(
                    self.active_transports.get(&machine),
                    Some(ActiveTransport::Dialing { conn_id: active_id, .. }) if *active_id == conn_id
                );
                if !is_matching_dial {
                    tracing::debug!(
                        machine = machine.as_str(),
                        conn_id,
                        "ignoring stale transport-connected event"
                    );
                    drop(stream);
                    return;
                }

                self.install_connected_stream(&machine, conn_id, stream);
                tracing::debug!(
                    machine = machine.as_str(),
                    conn_id,
                    "daemon transport connected"
                );

                match self.state.on_transport_connected(&machine) {
                    Ok(transition) => self.apply_transition(transition),
                    Err(err) => {
                        tracing::warn!(
                            machine = machine.as_str(),
                            conn_id,
                            %err,
                            "bridge state rejected transport-connected event; tearing down stream"
                        );
                        self.teardown_transport(&machine);
                    },
                }
            },
            TransportEvent::Frame {
                machine,
                conn_id,
                frame,
            } => {
                if !self.is_current_connection(&machine, conn_id) {
                    return;
                }
                match self.state.on_server_frame(&machine, frame, Instant::now()) {
                    Ok(transition) => self.apply_transition(transition),
                    Err(err) => {
                        tracing::warn!(
                            machine = machine.as_str(),
                            conn_id,
                            %err,
                            "bridge state rejected inbound server frame"
                        );
                    },
                }
            },
            TransportEvent::Disconnected {
                machine,
                conn_id,
                reason,
            } => {
                if !self.is_current_connection(&machine, conn_id) {
                    tracing::debug!(
                        machine = machine.as_str(),
                        conn_id,
                        "ignoring stale transport-disconnected event"
                    );
                    return;
                }
                self.teardown_transport(&machine);
                if let Ok(transition) =
                    self.state
                        .on_transport_disconnected(&machine, &reason, Instant::now())
                {
                    self.apply_transition(transition);
                }
            },
        }
    }

    fn install_connected_stream(
        &mut self,
        machine: &MachineName,
        conn_id: u64,
        stream: ConnectedStream,
    ) {
        let control_cap = self.config.control_outbound_capacity.max(1);
        let input_cap = self.config.terminal_input_outbound_capacity.max(1);
        let (control_tx, control_rx) = mpsc::channel::<Vec<u8>>(control_cap);
        let (input_tx, input_rx) = mpsc::channel::<Vec<u8>>(input_cap);
        let (cancel_tx, cancel_rx) = watch::channel(false);

        match stream {
            ConnectedStream::Unix(unix) => {
                let (reader, writer) = unix.into_split();
                self.spawn_io_tasks(
                    machine.clone(),
                    conn_id,
                    reader,
                    writer,
                    control_rx,
                    input_rx,
                    cancel_rx,
                );
            },
            ConnectedStream::Tcp(tcp) => {
                let (reader, writer) = tcp.into_split();
                self.spawn_io_tasks(
                    machine.clone(),
                    conn_id,
                    reader,
                    writer,
                    control_rx,
                    input_rx,
                    cancel_rx,
                );
            },
        }

        let handshake_deadline = Instant::now().checked_add(self.config.handshake_timeout);
        if let Some(prev) =
            self.active_transports
                .insert(machine.clone(), ActiveTransport::Connected {
                    conn_id,
                    control_tx,
                    input_tx,
                    cancel_tx,
                    handshake_deadline,
                })
        {
            prev.cancel();
        }
    }

    fn spawn_io_tasks<R, W>(
        &mut self,
        machine: MachineName,
        conn_id: u64,
        reader: R,
        writer: W,
        control_rx: mpsc::Receiver<Vec<u8>>,
        input_rx: mpsc::Receiver<Vec<u8>>,
        cancel_rx: watch::Receiver<bool>,
    ) where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        self.transport_tasks.spawn(run_transport_reader(
            machine.clone(),
            conn_id,
            reader,
            self.transport_tx.clone(),
            cancel_rx.clone(),
        ));
        self.transport_tasks.spawn(run_transport_writer(
            machine,
            conn_id,
            writer,
            control_rx,
            input_rx,
            self.transport_tx.clone(),
            cancel_rx,
        ));
    }

    fn apply_transition(&mut self, transition: BridgeTransition) {
        for event in transition.events {
            self.handle_bridge_event(event);
        }
        for action in transition.actions {
            self.dispatch_action(action);
        }
    }

    fn handle_bridge_event(&mut self, bridge_event: BridgeEvent) {
        let machine = bridge_event.machine;
        match bridge_event.event {
            MachineEvent::BecameOnline {
                hello,
                seq,
                reboot_detected,
            } => {
                if let Some(ActiveTransport::Connected {
                    handshake_deadline, ..
                }) = self.active_transports.get_mut(&machine)
                {
                    *handshake_deadline = None;
                }
                let snapshot = self
                    .state
                    .machine_snapshot(&machine)
                    .map(|sequenced| sequenced.snapshot().clone())
                    .unwrap_or_default();
                tracing::debug!(
                    machine = machine.as_str(),
                    server_machine = hello.server_machine_name.as_str(),
                    seq = seq.get(),
                    reboot_detected,
                    "daemon connection online"
                );
                self.emit_update(BridgeUpdate::BecameOnline {
                    machine,
                    hello,
                    seq,
                    snapshot,
                    reboot_detected,
                });
            },
            MachineEvent::SnapshotResynced { seq } => {
                let snapshot = self
                    .state
                    .machine_snapshot(&machine)
                    .map(|sequenced| sequenced.snapshot().clone())
                    .unwrap_or_default();
                tracing::debug!(
                    machine = machine.as_str(),
                    seq = seq.get(),
                    "daemon snapshot resynchronized"
                );
                self.emit_update(BridgeUpdate::SnapshotResynced {
                    machine,
                    seq,
                    snapshot,
                });
            },
            MachineEvent::DaemonEventApplied { seq, event } => {
                self.emit_update(BridgeUpdate::DaemonEventApplied {
                    machine,
                    seq,
                    event,
                });
            },
            MachineEvent::ResyncRequested {
                expected_seq,
                received_seq,
                reason,
            } => {
                tracing::warn!(
                    machine = machine.as_str(),
                    expected_seq = expected_seq.map(SeqNo::get),
                    received_seq = received_seq.get(),
                    %reason,
                    "requesting daemon snapshot resynchronization"
                );
                self.emit_update(BridgeUpdate::ResyncRequested {
                    machine,
                    expected_seq,
                    received_seq,
                    reason,
                });
            },
            MachineEvent::WentOffline {
                attempt,
                next_retry_at,
                reason,
            } => {
                tracing::warn!(
                    machine = machine.as_str(),
                    attempt,
                    %reason,
                    "daemon connection offline; scheduling reconnect"
                );
                self.emit_update(BridgeUpdate::WentOffline {
                    machine,
                    attempt,
                    next_retry_at,
                    reason,
                });
            },
            MachineEvent::RpcResponse { request_id, result } => {
                if let Some(reply_tx) = self.in_flight_calls.remove(&(machine.clone(), request_id))
                {
                    send_reply(reply_tx, result.map_err(BridgeCallError::Rpc));
                } else if self
                    .in_flight_send_requests
                    .remove(&(machine.clone(), request_id))
                {
                    self.emit_update(BridgeUpdate::RpcResponse {
                        machine,
                        request_id,
                        result,
                    });
                }
            },
            MachineEvent::RpcFailed { request_id, error } => {
                if let Some(reply_tx) = self.in_flight_calls.remove(&(machine.clone(), request_id))
                {
                    let BridgeRpcError::Disconnected { reason } = error;
                    send_reply(reply_tx, Err(BridgeCallError::Disconnected { reason }));
                } else if self
                    .in_flight_send_requests
                    .remove(&(machine.clone(), request_id))
                {
                    self.emit_update(BridgeUpdate::RpcFailed {
                        machine,
                        request_id,
                        error,
                    });
                }
            },
            MachineEvent::UnexpectedRpcResponse { request_id } => {
                tracing::debug!(
                    machine = machine.as_str(),
                    request_id = request_id.get(),
                    "received RPC response for unknown request id"
                );
                self.emit_update(BridgeUpdate::UnexpectedRpcResponse {
                    machine,
                    request_id,
                });
            },
            MachineEvent::TerminalOutput {
                tab_id,
                stream_offset,
                data,
                gap_detected,
            } => {
                self.emit_update(BridgeUpdate::TerminalOutput {
                    machine,
                    tab_id,
                    stream_offset,
                    data,
                    gap_detected,
                });
            },
        }
    }

    fn dispatch_action(&mut self, bridge_action: BridgeAction) {
        match self.dispatch_action_checked(bridge_action) {
            Ok(()) => {},
            Err(DispatchError::Disconnected { reason }) => {
                tracing::debug!(%reason, "outbound action failed and triggered disconnect");
            },
            Err(DispatchError::TerminalInputQueueFull { machine }) => {
                tracing::debug!(
                    machine = machine.as_str(),
                    "outbound terminal input queue full"
                );
            },
        }
    }

    fn dispatch_action_checked(
        &mut self,
        bridge_action: BridgeAction,
    ) -> Result<(), DispatchError> {
        let machine = bridge_action.machine;
        match bridge_action.action {
            MachineAction::Connect { endpoint } => {
                self.teardown_transport(&machine);
                let conn_id = self.allocate_conn_id();
                let (cancel_tx, cancel_rx) = watch::channel(false);
                self.active_transports
                    .insert(machine.clone(), ActiveTransport::Dialing {
                        conn_id,
                        cancel_tx,
                    });
                tracing::debug!(
                    machine = machine.as_str(),
                    conn_id,
                    %endpoint,
                    "dialing daemon endpoint"
                );
                self.transport_tasks.spawn(run_dial_task(
                    machine,
                    conn_id,
                    endpoint,
                    self.config.dial_timeout,
                    self.transport_tx.clone(),
                    cancel_rx,
                ));
                Ok(())
            },
            MachineAction::Disconnect => {
                self.teardown_transport(&machine);
                Ok(())
            },
            MachineAction::SendFrame(frame) => {
                let encoded = match frame.encode_to_vec() {
                    Ok(bytes) => bytes,
                    Err(err) => {
                        let reason = format!("failed to encode outbound client frame: {err}");
                        self.disconnect_after_send_error(&machine, &reason);
                        return Err(DispatchError::Disconnected { reason });
                    },
                };

                let send_result = match self.active_transports.get(&machine) {
                    Some(ActiveTransport::Connected {
                        control_tx,
                        input_tx,
                        ..
                    }) => match frame {
                        ClientFrame::Control(_) | ClientFrame::TerminalAck { .. } => control_tx
                            .try_send(encoded)
                            .map_err(|err| format!("outbound control channel unavailable: {err}")),
                        ClientFrame::TerminalInput { .. } => match input_tx.try_send(encoded) {
                            Ok(()) => Ok(()),
                            Err(mpsc::error::TrySendError::Full(_)) => {
                                return Err(DispatchError::TerminalInputQueueFull { machine });
                            },
                            Err(mpsc::error::TrySendError::Closed(_)) => {
                                Err("outbound terminal input channel closed".to_owned())
                            },
                        },
                    },
                    Some(ActiveTransport::Dialing { .. }) | None => {
                        Err("no active connected transport for outbound frame".to_owned())
                    },
                };

                if let Err(reason) = send_result {
                    self.disconnect_after_send_error(&machine, &reason);
                    return Err(DispatchError::Disconnected { reason });
                }
                Ok(())
            },
        }
    }

    fn disconnect_after_send_error(&mut self, machine: &MachineName, reason: &str) {
        self.teardown_transport(machine);
        if let Ok(transition) =
            self.state
                .on_transport_disconnected(machine, reason, Instant::now())
        {
            self.apply_transition(transition);
        }
    }

    fn teardown_transport(&mut self, machine: &MachineName) {
        if let Some(active) = self.active_transports.remove(machine) {
            active.cancel();
        }
    }

    fn is_current_connection(&self, machine: &MachineName, conn_id: u64) -> bool {
        self.active_transports
            .get(machine)
            .is_some_and(|active| active.conn_id() == conn_id)
    }

    fn allocate_conn_id(&mut self) -> u64 {
        let id = self.next_conn_id;
        self.next_conn_id = self.next_conn_id.wrapping_add(1);
        if self.next_conn_id == 0 {
            self.next_conn_id = 1;
        }
        id
    }

    fn notify_on_update(&self) {
        if let Some(callback) = &self.config.on_update {
            callback();
        }
    }

    fn record_dropped_update(&mut self) {
        if self.dropped_updates == 0 {
            self.dropped_updates = 1;
            tracing::warn!(
                "bridge update channel full; dropping snapshot-restorable updates and scheduling Lagged notification"
            );
            self.notify_on_update();
        } else {
            self.dropped_updates = self.dropped_updates.saturating_add(1);
        }
    }

    fn clear_pending_updates(&mut self) {
        self.pending_rpc_updates.clear();
        self.pending_terminal_updates.clear();
        self.pending_terminal_usage.clear();
        self.dropped_updates = 0;
    }

    fn increment_terminal_usage(&mut self, update: &BridgeUpdate) {
        if let BridgeUpdate::TerminalOutput { machine, data, .. } = update {
            let usage = self
                .pending_terminal_usage
                .entry(machine.clone())
                .or_default();
            usage.frames = usage.frames.saturating_add(1);
            usage.bytes = usage.bytes.saturating_add(data.len());
        }
    }

    fn decrement_terminal_usage(&mut self, update: &BridgeUpdate) {
        if let BridgeUpdate::TerminalOutput { machine, data, .. } = update
            && let Some(usage) = self.pending_terminal_usage.get_mut(machine)
        {
            usage.frames = usage.frames.saturating_sub(1);
            usage.bytes = usage.bytes.saturating_sub(data.len());
            if usage.frames == 0 {
                self.pending_terminal_usage.remove(machine);
            }
        }
    }

    fn pop_pending_terminal_update(&mut self) -> Option<BridgeUpdate> {
        let item = self.pending_terminal_updates.pop_front()?;
        self.decrement_terminal_usage(&item);
        Some(item)
    }

    fn push_front_pending_terminal_update(&mut self, update: BridgeUpdate) {
        self.increment_terminal_usage(&update);
        self.pending_terminal_updates.push_front(update);
    }

    fn push_pending_terminal_update(&mut self, update: BridgeUpdate) {
        let BridgeUpdate::TerminalOutput {
            ref machine,
            tab_id,
            stream_offset,
            ref data,
            gap_detected,
        } = update
        else {
            return;
        };
        let current = self
            .pending_terminal_usage
            .get(machine)
            .copied()
            .unwrap_or_default();
        let next_bytes = current.bytes.saturating_add(data.len());

        // Coalesce contiguous live output chunks for the same `(machine, tab_id)` so valid small
        // PTY chunks within `atcd`'s 256-KiB byte flow-control window never trip the per-machine
        // frame-count ceiling. Non-contiguous `gap_detected` frames start a fresh entry to
        // preserve the gap marker and post-gap `stream_offset`.
        if !gap_detected
            && next_bytes <= self.max_pending_terminal_bytes_per_machine
            && let Some(BridgeUpdate::TerminalOutput {
                stream_offset: existing_offset,
                data: existing_data,
                ..
            }) = self
                .pending_terminal_updates
                .iter_mut()
                .rev()
                .find(|entry| {
                    matches!(
                        entry,
                        BridgeUpdate::TerminalOutput {
                            machine: m,
                            tab_id: t,
                            ..
                        } if m == machine && *t == tab_id
                    )
                })
            && existing_offset.checked_add(existing_data.len() as u64) == Some(stream_offset)
        {
            existing_data.extend_from_slice(data);
            if let Some(usage) = self.pending_terminal_usage.get_mut(machine) {
                usage.bytes = next_bytes;
            }
            self.notify_on_update();
            return;
        }

        let next_frames = current.frames.saturating_add(1);
        if next_frames > self.max_pending_terminal_updates_per_machine
            || next_bytes > self.max_pending_terminal_bytes_per_machine
        {
            let offending_machine = machine.clone();
            let reason = format!(
                "pending terminal output buffer exceeded per-machine limit ({next_frames} frames / {next_bytes} bytes > {} frames / {} bytes)",
                self.max_pending_terminal_updates_per_machine,
                self.max_pending_terminal_bytes_per_machine
            );
            tracing::warn!(
                machine = offending_machine.as_str(),
                next_frames,
                next_bytes,
                max_frames = self.max_pending_terminal_updates_per_machine,
                max_bytes = self.max_pending_terminal_bytes_per_machine,
                "disconnecting machine after runaway terminal output exceeded per-machine buffer budget"
            );
            self.disconnect_after_send_error(&offending_machine, &reason);
            return;
        }

        self.pending_terminal_usage
            .insert(machine.clone(), TerminalBufferUsage {
                frames: next_frames,
                bytes: next_bytes,
            });
        self.pending_terminal_updates.push_back(update);
        self.notify_on_update();
    }

    fn flush_pending_updates(&mut self) -> bool {
        while let Some(front) = self.pending_rpc_updates.pop_front() {
            match self.update_tx.try_send(front) {
                Ok(()) => {
                    self.notify_on_update();
                },
                Err(mpsc::error::TrySendError::Full(item)) => {
                    self.pending_rpc_updates.push_front(item);
                    return false;
                },
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    self.clear_pending_updates();
                    return false;
                },
            }
        }

        while let Some(front) = self.pop_pending_terminal_update() {
            match self.update_tx.try_send(front) {
                Ok(()) => {
                    self.notify_on_update();
                },
                Err(mpsc::error::TrySendError::Full(item)) => {
                    self.push_front_pending_terminal_update(item);
                    return false;
                },
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    self.clear_pending_updates();
                    return false;
                },
            }
        }

        if self.dropped_updates > 0 {
            match self.update_tx.try_send(BridgeUpdate::Lagged {
                dropped_count: self.dropped_updates,
            }) {
                Ok(()) => {
                    self.dropped_updates = 0;
                    self.notify_on_update();
                },
                Err(mpsc::error::TrySendError::Full(_)) => {
                    return false;
                },
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    self.clear_pending_updates();
                    return false;
                },
            }
        }

        true
    }

    fn buffer_or_drop_update(&mut self, class: UpdateDeliveryClass, update: BridgeUpdate) {
        match class {
            UpdateDeliveryClass::RpcReliable => {
                self.pending_rpc_updates.push_back(update);
                self.notify_on_update();
            },
            UpdateDeliveryClass::TerminalReliable => {
                self.push_pending_terminal_update(update);
            },
            UpdateDeliveryClass::SnapshotRestorable => {
                self.record_dropped_update();
            },
        }
    }

    fn emit_update(&mut self, update: BridgeUpdate) {
        let class = update.delivery_class();
        let flushed = self.flush_pending_updates();
        if self.update_tx.is_closed() {
            return;
        }

        if flushed {
            match self.update_tx.try_send(update) {
                Ok(()) => {
                    self.notify_on_update();
                },
                Err(mpsc::error::TrySendError::Full(item)) => {
                    self.buffer_or_drop_update(class, item);
                },
                Err(mpsc::error::TrySendError::Closed(_)) => {},
            }
        } else {
            self.buffer_or_drop_update(class, update);
        }
    }
}

async fn run_dial_task(
    machine: MachineName,
    conn_id: u64,
    endpoint: MachineEndpoint,
    dial_timeout: Duration,
    transport_tx: mpsc::Sender<TransportEvent>,
    mut cancel_rx: watch::Receiver<bool>,
) {
    if *cancel_rx.borrow() {
        return;
    }

    let dial_result = tokio::select! {
        biased;
        () = wait_cancelled(&mut cancel_rx) => return,
        res = dial_endpoint(&endpoint, dial_timeout) => res,
    };

    let event = match dial_result {
        Ok(stream) => TransportEvent::Connected {
            machine,
            conn_id,
            stream,
        },
        Err(reason) => TransportEvent::Disconnected {
            machine,
            conn_id,
            reason,
        },
    };
    let _ = send_transport_or_cancel(&transport_tx, &mut cancel_rx, event).await;
}

async fn dial_endpoint(
    endpoint: &MachineEndpoint,
    dial_timeout: Duration,
) -> Result<ConnectedStream, String> {
    match endpoint {
        MachineEndpoint::Unix(path) => {
            let connect_res =
                tokio::time::timeout(dial_timeout, UnixStream::connect(path.as_path())).await;
            match connect_res {
                Ok(Ok(stream)) => Ok(ConnectedStream::Unix(stream)),
                Ok(Err(err)) => Err(format!("Unix socket connect failed: {err}")),
                Err(_) => Err(format!(
                    "Unix socket connect timed out after {} ms",
                    dial_timeout.as_millis()
                )),
            }
        },
        MachineEndpoint::Tcp(tcp) => {
            let port = tcp.port().get();
            let connect_res = match tcp.host() {
                TcpHost::Ip(ip) => {
                    let addr = SocketAddr::new(*ip, port);
                    tokio::time::timeout(dial_timeout, TcpStream::connect(addr)).await
                },
                TcpHost::Hostname(host) => {
                    tokio::time::timeout(dial_timeout, TcpStream::connect((host.as_str(), port)))
                        .await
                },
            };
            match connect_res {
                Ok(Ok(stream)) => {
                    stream
                        .set_nodelay(true)
                        .map_err(|err| format!("failed to enable TCP_NODELAY: {err}"))?;
                    Ok(ConnectedStream::Tcp(stream))
                },
                Ok(Err(err)) => Err(format!("TCP connect failed: {err}")),
                Err(_) => Err(format!(
                    "TCP connect timed out after {} ms",
                    dial_timeout.as_millis()
                )),
            }
        },
    }
}

async fn run_transport_reader<R>(
    machine: MachineName,
    conn_id: u64,
    mut reader: R,
    transport_tx: mpsc::Sender<TransportEvent>,
    mut cancel_rx: watch::Receiver<bool>,
) where
    R: AsyncRead + Unpin,
{
    let mut decoder = FrameDecoder::new();
    let mut scratch = vec![0_u8; READER_SCRATCH_BUFFER_LEN];

    loop {
        if *cancel_rx.borrow() {
            return;
        }

        let read_res = tokio::select! {
            biased;
            () = wait_cancelled(&mut cancel_rx) => return,
            res = reader.read(&mut scratch) => res,
        };

        match read_res {
            Ok(0) => {
                let reason = if decoder.buffered_len() > 0 {
                    format!(
                        "peer closed stream mid-frame with {} trailing byte(s)",
                        decoder.buffered_len()
                    )
                } else {
                    "peer closed connection (EOF)".to_owned()
                };
                let _ = send_transport_or_cancel(
                    &transport_tx,
                    &mut cancel_rx,
                    TransportEvent::Disconnected {
                        machine,
                        conn_id,
                        reason,
                    },
                )
                .await;
                return;
            },
            Ok(n) => {
                decoder.extend_from_slice(&scratch[..n]);
                loop {
                    match decoder.decode_server_frame() {
                        Ok(Some(frame)) => {
                            let sent = send_transport_or_cancel(
                                &transport_tx,
                                &mut cancel_rx,
                                TransportEvent::Frame {
                                    machine: machine.clone(),
                                    conn_id,
                                    frame,
                                },
                            )
                            .await;
                            if !sent {
                                return;
                            }
                        },
                        Ok(None) => break,
                        Err(err) => {
                            let _ = send_transport_or_cancel(
                                &transport_tx,
                                &mut cancel_rx,
                                TransportEvent::Disconnected {
                                    machine,
                                    conn_id,
                                    reason: format!("protocol frame error: {err}"),
                                },
                            )
                            .await;
                            return;
                        },
                    }
                }
            },
            Err(err) => {
                let _ = send_transport_or_cancel(
                    &transport_tx,
                    &mut cancel_rx,
                    TransportEvent::Disconnected {
                        machine,
                        conn_id,
                        reason: format!("socket read error: {err}"),
                    },
                )
                .await;
                return;
            },
        }
    }
}

async fn run_transport_writer<W>(
    machine: MachineName,
    conn_id: u64,
    mut writer: W,
    mut control_rx: mpsc::Receiver<Vec<u8>>,
    mut input_rx: mpsc::Receiver<Vec<u8>>,
    transport_tx: mpsc::Sender<TransportEvent>,
    mut cancel_rx: watch::Receiver<bool>,
) where
    W: AsyncWrite + Unpin,
{
    let mut input_closed = false;

    loop {
        if *cancel_rx.borrow() {
            return;
        }

        let next_bytes = tokio::select! {
            biased;
            () = wait_cancelled(&mut cancel_rx) => return,
            ctrl = control_rx.recv() => {
                match ctrl {
                    Some(bytes) => bytes,
                    None => return,
                }
            }
            inp = input_rx.recv(), if !input_closed => {
                match inp {
                    Some(bytes) => bytes,
                    None => {
                        input_closed = true;
                        continue;
                    }
                }
            }
        };

        let write_res = tokio::select! {
            biased;
            () = wait_cancelled(&mut cancel_rx) => return,
            res = writer.write_all(&next_bytes) => res,
        };
        if let Err(err) = write_res {
            let _ = send_transport_or_cancel(
                &transport_tx,
                &mut cancel_rx,
                TransportEvent::Disconnected {
                    machine,
                    conn_id,
                    reason: format!("socket write error: {err}"),
                },
            )
            .await;
            return;
        }
    }
}

async fn send_transport_or_cancel<T>(
    transport_tx: &mpsc::Sender<T>,
    cancel_rx: &mut watch::Receiver<bool>,
    event: T,
) -> bool {
    tokio::select! {
        biased;
        () = wait_cancelled(cancel_rx) => false,
        res = transport_tx.send(event) => res.is_ok(),
    }
}

async fn wait_cancelled(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    loop {
        match rx.changed().await {
            Ok(()) if *rx.borrow() => return,
            Ok(()) => continue,
            Err(_) => return,
        }
    }
}

async fn sleep_until_optional_instant(deadline: Option<Instant>) {
    let Some(at) = deadline else {
        core::future::pending::<()>().await;
        return;
    };
    loop {
        let Some(remaining) = at.checked_duration_since(Instant::now()) else {
            return;
        };
        if remaining.is_zero() {
            return;
        }
        tokio::time::sleep(remaining).await;
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        atc_protocol::{
            BootId, ClientControl, PROTOCOL_VERSION, ServerControl, encode_client_control,
            encode_terminal_ack, encode_terminal_input,
        },
        std::sync::atomic::{AtomicUsize, Ordering},
        tokio::net::TcpListener,
    };

    #[tokio::test]
    async fn spawn_rejects_duplicate_machine_names_synchronously()
    -> Result<(), Box<dyn core::error::Error>> {
        let machines = vec![
            MachineConfig {
                name: MachineName::try_new("dup")?,
                endpoint: MachineEndpoint::parse("unix:///tmp/atc-dup-a.sock")?,
            },
            MachineConfig {
                name: MachineName::try_new("dup")?,
                endpoint: MachineEndpoint::parse("unix:///tmp/atc-dup-b.sock")?,
            },
        ];

        let err = spawn_bridge_worker(&machines, BridgeWorkerConfig::default()).unwrap_err();
        assert_eq!(err, BridgeError::DuplicateMachineName {
            name: MachineName::try_new("dup")?,
        });
        Ok(())
    }

    #[tokio::test]
    async fn writer_prioritizes_control_and_ack_frames_ahead_of_terminal_input()
    -> Result<(), Box<dyn core::error::Error>> {
        let (client_io, mut peer_io) = tokio::io::duplex(64 * 1_024);
        let (_reader, writer) = tokio::io::split(client_io);
        let (control_tx, control_rx) = mpsc::channel(8);
        let (input_tx, input_rx) = mpsc::channel(8);
        let (transport_tx, _transport_rx) = mpsc::channel(8);
        let (cancel_tx, cancel_rx) = watch::channel(false);

        let tab_id = TabId::from_bytes([0x42; 16]);

        // Pre-fill terminal input, then queue a control frame and an ack frame BEFORE spawning
        // the writer so the biased select loop sees all queues ready simultaneously.
        let mut inp_bytes = Vec::new();
        encode_terminal_input(tab_id, b"input-payload", &mut inp_bytes)?;
        input_tx.try_send(inp_bytes)?;

        let mut ctrl_bytes = Vec::new();
        encode_client_control(
            &ClientControl::Hello {
                protocol_version: PROTOCOL_VERSION,
                auth_token: None,
            },
            &mut ctrl_bytes,
        )?;
        control_tx.try_send(ctrl_bytes)?;

        let mut ack_bytes = Vec::new();
        encode_terminal_ack(tab_id, 65_536, &mut ack_bytes);
        control_tx.try_send(ack_bytes)?;

        let writer_task = tokio::spawn(run_transport_writer(
            MachineName::try_new("prio-box")?,
            1,
            writer,
            control_rx,
            input_rx,
            transport_tx,
            cancel_rx,
        ));

        // Read all three frames while the channels remain open, verifying that both `0x01`
        // control and `0x04` ack preempt `0x03` terminal input before `0x03` drains right after.
        let mut scratch = [0_u8; 4_096];
        let mut decoder = FrameDecoder::new();
        let mut frames = Vec::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while frames.len() < 3 {
            let n = tokio::time::timeout_at(deadline, peer_io.read(&mut scratch)).await??;
            if n == 0 {
                break;
            }
            decoder.extend_from_slice(&scratch[..n]);
            while let Some(frame) = decoder.decode_client_frame()? {
                frames.push(frame);
            }
        }
        drop(control_tx);
        drop(input_tx);
        cancel_tx.send_replace(true);
        writer_task.await?;

        assert_eq!(frames.len(), 3);
        assert_eq!(
            frames[0],
            ClientFrame::Control(ClientControl::Hello {
                protocol_version: PROTOCOL_VERSION,
                auth_token: None,
            })
        );
        assert_eq!(frames[1], ClientFrame::TerminalAck {
            tab_id,
            consumed_offset: 65_536,
        });
        assert_eq!(frames[2], ClientFrame::TerminalInput {
            tab_id,
            data: b"input-payload".to_vec(),
        });
        Ok(())
    }

    #[tokio::test]
    async fn on_update_callback_fires_and_shutdown_is_idempotent()
    -> Result<(), Box<dyn core::error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;

        let peer_task = tokio::spawn(async move {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let mut dec = FrameDecoder::new();
            let mut buf = [0_u8; 4_096];
            // Wait for Hello, reply Hello, wait for GetSnapshot, reply Snapshot.
            loop {
                let Ok(n) = stream.read(&mut buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                dec.extend_from_slice(&buf[..n]);
                while let Ok(Some(frame)) = dec.decode_client_frame() {
                    match frame {
                        ClientFrame::Control(ClientControl::Hello { .. }) => {
                            let Ok(machine_name) = MachineName::try_new("mock-peer") else {
                                return;
                            };
                            let Ok(boot_id) = BootId::try_new("boot-mock") else {
                                return;
                            };
                            let Ok(wire) = ServerFrame::Control(ServerControl::Hello {
                                protocol_version: PROTOCOL_VERSION,
                                machine_name,
                                boot_id,
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&wire).await.is_err() {
                                return;
                            }
                        },
                        ClientFrame::Control(ClientControl::Request {
                            id,
                            op: RequestOp::GetSnapshot,
                        }) => {
                            let Ok(wire) = ServerFrame::Control(ServerControl::Response {
                                id,
                                result: Ok(ResponseBody::Snapshot {
                                    seq: SeqNo::ZERO,
                                    snapshot: DaemonSnapshot::default(),
                                }),
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&wire).await.is_err() {
                                return;
                            }
                        },
                        _ => {},
                    }
                }
            }
        });

        let wakeups = Arc::new(AtomicUsize::new(0));
        let wakeups_cb = Arc::clone(&wakeups);
        let machine = MachineName::try_new("cb-test")?;
        let machines = vec![MachineConfig {
            name: machine.clone(),
            endpoint: MachineEndpoint::parse(&format!("tcp://{addr}"))?,
        }];
        let config = BridgeWorkerConfig {
            on_update: Some(Arc::new(move || {
                wakeups_cb.fetch_add(1, Ordering::Relaxed);
            })),
            ..BridgeWorkerConfig::default()
        };

        let (handle, mut updates) = BridgeWorker::spawn(&machines, config)?;
        let update = tokio::time::timeout(Duration::from_secs(3), updates.recv())
            .await?
            .expect("expected BecameOnline update");
        assert!(matches!(
            update,
            BridgeUpdate::BecameOnline {
                machine: ref m,
                reboot_detected: false,
                ..
            } if m == &machine
        ));
        assert!(wakeups.load(Ordering::Relaxed) >= 1);

        // Concurrent and repeated shutdown calls must all return promptly and cleanly.
        let h2 = handle.clone();
        let ((), ()) = tokio::join!(handle.shutdown(), h2.shutdown());
        handle.shutdown().await;

        assert_eq!(
            handle.snapshot_view().await,
            Err(BridgeCallError::WorkerStopped)
        );
        let _ = peer_task.await;
        Ok(())
    }

    #[tokio::test]
    async fn in_flight_call_fails_with_disconnected_on_peer_drop_and_worker_stopped_on_shutdown()
    -> Result<(), Box<dyn core::error::Error>> {
        // Case 1: peer accepts Hello + GetSnapshot, then drops the socket mid-RPC.
        let drop_listener = TcpListener::bind("127.0.0.1:0").await?;
        let drop_addr = drop_listener.local_addr()?;
        let drop_peer = tokio::spawn(async move {
            let Ok((mut stream, _)) = drop_listener.accept().await else {
                return;
            };
            let mut dec = FrameDecoder::new();
            let mut buf = [0_u8; 4_096];
            loop {
                let Ok(n) = stream.read(&mut buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                dec.extend_from_slice(&buf[..n]);
                while let Ok(Some(frame)) = dec.decode_client_frame() {
                    match frame {
                        ClientFrame::Control(ClientControl::Hello { .. }) => {
                            let Ok(machine_name) = MachineName::try_new("drop-peer") else {
                                return;
                            };
                            let Ok(boot_id) = BootId::try_new("boot-drop") else {
                                return;
                            };
                            let Ok(wire) = ServerFrame::Control(ServerControl::Hello {
                                protocol_version: PROTOCOL_VERSION,
                                machine_name,
                                boot_id,
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&wire).await.is_err() {
                                return;
                            }
                        },
                        ClientFrame::Control(ClientControl::Request {
                            id,
                            op: RequestOp::GetSnapshot,
                        }) => {
                            let Ok(wire) = ServerFrame::Control(ServerControl::Response {
                                id,
                                result: Ok(ResponseBody::Snapshot {
                                    seq: SeqNo::ZERO,
                                    snapshot: DaemonSnapshot::default(),
                                }),
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&wire).await.is_err() {
                                return;
                            }
                        },
                        ClientFrame::Control(ClientControl::Request {
                            op: RequestOp::ListHarnesses,
                            ..
                        }) => {
                            // Drop socket abruptly before replying to ListHarnesses.
                            return;
                        },
                        _ => {},
                    }
                }
            }
        });

        let m_drop = MachineName::try_new("m-drop")?;
        let (handle1, mut updates1) = spawn_bridge_worker(
            &[MachineConfig {
                name: m_drop.clone(),
                endpoint: MachineEndpoint::parse(&format!("tcp://{drop_addr}"))?,
            }],
            BridgeWorkerConfig::default(),
        )?;
        let _ = tokio::time::timeout(Duration::from_secs(3), updates1.recv())
            .await?
            .expect("BecameOnline");

        let call_err = tokio::time::timeout(
            Duration::from_secs(3),
            handle1.call(&m_drop, RequestOp::ListHarnesses),
        )
        .await?
        .unwrap_err();
        assert!(matches!(call_err, BridgeCallError::Disconnected { .. }));
        handle1.shutdown().await;
        let _ = drop_peer.await;

        // Case 2: peer holds an RPC open while `handle.shutdown()` is called -> WorkerStopped.
        let stall_listener = TcpListener::bind("127.0.0.1:0").await?;
        let stall_addr = stall_listener.local_addr()?;
        let (rpc_received_tx, rpc_received_rx) = oneshot::channel::<()>();
        let stall_peer = tokio::spawn(async move {
            let Ok((mut stream, _)) = stall_listener.accept().await else {
                return;
            };
            let mut dec = FrameDecoder::new();
            let mut buf = [0_u8; 4_096];
            let mut notified = Some(rpc_received_tx);
            loop {
                let Ok(n) = stream.read(&mut buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                dec.extend_from_slice(&buf[..n]);
                while let Ok(Some(frame)) = dec.decode_client_frame() {
                    match frame {
                        ClientFrame::Control(ClientControl::Hello { .. }) => {
                            let Ok(machine_name) = MachineName::try_new("stall-peer") else {
                                return;
                            };
                            let Ok(boot_id) = BootId::try_new("boot-stall") else {
                                return;
                            };
                            let Ok(wire) = ServerFrame::Control(ServerControl::Hello {
                                protocol_version: PROTOCOL_VERSION,
                                machine_name,
                                boot_id,
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&wire).await.is_err() {
                                return;
                            }
                        },
                        ClientFrame::Control(ClientControl::Request {
                            id,
                            op: RequestOp::GetSnapshot,
                        }) => {
                            let Ok(wire) = ServerFrame::Control(ServerControl::Response {
                                id,
                                result: Ok(ResponseBody::Snapshot {
                                    seq: SeqNo::ZERO,
                                    snapshot: DaemonSnapshot::default(),
                                }),
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&wire).await.is_err() {
                                return;
                            }
                        },
                        ClientFrame::Control(ClientControl::Request {
                            op: RequestOp::ListHarnesses,
                            ..
                        }) => {
                            if let Some(tx) = notified.take() {
                                let _ = tx.send(());
                            }
                        },
                        _ => {},
                    }
                }
            }
        });

        let m_stall = MachineName::try_new("m-stall")?;
        let (handle2, mut updates2) = spawn_bridge_worker(
            &[MachineConfig {
                name: m_stall.clone(),
                endpoint: MachineEndpoint::parse(&format!("tcp://{stall_addr}"))?,
            }],
            BridgeWorkerConfig::default(),
        )?;
        let _ = tokio::time::timeout(Duration::from_secs(3), updates2.recv())
            .await?
            .expect("BecameOnline");

        let handle2_call = handle2.clone();
        let m_stall_call = m_stall.clone();
        let pending_call = tokio::spawn(async move {
            handle2_call
                .call(&m_stall_call, RequestOp::ListHarnesses)
                .await
        });

        tokio::time::timeout(Duration::from_secs(3), rpc_received_rx).await??;
        handle2.shutdown().await;

        let stopped_err = tokio::time::timeout(Duration::from_secs(3), pending_call)
            .await??
            .unwrap_err();
        assert_eq!(stopped_err, BridgeCallError::WorkerStopped);
        let _ = stall_peer.await;
        Ok(())
    }

    #[tokio::test]
    async fn saturated_update_channel_emits_lagged_once_drained_without_subsequent_events()
    -> Result<(), Box<dyn core::error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;

        let ts = atc_protocol::UtcTimestamp::from_unix_millis(1_798_600_000_000)?;
        let ws = atc_protocol::WorkspaceRecord {
            workspace_id: WorkspaceId::from_bytes([0x99; 16]),
            sub_path: atc_protocol::HomeSubPath::try_new("lag-ws")?,
            git_summary: None,
            created_at_utc: ts.clone(),
            updated_at_utc: ts,
        };
        let ws_id = ws.workspace_id;

        let peer_task = tokio::spawn(async move {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let mut dec = FrameDecoder::new();
            let mut buf = [0_u8; 4_096];
            loop {
                let Ok(n) = stream.read(&mut buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                dec.extend_from_slice(&buf[..n]);
                while let Ok(Some(frame)) = dec.decode_client_frame() {
                    match frame {
                        ClientFrame::Control(ClientControl::Hello { .. }) => {
                            let Ok(machine_name) = MachineName::try_new("lag-peer") else {
                                return;
                            };
                            let Ok(boot_id) = BootId::try_new("boot-lag") else {
                                return;
                            };
                            let Ok(wire) = ServerFrame::Control(ServerControl::Hello {
                                protocol_version: PROTOCOL_VERSION,
                                machine_name,
                                boot_id,
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&wire).await.is_err() {
                                return;
                            }
                        },
                        ClientFrame::Control(ClientControl::Request {
                            id,
                            op: RequestOp::GetSnapshot,
                        }) => {
                            let snap = DaemonSnapshot {
                                configured_harnesses: Vec::new(),
                                workspaces: vec![ws.clone()],
                                tabs: Vec::new(),
                            };
                            let Ok(wire) = ServerFrame::Control(ServerControl::Response {
                                id,
                                result: Ok(ResponseBody::Snapshot {
                                    seq: SeqNo::ZERO,
                                    snapshot: snap,
                                }),
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&wire).await.is_err() {
                                return;
                            }

                            // Immediately emit 5 consecutive events to overflow the 2-slot update channel.
                            for seq_num in 1_u64..=5 {
                                let Ok(evt_wire) = ServerFrame::Control(ServerControl::Event {
                                    seq: SeqNo::new(seq_num),
                                    event: DaemonEvent::WorkspaceFilesChanged {
                                        workspace_id: ws_id,
                                        changed_paths: Vec::new(),
                                        git_changed: false,
                                    },
                                })
                                .encode_to_vec() else {
                                    return;
                                };
                                if stream.write_all(&evt_wire).await.is_err() {
                                    return;
                                }
                            }
                        },
                        _ => {},
                    }
                }
            }
        });

        let wakeups = Arc::new(AtomicUsize::new(0));
        let wakeups_cb = Arc::clone(&wakeups);
        let machine = MachineName::try_new("lag-box")?;
        let (handle, mut updates) = spawn_bridge_worker(
            &[MachineConfig {
                name: machine.clone(),
                endpoint: MachineEndpoint::parse(&format!("tcp://{addr}"))?,
            }],
            BridgeWorkerConfig {
                update_channel_capacity: 2,
                on_update: Some(Arc::new(move || {
                    wakeups_cb.fetch_add(1, Ordering::Relaxed);
                })),
                ..BridgeWorkerConfig::default()
            },
        )?;

        // Wait until the worker has applied all 5 events (seq == 5) without draining `updates`.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let view = handle.snapshot_view().await?;
            if view
                .machine_snapshot(&machine)
                .is_some_and(|s| s.seq() == SeqNo::new(5))
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for worker to process burst of 5 events"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        // First 2 slots hold BecameOnline + DaemonEventApplied(seq = 1).
        let u1 = tokio::time::timeout(Duration::from_secs(2), updates.recv())
            .await?
            .expect("first buffered update");
        assert!(matches!(u1, BridgeUpdate::BecameOnline { .. }));

        let u2 = tokio::time::timeout(Duration::from_secs(2), updates.recv())
            .await?
            .expect("second buffered update");
        assert!(matches!(
            u2,
            BridgeUpdate::DaemonEventApplied { seq, .. } if seq == SeqNo::new(1)
        ));

        // Even with zero subsequent daemon events, `update_tx.reserve()` delivers `Lagged { dropped_count: 4 }`.
        let u3 = tokio::time::timeout(Duration::from_secs(2), updates.recv())
            .await?
            .expect("lagged notification");
        assert_eq!(u3, BridgeUpdate::Lagged { dropped_count: 4 });

        handle.shutdown().await;
        assert!(
            wakeups.load(Ordering::Relaxed) >= 4,
            "expected wakeup notifications for queued updates, initial full transition, and Lagged delivery"
        );
        let _ = peer_task.await;
        Ok(())
    }

    #[tokio::test]
    async fn full_terminal_input_queue_returns_error_without_disconnecting_machine()
    -> Result<(), Box<dyn core::error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;

        let ts = atc_protocol::UtcTimestamp::from_unix_millis(1_798_600_000_000)?;
        let ws = atc_protocol::WorkspaceRecord {
            workspace_id: WorkspaceId::from_bytes([0x55; 16]),
            sub_path: atc_protocol::HomeSubPath::try_new("bp-ws")?,
            git_summary: None,
            created_at_utc: ts.clone(),
            updated_at_utc: ts.clone(),
        };
        let tab = atc_protocol::TabRecord {
            tab_id: TabId::from_bytes([0x66; 16]),
            workspace_id: ws.workspace_id,
            title: "Terminal".to_owned(),
            details: TabDetails::Terminal,
            created_at_utc: ts.clone(),
            updated_at_utc: ts,
        };
        let tab_id = tab.tab_id;

        let (resume_read_tx, resume_read_rx) = oneshot::channel::<()>();
        let peer_task = tokio::spawn(async move {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let mut dec = FrameDecoder::new();
            let mut buf = vec![0_u8; 64 * 1_024];
            let mut paused_after_snapshot = false;
            let mut resume_rx = Some(resume_read_rx);

            loop {
                if paused_after_snapshot {
                    if let Some(rx) = resume_rx.take() {
                        let _ = rx.await;
                    }
                    paused_after_snapshot = false;
                }
                let Ok(n) = stream.read(&mut buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                dec.extend_from_slice(&buf[..n]);
                while let Ok(Some(frame)) = dec.decode_client_frame() {
                    match frame {
                        ClientFrame::Control(ClientControl::Hello { .. }) => {
                            let Ok(machine_name) = MachineName::try_new("bp-peer") else {
                                return;
                            };
                            let Ok(boot_id) = BootId::try_new("boot-bp") else {
                                return;
                            };
                            let Ok(wire) = ServerFrame::Control(ServerControl::Hello {
                                protocol_version: PROTOCOL_VERSION,
                                machine_name,
                                boot_id,
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&wire).await.is_err() {
                                return;
                            }
                        },
                        ClientFrame::Control(ClientControl::Request {
                            id,
                            op: RequestOp::GetSnapshot,
                        }) => {
                            let snap = DaemonSnapshot {
                                configured_harnesses: Vec::new(),
                                workspaces: vec![ws.clone()],
                                tabs: vec![tab.clone()],
                            };
                            let Ok(wire) = ServerFrame::Control(ServerControl::Response {
                                id,
                                result: Ok(ResponseBody::Snapshot {
                                    seq: SeqNo::ZERO,
                                    snapshot: snap,
                                }),
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&wire).await.is_err() {
                                return;
                            }
                            // Stop reading from the TCP socket so the client's send buffer and
                            // 1-slot `input_tx` saturate deterministically.
                            paused_after_snapshot = true;
                        },
                        ClientFrame::Control(ClientControl::Request {
                            id,
                            op: RequestOp::ListHarnesses,
                        }) => {
                            let Ok(wire) = ServerFrame::Control(ServerControl::Response {
                                id,
                                result: Ok(ResponseBody::Harnesses {
                                    harnesses: Vec::new(),
                                }),
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&wire).await.is_err() {
                                return;
                            }
                        },
                        _ => {},
                    }
                }
            }
        });

        let machine = MachineName::try_new("bp-box")?;
        let (handle, mut updates) = spawn_bridge_worker(
            &[MachineConfig {
                name: machine.clone(),
                endpoint: MachineEndpoint::parse(&format!("tcp://{addr}"))?,
            }],
            BridgeWorkerConfig {
                terminal_input_outbound_capacity: 1,
                ..BridgeWorkerConfig::default()
            },
        )?;

        let online = tokio::time::timeout(Duration::from_secs(3), updates.recv())
            .await?
            .expect("BecameOnline");
        assert!(matches!(online, BridgeUpdate::BecameOnline { .. }));

        // Push 256 KiB terminal input frames until the paused TCP socket + 1-slot queue saturates.
        let chunk = vec![b'x'; 256 * 1_024];
        let mut saw_queue_full = false;
        for _ in 0..256 {
            match handle
                .send_terminal_input(&machine, tab_id, chunk.clone())
                .await
            {
                Ok(()) => {},
                Err(BridgeCallError::TerminalInputQueueFull { machine: m }) => {
                    assert_eq!(m, machine);
                    saw_queue_full = true;
                    break;
                },
                Err(other) => {
                    return Err(format!("unexpected error while saturating input: {other}").into());
                },
            }
        }
        assert!(
            saw_queue_full,
            "expected TerminalInputQueueFull once paused socket saturated input_tx"
        );

        // Connection MUST remain Online despite `TerminalInputQueueFull`.
        let view = handle.snapshot_view().await?;
        assert!(view.is_machine_online(&machine));

        // Unpause peer reader and verify subsequent RPC succeeds on the SAME live connection.
        let _ = resume_read_tx.send(());
        let harnesses = tokio::time::timeout(
            Duration::from_secs(5),
            handle.call(&machine, RequestOp::ListHarnesses),
        )
        .await??;
        assert_eq!(harnesses, ResponseBody::Harnesses {
            harnesses: Vec::new(),
        });

        // Ensure neither `WentOffline` nor a redundant `RpcResponse` (for `handle.call()`) occurred.
        while let Ok(update) = updates.try_recv() {
            assert!(
                !matches!(
                    update,
                    BridgeUpdate::WentOffline { .. } | BridgeUpdate::RpcResponse { .. }
                ),
                "unexpected update after TerminalInputQueueFull and handle.call(): {update:?}"
            );
        }

        handle.shutdown().await;
        let _ = peer_task.await;
        Ok(())
    }

    #[tokio::test]
    async fn reliable_terminal_output_and_send_request_never_drop_under_update_channel_saturation()
    -> Result<(), Box<dyn core::error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;

        let ts = atc_protocol::UtcTimestamp::from_unix_millis(1_798_600_000_000)?;
        let ws = atc_protocol::WorkspaceRecord {
            workspace_id: WorkspaceId::from_bytes([0x31; 16]),
            sub_path: atc_protocol::HomeSubPath::try_new("rel-ws")?,
            git_summary: None,
            created_at_utc: ts.clone(),
            updated_at_utc: ts.clone(),
        };
        let tab = atc_protocol::TabRecord {
            tab_id: TabId::from_bytes([0x32; 16]),
            workspace_id: ws.workspace_id,
            title: "Terminal".to_owned(),
            details: TabDetails::Terminal,
            created_at_utc: ts.clone(),
            updated_at_utc: ts,
        };
        let ws_id = ws.workspace_id;
        let tab_id = tab.tab_id;

        let peer_task = tokio::spawn(async move {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let mut dec = FrameDecoder::new();
            let mut buf = [0_u8; 4_096];
            loop {
                let Ok(n) = stream.read(&mut buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                dec.extend_from_slice(&buf[..n]);
                while let Ok(Some(frame)) = dec.decode_client_frame() {
                    match frame {
                        ClientFrame::Control(ClientControl::Hello { .. }) => {
                            let Ok(machine_name) = MachineName::try_new("rel-peer") else {
                                return;
                            };
                            let Ok(boot_id) = BootId::try_new("boot-rel") else {
                                return;
                            };
                            let Ok(wire) = ServerFrame::Control(ServerControl::Hello {
                                protocol_version: PROTOCOL_VERSION,
                                machine_name,
                                boot_id,
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&wire).await.is_err() {
                                return;
                            }
                        },
                        ClientFrame::Control(ClientControl::Request {
                            id,
                            op: RequestOp::GetSnapshot,
                        }) => {
                            let snap = DaemonSnapshot {
                                configured_harnesses: Vec::new(),
                                workspaces: vec![ws.clone()],
                                tabs: vec![tab.clone()],
                            };
                            let Ok(wire) = ServerFrame::Control(ServerControl::Response {
                                id,
                                result: Ok(ResponseBody::Snapshot {
                                    seq: SeqNo::ZERO,
                                    snapshot: snap,
                                }),
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&wire).await.is_err() {
                                return;
                            }
                        },
                        ClientFrame::Control(ClientControl::Request {
                            id,
                            op: RequestOp::AttachTerminalTab { .. },
                        }) => {
                            let Ok(wire) = ServerFrame::Control(ServerControl::Response {
                                id,
                                result: Ok(ResponseBody::TerminalAttached { ring_offset: 0 }),
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&wire).await.is_err() {
                                return;
                            }
                        },
                        ClientFrame::Control(ClientControl::Request {
                            id,
                            op: RequestOp::ListHarnesses,
                        }) => {
                            // Flood the 1-slot update channel with snapshot-restorable events,
                            // interleaved with 3 ordered TerminalOutput chunks and the
                            // send_request RpcResponse.
                            for seq_num in 1_u64..=3 {
                                let Ok(evt_wire) = ServerFrame::Control(ServerControl::Event {
                                    seq: SeqNo::new(seq_num),
                                    event: DaemonEvent::WorkspaceFilesChanged {
                                        workspace_id: ws_id,
                                        changed_paths: Vec::new(),
                                        git_changed: false,
                                    },
                                })
                                .encode_to_vec() else {
                                    return;
                                };
                                if stream.write_all(&evt_wire).await.is_err() {
                                    return;
                                }
                            }
                            let chunks: [&[u8]; 3] = [b"chunk-0|", b"chunk-1|", b"chunk-2|"];
                            let mut offset = 0_u64;
                            for chunk in chunks {
                                let Ok(out_wire) = ServerFrame::TerminalOutput {
                                    tab_id,
                                    stream_offset: offset,
                                    data: chunk.to_vec(),
                                }
                                .encode_to_vec() else {
                                    return;
                                };
                                offset += chunk.len() as u64;
                                if stream.write_all(&out_wire).await.is_err() {
                                    return;
                                }
                            }
                            let Ok(resp_wire) = ServerFrame::Control(ServerControl::Response {
                                id,
                                result: Ok(ResponseBody::Harnesses {
                                    harnesses: Vec::new(),
                                }),
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&resp_wire).await.is_err() {
                                return;
                            }
                        },
                        _ => {},
                    }
                }
            }
        });

        let machine = MachineName::try_new("rel-box")?;
        let (handle, mut updates) = spawn_bridge_worker(
            &[MachineConfig {
                name: machine.clone(),
                endpoint: MachineEndpoint::parse(&format!("tcp://{addr}"))?,
            }],
            BridgeWorkerConfig {
                update_channel_capacity: 1,
                ..BridgeWorkerConfig::default()
            },
        )?;

        let online = tokio::time::timeout(Duration::from_secs(3), updates.recv())
            .await?
            .expect("BecameOnline");
        assert!(matches!(online, BridgeUpdate::BecameOnline { .. }));

        // Attach terminal tab via `call()` (emits no BridgeUpdate).
        let attached = handle
            .call(&machine, RequestOp::AttachTerminalTab { tab_id })
            .await?;
        assert_eq!(attached, ResponseBody::TerminalAttached { ring_offset: 0 });

        // Fire `send_request` without reading `updates`, saturating the 1-slot channel and
        // exercising `pending_reliable_updates` backpressure.
        let req_id = handle
            .send_request(&machine, RequestOp::ListHarnesses)
            .await?;

        // Give the peer a brief moment to saturate `update_tx` + `pending_reliable_updates`,
        // then confirm `snapshot_view()` remains responsive even while `update_rx` is unread!
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let view = handle.snapshot_view().await?;
            if view
                .machine_snapshot(&machine)
                .is_some_and(|s| s.seq() >= SeqNo::new(1))
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for burst to begin"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        // Now drain `updates` and verify ALL 3 TerminalOutput chunks arrive in exact FIFO order,
        // the `send_request` RpcResponse arrives, AND `Lagged` reports the dropped snapshot events.
        let mut received_terminal = Vec::new();
        let mut saw_rpc_response = false;
        let mut saw_lagged = false;
        let drain_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while !(received_terminal == b"chunk-0|chunk-1|chunk-2|" && saw_rpc_response && saw_lagged)
        {
            let update = tokio::time::timeout_at(drain_deadline, updates.recv())
                .await?
                .expect("update channel must stay open while draining");
            match update {
                BridgeUpdate::TerminalOutput {
                    tab_id: t,
                    data,
                    gap_detected,
                    ..
                } => {
                    assert_eq!(t, tab_id);
                    assert!(!gap_detected);
                    received_terminal.extend_from_slice(&data);
                },
                BridgeUpdate::RpcResponse {
                    request_id,
                    result: Ok(ResponseBody::Harnesses { .. }),
                    ..
                } if request_id == req_id => {
                    saw_rpc_response = true;
                },
                BridgeUpdate::Lagged { dropped_count } => {
                    assert!(dropped_count >= 1);
                    saw_lagged = true;
                },
                _ => {},
            }
        }
        assert_eq!(received_terminal, b"chunk-0|chunk-1|chunk-2|");

        // Trigger another saturation burst and verify `shutdown()` returns promptly even when
        // `update_rx` is completely unread and backpressured.
        let _ = handle
            .send_request(&machine, RequestOp::ListHarnesses)
            .await?;
        tokio::time::sleep(Duration::from_millis(20)).await;
        tokio::time::timeout(Duration::from_secs(2), handle.shutdown()).await?;
        let _ = peer_task.await;
        Ok(())
    }

    async fn run_handshake_timeout_recovery_test(
        stall_after_hello: bool,
    ) -> Result<(), Box<dyn core::error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;

        let (stalled_closed_tx, stalled_closed_rx) = oneshot::channel::<bool>();
        let peer_task = tokio::spawn(async move {
            // Connection 1: accept and stall either before Hello or before GetSnapshot reply.
            let Ok((mut stalled_stream, _)) = listener.accept().await else {
                return;
            };
            if stall_after_hello {
                let mut dec = FrameDecoder::new();
                let mut buf = [0_u8; 4_096];
                'await_hello: loop {
                    let Ok(n) = stalled_stream.read(&mut buf).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    dec.extend_from_slice(&buf[..n]);
                    while let Ok(Some(frame)) = dec.decode_client_frame() {
                        if matches!(frame, ClientFrame::Control(ClientControl::Hello { .. })) {
                            let Ok(machine_name) = MachineName::try_new("hs-peer") else {
                                return;
                            };
                            let Ok(boot_id) = BootId::try_new("boot-hs") else {
                                return;
                            };
                            let Ok(wire) = ServerFrame::Control(ServerControl::Hello {
                                protocol_version: PROTOCOL_VERSION,
                                machine_name,
                                boot_id,
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stalled_stream.write_all(&wire).await.is_err() {
                                return;
                            }
                            break 'await_hello;
                        }
                    }
                }
            }

            // Wait for Connection 2 (reconnect after handshake timeout + backoff) while confirming
            // the client closed `stalled_stream` on timeout.
            let Ok((mut healthy_stream, _)) = listener.accept().await else {
                return;
            };
            let closed = tokio::time::timeout(Duration::from_secs(1), async {
                let mut drain = [0_u8; 256];
                loop {
                    match stalled_stream.read(&mut drain).await {
                        Ok(0) | Err(_) => break true,
                        Ok(_) => continue,
                    }
                }
            })
            .await
            .unwrap_or(false);
            let _ = stalled_closed_tx.send(closed);

            let mut dec = FrameDecoder::new();
            let mut buf = [0_u8; 4_096];
            loop {
                let Ok(n) = healthy_stream.read(&mut buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                dec.extend_from_slice(&buf[..n]);
                while let Ok(Some(frame)) = dec.decode_client_frame() {
                    match frame {
                        ClientFrame::Control(ClientControl::Hello { .. }) => {
                            let Ok(machine_name) = MachineName::try_new("hs-peer") else {
                                return;
                            };
                            let Ok(boot_id) = BootId::try_new("boot-hs") else {
                                return;
                            };
                            let Ok(wire) = ServerFrame::Control(ServerControl::Hello {
                                protocol_version: PROTOCOL_VERSION,
                                machine_name,
                                boot_id,
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if healthy_stream.write_all(&wire).await.is_err() {
                                return;
                            }
                        },
                        ClientFrame::Control(ClientControl::Request {
                            id,
                            op: RequestOp::GetSnapshot,
                        }) => {
                            let Ok(wire) = ServerFrame::Control(ServerControl::Response {
                                id,
                                result: Ok(ResponseBody::Snapshot {
                                    seq: SeqNo::ZERO,
                                    snapshot: DaemonSnapshot::default(),
                                }),
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if healthy_stream.write_all(&wire).await.is_err() {
                                return;
                            }
                        },
                        _ => {},
                    }
                }
            }
        });

        let machine = MachineName::try_new("hs-box")?;
        let (handle, mut updates) = spawn_bridge_worker(
            &[MachineConfig {
                name: machine.clone(),
                endpoint: MachineEndpoint::parse(&format!("tcp://{addr}"))?,
            }],
            BridgeWorkerConfig {
                handshake_timeout: Duration::from_millis(100),
                ..BridgeWorkerConfig::default()
            },
        )?;

        // First attempt times out at ~100 ms and enters Offline { attempt: 1 }.
        let offline = tokio::time::timeout(Duration::from_secs(2), updates.recv())
            .await?
            .expect("WentOffline after handshake timeout");
        assert!(matches!(
            offline,
            BridgeUpdate::WentOffline {
                machine: ref m,
                attempt: 1,
                ref reason,
                ..
            } if m == &machine && reason.contains("handshake") && reason.contains("timed out")
        ));

        // After 500 ms exponential backoff, attempt 2 succeeds and reaches Online.
        let online = tokio::time::timeout(Duration::from_secs(3), updates.recv())
            .await?
            .expect("BecameOnline on reconnect attempt 2");
        assert!(matches!(
            online,
            BridgeUpdate::BecameOnline { machine: ref m, .. } if m == &machine
        ));
        assert!(
            tokio::time::timeout(Duration::from_secs(2), stalled_closed_rx).await??,
            "stalled handshake socket must be closed on timeout"
        );

        handle.shutdown().await;
        let _ = peer_task.await;
        Ok(())
    }

    #[tokio::test]
    async fn handshake_timeout_before_hello_recovers_on_retry()
    -> Result<(), Box<dyn core::error::Error>> {
        run_handshake_timeout_recovery_test(false).await
    }

    #[tokio::test]
    async fn handshake_timeout_before_initial_snapshot_recovers_on_retry()
    -> Result<(), Box<dyn core::error::Error>> {
        run_handshake_timeout_recovery_test(true).await
    }

    #[tokio::test]
    async fn call_completes_without_draining_updates_while_terminal_queue_is_saturated()
    -> Result<(), Box<dyn core::error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;

        let ts = atc_protocol::UtcTimestamp::from_unix_millis(1_798_600_000_000)?;
        let ws = atc_protocol::WorkspaceRecord {
            workspace_id: WorkspaceId::from_bytes([0x71; 16]),
            sub_path: atc_protocol::HomeSubPath::try_new("single-iso-ws")?,
            git_summary: None,
            created_at_utc: ts.clone(),
            updated_at_utc: ts.clone(),
        };
        let tab = atc_protocol::TabRecord {
            tab_id: TabId::from_bytes([0x72; 16]),
            workspace_id: ws.workspace_id,
            title: "Terminal".to_owned(),
            details: TabDetails::Terminal,
            created_at_utc: ts.clone(),
            updated_at_utc: ts,
        };
        let tab_id = tab.tab_id;
        let chunk_count: usize = 12;

        let peer_task = tokio::spawn(async move {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let mut dec = FrameDecoder::new();
            let mut buf = [0_u8; 4_096];
            loop {
                let Ok(n) = stream.read(&mut buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                dec.extend_from_slice(&buf[..n]);
                while let Ok(Some(frame)) = dec.decode_client_frame() {
                    match frame {
                        ClientFrame::Control(ClientControl::Hello { .. }) => {
                            let Ok(machine_name) = MachineName::try_new("single-iso-peer") else {
                                return;
                            };
                            let Ok(boot_id) = BootId::try_new("boot-single-iso") else {
                                return;
                            };
                            let Ok(wire) = ServerFrame::Control(ServerControl::Hello {
                                protocol_version: PROTOCOL_VERSION,
                                machine_name,
                                boot_id,
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&wire).await.is_err() {
                                return;
                            }
                        },
                        ClientFrame::Control(ClientControl::Request {
                            id,
                            op: RequestOp::GetSnapshot,
                        }) => {
                            let snap = DaemonSnapshot {
                                configured_harnesses: Vec::new(),
                                workspaces: vec![ws.clone()],
                                tabs: vec![tab.clone()],
                            };
                            let Ok(wire) = ServerFrame::Control(ServerControl::Response {
                                id,
                                result: Ok(ResponseBody::Snapshot {
                                    seq: SeqNo::ZERO,
                                    snapshot: snap,
                                }),
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&wire).await.is_err() {
                                return;
                            }
                        },
                        ClientFrame::Control(ClientControl::Request {
                            id,
                            op: RequestOp::AttachTerminalTab { .. },
                        }) => {
                            let Ok(resp) = ServerFrame::Control(ServerControl::Response {
                                id,
                                result: Ok(ResponseBody::TerminalAttached { ring_offset: 0 }),
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&resp).await.is_err() {
                                return;
                            }
                            // Immediately burst `chunk_count` TerminalOutput frames to saturate
                            // both `update_tx` (cap 1) and `pending_terminal_updates` (cap 1).
                            let mut offset = 0_u64;
                            for i in 0..chunk_count {
                                let payload = format!("frame-{i:02}|").into_bytes();
                                let Ok(out) = ServerFrame::TerminalOutput {
                                    tab_id,
                                    stream_offset: offset,
                                    data: payload.clone(),
                                }
                                .encode_to_vec() else {
                                    return;
                                };
                                offset += payload.len() as u64;
                                if stream.write_all(&out).await.is_err() {
                                    return;
                                }
                            }
                        },
                        ClientFrame::Control(ClientControl::Request {
                            id,
                            op: RequestOp::ListHarnesses,
                        }) => {
                            let Ok(resp) = ServerFrame::Control(ServerControl::Response {
                                id,
                                result: Ok(ResponseBody::Harnesses {
                                    harnesses: Vec::new(),
                                }),
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&resp).await.is_err() {
                                return;
                            }
                        },
                        _ => {},
                    }
                }
            }
        });

        let machine = MachineName::try_new("single-iso-box")?;
        let (handle, mut updates) = spawn_bridge_worker(
            &[MachineConfig {
                name: machine.clone(),
                endpoint: MachineEndpoint::parse(&format!("tcp://{addr}"))?,
            }],
            BridgeWorkerConfig {
                update_channel_capacity: 1,
                ..BridgeWorkerConfig::default()
            },
        )?;

        // Do NOT drain `updates` at all (even `BecameOnline` remains buffered in the 1-slot
        // `update_tx`!). Wait for Online via `snapshot_view()`.
        let online_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            if handle.snapshot_view().await?.is_machine_online(&machine) {
                break;
            }
            assert!(
                tokio::time::Instant::now() < online_deadline,
                "timed out waiting for machine online"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        // AttachTerminalTab triggers the 12-frame TerminalOutput burst while `updates` is unread.
        let attached = tokio::time::timeout(
            Duration::from_secs(3),
            handle.call(&machine, RequestOp::AttachTerminalTab { tab_id }),
        )
        .await??;
        assert_eq!(attached, ResponseBody::TerminalAttached { ring_offset: 0 });

        // Give the burst a brief moment to fill `pending_terminal_updates` and pause
        // `terminal_transport_rx.recv()`.
        tokio::time::sleep(Duration::from_millis(30)).await;

        // `handle.call()` MUST still complete promptly BEFORE `updates` is drained!
        let harnesses = tokio::time::timeout(
            Duration::from_secs(3),
            handle.call(&machine, RequestOp::ListHarnesses),
        )
        .await??;
        assert_eq!(harnesses, ResponseBody::Harnesses {
            harnesses: Vec::new(),
        });

        // Now drain `updates` and confirm every single TerminalOutput chunk arrives contiguously
        // in exact FIFO order with zero bytes lost.
        let mut expected = Vec::new();
        for i in 0..chunk_count {
            expected.extend_from_slice(format!("frame-{i:02}|").as_bytes());
        }
        let mut received = Vec::new();
        let mut expected_offset = 0_u64;
        let drain_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while received.len() < expected.len() {
            let update = tokio::time::timeout_at(drain_deadline, updates.recv())
                .await?
                .expect("update channel must remain open");
            if let BridgeUpdate::TerminalOutput {
                tab_id: t,
                stream_offset,
                data,
                gap_detected,
                ..
            } = update
            {
                assert_eq!(t, tab_id);
                assert_eq!(stream_offset, expected_offset);
                assert!(!gap_detected);
                expected_offset += data.len() as u64;
                received.extend_from_slice(&data);
            }
        }
        assert_eq!(received, expected);

        handle.shutdown().await;
        let _ = peer_task.await;
        Ok(())
    }

    #[tokio::test]
    async fn queued_terminal_output_survives_tab_removed_and_disconnect_while_update_channel_full()
    -> Result<(), Box<dyn core::error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;

        let ts = atc_protocol::UtcTimestamp::from_unix_millis(1_798_600_000_000)?;
        let ws = atc_protocol::WorkspaceRecord {
            workspace_id: WorkspaceId::from_bytes([0x91; 16]),
            sub_path: atc_protocol::HomeSubPath::try_new("eof-term-ws")?,
            git_summary: None,
            created_at_utc: ts.clone(),
            updated_at_utc: ts.clone(),
        };
        let tab = atc_protocol::TabRecord {
            tab_id: TabId::from_bytes([0x92; 16]),
            workspace_id: ws.workspace_id,
            title: "Terminal".to_owned(),
            details: TabDetails::Terminal,
            created_at_utc: ts.clone(),
            updated_at_utc: ts,
        };
        let tab_id = tab.tab_id;
        let chunk_count: usize = 5;

        let peer_task = tokio::spawn(async move {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let mut dec = FrameDecoder::new();
            let mut buf = [0_u8; 4_096];
            loop {
                let Ok(n) = stream.read(&mut buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                dec.extend_from_slice(&buf[..n]);
                while let Ok(Some(frame)) = dec.decode_client_frame() {
                    match frame {
                        ClientFrame::Control(ClientControl::Hello { .. }) => {
                            let Ok(machine_name) = MachineName::try_new("eof-term-peer") else {
                                return;
                            };
                            let Ok(boot_id) = BootId::try_new("boot-eof-term") else {
                                return;
                            };
                            let Ok(wire) = ServerFrame::Control(ServerControl::Hello {
                                protocol_version: PROTOCOL_VERSION,
                                machine_name,
                                boot_id,
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&wire).await.is_err() {
                                return;
                            }
                        },
                        ClientFrame::Control(ClientControl::Request {
                            id,
                            op: RequestOp::GetSnapshot,
                        }) => {
                            let snap = DaemonSnapshot {
                                configured_harnesses: Vec::new(),
                                workspaces: vec![ws.clone()],
                                tabs: vec![tab.clone()],
                            };
                            let Ok(wire) = ServerFrame::Control(ServerControl::Response {
                                id,
                                result: Ok(ResponseBody::Snapshot {
                                    seq: SeqNo::ZERO,
                                    snapshot: snap,
                                }),
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&wire).await.is_err() {
                                return;
                            }
                        },
                        ClientFrame::Control(ClientControl::Request {
                            id,
                            op: RequestOp::AttachTerminalTab { .. },
                        }) => {
                            let Ok(resp) = ServerFrame::Control(ServerControl::Response {
                                id,
                                result: Ok(ResponseBody::TerminalAttached { ring_offset: 0 }),
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&resp).await.is_err() {
                                return;
                            }
                            // Send 5 TerminalOutput chunks followed immediately by TabRemoved and EOF!
                            let mut offset = 0_u64;
                            for i in 0..chunk_count {
                                let payload = format!("tail-{i}|").into_bytes();
                                let Ok(out) = ServerFrame::TerminalOutput {
                                    tab_id,
                                    stream_offset: offset,
                                    data: payload.clone(),
                                }
                                .encode_to_vec() else {
                                    return;
                                };
                                offset += payload.len() as u64;
                                if stream.write_all(&out).await.is_err() {
                                    return;
                                }
                            }
                            let Ok(rm) = ServerFrame::Control(ServerControl::Event {
                                seq: SeqNo::new(1),
                                event: DaemonEvent::TabRemoved { tab_id },
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            let _ = stream.write_all(&rm).await;
                            // Close socket immediately (EOF) right after TabRemoved.
                            return;
                        },
                        _ => {},
                    }
                }
            }
        });

        let machine = MachineName::try_new("eof-term-box")?;
        let (handle, mut updates) = spawn_bridge_worker(
            &[MachineConfig {
                name: machine.clone(),
                endpoint: MachineEndpoint::parse(&format!("tcp://{addr}"))?,
            }],
            BridgeWorkerConfig {
                update_channel_capacity: 1,
                ..BridgeWorkerConfig::default()
            },
        )?;

        // Wait for Online without draining `updates` (`update_tx` stays full with `BecameOnline`).
        let online_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            if handle.snapshot_view().await?.is_machine_online(&machine) {
                break;
            }
            assert!(tokio::time::Instant::now() < online_deadline);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let attached = handle
            .call(&machine, RequestOp::AttachTerminalTab { tab_id })
            .await?;
        assert_eq!(attached, ResponseBody::TerminalAttached { ring_offset: 0 });

        // Wait until BOTH TabRemoved and EOF have been processed (machine is now Offline)
        // while `updates` is STILL unread!
        let offline_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let view = handle.snapshot_view().await?;
            if matches!(
                view.machine(&machine).map(|m| &m.phase),
                Some(MachinePhase::Offline { .. })
            ) {
                break;
            }
            assert!(
                tokio::time::Instant::now() < offline_deadline,
                "timed out waiting for machine to process EOF and transition Offline"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        // Now drain `updates` and confirm ALL 5 TerminalOutput chunks survived TabRemoved + EOF
        // contiguously in exact FIFO order!
        let mut expected = Vec::new();
        for i in 0..chunk_count {
            expected.extend_from_slice(format!("tail-{i}|").as_bytes());
        }
        let mut received = Vec::new();
        let mut expected_offset = 0_u64;
        let drain_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while received.len() < expected.len() {
            let update = tokio::time::timeout_at(drain_deadline, updates.recv())
                .await?
                .expect("update channel must remain open");
            if let BridgeUpdate::TerminalOutput {
                tab_id: t,
                stream_offset,
                data,
                gap_detected,
                ..
            } = update
            {
                assert_eq!(t, tab_id);
                assert_eq!(stream_offset, expected_offset);
                assert!(!gap_detected);
                expected_offset += data.len() as u64;
                received.extend_from_slice(&data);
            }
        }
        assert_eq!(received, expected);

        handle.shutdown().await;
        let _ = peer_task.await;
        Ok(())
    }

    #[tokio::test]
    async fn send_request_bound_prevents_unbounded_reply_buffering_while_direct_call_keeps_moving()
    -> Result<(), Box<dyn core::error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;

        let peer_task = tokio::spawn(async move {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let mut dec = FrameDecoder::new();
            let mut buf = [0_u8; 4_096];
            loop {
                let Ok(n) = stream.read(&mut buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                dec.extend_from_slice(&buf[..n]);
                while let Ok(Some(frame)) = dec.decode_client_frame() {
                    match frame {
                        ClientFrame::Control(ClientControl::Hello { .. }) => {
                            let Ok(machine_name) = MachineName::try_new("sr-bound-peer") else {
                                return;
                            };
                            let Ok(boot_id) = BootId::try_new("boot-sr-bound") else {
                                return;
                            };
                            let Ok(wire) = ServerFrame::Control(ServerControl::Hello {
                                protocol_version: PROTOCOL_VERSION,
                                machine_name,
                                boot_id,
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&wire).await.is_err() {
                                return;
                            }
                        },
                        ClientFrame::Control(ClientControl::Request {
                            id,
                            op: RequestOp::GetSnapshot,
                        }) => {
                            let Ok(wire) = ServerFrame::Control(ServerControl::Response {
                                id,
                                result: Ok(ResponseBody::Snapshot {
                                    seq: SeqNo::ZERO,
                                    snapshot: DaemonSnapshot::default(),
                                }),
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&wire).await.is_err() {
                                return;
                            }
                        },
                        ClientFrame::Control(ClientControl::Request {
                            id,
                            op: RequestOp::ListHarnesses,
                        }) => {
                            let Ok(wire) = ServerFrame::Control(ServerControl::Response {
                                id,
                                result: Ok(ResponseBody::Harnesses {
                                    harnesses: Vec::new(),
                                }),
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&wire).await.is_err() {
                                return;
                            }
                        },
                        _ => {},
                    }
                }
            }
        });

        let machine = MachineName::try_new("sr-bound-box")?;
        let (handle, mut updates) = spawn_bridge_worker(
            &[MachineConfig {
                name: machine.clone(),
                endpoint: MachineEndpoint::parse(&format!("tcp://{addr}"))?,
            }],
            BridgeWorkerConfig {
                update_channel_capacity: 1,
                max_outstanding_send_requests: 2,
                ..BridgeWorkerConfig::default()
            },
        )?;

        // Wait for Online without draining `updates` (`update_tx` stays full with `BecameOnline`).
        let online_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            if handle.snapshot_view().await?.is_machine_online(&machine) {
                break;
            }
            assert!(tokio::time::Instant::now() < online_deadline);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        // First 2 `send_request` calls succeed; 3rd immediately fails with `SendRequestQueueFull`.
        let req1 = handle
            .send_request(&machine, RequestOp::ListHarnesses)
            .await?;
        let req2 = handle
            .send_request(&machine, RequestOp::ListHarnesses)
            .await?;
        let req3_err = handle
            .send_request(&machine, RequestOp::ListHarnesses)
            .await
            .unwrap_err();
        assert_eq!(req3_err, BridgeCallError::SendRequestQueueFull);

        // Direct `handle.call()` MUST still succeed immediately while `updates` is unread!
        let harnesses = tokio::time::timeout(
            Duration::from_secs(3),
            handle.call(&machine, RequestOp::ListHarnesses),
        )
        .await??;
        assert_eq!(harnesses, ResponseBody::Harnesses {
            harnesses: Vec::new(),
        });

        // Drain `updates` -> both `send_request` replies arrive, freeing capacity for a 3rd.
        let mut seen_ids = Vec::new();
        let drain_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while seen_ids.len() < 2 {
            let update = tokio::time::timeout_at(drain_deadline, updates.recv())
                .await?
                .expect("update channel must remain open");
            if let BridgeUpdate::RpcResponse {
                request_id,
                result: Ok(ResponseBody::Harnesses { .. }),
                ..
            } = update
            {
                seen_ids.push(request_id);
            }
        }
        assert_eq!(seen_ids, vec![req1, req2]);

        // Capacity is now open again for a subsequent `send_request`.
        let req4 = handle
            .send_request(&machine, RequestOp::ListHarnesses)
            .await?;
        let resp4 = tokio::time::timeout(Duration::from_secs(3), updates.recv())
            .await?
            .expect("req4 reply");
        assert!(matches!(
            resp4,
            BridgeUpdate::RpcResponse {
                request_id,
                result: Ok(ResponseBody::Harnesses { .. }),
                ..
            } if request_id == req4
        ));

        handle.shutdown().await;
        let _ = peer_task.await;
        Ok(())
    }

    #[tokio::test]
    async fn runaway_terminal_flood_disconnects_only_offending_machine_and_keeps_sibling_online()
    -> Result<(), Box<dyn core::error::Error>> {
        let listener_a = TcpListener::bind("127.0.0.1:0").await?;
        let addr_a = listener_a.local_addr()?;
        let listener_b = TcpListener::bind("127.0.0.1:0").await?;
        let addr_b = listener_b.local_addr()?;

        let ts = atc_protocol::UtcTimestamp::from_unix_millis(1_798_600_000_000)?;
        let ws_a = atc_protocol::WorkspaceRecord {
            workspace_id: WorkspaceId::from_bytes([0x81; 16]),
            sub_path: atc_protocol::HomeSubPath::try_new("flood-a")?,
            git_summary: None,
            created_at_utc: ts.clone(),
            updated_at_utc: ts.clone(),
        };
        let tab_a = atc_protocol::TabRecord {
            tab_id: TabId::from_bytes([0x82; 16]),
            workspace_id: ws_a.workspace_id,
            title: "Terminal".to_owned(),
            details: TabDetails::Terminal,
            created_at_utc: ts.clone(),
            updated_at_utc: ts,
        };
        let tab_a_id = tab_a.tab_id;
        let max_buffered_bytes: usize = 8 * 1_024;
        let chunk_bytes: usize = 1_024;

        // Machine A floods 32 KiB (> max_buffered_bytes = 8 KiB) of contiguous TerminalOutput
        // immediately upon AttachTerminalTab while ignoring `0x04` flow control.
        let peer_a = tokio::spawn(async move {
            let Ok((mut stream, _)) = listener_a.accept().await else {
                return;
            };
            let mut dec = FrameDecoder::new();
            let mut buf = [0_u8; 4_096];
            loop {
                let Ok(n) = stream.read(&mut buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                dec.extend_from_slice(&buf[..n]);
                while let Ok(Some(frame)) = dec.decode_client_frame() {
                    match frame {
                        ClientFrame::Control(ClientControl::Hello { .. }) => {
                            let Ok(machine_name) = MachineName::try_new("flood-peer-a") else {
                                return;
                            };
                            let Ok(boot_id) = BootId::try_new("boot-flood-a") else {
                                return;
                            };
                            let Ok(wire) = ServerFrame::Control(ServerControl::Hello {
                                protocol_version: PROTOCOL_VERSION,
                                machine_name,
                                boot_id,
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&wire).await.is_err() {
                                return;
                            }
                        },
                        ClientFrame::Control(ClientControl::Request {
                            id,
                            op: RequestOp::GetSnapshot,
                        }) => {
                            let snap = DaemonSnapshot {
                                configured_harnesses: Vec::new(),
                                workspaces: vec![ws_a.clone()],
                                tabs: vec![tab_a.clone()],
                            };
                            let Ok(wire) = ServerFrame::Control(ServerControl::Response {
                                id,
                                result: Ok(ResponseBody::Snapshot {
                                    seq: SeqNo::ZERO,
                                    snapshot: snap,
                                }),
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&wire).await.is_err() {
                                return;
                            }
                        },
                        ClientFrame::Control(ClientControl::Request {
                            id,
                            op: RequestOp::AttachTerminalTab { .. },
                        }) => {
                            let Ok(resp) = ServerFrame::Control(ServerControl::Response {
                                id,
                                result: Ok(ResponseBody::TerminalAttached { ring_offset: 0 }),
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&resp).await.is_err() {
                                return;
                            }
                            let mut offset = 0_u64;
                            for i in 0_u8..32 {
                                let payload = vec![b'A' + (i % 26); chunk_bytes];
                                let Ok(out) = ServerFrame::TerminalOutput {
                                    tab_id: tab_a_id,
                                    stream_offset: offset,
                                    data: payload.clone(),
                                }
                                .encode_to_vec() else {
                                    return;
                                };
                                offset += payload.len() as u64;
                                if stream.write_all(&out).await.is_err() {
                                    return;
                                }
                            }
                        },
                        _ => {},
                    }
                }
            }
        });

        let peer_b = tokio::spawn(async move {
            let Ok((mut stream, _)) = listener_b.accept().await else {
                return;
            };
            let mut dec = FrameDecoder::new();
            let mut buf = [0_u8; 4_096];
            loop {
                let Ok(n) = stream.read(&mut buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                dec.extend_from_slice(&buf[..n]);
                while let Ok(Some(frame)) = dec.decode_client_frame() {
                    match frame {
                        ClientFrame::Control(ClientControl::Hello { .. }) => {
                            let Ok(machine_name) = MachineName::try_new("healthy-peer-b") else {
                                return;
                            };
                            let Ok(boot_id) = BootId::try_new("boot-healthy-b") else {
                                return;
                            };
                            let Ok(wire) = ServerFrame::Control(ServerControl::Hello {
                                protocol_version: PROTOCOL_VERSION,
                                machine_name,
                                boot_id,
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&wire).await.is_err() {
                                return;
                            }
                        },
                        ClientFrame::Control(ClientControl::Request {
                            id,
                            op: RequestOp::GetSnapshot,
                        }) => {
                            let Ok(wire) = ServerFrame::Control(ServerControl::Response {
                                id,
                                result: Ok(ResponseBody::Snapshot {
                                    seq: SeqNo::ZERO,
                                    snapshot: DaemonSnapshot::default(),
                                }),
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&wire).await.is_err() {
                                return;
                            }
                        },
                        ClientFrame::Control(ClientControl::Request {
                            id,
                            op: RequestOp::ListHarnesses,
                        }) => {
                            let Ok(wire) = ServerFrame::Control(ServerControl::Response {
                                id,
                                result: Ok(ResponseBody::Harnesses {
                                    harnesses: Vec::new(),
                                }),
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&wire).await.is_err() {
                                return;
                            }
                        },
                        _ => {},
                    }
                }
            }
        });

        let machine_a = MachineName::try_new("flood-a")?;
        let machine_b = MachineName::try_new("healthy-b")?;
        let (handle, mut updates) = spawn_bridge_worker(
            &[
                MachineConfig {
                    name: machine_a.clone(),
                    endpoint: MachineEndpoint::parse(&format!("tcp://{addr_a}"))?,
                },
                MachineConfig {
                    name: machine_b.clone(),
                    endpoint: MachineEndpoint::parse(&format!("tcp://{addr_b}"))?,
                },
            ],
            BridgeWorkerConfig {
                update_channel_capacity: 1,
                max_pending_terminal_bytes_per_machine: max_buffered_bytes,
                ..BridgeWorkerConfig::default()
            },
        )?;

        // Wait for both machines to come online without draining `updates`.
        let online_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let view = handle.snapshot_view().await?;
            if view.is_machine_online(&machine_a) && view.is_machine_online(&machine_b) {
                break;
            }
            assert!(
                tokio::time::Instant::now() < online_deadline,
                "timed out waiting for both machines online"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        // Trigger the 32 KiB flood on Machine A while `updates` is unread.
        let _ = tokio::time::timeout(
            Duration::from_secs(3),
            handle.call(&machine_a, RequestOp::AttachTerminalTab {
                tab_id: tab_a_id,
            }),
        )
        .await??;

        // Machine A must trip its per-machine byte budget even with contiguous coalescing,
        // disconnecting cleanly while Machine B stays online.
        let disconnect_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let view = handle.snapshot_view().await?;
            if matches!(
                view.machine(&machine_a).map(|m| &m.phase),
                Some(MachinePhase::Offline { .. })
            ) {
                assert!(
                    view.is_machine_online(&machine_b),
                    "disconnecting offending Machine A must not affect sibling Machine B"
                );
                break;
            }
            assert!(
                tokio::time::Instant::now() < disconnect_deadline,
                "timed out waiting for runaway Machine A to be disconnected"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        // Machine B MUST still complete RPCs immediately BEFORE `updates` is drained!
        for _ in 0..3 {
            let harnesses = tokio::time::timeout(
                Duration::from_secs(3),
                handle.call(&machine_b, RequestOp::ListHarnesses),
            )
            .await??;
            assert_eq!(harnesses, ResponseBody::Harnesses {
                harnesses: Vec::new(),
            });
        }

        // Draining `updates` must still deliver Machine A's 8 KiB of already-accepted
        // TerminalOutput contiguously in exact FIFO order.
        let mut expected = Vec::with_capacity(max_buffered_bytes);
        for i in 0_u8..8 {
            expected.extend(core::iter::repeat_n(b'A' + (i % 26), chunk_bytes));
        }
        let mut received = Vec::new();
        let mut expected_offset = 0_u64;
        let drain_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while received.len() < expected.len() {
            let update = tokio::time::timeout_at(drain_deadline, updates.recv())
                .await?
                .expect("update channel must stay open");
            if let BridgeUpdate::TerminalOutput {
                machine: m,
                tab_id: t,
                stream_offset,
                data,
                gap_detected,
            } = update
                && m == machine_a
            {
                assert_eq!(t, tab_a_id);
                assert_eq!(stream_offset, expected_offset);
                assert!(!gap_detected);
                expected_offset += data.len() as u64;
                received.extend_from_slice(&data);
            }
        }
        assert_eq!(received, expected);

        // Shutdown MUST complete promptly.
        tokio::time::timeout(Duration::from_secs(2), handle.shutdown()).await?;
        let _ = peer_a.await;
        let _ = peer_b.await;
        Ok(())
    }

    #[tokio::test]
    async fn many_small_contiguous_terminal_chunks_coalesce_without_disconnecting_healthy_machine()
    -> Result<(), Box<dyn core::error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;

        let ts = atc_protocol::UtcTimestamp::from_unix_millis(1_798_600_000_000)?;
        let ws = atc_protocol::WorkspaceRecord {
            workspace_id: WorkspaceId::from_bytes([0xa1; 16]),
            sub_path: atc_protocol::HomeSubPath::try_new("coalesce-ws")?,
            git_summary: None,
            created_at_utc: ts.clone(),
            updated_at_utc: ts.clone(),
        };
        let tab1 = atc_protocol::TabRecord {
            tab_id: TabId::from_bytes([0xa2; 16]),
            workspace_id: ws.workspace_id,
            title: "Terminal 1".to_owned(),
            details: TabDetails::Terminal,
            created_at_utc: ts.clone(),
            updated_at_utc: ts.clone(),
        };
        let tab2 = atc_protocol::TabRecord {
            tab_id: TabId::from_bytes([0xa3; 16]),
            workspace_id: ws.workspace_id,
            title: "Terminal 2".to_owned(),
            details: TabDetails::Terminal,
            created_at_utc: ts.clone(),
            updated_at_utc: ts,
        };
        let tab1_id = tab1.tab_id;
        let tab2_id = tab2.tab_id;
        let chunks_per_tab: usize = 300;
        let chunk_len: usize = 64;
        let gap_offset: u64 = (chunks_per_tab * chunk_len) as u64 + 1_024;
        let gap_payload: &[u8] = b"post-gap-marker";

        let peer_task = tokio::spawn(async move {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let mut dec = FrameDecoder::new();
            let mut buf = [0_u8; 4_096];
            let mut attached_count = 0_u32;
            loop {
                let Ok(n) = stream.read(&mut buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                dec.extend_from_slice(&buf[..n]);
                while let Ok(Some(frame)) = dec.decode_client_frame() {
                    match frame {
                        ClientFrame::Control(ClientControl::Hello { .. }) => {
                            let Ok(machine_name) = MachineName::try_new("coalesce-peer") else {
                                return;
                            };
                            let Ok(boot_id) = BootId::try_new("boot-coalesce") else {
                                return;
                            };
                            let Ok(wire) = ServerFrame::Control(ServerControl::Hello {
                                protocol_version: PROTOCOL_VERSION,
                                machine_name,
                                boot_id,
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&wire).await.is_err() {
                                return;
                            }
                        },
                        ClientFrame::Control(ClientControl::Request {
                            id,
                            op: RequestOp::GetSnapshot,
                        }) => {
                            let snap = DaemonSnapshot {
                                configured_harnesses: Vec::new(),
                                workspaces: vec![ws.clone()],
                                tabs: vec![tab1.clone(), tab2.clone()],
                            };
                            let Ok(wire) = ServerFrame::Control(ServerControl::Response {
                                id,
                                result: Ok(ResponseBody::Snapshot {
                                    seq: SeqNo::ZERO,
                                    snapshot: snap,
                                }),
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&wire).await.is_err() {
                                return;
                            }
                        },
                        ClientFrame::Control(ClientControl::Request {
                            id,
                            op: RequestOp::AttachTerminalTab { .. },
                        }) => {
                            let Ok(resp) = ServerFrame::Control(ServerControl::Response {
                                id,
                                result: Ok(ResponseBody::TerminalAttached { ring_offset: 0 }),
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&resp).await.is_err() {
                                return;
                            }
                            attached_count += 1;
                            if attached_count == 2 {
                                // Interleave 300 x 64-byte contiguous chunks per tab (600 total,
                                // far exceeding `max_pending_terminal_updates_per_machine = 8`,
                                // well within the 256 KiB flow window), followed by one gap frame
                                // on tab 1.
                                let mut off1 = 0_u64;
                                let mut off2 = 0_u64;
                                for i in 0..chunks_per_tab {
                                    let p1 = vec![b'a' + (i % 26) as u8; chunk_len];
                                    let p2 = vec![b'A' + (i % 26) as u8; chunk_len];
                                    let Ok(w1) = ServerFrame::TerminalOutput {
                                        tab_id: tab1_id,
                                        stream_offset: off1,
                                        data: p1,
                                    }
                                    .encode_to_vec() else {
                                        return;
                                    };
                                    let Ok(w2) = ServerFrame::TerminalOutput {
                                        tab_id: tab2_id,
                                        stream_offset: off2,
                                        data: p2,
                                    }
                                    .encode_to_vec() else {
                                        return;
                                    };
                                    off1 += chunk_len as u64;
                                    off2 += chunk_len as u64;
                                    if stream.write_all(&w1).await.is_err()
                                        || stream.write_all(&w2).await.is_err()
                                    {
                                        return;
                                    }
                                }
                                let Ok(gap_wire) = ServerFrame::TerminalOutput {
                                    tab_id: tab1_id,
                                    stream_offset: gap_offset,
                                    data: gap_payload.to_vec(),
                                }
                                .encode_to_vec() else {
                                    return;
                                };
                                if stream.write_all(&gap_wire).await.is_err() {
                                    return;
                                }
                            }
                        },
                        ClientFrame::Control(ClientControl::Request {
                            id,
                            op: RequestOp::ListHarnesses,
                        }) => {
                            let Ok(wire) = ServerFrame::Control(ServerControl::Response {
                                id,
                                result: Ok(ResponseBody::Harnesses {
                                    harnesses: Vec::new(),
                                }),
                            })
                            .encode_to_vec() else {
                                return;
                            };
                            if stream.write_all(&wire).await.is_err() {
                                return;
                            }
                        },
                        _ => {},
                    }
                }
            }
        });

        let machine = MachineName::try_new("coalesce-box")?;
        let (handle, mut updates) = spawn_bridge_worker(
            &[MachineConfig {
                name: machine.clone(),
                endpoint: MachineEndpoint::parse(&format!("tcp://{addr}"))?,
            }],
            BridgeWorkerConfig {
                update_channel_capacity: 1,
                max_pending_terminal_updates_per_machine: 8,
                ..BridgeWorkerConfig::default()
            },
        )?;

        // Wait for Online without draining `updates` (`update_tx` stays full with `BecameOnline`).
        let online_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            if handle.snapshot_view().await?.is_machine_online(&machine) {
                break;
            }
            assert!(tokio::time::Instant::now() < online_deadline);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        // Attach both tabs -> peer streams 600 interleaved small chunks + 1 gap chunk while
        // `updates` remains completely unread!
        let _ = handle
            .call(&machine, RequestOp::AttachTerminalTab { tab_id: tab1_id })
            .await?;
        let _ = handle
            .call(&machine, RequestOp::AttachTerminalTab { tab_id: tab2_id })
            .await?;

        // Machine MUST remain Online and serve `ListHarnesses` promptly BEFORE `updates` is
        // drained (proving all 600 small chunks coalesced without tripping the 8-frame limit!).
        let harnesses = tokio::time::timeout(
            Duration::from_secs(3),
            handle.call(&machine, RequestOp::ListHarnesses),
        )
        .await??;
        assert_eq!(harnesses, ResponseBody::Harnesses {
            harnesses: Vec::new(),
        });
        assert!(handle.snapshot_view().await?.is_machine_online(&machine));

        // Drain `updates` and verify every byte for both tabs AND the preserved post-gap entry.
        let mut expected1 = Vec::with_capacity(chunks_per_tab * chunk_len);
        let mut expected2 = Vec::with_capacity(chunks_per_tab * chunk_len);
        for i in 0..chunks_per_tab {
            expected1.extend(core::iter::repeat_n(b'a' + (i % 26) as u8, chunk_len));
            expected2.extend(core::iter::repeat_n(b'A' + (i % 26) as u8, chunk_len));
        }

        let mut received1 = Vec::new();
        let mut received2 = Vec::new();
        let mut off1 = 0_u64;
        let mut off2 = 0_u64;
        let mut saw_gap_entry = false;
        let mut tab1_updates = 0_usize;
        let mut tab2_updates = 0_usize;

        let drain_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while !(received1.len() == expected1.len()
            && received2.len() == expected2.len()
            && saw_gap_entry)
        {
            let update = tokio::time::timeout_at(drain_deadline, updates.recv())
                .await?
                .expect("update channel must remain open");
            if let BridgeUpdate::TerminalOutput {
                tab_id,
                stream_offset,
                data,
                gap_detected,
                ..
            } = update
            {
                if tab_id == tab1_id {
                    tab1_updates += 1;
                    if gap_detected {
                        assert_eq!(stream_offset, gap_offset);
                        assert_eq!(data, gap_payload);
                        saw_gap_entry = true;
                    } else {
                        assert_eq!(stream_offset, off1);
                        off1 += data.len() as u64;
                        received1.extend_from_slice(&data);
                    }
                } else if tab_id == tab2_id {
                    tab2_updates += 1;
                    assert!(!gap_detected);
                    assert_eq!(stream_offset, off2);
                    off2 += data.len() as u64;
                    received2.extend_from_slice(&data);
                }
            }
        }
        assert_eq!(received1, expected1);
        assert_eq!(received2, expected2);
        assert!(saw_gap_entry);
        // Contiguous chunks coalesced into far fewer updates than the 300 raw chunks per tab.
        assert!(tab1_updates <= 3);
        assert!(tab2_updates <= 2);

        handle.shutdown().await;
        let _ = peer_task.await;
        Ok(())
    }
}
