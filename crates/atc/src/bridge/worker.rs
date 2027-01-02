//! Asynchronous multi-machine Unix/TCP socket bridge worker driving [`ClientBridgeState`].
//!
//! Each configured `[[machines]]` entry maintains an independent connection lifecycle with
//! non-blocking dialing, initial handshake timeout enforcement, `FrameDecoder` streaming,
//! prioritized outbound framing (`0x01`/`0x04` ahead of `0x03`), direct `oneshot` RPC
//! correlation via [`BridgeHandle::call`], and separated channels for snapshot-restorable
//! [`BridgeUpdate`] notifications and bounded coalesced [`TerminalOutputChunk`] delivery.

mod actor;
mod transport;

#[cfg(test)]
mod tests;

use {
    self::actor::{WorkerActor, WorkerCommand},
    crate::{
        bridge::{BridgeError, ClientBridgeState, MachinePhase, ServerHelloMeta},
        config::{MachineConfig, MachineEndpoint},
    },
    atc_protocol::{
        ActivityStatus, AgentListItem, AgentTabSnapshot, AgentsSortOrder, BootId, DaemonEvent,
        DaemonSnapshot, MachineName, RequestId, RequestOp, ResponseBody, RpcError, SeqNo,
        SequencedSnapshot, SpacesSortOrder, TabDetails, TabId, TabRecord, WorkspaceId,
        WorkspaceListItem, sort_agents, sort_workspaces,
    },
    core::{fmt, time::Duration},
    std::{collections::BTreeMap, sync::Arc, time::Instant},
    thiserror::Error,
    tokio::sync::{mpsc, oneshot, watch},
};

/// Default transport dial timeout (`5` seconds).
pub const DEFAULT_DIAL_TIMEOUT: Duration = Duration::from_secs(5);

/// Default initial handshake timeout (`10` seconds) covering `Hello` plus initial `GetSnapshot`.
pub const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Default bounded capacity of the caller-to-worker command channel.
pub const DEFAULT_COMMAND_CHANNEL_CAPACITY: usize = 256;

/// Default bounded capacity of the worker-to-UI state update channel.
pub const DEFAULT_UPDATE_CHANNEL_CAPACITY: usize = 1_024;

/// Default bounded capacity of the worker-to-UI terminal output channel.
pub const DEFAULT_TERMINAL_OUTPUT_CHANNEL_CAPACITY: usize = 256;

/// Default bounded capacity of each connection's prioritized `0x01`/`0x04` outbound channel.
pub const DEFAULT_CONTROL_OUTBOUND_CAPACITY: usize = 256;

/// Default bounded capacity of each connection's `0x03` terminal input outbound channel.
pub const DEFAULT_TERMINAL_INPUT_OUTBOUND_CAPACITY: usize = 64;

/// Default per-machine cap on queued pending terminal output frames while `terminal_output` is full.
pub const DEFAULT_MAX_PENDING_TERMINAL_UPDATES_PER_MACHINE: usize = 512;

/// Default per-machine byte cap (`4` mebibytes) on queued pending terminal output while full.
pub const DEFAULT_MAX_PENDING_TERMINAL_BYTES_PER_MACHINE: usize = 4 * 1_024 * 1_024;

/// Runtime configuration for [`spawn_bridge_worker`] and [`BridgeWorker::spawn`].
///
/// Every channel and buffer capacity is clamped internally with `.max(1)` so zero-valued
/// capacities cannot panic inside `tokio::sync::mpsc::channel`.
#[derive(Clone)]
pub struct BridgeWorkerConfig {
    /// Maximum duration allowed to establish a Unix or TCP transport stream.
    pub dial_timeout: Duration,
    /// Maximum duration allowed after transport connect to complete `Hello` and initial `GetSnapshot`.
    pub handshake_timeout: Duration,
    /// Bounded capacity of the internal [`BridgeHandle`] command channel.
    pub command_channel_capacity: usize,
    /// Bounded capacity of [`BridgeChannels::updates`].
    pub update_channel_capacity: usize,
    /// Bounded capacity of [`BridgeChannels::terminal_output`].
    pub terminal_output_channel_capacity: usize,
    /// Bounded capacity of each connection's prioritized `0x01`/`0x04` outbound frame queue.
    pub control_outbound_capacity: usize,
    /// Bounded capacity of each connection's `0x03` terminal input outbound frame queue.
    pub terminal_input_outbound_capacity: usize,
    /// Maximum distinct pending [`TerminalOutputChunk`] entries buffered per machine while full.
    pub max_pending_terminal_updates_per_machine: usize,
    /// Maximum pending terminal payload bytes buffered per machine while full.
    pub max_pending_terminal_bytes_per_machine: usize,
    /// Optional non-blocking wake callback invoked whenever a [`BridgeUpdate`] is queued or lag begins.
    pub on_update: Option<Arc<dyn Fn() + Send + Sync>>,
    /// Optional non-blocking wake callback invoked whenever a [`TerminalOutputChunk`] is queued.
    pub on_terminal_output: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl Default for BridgeWorkerConfig {
    fn default() -> Self {
        Self {
            dial_timeout: DEFAULT_DIAL_TIMEOUT,
            handshake_timeout: DEFAULT_HANDSHAKE_TIMEOUT,
            command_channel_capacity: DEFAULT_COMMAND_CHANNEL_CAPACITY,
            update_channel_capacity: DEFAULT_UPDATE_CHANNEL_CAPACITY,
            terminal_output_channel_capacity: DEFAULT_TERMINAL_OUTPUT_CHANNEL_CAPACITY,
            control_outbound_capacity: DEFAULT_CONTROL_OUTBOUND_CAPACITY,
            terminal_input_outbound_capacity: DEFAULT_TERMINAL_INPUT_OUTBOUND_CAPACITY,
            max_pending_terminal_updates_per_machine:
                DEFAULT_MAX_PENDING_TERMINAL_UPDATES_PER_MACHINE,
            max_pending_terminal_bytes_per_machine: DEFAULT_MAX_PENDING_TERMINAL_BYTES_PER_MACHINE,
            on_update: None,
            on_terminal_output: None,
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
            .field(
                "terminal_output_channel_capacity",
                &self.terminal_output_channel_capacity,
            )
            .field("control_outbound_capacity", &self.control_outbound_capacity)
            .field(
                "terminal_input_outbound_capacity",
                &self.terminal_input_outbound_capacity,
            )
            .field(
                "max_pending_terminal_updates_per_machine",
                &self.max_pending_terminal_updates_per_machine,
            )
            .field(
                "max_pending_terminal_bytes_per_machine",
                &self.max_pending_terminal_bytes_per_machine,
            )
            .field("has_on_update", &self.on_update.is_some())
            .field("has_on_terminal_output", &self.on_terminal_output.is_some())
            .finish()
    }
}

impl BridgeWorkerConfig {
    fn normalized(mut self) -> Self {
        self.command_channel_capacity = self.command_channel_capacity.max(1);
        self.update_channel_capacity = self.update_channel_capacity.max(1);
        self.terminal_output_channel_capacity = self.terminal_output_channel_capacity.max(1);
        self.control_outbound_capacity = self.control_outbound_capacity.max(1);
        self.terminal_input_outbound_capacity = self.terminal_input_outbound_capacity.max(1);
        self.max_pending_terminal_updates_per_machine =
            self.max_pending_terminal_updates_per_machine.max(1);
        self.max_pending_terminal_bytes_per_machine =
            self.max_pending_terminal_bytes_per_machine.max(1);
        self
    }
}

/// Strictly monotonic client-side generation identifying one `CreateTerminalTab` or
/// `AttachTerminalTab` session for a `(machine, tab_id)` pair.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TerminalAttachmentGeneration(u64);

impl TerminalAttachmentGeneration {
    pub(super) const fn new(raw: u64) -> Self {
        Self(raw)
    }

    #[cfg(test)]
    pub(crate) const fn new_for_test(raw: u64) -> Self {
        Self(raw)
    }

    /// Returns the underlying monotonic generation number.
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for TerminalAttachmentGeneration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Result of [`BridgeHandle::create_terminal_tab`], pairing the created [`TabRecord`] with the
/// freshly allocated client-side [`TerminalAttachmentGeneration`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreatedTerminalTab {
    pub tab: TabRecord,
    pub generation: TerminalAttachmentGeneration,
}

/// Result of [`BridgeHandle::attach_terminal_tab`], pairing the daemon's `ring_offset` with the
/// freshly allocated client-side [`TerminalAttachmentGeneration`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TerminalAttachment {
    pub ring_offset: u64,
    pub generation: TerminalAttachmentGeneration,
}

/// Result of [`BridgeHandle::get_agent_tab_state`], pairing the wire-ordered machine snapshot
/// sequence number (`snapshot_seq`) observed when `GetAgentTabState` arrived with the buffered
/// [`AgentTabSnapshot`].
///
/// Because the bridge worker processes `ServerControl::Event` and `ServerControl::Response` in
/// strict wire order, any `BridgeUpdate::DaemonEventApplied` for this machine with
/// `seq <= snapshot_seq` was already processed before this response arrived, whereas events with
/// `seq > snapshot_seq` arrived strictly afterward.
///
/// When an in-session resynchronization (`MachinePhase::Online { resync_request_id: Some(_), .. }`)
/// is in flight, `snapshot_seq` reflects the last applied sequence number prior to the resync;
/// callers should re-fetch upon receiving [`BridgeUpdate::SnapshotResynced`] or
/// [`BridgeUpdate::BecameOnline`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SequencedAgentTabState {
    pub snapshot_seq: SeqNo,
    pub snapshot: AgentTabSnapshot,
}

/// Typed failure returned by [`BridgeHandle`] asynchronous operations.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum BridgeCallError {
    /// The remote `atcd` daemon returned a structured [`RpcError`].
    #[error("daemon RPC failed ({:?}): {}", .0.code, .0.message)]
    Rpc(RpcError),

    /// The pure bridge state machine rejected the request locally (offline, unknown machine, etc.).
    #[error(transparent)]
    Bridge(#[from] BridgeError),

    /// A terminal flow-control report targeted a superseded or detached attachment generation.
    #[error(
        "stale terminal attachment generation {received} for tab '{tab_id}' on machine '{machine}' (active: {expected:?})"
    )]
    StaleTerminalAttachment {
        machine: MachineName,
        tab_id: TabId,
        expected: Option<TerminalAttachmentGeneration>,
        received: TerminalAttachmentGeneration,
    },

    /// The per-connection bounded `0x03` terminal input queue is full; the connection remains open.
    #[error("terminal input outbound queue for machine '{machine}' is full")]
    TerminalInputQueueFull { machine: MachineName },

    /// The target machine disconnected before the operation completed.
    #[error("machine disconnected before operation completed: {reason}")]
    Disconnected { reason: String },

    /// The background bridge worker has already stopped.
    #[error("bridge worker has stopped")]
    WorkerStopped,
}

/// Strictly monotonic worker-side watermark stamping every [`SequencedBridgeUpdate`] emitted on
/// [`BridgeChannels::updates`] and every [`BridgeViewSnapshot`] returned by
/// [`BridgeHandle::snapshot_view`].
///
/// Consumers compare incoming update watermarks against the last applied watermark so queued
/// notifications already covered by a fetched [`BridgeViewSnapshot`] are discarded cleanly.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BridgeUpdateSeq(u64);

impl BridgeUpdateSeq {
    /// Initial watermark prior to any emitted bridge update (`0`).
    pub const ZERO: Self = Self(0);

    /// Wraps a raw monotonic update sequence counter.
    pub const fn new(raw: u64) -> Self {
        Self(raw)
    }

    /// Returns the underlying `u64` sequence value.
    pub const fn get(self) -> u64 {
        self.0
    }

    /// Returns the next strictly greater watermark, or `None` on `u64::MAX` overflow.
    pub const fn next(self) -> Option<Self> {
        match self.0.checked_add(1) {
            Some(next) => Some(Self(next)),
            None => None,
        }
    }
}

impl fmt::Display for BridgeUpdateSeq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// [`BridgeUpdate`] paired with its strictly monotonic worker-side [`BridgeUpdateSeq`] watermark.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SequencedBridgeUpdate {
    pub seq: BridgeUpdateSeq,
    pub update: BridgeUpdate,
}

/// Snapshot-restorable machine lifecycle and state notification emitted on [`BridgeChannels::updates`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BridgeUpdate {
    /// Machine completed `Hello` plus initial `GetSnapshot` and transitioned into `Online`.
    BecameOnline {
        machine: MachineName,
        hello: ServerHelloMeta,
        seq: SeqNo,
        snapshot: DaemonSnapshot,
        reboot_detected: bool,
    },
    /// Machine replaced its in-memory snapshot after an in-session `GetSnapshot` resync.
    SnapshotResynced {
        machine: MachineName,
        seq: SeqNo,
        snapshot: DaemonSnapshot,
    },
    /// Machine applied one strictly consecutive [`DaemonEvent`] to its live replica.
    DaemonEventApplied {
        machine: MachineName,
        seq: SeqNo,
        event: DaemonEvent,
    },
    /// Machine detected a sequence gap or reducer error and issued single-flight `GetSnapshot`.
    ResyncRequested {
        machine: MachineName,
        expected_seq: Option<SeqNo>,
        received_seq: SeqNo,
        reason: String,
    },
    /// Machine transitioned into `Offline` with scheduled exponential backoff.
    WentOffline {
        machine: MachineName,
        attempt: u32,
        next_retry_at: Instant,
        reason: String,
    },
    /// Non-fatal diagnostic emitted when a response carried an unrecognized `RequestId`.
    UnexpectedRpcResponse {
        machine: MachineName,
        request_id: RequestId,
    },
    /// State update channel saturated and dropped `dropped_count` updates; call [`BridgeHandle::snapshot_view`]
    /// to resynchronize UI state cleanly.
    Lagged { dropped_count: u64 },
}

/// Binary `0x02` terminal output chunk delivered on [`BridgeChannels::terminal_output`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TerminalOutputChunk {
    pub machine: MachineName,
    pub tab_id: TabId,
    pub attachment_generation: TerminalAttachmentGeneration,
    pub stream_offset: u64,
    pub data: Vec<u8>,
    pub gap_detected: bool,
}

/// Point-in-time snapshot of one configured machine returned inside [`BridgeViewSnapshot`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BridgeMachineView {
    pub name: MachineName,
    pub endpoint: MachineEndpoint,
    pub phase: MachinePhase,
    pub consecutive_failures: u32,
    pub last_boot_id: Option<BootId>,
}

impl BridgeMachineView {
    /// Returns `true` strictly when this machine is in [`MachinePhase::Online`].
    pub const fn is_online(&self) -> bool {
        matches!(self.phase, MachinePhase::Online { .. })
    }

    /// Returns `true` strictly when this machine is in [`MachinePhase::Offline`].
    pub const fn is_offline(&self) -> bool {
        matches!(self.phase, MachinePhase::Offline { .. })
    }

    /// Returns the live [`SequencedSnapshot`] when `Online`, or `None` otherwise.
    pub fn sequenced_snapshot(&self) -> Option<&SequencedSnapshot> {
        match &self.phase {
            MachinePhase::Online { sequenced, .. } => Some(sequenced),
            MachinePhase::Connecting { .. } | MachinePhase::Offline { .. } => None,
        }
    }
}

/// Point-in-time multi-machine view returned by [`BridgeHandle::snapshot_view`].
///
/// Projection methods borrow directly from the owned machine views with zero extra cloning.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BridgeViewSnapshot {
    update_seq: BridgeUpdateSeq,
    machines: Vec<BridgeMachineView>,
    terminal_attachments: BTreeMap<(MachineName, TabId), TerminalAttachmentGeneration>,
}

impl BridgeViewSnapshot {
    pub(crate) fn from_state_and_attachments(
        state: &ClientBridgeState,
        terminal_attachments: &BTreeMap<(MachineName, TabId), TerminalAttachmentGeneration>,
        update_seq: BridgeUpdateSeq,
    ) -> Self {
        let machines = state
            .machines()
            .iter()
            .map(|conn| BridgeMachineView {
                name: conn.name().clone(),
                endpoint: conn.endpoint().clone(),
                phase: conn.phase().clone(),
                consecutive_failures: conn.consecutive_failures(),
                last_boot_id: conn.last_boot_id().cloned(),
            })
            .collect();
        Self {
            update_seq,
            machines,
            terminal_attachments: terminal_attachments.clone(),
        }
    }

    /// Returns the worker-side [`BridgeUpdateSeq`] watermark covered by this snapshot.
    pub const fn update_seq(&self) -> BridgeUpdateSeq {
        self.update_seq
    }

    /// Returns the active [`TerminalAttachmentGeneration`] for `(machine, tab_id)`, if attached.
    pub fn terminal_attachment_generation(
        &self,
        machine: &MachineName,
        tab_id: TabId,
    ) -> Option<TerminalAttachmentGeneration> {
        self.terminal_attachments
            .get(&(machine.clone(), tab_id))
            .copied()
    }

    /// Returns all configured machine views in `config.toml` order.
    pub fn machines(&self) -> &[BridgeMachineView] {
        &self.machines
    }

    /// Looks up one configured machine view by authoritative [`MachineName`].
    pub fn machine(&self, machine: &MachineName) -> Option<&BridgeMachineView> {
        self.machines.iter().find(|view| view.name == *machine)
    }

    /// Returns the live [`SequencedSnapshot`] for `machine` when `Online`, or `None` otherwise.
    pub fn machine_snapshot(&self, machine: &MachineName) -> Option<&SequencedSnapshot> {
        self.machine(machine)
            .and_then(BridgeMachineView::sequenced_snapshot)
    }

    /// Returns `true` strictly when `machine` is configured and in [`MachinePhase::Online`].
    pub fn is_machine_online(&self, machine: &MachineName) -> bool {
        self.machine(machine)
            .is_some_and(BridgeMachineView::is_online)
    }

    /// Returns `true` strictly when creating a new workspace on `machine` is permitted.
    pub fn can_create_workspace(&self, machine: &MachineName) -> bool {
        self.is_machine_online(machine)
    }

    /// Zero-clone borrowed projection of all open workspaces across all `Online` machines,
    /// sorted deterministically via [`atc_protocol::sort_workspaces`].
    pub fn sorted_workspaces(&self, order: SpacesSortOrder) -> Vec<WorkspaceListItem<'_>> {
        let total = self
            .machines
            .iter()
            .filter_map(BridgeMachineView::sequenced_snapshot)
            .map(|sequenced| sequenced.snapshot().workspaces.len())
            .sum();
        let mut items = Vec::with_capacity(total);

        for view in &self.machines {
            let Some(sequenced) = view.sequenced_snapshot() else {
                continue;
            };
            let machine_name = &view.name;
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

    /// Zero-clone borrowed projection of all open `Agent` tabs across all `Online` machines,
    /// sorted deterministically via [`atc_protocol::sort_agents`].
    pub fn sorted_agents(&self, order: AgentsSortOrder) -> Vec<AgentListItem<'_>> {
        let mut items = Vec::new();

        for view in &self.machines {
            let Some(sequenced) = view.sequenced_snapshot() else {
                continue;
            };
            let machine_name = &view.name;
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

/// Separated consumer channels returned by [`spawn_bridge_worker`].
#[derive(Debug)]
pub struct BridgeChannels {
    /// Snapshot-restorable machine lifecycle and state updates stamped with [`BridgeUpdateSeq`].
    pub updates: mpsc::Receiver<SequencedBridgeUpdate>,
    /// Bounded coalesced binary `0x02` terminal output chunks.
    pub terminal_output: mpsc::Receiver<TerminalOutputChunk>,
}

/// Entrypoint namespace for spawning the asynchronous multi-machine bridge worker.
#[derive(Debug)]
pub struct BridgeWorker;

impl BridgeWorker {
    /// Validates `machines` synchronously and spawns the asynchronous multi-machine bridge worker.
    pub fn spawn(
        machines: &[MachineConfig],
        config: BridgeWorkerConfig,
    ) -> Result<(BridgeHandle, BridgeChannels), BridgeError> {
        spawn_bridge_worker(machines, config)
    }
}

/// Validates `machines` synchronously and spawns the asynchronous multi-machine bridge worker
/// onto the current Tokio runtime.
pub fn spawn_bridge_worker(
    machines: &[MachineConfig],
    config: BridgeWorkerConfig,
) -> Result<(BridgeHandle, BridgeChannels), BridgeError> {
    let state = ClientBridgeState::from_machines(machines)?;
    let config = config.normalized();

    let (cmd_tx, cmd_rx) = mpsc::channel(config.command_channel_capacity);
    let (update_tx, update_rx) = mpsc::channel(config.update_channel_capacity);
    let (terminal_tx, terminal_rx) = mpsc::channel(config.terminal_output_channel_capacity);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (done_tx, done_rx) = watch::channel(false);

    let actor = WorkerActor::new(state, config, cmd_rx, shutdown_rx, update_tx, terminal_tx);
    let _join_handle = tokio::spawn(actor.run(done_tx));

    Ok((
        BridgeHandle {
            cmd_tx,
            shutdown_tx,
            done_rx,
        },
        BridgeChannels {
            updates: update_rx,
            terminal_output: terminal_rx,
        },
    ))
}

/// Cloneable asynchronous client handle for issuing RPCs, terminal frames, snapshots, and shutdown.
#[derive(Clone, Debug)]
pub struct BridgeHandle {
    cmd_tx: mpsc::Sender<WorkerCommand>,
    shutdown_tx: watch::Sender<bool>,
    done_rx: watch::Receiver<bool>,
}

impl BridgeHandle {
    async fn send_command(&self, cmd: WorkerCommand) -> Result<(), BridgeCallError> {
        if *self.shutdown_tx.borrow() {
            return Err(BridgeCallError::WorkerStopped);
        }
        self.cmd_tx
            .send(cmd)
            .await
            .map_err(|_| BridgeCallError::WorkerStopped)
    }

    /// Dispatches a correlated caller RPC request to `machine` and awaits its response directly.
    pub async fn call(
        &self,
        machine: &MachineName,
        op: RequestOp,
    ) -> Result<ResponseBody, BridgeCallError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.send_command(WorkerCommand::Call {
            machine: machine.clone(),
            op,
            reply: reply_tx,
        })
        .await?;
        reply_rx.await.map_err(|_| BridgeCallError::WorkerStopped)?
    }

    /// Requests a single-flight `GetSnapshot` resynchronization on `machine`.
    ///
    /// Returns `Ok(true)` if a new resynchronization request was dispatched, or `Ok(false)` if one
    /// was already in flight.
    pub async fn request_resync(&self, machine: &MachineName) -> Result<bool, BridgeCallError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.send_command(WorkerCommand::RequestResync {
            machine: machine.clone(),
            reply: reply_tx,
        })
        .await?;
        reply_rx.await.map_err(|_| BridgeCallError::WorkerStopped)?
    }

    /// Validates and queues a `0x03` binary terminal input frame for `tab_id` on `machine`.
    ///
    /// Returns [`BridgeCallError::TerminalInputQueueFull`] without disconnecting `machine` if the
    /// connection's bounded `0x03` outbound queue is full.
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
            reply: reply_tx,
        })
        .await?;
        reply_rx.await.map_err(|_| BridgeCallError::WorkerStopped)?
    }

    /// Creates a new Terminal tab on `machine` and atomically returns both its [`TabRecord`] and
    /// the newly assigned [`TerminalAttachmentGeneration`].
    ///
    /// Because `atcd` automatically attaches the requesting client stream on `CreateTerminalTab`,
    /// this method pairs the returned tab with the generation that will tag incoming
    /// [`TerminalOutputChunk`] frames and authorize [`BridgeHandle::record_terminal_consumed`].
    pub async fn create_terminal_tab(
        &self,
        machine: &MachineName,
        workspace_id: WorkspaceId,
        cols: u16,
        rows: u16,
        pixel_w: u16,
        pixel_h: u16,
    ) -> Result<CreatedTerminalTab, BridgeCallError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.send_command(WorkerCommand::CreateTerminalTab {
            machine: machine.clone(),
            workspace_id,
            cols,
            rows,
            pixel_w,
            pixel_h,
            reply: reply_tx,
        })
        .await?;
        reply_rx.await.map_err(|_| BridgeCallError::WorkerStopped)?
    }

    /// Attaches to an existing Terminal tab and atomically returns both `ring_offset` and the
    /// newly assigned [`TerminalAttachmentGeneration`].
    pub async fn attach_terminal_tab(
        &self,
        machine: &MachineName,
        tab_id: TabId,
    ) -> Result<TerminalAttachment, BridgeCallError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.send_command(WorkerCommand::AttachTerminalTab {
            machine: machine.clone(),
            tab_id,
            reply: reply_tx,
        })
        .await?;
        reply_rx.await.map_err(|_| BridgeCallError::WorkerStopped)?
    }

    /// Fetches the buffered [`AgentTabSnapshot`] for `tab_id` on `machine` stamped with the exact
    /// wire-ordered machine `SeqNo` observed by the worker actor when the response arrived.
    ///
    /// Consumers can deduplicate queued [`BridgeUpdate::DaemonEventApplied`] events by ignoring
    /// updates with `seq <= snapshot_seq` and applying updates with `seq > snapshot_seq`. If an
    /// in-session resynchronization is in flight when the response arrives, `snapshot_seq`
    /// reflects the last applied sequence number prior to the resync, and callers should re-fetch
    /// on [`BridgeUpdate::SnapshotResynced`] or [`BridgeUpdate::BecameOnline`].
    pub async fn get_agent_tab_state(
        &self,
        machine: &MachineName,
        tab_id: TabId,
    ) -> Result<SequencedAgentTabState, BridgeCallError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.send_command(WorkerCommand::GetAgentTabState {
            machine: machine.clone(),
            tab_id,
            reply: reply_tx,
        })
        .await?;
        reply_rx.await.map_err(|_| BridgeCallError::WorkerStopped)?
    }

    /// Advances the consumed byte watermark for an attached Terminal tab matching
    /// `attachment_generation` and transmits a prioritized `0x04` `TerminalAck` frame when
    /// thresholded or forced.
    ///
    /// Rejects stale reports from superseded or detached sessions with
    /// [`BridgeCallError::StaleTerminalAttachment`]. Returns `Ok(true)` if a `0x04` acknowledgment
    /// frame was queued, or `Ok(false)` otherwise.
    pub async fn record_terminal_consumed(
        &self,
        machine: &MachineName,
        tab_id: TabId,
        attachment_generation: TerminalAttachmentGeneration,
        consumed_offset: u64,
        force_ack: bool,
    ) -> Result<bool, BridgeCallError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.send_command(WorkerCommand::RecordTerminalConsumed {
            machine: machine.clone(),
            tab_id,
            attachment_generation,
            consumed_offset,
            force_ack,
            reply: reply_tx,
        })
        .await?;
        reply_rx.await.map_err(|_| BridgeCallError::WorkerStopped)?
    }

    /// Captures a consistent point-in-time [`BridgeViewSnapshot`] across all configured machines.
    pub async fn snapshot_view(&self) -> Result<BridgeViewSnapshot, BridgeCallError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.send_command(WorkerCommand::SnapshotView { reply: reply_tx })
            .await?;
        reply_rx.await.map_err(|_| BridgeCallError::WorkerStopped)
    }

    /// Requests graceful worker shutdown and awaits full transport task join.
    ///
    /// Idempotent and safe to call concurrently from multiple tasks.
    pub async fn shutdown(&self) {
        self.shutdown_tx.send_replace(true);
        let mut done_rx = self.done_rx.clone();
        match done_rx.wait_for(|&done| done).await {
            Ok(_) | Err(_) => {},
        }
    }
}
