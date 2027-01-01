use {
    crate::{
        acp::{
            client::AcpHolderClient,
            flow::{AcpHolderCommand, AcpHolderEvent, AcpHolderHello, AcpHolderRequestId},
        },
        client_conn::ClientId,
        holder_lifecycle::{
            is_confirmed_dead_connect_error, is_pid_confirmed_dead, remove_file_if_not_symlink,
            send_signal_ignore_esrch, terminate_session_sigterm_then_sigkill,
        },
        paths::AtcdPaths,
        store::{HolderPid, PersistedTab},
    },
    atc_protocol::{
        HarnessKind, PromptBlock, RequestId, RpcError, RpcErrorCode, TabId, UtcTimestamp,
        WorkspaceId,
    },
    core::time::Duration,
    nix::{
        errno::Errno,
        sys::signal::{Signal, killpg},
        unistd::Pid,
    },
    std::{
        collections::{HashMap, VecDeque},
        path::{Path, PathBuf},
        time::Instant,
    },
    tokio::{
        process::Child,
        sync::{mpsc, oneshot},
        task::JoinSet,
    },
};

/// Shared startup deadline for reattaching all persisted same-boot `acp-holder` sockets in parallel.
pub const STARTUP_REATTACH_DEADLINE: Duration = Duration::from_millis(500);

/// Initial exponential reconnect backoff when a live (for example, `SIGSTOP`-paused) `acp-holder`
/// does not complete its handshake immediately.
pub const ACP_HOLDER_RECONNECT_INITIAL_BACKOFF: Duration = Duration::from_millis(50);

/// Maximum exponential reconnect backoff for per-tab `acp-holder` supervision.
pub const ACP_HOLDER_RECONNECT_MAX_BACKOFF: Duration = Duration::from_secs(2);

/// Maximum number of concurrent in-flight client RPCs (`SendPrompt`, `CancelTurn`, `GetState`)
/// queued per open Agent tab before rejecting additional requests with `RpcErrorCode::IoError`.
pub const MAX_PENDING_AGENT_REQUESTS: usize = 64;

/// Maximum cumulative text bytes across queued in-flight `SendPrompt` requests per open Agent tab
/// so a paused or slow `acp-holder` cannot cause unbounded daemon memory growth.
pub const MAX_PENDING_AGENT_PROMPT_BYTES: usize = 1_048_576;

/// Initial backoff before retrying a failed SQLite header write for an Agent tab so a held SQLite
/// write lock does not pause the coordinator on every subsequent streamed token delta.
pub const AGENT_DB_SYNC_INITIAL_BACKOFF: Duration = Duration::from_secs(1);

/// Maximum backoff between repeated SQLite header write retries for a dirty Agent tab.
pub const AGENT_DB_SYNC_MAX_BACKOFF: Duration = Duration::from_secs(15);

const HOLDER_CONNECT_ATTEMPT_TIMEOUT: Duration = Duration::from_millis(500);
const HOLDER_SHUTDOWN_WRITE_TIMEOUT: Duration = Duration::from_millis(500);
const HOLDER_FALLBACK_SIGNAL_WAIT: Duration = Duration::from_millis(250);
const HOLDER_CLOSE_EXIT_POLL_INTERVAL: Duration = Duration::from_millis(15);

/// Single-map algebraic lifecycle phase of an Agent tab inside `DaemonServer`.
pub enum AgentTabPhase {
    /// Detached `acp-holder` spawn and ACP `initialize` + `session/new` handshake are in flight;
    /// no SQLite row exists yet.
    Creating(CreatingAgentTab),
    /// Tab is persisted in SQLite, visible in `DaemonSnapshot`, and supervised asynchronously.
    Active(Box<ActiveAgentTab>),
    /// `CloseAgentTab` teardown (`SIGCONT`, `Shutdown`, fallback escalation, artifact removal)
    /// is in flight; SQLite row remains until teardown completes.
    Closing(ClosingAgentTab),
    /// Holder termination and on-disk artifact cleanup already finished, but deleting the SQLite
    /// `tabs` row failed; preserved so retrying `CloseAgentTab` retries only the SQLite delete
    /// and unblocks `CloseWorkspace`.
    AwaitingDbDelete { workspace_id: WorkspaceId },
}

impl AgentTabPhase {
    /// Returns the owning [`WorkspaceId`] across every lifecycle phase.
    pub fn workspace_id(&self) -> WorkspaceId {
        match self {
            Self::Creating(creating) => creating.workspace_id,
            Self::Active(active) => active.workspace_id(),
            Self::Closing(closing) => closing.workspace_id,
            Self::AwaitingDbDelete { workspace_id } => *workspace_id,
        }
    }
}

/// Metadata tracked while a `CreateAgentTab` spawn task is running.
#[derive(Clone, Debug)]
pub struct CreatingAgentTab {
    pub workspace_id: WorkspaceId,
    pub harness: HarnessKind,
    pub requesting_client_id: ClientId,
    pub request_id: RequestId,
}

/// Metadata tracked while a `CloseAgentTab` teardown task is running.
#[derive(Clone, Debug)]
pub struct ClosingAgentTab {
    pub workspace_id: WorkspaceId,
    pub waiters: Vec<(ClientId, RequestId)>,
}

/// In-flight client RPC awaiting a correlated [`AcpHolderEvent::CommandResult`] or
/// [`AcpHolderEvent::StateSnapshot`] from `acp-holder`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PendingAgentRequest {
    SendPrompt {
        client_id: ClientId,
        request_id: RequestId,
    },
    CancelTurn {
        client_id: ClientId,
        request_id: RequestId,
    },
    GetState {
        client_id: ClientId,
        request_id: RequestId,
    },
}

impl PendingAgentRequest {
    pub const fn client_id(&self) -> ClientId {
        match self {
            Self::SendPrompt { client_id, .. }
            | Self::CancelTurn { client_id, .. }
            | Self::GetState { client_id, .. } => *client_id,
        }
    }

    pub const fn request_id(&self) -> RequestId {
        match self {
            Self::SendPrompt { request_id, .. }
            | Self::CancelTurn { request_id, .. }
            | Self::GetState { request_id, .. } => *request_id,
        }
    }
}

/// Side effects emitted when [`ActiveAgentTab::ingest_reconnected_hello`] processes a handshake.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcpHelloEffects {
    pub holder_pid_changed: Option<HolderPid>,
    pub harness_pid_changed: Option<u32>,
    pub acp_session_id_changed: Option<String>,
    pub harness_exited_changed: bool,
}

/// Latest holder connection and process metadata handed off from the per-tab supervisor task to
/// `CloseAgentTab` teardown so buffered `Reconnected` or `HarnessExited` updates are never lost.
#[derive(Debug)]
pub struct AcpCloseHandoff {
    pub client: Option<AcpHolderClient>,
    pub holder_pid: Option<HolderPid>,
    pub harness_pid: Option<u32>,
    pub harness_exited: bool,
}

/// Ownership bundle extracted from [`ActiveAgentTab::into_close_plan`] for async teardown.
pub struct CloseAcpHolderPlan {
    pub tab_id: TabId,
    pub workspace_id: WorkspaceId,
    pub holder_socket_path: PathBuf,
    pub holder_pid: Option<HolderPid>,
    pub harness_pid: Option<u32>,
    pub harness_exited: bool,
    pub spawned_child: Option<Child>,
    pub handoff_rx: oneshot::Receiver<AcpCloseHandoff>,
}

impl CloseAcpHolderPlan {
    /// Merges the latest process state observed by the supervisor task prior to handoff into this
    /// plan and returns any connected [`AcpHolderClient`] ready for `Shutdown`.
    pub fn apply_handoff(&mut self, handoff: AcpCloseHandoff) -> Option<AcpHolderClient> {
        if let Some(pid) = handoff.holder_pid {
            self.holder_pid = Some(pid);
        }
        if let Some(hpid) = handoff.harness_pid {
            self.harness_pid = Some(hpid);
        }
        if handoff.harness_exited {
            self.harness_exited = true;
        }
        handoff.client
    }
}

/// Coordinator-owned state for one persisted open Agent tab.
pub struct ActiveAgentTab {
    tab_id: TabId,
    workspace_id: WorkspaceId,
    harness: HarnessKind,
    holder_socket_path: PathBuf,
    holder_pid: Option<HolderPid>,
    harness_pid: Option<u32>,
    acp_session_id: Option<String>,
    harness_exited: bool,
    connected: bool,
    spawned_child: Option<Child>,
    supervisor_tx: mpsc::UnboundedSender<AcpSupervisorCmd>,
    next_request_id: AcpHolderRequestId,
    pending_requests: HashMap<AcpHolderRequestId, (PendingAgentRequest, usize)>,
    pending_prompt_bytes: usize,
    db_sync_dirty: bool,
    next_db_sync_retry_at: Option<Instant>,
    db_sync_backoff: Duration,
}

impl ActiveAgentTab {
    /// Constructs an [`ActiveAgentTab`] from an already-completed [`AcpHolderHello`] handshake.
    pub fn new_from_hello(
        tab_id: TabId,
        workspace_id: WorkspaceId,
        holder_socket_path: PathBuf,
        hello: &AcpHolderHello,
        spawned_child: Option<Child>,
        supervisor_tx: mpsc::UnboundedSender<AcpSupervisorCmd>,
    ) -> Self {
        let holder_pid = HolderPid::try_new(hello.holder_pid).ok();
        let harness_pid = (hello.harness_pid > 0).then_some(hello.harness_pid);
        let acp_session_id =
            (!hello.acp_session_id.is_empty()).then(|| hello.acp_session_id.clone());
        Self {
            tab_id,
            workspace_id,
            harness: hello.harness,
            holder_socket_path,
            holder_pid,
            harness_pid,
            acp_session_id,
            harness_exited: hello.harness_exited,
            connected: true,
            spawned_child,
            supervisor_tx,
            next_request_id: AcpHolderRequestId::new(1),
            pending_requests: HashMap::new(),
            pending_prompt_bytes: 0,
            db_sync_dirty: false,
            next_db_sync_retry_at: None,
            db_sync_backoff: AGENT_DB_SYNC_INITIAL_BACKOFF,
        }
    }

    /// Constructs an [`ActiveAgentTab`] whose `acp-holder` could not connect within the startup
    /// deadline (for example, a `SIGSTOP`-paused live holder).
    pub fn new_disconnected(
        tab_id: TabId,
        workspace_id: WorkspaceId,
        harness: HarnessKind,
        holder_socket_path: PathBuf,
        holder_pid: Option<HolderPid>,
        acp_session_id: Option<String>,
        supervisor_tx: mpsc::UnboundedSender<AcpSupervisorCmd>,
    ) -> Self {
        Self {
            tab_id,
            workspace_id,
            harness,
            holder_socket_path,
            holder_pid,
            harness_pid: None,
            acp_session_id,
            harness_exited: false,
            connected: false,
            spawned_child: None,
            supervisor_tx,
            next_request_id: AcpHolderRequestId::new(1),
            pending_requests: HashMap::new(),
            pending_prompt_bytes: 0,
            db_sync_dirty: false,
            next_db_sync_retry_at: None,
            db_sync_backoff: AGENT_DB_SYNC_INITIAL_BACKOFF,
        }
    }

    pub const fn tab_id(&self) -> TabId {
        self.tab_id
    }

    pub const fn workspace_id(&self) -> WorkspaceId {
        self.workspace_id
    }

    pub const fn harness(&self) -> HarnessKind {
        self.harness
    }

    pub fn holder_socket_path(&self) -> &Path {
        &self.holder_socket_path
    }

    pub const fn holder_pid(&self) -> Option<HolderPid> {
        self.holder_pid
    }

    pub const fn harness_pid(&self) -> Option<u32> {
        self.harness_pid
    }

    pub const fn is_db_sync_dirty(&self) -> bool {
        self.db_sync_dirty
    }

    /// Returns the earliest [`Instant`] at which a deferred dirty SQLite header write should be
    /// retried, or `None` when the tab's header is already synchronized with SQLite.
    pub const fn next_db_sync_retry_at(&self) -> Option<Instant> {
        if self.db_sync_dirty {
            self.next_db_sync_retry_at
        } else {
            None
        }
    }

    /// Returns `true` when this tab has an unpersisted header change AND the retry backoff
    /// window has elapsed as of `now`.
    pub fn should_retry_db_sync(&self, now: Instant) -> bool {
        self.db_sync_dirty
            && self
                .next_db_sync_retry_at
                .is_none_or(|deadline| now >= deadline)
    }

    /// Records the outcome of an attempted SQLite header write for this Agent tab.
    ///
    /// On failure (`dirty == true`), arms or doubles the retry backoff (capped at
    /// [`AGENT_DB_SYNC_MAX_BACKOFF`]) so subsequent streamed token deltas skip SQLite until the
    /// cooldown elapses. On success (`dirty == false`), clears the dirty flag and resets backoff.
    pub fn record_db_sync_outcome(&mut self, dirty: bool, now: Instant) {
        if dirty {
            self.db_sync_dirty = true;
            self.next_db_sync_retry_at = Some(now + self.db_sync_backoff);
            self.db_sync_backoff = self
                .db_sync_backoff
                .saturating_mul(2)
                .min(AGENT_DB_SYNC_MAX_BACKOFF);
        } else {
            self.db_sync_dirty = false;
            self.next_db_sync_retry_at = None;
            self.db_sync_backoff = AGENT_DB_SYNC_INITIAL_BACKOFF;
        }
    }

    pub fn acp_session_id(&self) -> Option<&str> {
        self.acp_session_id.as_deref()
    }

    pub const fn harness_exited(&self) -> bool {
        self.harness_exited
    }

    pub const fn is_connected(&self) -> bool {
        self.connected
    }

    pub fn pending_request_count(&self) -> usize {
        self.pending_requests.len()
    }

    pub const fn pending_prompt_bytes(&self) -> usize {
        self.pending_prompt_bytes
    }

    fn check_pending_request_capacity(
        &self,
        additional_prompt_bytes: usize,
    ) -> Result<(), RpcError> {
        if self.pending_requests.len() >= MAX_PENDING_AGENT_REQUESTS {
            return Err(RpcError::new(
                RpcErrorCode::IoError,
                "too many in-flight requests queued for this Agent tab",
            ));
        }
        if additional_prompt_bytes > 0
            && self
                .pending_prompt_bytes
                .saturating_add(additional_prompt_bytes)
                > MAX_PENDING_AGENT_PROMPT_BYTES
        {
            return Err(RpcError::new(
                RpcErrorCode::IoError,
                "queued prompt payload bytes exceeded per-tab limit",
            ));
        }
        Ok(())
    }

    fn alloc_request_id(&mut self) -> Result<AcpHolderRequestId, RpcError> {
        let current = self.next_request_id;
        let next = current.next().ok_or_else(|| {
            RpcError::new(
                RpcErrorCode::IoError,
                "ACP holder request identifier counter overflowed",
            )
        })?;
        self.next_request_id = next;
        Ok(current)
    }

    /// Enqueues a `SendPrompt` command toward the tab's supervisor and registers `client_request_id`
    /// for correlation against the holder's `CommandResult`.
    pub fn enqueue_send_prompt(
        &mut self,
        client_id: ClientId,
        client_request_id: RequestId,
        blocks: Vec<PromptBlock>,
        submitted_at_utc: UtcTimestamp,
    ) -> Result<AcpHolderRequestId, RpcError> {
        if !self.connected {
            return Err(RpcError::new(
                RpcErrorCode::IoError,
                "ACP holder is currently disconnected",
            ));
        }
        if self.harness_exited {
            return Err(RpcError::new(
                RpcErrorCode::IoError,
                "ACP harness process has exited",
            ));
        }
        let prompt_bytes = prompt_blocks_byte_len(&blocks);
        self.check_pending_request_capacity(prompt_bytes)?;
        let request_id = self.alloc_request_id()?;
        self.supervisor_tx
            .send(AcpSupervisorCmd::SendPrompt {
                request_id,
                blocks,
                submitted_at_utc,
            })
            .map_err(|_| {
                RpcError::new(
                    RpcErrorCode::IoError,
                    "ACP holder supervisor is not running",
                )
            })?;
        self.pending_prompt_bytes = self.pending_prompt_bytes.saturating_add(prompt_bytes);
        self.pending_requests.insert(
            request_id,
            (
                PendingAgentRequest::SendPrompt {
                    client_id,
                    request_id: client_request_id,
                },
                prompt_bytes,
            ),
        );
        Ok(request_id)
    }

    /// Enqueues a `CancelTurn` command toward the tab's supervisor and registers `client_request_id`
    /// for correlation against the holder's `CommandResult`.
    pub fn enqueue_cancel_turn(
        &mut self,
        client_id: ClientId,
        client_request_id: RequestId,
    ) -> Result<AcpHolderRequestId, RpcError> {
        if !self.connected {
            return Err(RpcError::new(
                RpcErrorCode::IoError,
                "ACP holder is currently disconnected",
            ));
        }
        self.check_pending_request_capacity(0)?;
        let request_id = self.alloc_request_id()?;
        self.supervisor_tx
            .send(AcpSupervisorCmd::CancelTurn { request_id })
            .map_err(|_| {
                RpcError::new(
                    RpcErrorCode::IoError,
                    "ACP holder supervisor is not running",
                )
            })?;
        self.pending_requests.insert(
            request_id,
            (
                PendingAgentRequest::CancelTurn {
                    client_id,
                    request_id: client_request_id,
                },
                0,
            ),
        );
        Ok(request_id)
    }

    /// Enqueues a `GetState` command toward the tab's supervisor and registers `client_request_id`
    /// for correlation against the holder's `StateSnapshot`.
    pub fn enqueue_get_state(
        &mut self,
        client_id: ClientId,
        client_request_id: RequestId,
    ) -> Result<AcpHolderRequestId, RpcError> {
        if !self.connected {
            return Err(RpcError::new(
                RpcErrorCode::IoError,
                "ACP holder is currently disconnected",
            ));
        }
        self.check_pending_request_capacity(0)?;
        let request_id = self.alloc_request_id()?;
        self.supervisor_tx
            .send(AcpSupervisorCmd::GetState { request_id })
            .map_err(|_| {
                RpcError::new(
                    RpcErrorCode::IoError,
                    "ACP holder supervisor is not running",
                )
            })?;
        self.pending_requests.insert(
            request_id,
            (
                PendingAgentRequest::GetState {
                    client_id,
                    request_id: client_request_id,
                },
                0,
            ),
        );
        Ok(request_id)
    }

    /// Removes and returns the correlated in-flight client RPC for `request_id`.
    pub fn take_pending_request(
        &mut self,
        request_id: AcpHolderRequestId,
    ) -> Option<PendingAgentRequest> {
        let (pending, prompt_bytes) = self.pending_requests.remove(&request_id)?;
        self.pending_prompt_bytes = self.pending_prompt_bytes.saturating_sub(prompt_bytes);
        Some(pending)
    }

    /// Drains every in-flight client RPC in deterministic `AcpHolderRequestId` order so callers
    /// can fail them with `RpcErrorCode::IoError` on disconnect, confirmed death, or close.
    pub fn fail_all_pending_requests(&mut self) -> Vec<PendingAgentRequest> {
        self.pending_prompt_bytes = 0;
        let mut drained: Vec<(AcpHolderRequestId, PendingAgentRequest)> = self
            .pending_requests
            .drain()
            .map(|(req_id, (pending, _))| (req_id, pending))
            .collect();
        drained.sort_by_key(|(req_id, _)| *req_id);
        drained.into_iter().map(|(_, pending)| pending).collect()
    }

    /// Drops all pending correlation entries owned by a disconnected client, returning the count removed.
    pub fn cancel_client_requests(&mut self, client_id: ClientId) -> usize {
        let before = self.pending_requests.len();
        let mut freed_bytes = 0_usize;
        self.pending_requests.retain(|_, (pending, bytes)| {
            if pending.client_id() == client_id {
                freed_bytes = freed_bytes.saturating_add(*bytes);
                false
            } else {
                true
            }
        });
        self.pending_prompt_bytes = self.pending_prompt_bytes.saturating_sub(freed_bytes);
        before.saturating_sub(self.pending_requests.len())
    }

    /// Updates holder metadata and marks this tab connected upon reattachment.
    pub fn ingest_reconnected_hello(&mut self, hello: &AcpHolderHello) -> AcpHelloEffects {
        let mut holder_pid_changed = None;
        if let Ok(new_pid) = HolderPid::try_new(hello.holder_pid)
            && self.holder_pid != Some(new_pid)
        {
            self.holder_pid = Some(new_pid);
            holder_pid_changed = Some(new_pid);
        }

        let mut harness_pid_changed = None;
        if hello.harness_pid > 0 && self.harness_pid != Some(hello.harness_pid) {
            self.harness_pid = Some(hello.harness_pid);
            harness_pid_changed = Some(hello.harness_pid);
        }

        let mut acp_session_id_changed = None;
        if !hello.acp_session_id.is_empty()
            && self.acp_session_id.as_deref() != Some(hello.acp_session_id.as_str())
        {
            self.acp_session_id = Some(hello.acp_session_id.clone());
            acp_session_id_changed = Some(hello.acp_session_id.clone());
        }

        let harness_exited_changed = self.harness_exited != hello.harness_exited;
        self.harness_exited = hello.harness_exited;
        self.connected = true;

        AcpHelloEffects {
            holder_pid_changed,
            harness_pid_changed,
            acp_session_id_changed,
            harness_exited_changed,
        }
    }

    /// Marks the holder connection disconnected and drains all in-flight waiters so the coordinator
    /// can fail them with `RpcErrorCode::IoError`.
    pub fn mark_disconnected(&mut self) -> Vec<PendingAgentRequest> {
        self.connected = false;
        self.fail_all_pending_requests()
    }

    /// Records that the underlying ACP harness process has exited while `acp-holder` remains alive.
    pub fn mark_harness_exited(&mut self) {
        self.harness_exited = true;
    }

    /// Reaps `spawned_child` non-blockingly if this daemon spawned it and it has already exited.
    pub fn try_reap_spawned_child(&mut self) {
        if let Some(child) = &mut self.spawned_child {
            match child.try_wait() {
                Ok(Some(_)) => {
                    self.spawned_child = None;
                },
                Ok(None) => {},
                Err(err) => {
                    tracing::debug!(tab_id = %self.tab_id, %err, "try_wait on spawned acp-holder failed");
                },
            }
        }
    }

    /// Tells the supervisor to drop its socket cleanly on daemon shutdown without stopping `acp-holder`.
    pub fn disconnect_for_restart(&self) {
        if let Err(err) = self
            .supervisor_tx
            .send(AcpSupervisorCmd::DisconnectForRestart)
        {
            tracing::debug!(
                tab_id = %self.tab_id,
                %err,
                "ACP holder supervisor already stopped before DisconnectForRestart"
            );
        }
    }

    /// Transitions this active tab into an owned [`CloseAcpHolderPlan`], signals its supervisor to
    /// hand off any connected [`AcpHolderClient`], and returns all pending client RPCs to fail cleanly.
    pub fn into_close_plan(mut self) -> (CloseAcpHolderPlan, Vec<PendingAgentRequest>) {
        let pending = self.fail_all_pending_requests();
        let (reply_tx, handoff_rx) = oneshot::channel();
        if let Err(err) = self
            .supervisor_tx
            .send(AcpSupervisorCmd::HandOffForClose { reply_tx })
        {
            tracing::debug!(
                tab_id = %self.tab_id,
                %err,
                "ACP holder supervisor already stopped before HandOffForClose"
            );
        }
        let plan = CloseAcpHolderPlan {
            tab_id: self.tab_id,
            workspace_id: self.workspace_id,
            holder_socket_path: self.holder_socket_path,
            holder_pid: self.holder_pid,
            harness_pid: self.harness_pid,
            harness_exited: self.harness_exited,
            spawned_child: self.spawned_child,
            handoff_rx,
        };
        (plan, pending)
    }
}

/// Commands sent from the coordinator actor to one tab's asynchronous ACP holder supervisor task.
pub enum AcpSupervisorCmd {
    SendPrompt {
        request_id: AcpHolderRequestId,
        blocks: Vec<PromptBlock>,
        submitted_at_utc: UtcTimestamp,
    },
    CancelTurn {
        request_id: AcpHolderRequestId,
    },
    GetState {
        request_id: AcpHolderRequestId,
    },
    DisconnectForRestart,
    HandOffForClose {
        reply_tx: oneshot::Sender<AcpCloseHandoff>,
    },
}

fn prompt_blocks_byte_len(blocks: &[PromptBlock]) -> usize {
    blocks
        .iter()
        .map(|block| match block {
            PromptBlock::Text { text } => text.len(),
        })
        .fold(0_usize, usize::saturating_add)
}

#[derive(Clone, Copy, Debug)]
struct SupervisorProcState {
    holder_pid: Option<HolderPid>,
    harness_pid: Option<u32>,
    harness_exited: bool,
}

impl SupervisorProcState {
    fn new(holder_pid: Option<HolderPid>) -> Self {
        Self {
            holder_pid,
            harness_pid: None,
            harness_exited: false,
        }
    }

    fn apply_hello(&mut self, hello: &AcpHolderHello) {
        if let Ok(pid) = HolderPid::try_new(hello.holder_pid) {
            self.holder_pid = Some(pid);
        }
        if hello.harness_pid > 0 {
            self.harness_pid = Some(hello.harness_pid);
        }
        self.harness_exited = hello.harness_exited;
    }

    fn build_handoff(&self, client: Option<AcpHolderClient>) -> AcpCloseHandoff {
        AcpCloseHandoff {
            client,
            holder_pid: self.holder_pid,
            harness_pid: self.harness_pid,
            harness_exited: self.harness_exited,
        }
    }
}

/// Events emitted by one tab's asynchronous ACP holder supervisor task back to the coordinator actor.
#[derive(Debug)]
pub enum AcpSupervisorEvent {
    Reconnected {
        tab_id: TabId,
        hello: AcpHolderHello,
    },
    HolderEvent {
        tab_id: TabId,
        event: AcpHolderEvent,
    },
    CommandFailed {
        tab_id: TabId,
        request_id: AcpHolderRequestId,
        error: RpcError,
    },
    Disconnected {
        tab_id: TabId,
    },
    ConfirmedDead {
        tab_id: TabId,
    },
}

/// Spawns one asynchronous `acp-holder` supervisor task into `tasks` and returns its command handle.
pub fn spawn_acp_holder_supervisor(
    tab_id: TabId,
    holder_socket_path: PathBuf,
    holder_pid: Option<HolderPid>,
    initial_connection: Option<(AcpHolderClient, AcpHolderHello)>,
    evt_tx: mpsc::Sender<AcpSupervisorEvent>,
    tasks: &mut JoinSet<()>,
) -> mpsc::UnboundedSender<AcpSupervisorCmd> {
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
    tasks.spawn(run_acp_holder_supervisor(
        tab_id,
        holder_socket_path,
        holder_pid,
        initial_connection,
        cmd_rx,
        evt_tx,
    ));
    cmd_tx
}

fn holder_cmd_request_id(cmd: &AcpHolderCommand) -> Option<AcpHolderRequestId> {
    match cmd {
        AcpHolderCommand::SendPrompt { request_id, .. }
        | AcpHolderCommand::CancelTurn { request_id }
        | AcpHolderCommand::GetState { request_id } => Some(*request_id),
        AcpHolderCommand::Shutdown => None,
    }
}

fn disconnected_rpc_error() -> RpcError {
    RpcError::new(
        RpcErrorCode::IoError,
        "ACP holder is currently disconnected",
    )
}

async fn fail_queued_disconnected_commands(
    tab_id: TabId,
    evt_tx: &mpsc::Sender<AcpSupervisorEvent>,
    cmd_rx: &mut mpsc::UnboundedReceiver<AcpSupervisorCmd>,
    client: &mut Option<AcpHolderClient>,
    proc_state: SupervisorProcState,
    pending_cmds: &mut VecDeque<AcpHolderCommand>,
) -> bool {
    while let Some(cmd) = pending_cmds.pop_front() {
        if let Some(request_id) = holder_cmd_request_id(&cmd)
            && !send_acp_supervisor_event(
                evt_tx,
                cmd_rx,
                client,
                proc_state,
                pending_cmds,
                AcpSupervisorEvent::CommandFailed {
                    tab_id,
                    request_id,
                    error: disconnected_rpc_error(),
                },
            )
            .await
        {
            return false;
        }
    }
    true
}

async fn run_acp_holder_supervisor(
    tab_id: TabId,
    holder_socket_path: PathBuf,
    initial_holder_pid: Option<HolderPid>,
    initial_connection: Option<(AcpHolderClient, AcpHolderHello)>,
    mut cmd_rx: mpsc::UnboundedReceiver<AcpSupervisorCmd>,
    evt_tx: mpsc::Sender<AcpSupervisorEvent>,
) {
    let mut proc_state = SupervisorProcState::new(initial_holder_pid);
    let (mut client, mut backoff) = match initial_connection {
        Some((c, hello)) => {
            proc_state.apply_hello(&hello);
            (Some(c), ACP_HOLDER_RECONNECT_INITIAL_BACKOFF)
        },
        None => (None, ACP_HOLDER_RECONNECT_INITIAL_BACKOFF),
    };

    let mut pending_cmds: VecDeque<AcpHolderCommand> = VecDeque::new();

    loop {
        if client.is_some() {
            // Connected phase: queue any commands buffered while sending prior events.
            while let Some(cmd) = pending_cmds.pop_front() {
                let queue_res = match client.as_mut() {
                    Some(active_client) => active_client.writer_mut().queue_command(&cmd),
                    None => break,
                };
                if let Err(err) = queue_res
                    && let Some(request_id) = holder_cmd_request_id(&cmd)
                    && !send_acp_supervisor_event(
                        &evt_tx,
                        &mut cmd_rx,
                        &mut client,
                        proc_state,
                        &mut pending_cmds,
                        AcpSupervisorEvent::CommandFailed {
                            tab_id,
                            request_id,
                            error: RpcError::new(
                                RpcErrorCode::IoError,
                                &format!("failed to encode ACP holder command: {err}"),
                            ),
                        },
                    )
                    .await
                {
                    return;
                }
            }

            let Some(active_client) = client.as_mut() else {
                continue;
            };
            let (reader, writer) = active_client.split_mut();
            let has_pending_write = writer.has_pending_bytes();
            let can_accept_more_cmds = pending_cmds.len() < MAX_PENDING_AGENT_REQUESTS
                && writer.pending_len() <= MAX_PENDING_AGENT_PROMPT_BYTES;

            enum ConnectedStep {
                Cmd(Option<AcpSupervisorCmd>),
                Event(Result<Option<AcpHolderEvent>, crate::error::DaemonError>),
                Flushed(Result<(), crate::error::DaemonError>),
            }

            let step = tokio::select! {
                biased;
                // Prioritize flushing queued RPC commands (such as `CancelTurn` or `GetState`)
                // ahead of reading incoming streaming `AgentUpdated` bursts so outbound controls
                // are never starved under heavy token output.
                res = writer.flush_pending(), if has_pending_write => ConnectedStep::Flushed(res),
                cmd = cmd_rx.recv() => ConnectedStep::Cmd(cmd),
                evt = reader.next_event() => ConnectedStep::Event(evt),
            };

            match step {
                ConnectedStep::Cmd(Some(AcpSupervisorCmd::SendPrompt {
                    request_id,
                    blocks,
                    submitted_at_utc,
                })) => {
                    if !can_accept_more_cmds {
                        if !send_acp_supervisor_event(
                            &evt_tx,
                            &mut cmd_rx,
                            &mut client,
                            proc_state,
                            &mut pending_cmds,
                            AcpSupervisorEvent::CommandFailed {
                                tab_id,
                                request_id,
                                error: RpcError::new(
                                    RpcErrorCode::IoError,
                                    "ACP holder outbound command buffer is full",
                                ),
                            },
                        )
                        .await
                        {
                            return;
                        }
                    } else {
                        pending_cmds.push_back(AcpHolderCommand::SendPrompt {
                            request_id,
                            blocks,
                            submitted_at_utc,
                        });
                    }
                },
                ConnectedStep::Cmd(Some(AcpSupervisorCmd::CancelTurn { request_id })) => {
                    if !can_accept_more_cmds {
                        if !send_acp_supervisor_event(
                            &evt_tx,
                            &mut cmd_rx,
                            &mut client,
                            proc_state,
                            &mut pending_cmds,
                            AcpSupervisorEvent::CommandFailed {
                                tab_id,
                                request_id,
                                error: RpcError::new(
                                    RpcErrorCode::IoError,
                                    "ACP holder outbound command buffer is full",
                                ),
                            },
                        )
                        .await
                        {
                            return;
                        }
                    } else {
                        pending_cmds.push_back(AcpHolderCommand::CancelTurn { request_id });
                    }
                },
                ConnectedStep::Cmd(Some(AcpSupervisorCmd::GetState { request_id })) => {
                    if !can_accept_more_cmds {
                        if !send_acp_supervisor_event(
                            &evt_tx,
                            &mut cmd_rx,
                            &mut client,
                            proc_state,
                            &mut pending_cmds,
                            AcpSupervisorEvent::CommandFailed {
                                tab_id,
                                request_id,
                                error: RpcError::new(
                                    RpcErrorCode::IoError,
                                    "ACP holder outbound command buffer is full",
                                ),
                            },
                        )
                        .await
                        {
                            return;
                        }
                    } else {
                        pending_cmds.push_back(AcpHolderCommand::GetState { request_id });
                    }
                },
                ConnectedStep::Cmd(Some(AcpSupervisorCmd::DisconnectForRestart) | None) => {
                    return;
                },
                ConnectedStep::Cmd(Some(AcpSupervisorCmd::HandOffForClose { reply_tx })) => {
                    if reply_tx
                        .send(proc_state.build_handoff(client.take()))
                        .is_err()
                    {
                        tracing::debug!(tab_id = %tab_id, "close waiter dropped before ACP holder handoff");
                    }
                    return;
                },
                ConnectedStep::Event(Ok(Some(event))) => {
                    match &event {
                        AcpHolderEvent::Hello(hello) => proc_state.apply_hello(hello),
                        AcpHolderEvent::HarnessExited { .. } => {
                            proc_state.harness_exited = true;
                        },
                        _ => {},
                    }
                    if !send_acp_supervisor_event(
                        &evt_tx,
                        &mut cmd_rx,
                        &mut client,
                        proc_state,
                        &mut pending_cmds,
                        AcpSupervisorEvent::HolderEvent { tab_id, event },
                    )
                    .await
                    {
                        return;
                    }
                },
                ConnectedStep::Event(Ok(None) | Err(_)) | ConnectedStep::Flushed(Err(_)) => {
                    client = None;
                    backoff = ACP_HOLDER_RECONNECT_INITIAL_BACKOFF;
                    if proc_state.holder_pid.is_some_and(is_pid_confirmed_dead) {
                        let _ = send_acp_supervisor_event(
                            &evt_tx,
                            &mut cmd_rx,
                            &mut client,
                            proc_state,
                            &mut pending_cmds,
                            AcpSupervisorEvent::ConfirmedDead { tab_id },
                        )
                        .await;
                        return;
                    }
                    if !send_acp_supervisor_event(
                        &evt_tx,
                        &mut cmd_rx,
                        &mut client,
                        proc_state,
                        &mut pending_cmds,
                        AcpSupervisorEvent::Disconnected { tab_id },
                    )
                    .await
                    {
                        return;
                    }
                },
                ConnectedStep::Flushed(Ok(())) => {},
            }
        } else {
            // Disconnected phase: fail any buffered commands immediately, wait `backoff`
            // (interruptible by commands without resetting the timer), then attempt non-blocking
            // `AcpHolderClient::connect` with confirmed-dead pruning detection.
            if !fail_queued_disconnected_commands(
                tab_id,
                &evt_tx,
                &mut cmd_rx,
                &mut client,
                proc_state,
                &mut pending_cmds,
            )
            .await
            {
                return;
            }

            let sleep_until = tokio::time::Instant::now() + backoff;
            loop {
                tokio::select! {
                    biased;
                    cmd = cmd_rx.recv() => {
                        match cmd {
                            Some(
                                AcpSupervisorCmd::SendPrompt { request_id, .. }
                                | AcpSupervisorCmd::CancelTurn { request_id }
                                | AcpSupervisorCmd::GetState { request_id },
                            ) => {
                                if !send_acp_supervisor_event(
                                    &evt_tx,
                                    &mut cmd_rx,
                                    &mut client,
                                    proc_state,
                                    &mut pending_cmds,
                                    AcpSupervisorEvent::CommandFailed {
                                        tab_id,
                                        request_id,
                                        error: disconnected_rpc_error(),
                                    },
                                )
                                .await
                                {
                                    return;
                                }
                                if !fail_queued_disconnected_commands(
                                    tab_id,
                                    &evt_tx,
                                    &mut cmd_rx,
                                    &mut client,
                                    proc_state,
                                    &mut pending_cmds,
                                )
                                .await
                                {
                                    return;
                                }
                            },
                            Some(AcpSupervisorCmd::DisconnectForRestart) | None => return,
                            Some(AcpSupervisorCmd::HandOffForClose { reply_tx }) => {
                                if reply_tx.send(proc_state.build_handoff(None)).is_err() {
                                    tracing::debug!(tab_id = %tab_id, "close waiter dropped before disconnected ACP handoff");
                                }
                                return;
                            },
                        }
                    }
                    () = tokio::time::sleep_until(sleep_until) => break,
                }
            }

            let connect_fut = tokio::time::timeout(
                HOLDER_CONNECT_ATTEMPT_TIMEOUT,
                AcpHolderClient::connect(&holder_socket_path),
            );
            tokio::pin!(connect_fut);

            let connect_outcome = loop {
                tokio::select! {
                    biased;
                    cmd = cmd_rx.recv() => {
                        match cmd {
                            Some(
                                AcpSupervisorCmd::SendPrompt { request_id, .. }
                                | AcpSupervisorCmd::CancelTurn { request_id }
                                | AcpSupervisorCmd::GetState { request_id },
                            ) => {
                                if !send_acp_supervisor_event(
                                    &evt_tx,
                                    &mut cmd_rx,
                                    &mut client,
                                    proc_state,
                                    &mut pending_cmds,
                                    AcpSupervisorEvent::CommandFailed {
                                        tab_id,
                                        request_id,
                                        error: disconnected_rpc_error(),
                                    },
                                )
                                .await
                                {
                                    return;
                                }
                                if !fail_queued_disconnected_commands(
                                    tab_id,
                                    &evt_tx,
                                    &mut cmd_rx,
                                    &mut client,
                                    proc_state,
                                    &mut pending_cmds,
                                )
                                .await
                                {
                                    return;
                                }
                            },
                            Some(AcpSupervisorCmd::DisconnectForRestart) | None => return,
                            Some(AcpSupervisorCmd::HandOffForClose { reply_tx }) => {
                                if reply_tx.send(proc_state.build_handoff(None)).is_err() {
                                    tracing::debug!(tab_id = %tab_id, "close waiter dropped during ACP reconnect attempt");
                                }
                                return;
                            },
                        }
                    }
                    res = &mut connect_fut => break res,
                }
            };

            match connect_outcome {
                Ok(Ok((new_client, hello))) => {
                    proc_state.apply_hello(&hello);
                    client = Some(new_client);
                    backoff = ACP_HOLDER_RECONNECT_INITIAL_BACKOFF;
                    if !send_acp_supervisor_event(
                        &evt_tx,
                        &mut cmd_rx,
                        &mut client,
                        proc_state,
                        &mut pending_cmds,
                        AcpSupervisorEvent::Reconnected { tab_id, hello },
                    )
                    .await
                    {
                        return;
                    }
                },
                Ok(Err(err)) if is_confirmed_dead_connect_error(&err) => {
                    let _ = send_acp_supervisor_event(
                        &evt_tx,
                        &mut cmd_rx,
                        &mut client,
                        proc_state,
                        &mut pending_cmds,
                        AcpSupervisorEvent::ConfirmedDead { tab_id },
                    )
                    .await;
                    return;
                },
                Ok(Err(_)) | Err(_) => {
                    if proc_state.holder_pid.is_some_and(is_pid_confirmed_dead) {
                        let _ = send_acp_supervisor_event(
                            &evt_tx,
                            &mut cmd_rx,
                            &mut client,
                            proc_state,
                            &mut pending_cmds,
                            AcpSupervisorEvent::ConfirmedDead { tab_id },
                        )
                        .await;
                        return;
                    }
                    backoff = backoff
                        .saturating_mul(2)
                        .min(ACP_HOLDER_RECONNECT_MAX_BACKOFF);
                },
            }
        }
    }
}

async fn send_acp_supervisor_event(
    evt_tx: &mpsc::Sender<AcpSupervisorEvent>,
    cmd_rx: &mut mpsc::UnboundedReceiver<AcpSupervisorCmd>,
    client: &mut Option<AcpHolderClient>,
    proc_state: SupervisorProcState,
    pending_cmds: &mut VecDeque<AcpHolderCommand>,
    event: AcpSupervisorEvent,
) -> bool {
    let mut pending_evt = Some(event);
    while let Some(evt) = pending_evt.take() {
        let permit = tokio::select! {
            biased;
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(AcpSupervisorCmd::SendPrompt {
                        request_id,
                        blocks,
                        submitted_at_utc,
                    }) => {
                        pending_cmds.push_back(AcpHolderCommand::SendPrompt {
                            request_id,
                            blocks,
                            submitted_at_utc,
                        });
                        pending_evt = Some(evt);
                        continue;
                    },
                    Some(AcpSupervisorCmd::CancelTurn { request_id }) => {
                        pending_cmds.push_back(AcpHolderCommand::CancelTurn { request_id });
                        pending_evt = Some(evt);
                        continue;
                    },
                    Some(AcpSupervisorCmd::GetState { request_id }) => {
                        pending_cmds.push_back(AcpHolderCommand::GetState { request_id });
                        pending_evt = Some(evt);
                        continue;
                    },
                    Some(AcpSupervisorCmd::DisconnectForRestart) | None => {
                        return false;
                    },
                    Some(AcpSupervisorCmd::HandOffForClose { reply_tx }) => {
                        if reply_tx
                            .send(proc_state.build_handoff(client.take()))
                            .is_err()
                        {
                            tracing::debug!("close waiter dropped before ACP holder handoff");
                        }
                        return false;
                    },
                }
            }
            res = evt_tx.reserve() => {
                match res {
                    Ok(permit) => permit,
                    Err(_) => return false,
                }
            }
        };
        permit.send(evt);
    }
    true
}

/// Outcome of attempting to reattach one persisted same-boot Agent tab during daemon startup.
pub enum AgentStartupReattachOutcome {
    Connected {
        tab: PersistedTab,
        client: AcpHolderClient,
        hello: AcpHolderHello,
    },
    /// Holder did not respond before the shared startup deadline, but is NOT confirmed dead
    /// (for example, `SIGSTOP`-paused): preserve the tab and retry in the background.
    Deferred { tab: PersistedTab },
    /// Holder termination was positively confirmed (`ENOENT`, `ECONNREFUSED`, `ESRCH`, or Linux
    /// zombie/dead state): safe to prune the tab row and remove on-disk artifacts.
    ConfirmedDead { tab: PersistedTab },
}

/// Attempts to reattach every persisted same-boot Agent tab concurrently inside a `JoinSet`
/// bounded by ONE shared `deadline` (default [`STARTUP_REATTACH_DEADLINE`] = `500` milliseconds).
pub async fn reattach_persisted_agent_tabs_in_parallel(
    paths: &AtcdPaths,
    persisted_tabs: Vec<PersistedTab>,
    shared_timeout: Duration,
) -> Vec<AgentStartupReattachOutcome> {
    if persisted_tabs.is_empty() {
        return Vec::new();
    }

    let deadline = tokio::time::Instant::now() + shared_timeout;
    let mut join_set = JoinSet::new();

    for tab in persisted_tabs {
        let sock_path = paths.holder_socket_path(tab.record.tab_id);
        join_set.spawn(async move {
            let connect_res =
                tokio::time::timeout_at(deadline, AcpHolderClient::connect(&sock_path)).await;
            match connect_res {
                Ok(Ok((client, hello))) => {
                    AgentStartupReattachOutcome::Connected { tab, client, hello }
                },
                Ok(Err(err)) if is_confirmed_dead_connect_error(&err) => {
                    AgentStartupReattachOutcome::ConfirmedDead { tab }
                },
                Ok(Err(_)) | Err(_) => {
                    if tab.holder_pid.is_some_and(is_pid_confirmed_dead) {
                        AgentStartupReattachOutcome::ConfirmedDead { tab }
                    } else {
                        AgentStartupReattachOutcome::Deferred { tab }
                    }
                },
            }
        });
    }

    let mut outcomes = Vec::new();
    while let Some(res) = join_set.join_next().await {
        match res {
            Ok(outcome) => outcomes.push(outcome),
            Err(err) => {
                tracing::debug!(%err, "startup Agent tab reattachment task terminated abnormally");
            },
        }
    }
    outcomes
}

/// Removes `holders/<tab_id>.sock` without following symlinks.
pub fn cleanup_agent_tab_artifacts(paths: &AtcdPaths, tab_id: TabId) {
    remove_file_if_not_symlink(&paths.holder_socket_path(tab_id));
}

/// Executes the fail-safe `CloseAgentTab` teardown protocol (`docs/kernel-notes.md` Section 4):
/// 1. Send `SIGCONT` to `holder_pid` **prior** to connecting or transmitting
///    [`AcpHolderCommand::Shutdown`] so a `SIGSTOP`-paused `acp-holder` wakes cleanly.
/// 2. Connect if no `connected_client` was handed off (`500`-ms timeout), refreshing `holder_pid`,
///    `harness_pid`, and `harness_exited` from [`AcpHolderHello`] and sending `SIGCONT`.
/// 3. Flush pending writes and transmit [`AcpHolderCommand::Shutdown`] (`500`-ms timeout), then
///    drain `client.next_event()` until clean EOF within `shutdown_grace + 1s`.
/// 4. Wait briefly (`200` ms when clean shutdown completed, `Duration::ZERO` otherwise) for
///    `holder_pid` / `spawned_child` exit; escalate `SIGCONT` + `SIGTERM` (`250` ms) ->
///    `SIGKILL` (`250` ms) if still alive.
/// 5. Run session-wide PGID fallback ([`terminate_session_sigterm_then_sigkill`]) over
///    `harness_pid` strictly when `!harness_exited` AND (`!clean_shutdown_completed` OR
///    `session_still_alive`), preserving PID-reuse safety whenever `harness_exited == true`.
/// 6. Reap any direct `spawned_child` handle and unlink `holder_socket_path` without following symlinks.
#[allow(clippy::too_many_arguments)]
pub async fn terminate_acp_holder_and_cleanup(
    tab_id: TabId,
    holder_socket_path: PathBuf,
    mut holder_pid: Option<HolderPid>,
    mut harness_pid: Option<u32>,
    mut harness_exited: bool,
    mut connected_client: Option<AcpHolderClient>,
    mut spawned_child: Option<Child>,
    shutdown_grace: Duration,
) {
    // Step 1: Resume any `SIGSTOP`-paused `acp-holder` BEFORE connecting or sending `Shutdown`.
    if holder_pid.is_none()
        && let Some(raw_pid) = spawned_child
            .as_ref()
            .and_then(Child::id)
            .and_then(|raw| i32::try_from(raw).ok())
            .and_then(|raw| HolderPid::try_new(raw).ok())
    {
        holder_pid = Some(raw_pid);
    }
    if let Some(hpid) = holder_pid {
        send_signal_ignore_esrch(hpid, Signal::SIGCONT);
    }

    // Step 2: Obtain an `AcpHolderClient` if not already handed off.
    if connected_client.is_none()
        && let Ok(Ok((client, hello))) = tokio::time::timeout(
            HOLDER_CONNECT_ATTEMPT_TIMEOUT,
            AcpHolderClient::connect(&holder_socket_path),
        )
        .await
    {
        if let Ok(pid) = HolderPid::try_new(hello.holder_pid) {
            holder_pid = Some(pid);
            send_signal_ignore_esrch(pid, Signal::SIGCONT);
        }
        if hello.harness_pid > 0 {
            harness_pid = Some(hello.harness_pid);
        }
        harness_exited = hello.harness_exited;
        connected_client = Some(client);
    }

    // Step 3: Flush pending writes, send `Shutdown`, and wait for clean EOF.
    let mut clean_shutdown_completed = false;
    if let Some(mut client) = connected_client.take() {
        let send_res = tokio::time::timeout(HOLDER_SHUTDOWN_WRITE_TIMEOUT, async {
            client.flush_pending().await?;
            client.send_shutdown().await
        })
        .await;

        if matches!(send_res, Ok(Ok(()))) {
            let wait_limit = shutdown_grace + Duration::from_secs(1);
            let wait_deadline = tokio::time::Instant::now() + wait_limit;
            loop {
                let remaining =
                    wait_deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    break;
                }
                match tokio::time::timeout(remaining, client.next_event()).await {
                    Ok(Ok(None)) => {
                        clean_shutdown_completed = true;
                        break;
                    },
                    Ok(Ok(Some(AcpHolderEvent::HarnessExited { .. }))) => {
                        harness_exited = true;
                    },
                    Ok(Ok(Some(AcpHolderEvent::Hello(hello)))) => {
                        if let Ok(pid) = HolderPid::try_new(hello.holder_pid) {
                            holder_pid = Some(pid);
                        }
                        if hello.harness_pid > 0 {
                            harness_pid = Some(hello.harness_pid);
                        }
                        harness_exited = hello.harness_exited;
                    },
                    Ok(Ok(Some(_))) => continue,
                    Ok(Err(_)) | Err(_) => break,
                }
            }
        }
    }

    // Step 4: Wait briefly for holder exit when `Shutdown` succeeded; otherwise escalate
    // `SIGCONT` + `SIGTERM` -> `SIGKILL` immediately.
    let mut holder_exited = if clean_shutdown_completed {
        wait_for_holder_exit(holder_pid, &mut spawned_child, Duration::from_millis(200)).await
    } else {
        wait_for_holder_exit(holder_pid, &mut spawned_child, Duration::ZERO).await
    };

    if !holder_exited {
        clean_shutdown_completed = false;
        if let Some(hpid) = holder_pid {
            send_signal_ignore_esrch(hpid, Signal::SIGCONT);
            send_signal_ignore_esrch(hpid, Signal::SIGTERM);
        }
        holder_exited =
            wait_for_holder_exit(holder_pid, &mut spawned_child, HOLDER_FALLBACK_SIGNAL_WAIT).await;
    }

    if !holder_exited {
        clean_shutdown_completed = false;
        if let Some(hpid) = holder_pid {
            send_signal_ignore_esrch(hpid, Signal::SIGKILL);
        } else if let Some(child) = &mut spawned_child
            && let Err(err) = child.start_kill()
        {
            tracing::debug!(tab_id = %tab_id, %err, "fallback kill on spawned acp-holder failed");
        }
        let _ =
            wait_for_holder_exit(holder_pid, &mut spawned_child, HOLDER_FALLBACK_SIGNAL_WAIT).await;
    }

    // Step 5: Session-wide child PGID fallback over `harness_pid` strictly when `!harness_exited`
    // and either `Shutdown` did not finish cleanly or `harness_pid`'s session still survives.
    if !harness_exited
        && let Some(hpid_raw) = harness_pid
        && let Ok(hpid_i32) = i32::try_from(hpid_raw)
        && hpid_i32 > 0
    {
        let session_pid = Pid::from_raw(hpid_i32);
        let session_still_alive = !matches!(killpg(session_pid, None), Err(Errno::ESRCH));
        if !clean_shutdown_completed || session_still_alive {
            let fallback_grace = shutdown_grace.min(Duration::from_millis(300));
            if let Err(err) = tokio::task::spawn_blocking(move || {
                terminate_session_sigterm_then_sigkill(session_pid, fallback_grace);
            })
            .await
            {
                tracing::debug!(tab_id = %tab_id, %err, "ACP session fallback teardown task failed");
            }
        }
    }

    // Step 6: Reap direct child handle if still attached and unlink socket without following symlinks.
    if let Some(mut child) = spawned_child.take() {
        match child.try_wait() {
            Ok(Some(_)) => {},
            _ => {
                if let Err(kill_err) = child.kill().await {
                    tracing::debug!(tab_id = %tab_id, %kill_err, "final SIGKILL+wait on spawned acp-holder failed");
                }
            },
        }
    }

    remove_file_if_not_symlink(&holder_socket_path);
}

async fn wait_for_holder_exit(
    holder_pid: Option<HolderPid>,
    spawned_child: &mut Option<Child>,
    timeout: Duration,
) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Some(child) = spawned_child.as_mut() {
            match child.try_wait() {
                Ok(Some(_)) => {
                    *spawned_child = None;
                    return true;
                },
                Ok(None) => {},
                Err(_) => {
                    *spawned_child = None;
                    return true;
                },
            }
        } else if let Some(hpid) = holder_pid {
            if is_pid_confirmed_dead(hpid) {
                return true;
            }
        } else {
            return true;
        }

        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(HOLDER_CLOSE_EXIT_POLL_INTERVAL).await;
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        atc_protocol::{ActivityStatus, AgentTabSnapshot, NEW_AGENT_TAB_TITLE},
    };

    fn sample_ts(offset_ms: i64) -> UtcTimestamp {
        UtcTimestamp::from_unix_millis(1_798_900_000_000 + offset_ms).expect("valid timestamp")
    }

    fn sample_hello(tab_id: TabId) -> AcpHolderHello {
        AcpHolderHello {
            tab_id,
            harness: HarnessKind::Agy,
            holder_pid: 1001,
            harness_pid: 1002,
            acp_session_id: "sess-tab-1".to_owned(),
            snapshot: AgentTabSnapshot {
                tab_id,
                title: NEW_AGENT_TAB_TITLE.to_owned(),
                status: ActivityStatus::Idle,
                prompt_count: 0,
                entries: Vec::new(),
            },
            harness_exited: false,
        }
    }

    #[test]
    fn active_agent_tab_correlates_requests_and_drains_on_disconnect_and_close() {
        let tab_id = TabId::from_bytes([0x11; 16]);
        let ws_id = WorkspaceId::from_bytes([0x22; 16]);
        let (sup_tx, mut sup_rx) = mpsc::unbounded_channel();
        let hello = sample_hello(tab_id);

        let mut tab = ActiveAgentTab::new_from_hello(
            tab_id,
            ws_id,
            PathBuf::from("/tmp/acp-holder.sock"),
            &hello,
            None,
            sup_tx,
        );
        assert!(tab.is_connected());
        assert!(!tab.harness_exited());
        assert_eq!(tab.harness(), HarnessKind::Agy);
        assert_eq!(
            tab.holder_pid(),
            Some(HolderPid::try_new(1001).expect("pid"))
        );
        assert_eq!(tab.harness_pid(), Some(1002));
        assert_eq!(tab.acp_session_id(), Some("sess-tab-1"));

        let c1 = ClientId::new(1);
        let c2 = ClientId::new(2);

        let r1 = tab
            .enqueue_send_prompt(
                c1,
                RequestId::new(10),
                vec![PromptBlock::Text {
                    text: "hello".to_owned(),
                }],
                sample_ts(1),
            )
            .expect("enqueue prompt");
        let r2 = tab
            .enqueue_cancel_turn(c2, RequestId::new(20))
            .expect("enqueue cancel");
        let r3 = tab
            .enqueue_get_state(c1, RequestId::new(30))
            .expect("enqueue state");
        let r4 = tab
            .enqueue_get_state(c2, RequestId::new(40))
            .expect("enqueue state 2");
        assert_eq!(r1, AcpHolderRequestId::new(1));
        assert_eq!(r2, AcpHolderRequestId::new(2));
        assert_eq!(r3, AcpHolderRequestId::new(3));
        assert_eq!(r4, AcpHolderRequestId::new(4));
        assert_eq!(tab.pending_request_count(), 4);

        // Verify commands were delivered to supervisor channel in order.
        assert!(matches!(
            sup_rx.try_recv().ok(),
            Some(AcpSupervisorCmd::SendPrompt { request_id, .. }) if request_id == r1
        ));
        assert!(matches!(
            sup_rx.try_recv().ok(),
            Some(AcpSupervisorCmd::CancelTurn { request_id }) if request_id == r2
        ));
        assert!(matches!(
            sup_rx.try_recv().ok(),
            Some(AcpSupervisorCmd::GetState { request_id }) if request_id == r3
        ));
        assert!(matches!(
            sup_rx.try_recv().ok(),
            Some(AcpSupervisorCmd::GetState { request_id }) if request_id == r4
        ));

        // Correlating `r1` removes only `r1`.
        assert_eq!(
            tab.take_pending_request(r1),
            Some(PendingAgentRequest::SendPrompt {
                client_id: c1,
                request_id: RequestId::new(10),
            })
        );
        assert_eq!(tab.take_pending_request(r1), None);

        // Disconnecting `c1` drops `r3` while retaining `c2`'s `r2` and `r4`.
        assert_eq!(tab.cancel_client_requests(c1), 1);
        assert_eq!(tab.pending_request_count(), 2);
        assert_eq!(tab.take_pending_request(r3), None);

        // Marking disconnected drains `r2` and `r4` in deterministic order and rejects new requests.
        let drained = tab.mark_disconnected();
        assert!(!tab.is_connected());
        assert_eq!(tab.pending_request_count(), 0);
        assert_eq!(drained, vec![
            PendingAgentRequest::CancelTurn {
                client_id: c2,
                request_id: RequestId::new(20),
            },
            PendingAgentRequest::GetState {
                client_id: c2,
                request_id: RequestId::new(40),
            },
        ]);
        let disconnected_err = tab
            .enqueue_get_state(c2, RequestId::new(50))
            .expect_err("disconnected tab must reject enqueue_get_state");
        assert_eq!(disconnected_err.code, RpcErrorCode::IoError);

        // Reconnect updates metadata and restores `is_connected()`.
        let mut reconnected_hello = hello;
        reconnected_hello.holder_pid = 2001;
        reconnected_hello.harness_pid = 2002;
        reconnected_hello.acp_session_id = "sess-tab-2".to_owned();
        reconnected_hello.harness_exited = true;
        let effects = tab.ingest_reconnected_hello(&reconnected_hello);
        assert!(tab.is_connected());
        assert!(tab.harness_exited());
        assert_eq!(effects, AcpHelloEffects {
            holder_pid_changed: Some(HolderPid::try_new(2001).expect("pid")),
            harness_pid_changed: Some(2002),
            acp_session_id_changed: Some("sess-tab-2".to_owned()),
            harness_exited_changed: true,
        });

        // After harness exit, `SendPrompt` fails with `IoError` while `GetState` still works.
        let exited_err = tab
            .enqueue_send_prompt(c2, RequestId::new(60), Vec::new(), sample_ts(2))
            .expect_err("exited harness must reject SendPrompt");
        assert_eq!(exited_err.code, RpcErrorCode::IoError);
        let r5 = tab
            .enqueue_get_state(c2, RequestId::new(61))
            .expect("GetState allowed after harness exit");
        assert!(matches!(
            sup_rx.try_recv().ok(),
            Some(AcpSupervisorCmd::GetState { request_id }) if request_id == r5
        ));

        tab.disconnect_for_restart();
        assert!(matches!(
            sup_rx.try_recv().ok(),
            Some(AcpSupervisorCmd::DisconnectForRestart)
        ));

        // `into_close_plan` drains pending `r5` and sends `HandOffForClose`.
        let (plan, close_pending) = tab.into_close_plan();
        assert_eq!(plan.tab_id, tab_id);
        assert_eq!(plan.workspace_id, ws_id);
        assert_eq!(
            plan.holder_pid,
            Some(HolderPid::try_new(2001).expect("pid"))
        );
        assert_eq!(plan.harness_pid, Some(2002));
        assert!(plan.harness_exited);
        assert_eq!(close_pending, vec![PendingAgentRequest::GetState {
            client_id: c2,
            request_id: RequestId::new(61),
        }]);
        assert!(matches!(
            sup_rx.try_recv().ok(),
            Some(AcpSupervisorCmd::HandOffForClose { .. })
        ));
    }

    #[test]
    fn agent_tab_phase_workspace_id_covers_all_variants() {
        let ws_id = WorkspaceId::from_bytes([0x33; 16]);
        let tab_id = TabId::from_bytes([0x44; 16]);
        let (sup_tx, _sup_rx) = mpsc::unbounded_channel();

        let creating = AgentTabPhase::Creating(CreatingAgentTab {
            workspace_id: ws_id,
            harness: HarnessKind::Opencode,
            requesting_client_id: ClientId::new(1),
            request_id: RequestId::new(1),
        });
        assert_eq!(creating.workspace_id(), ws_id);

        let active = AgentTabPhase::Active(Box::new(ActiveAgentTab::new_disconnected(
            tab_id,
            ws_id,
            HarnessKind::Opencode,
            PathBuf::from("/tmp/missing.sock"),
            None,
            None,
            sup_tx,
        )));
        assert_eq!(active.workspace_id(), ws_id);

        let closing = AgentTabPhase::Closing(ClosingAgentTab {
            workspace_id: ws_id,
            waiters: Vec::new(),
        });
        assert_eq!(closing.workspace_id(), ws_id);

        let awaiting = AgentTabPhase::AwaitingDbDelete {
            workspace_id: ws_id,
        };
        assert_eq!(awaiting.workspace_id(), ws_id);
    }

    #[tokio::test]
    async fn disconnected_supervisor_fails_commands_immediately_and_honors_handoff_under_backpressure()
    -> Result<(), Box<dyn core::error::Error>> {
        let tab_id = TabId::from_bytes([0x77; 16]);
        // Non-existent socket triggers confirmed-dead only after initial backoff; before backoff
        // expires, commands must fail immediately and `HandOffForClose` must preempt a full `evt_tx`.
        let (evt_tx, mut evt_rx) = mpsc::channel(1);
        let mut tasks = JoinSet::new();

        let cmd_tx = spawn_acp_holder_supervisor(
            tab_id,
            PathBuf::from("/tmp/atc-nonexistent-acp-supervisor-test.sock"),
            None,
            None,
            evt_tx,
            &mut tasks,
        );

        // Send two commands back-to-back into a capacity-1 event channel so the second blocks on
        // `evt_tx.reserve()`, then immediately send `HandOffForClose` without draining `evt_rx`.
        cmd_tx.send(AcpSupervisorCmd::GetState {
            request_id: AcpHolderRequestId::new(1),
        })?;
        cmd_tx.send(AcpSupervisorCmd::CancelTurn {
            request_id: AcpHolderRequestId::new(2),
        })?;

        // Wait until first `CommandFailed` fills `evt_tx`, then issue `HandOffForClose`.
        let first_evt = tokio::time::timeout(Duration::from_secs(2), evt_rx.recv())
            .await?
            .expect("first CommandFailed event");
        match first_evt {
            AcpSupervisorEvent::CommandFailed {
                tab_id: evt_tab,
                request_id,
                error,
            } => {
                assert_eq!(evt_tab, tab_id);
                assert_eq!(request_id, AcpHolderRequestId::new(1));
                assert_eq!(error.code, RpcErrorCode::IoError);
            },
            other => panic!("expected CommandFailed for req 1, got {other:?}"),
        }

        // Now send two more commands without reading `evt_rx` so `evt_tx` (cap 1) saturates,
        // then verify `HandOffForClose` STILL completes promptly without deadlock!
        cmd_tx.send(AcpSupervisorCmd::SendPrompt {
            request_id: AcpHolderRequestId::new(3),
            blocks: Vec::new(),
            submitted_at_utc: sample_ts(10),
        })?;
        cmd_tx.send(AcpSupervisorCmd::GetState {
            request_id: AcpHolderRequestId::new(4),
        })?;

        let (reply_tx, reply_rx) = oneshot::channel();
        cmd_tx.send(AcpSupervisorCmd::HandOffForClose { reply_tx })?;
        let handed_off = tokio::time::timeout(Duration::from_secs(2), reply_rx).await??;
        assert!(handed_off.client.is_none());
        assert!(!handed_off.harness_exited);

        while let Some(res) = tasks.join_next().await {
            res?;
        }
        Ok(())
    }

    #[test]
    fn active_agent_tab_enforces_pending_request_count_and_prompt_byte_limits() {
        let tab_id = TabId::from_bytes([0x88; 16]);
        let ws_id = WorkspaceId::from_bytes([0x89; 16]);
        let (sup_tx, _sup_rx) = mpsc::unbounded_channel();
        let hello = sample_hello(tab_id);

        let mut tab = ActiveAgentTab::new_from_hello(
            tab_id,
            ws_id,
            PathBuf::from("/tmp/acp-limits.sock"),
            &hello,
            None,
            sup_tx,
        );

        let c1 = ClientId::new(1);
        let c2 = ClientId::new(2);

        // Enforce per-tab prompt byte limit (`MAX_PENDING_AGENT_PROMPT_BYTES`).
        let half_limit = MAX_PENDING_AGENT_PROMPT_BYTES / 2;
        let p1 = tab
            .enqueue_send_prompt(
                c1,
                RequestId::new(1),
                vec![PromptBlock::Text {
                    text: "a".repeat(half_limit),
                }],
                sample_ts(1),
            )
            .expect("first half fits");
        let p2 = tab
            .enqueue_send_prompt(
                c2,
                RequestId::new(2),
                vec![PromptBlock::Text {
                    text: "b".repeat(half_limit),
                }],
                sample_ts(2),
            )
            .expect("second half fits exact cap");
        assert_eq!(tab.pending_prompt_bytes(), half_limit * 2);

        let byte_err = tab
            .enqueue_send_prompt(
                c1,
                RequestId::new(3),
                vec![PromptBlock::Text {
                    text: "x".to_owned(),
                }],
                sample_ts(3),
            )
            .expect_err("exceeding prompt byte limit must fail");
        assert_eq!(byte_err.code, RpcErrorCode::IoError);

        // Completing `p1` and disconnecting `c2` frees all prompt byte accounting.
        assert!(tab.take_pending_request(p1).is_some());
        assert_eq!(tab.pending_prompt_bytes(), half_limit);
        assert_eq!(tab.cancel_client_requests(c2), 1);
        assert_eq!(tab.pending_prompt_bytes(), 0);
        assert!(tab.take_pending_request(p2).is_none());

        // Enforce per-tab pending request count limit (`MAX_PENDING_AGENT_REQUESTS`).
        let mut req_ids = Vec::new();
        for idx in 0..MAX_PENDING_AGENT_REQUESTS {
            let id = tab
                .enqueue_get_state(c1, RequestId::new(100 + idx as u64))
                .expect("within count cap");
            req_ids.push(id);
        }
        let count_err = tab
            .enqueue_get_state(c1, RequestId::new(999))
            .expect_err("exceeding request count cap must fail");
        assert_eq!(count_err.code, RpcErrorCode::IoError);

        // Freeing one request immediately restores capacity.
        assert!(tab.take_pending_request(req_ids[0]).is_some());
        assert!(tab.enqueue_cancel_turn(c1, RequestId::new(1000)).is_ok());
    }

    #[tokio::test]
    async fn handoff_for_close_preserves_buffered_harness_exited_state_under_backpressure()
    -> Result<(), Box<dyn core::error::Error>> {
        use {
            crate::{acp::flow::encode_acp_holder_event, transport::bind_private_unix_listener},
            std::{fs, os::unix::fs::PermissionsExt},
            tokio::{io::AsyncWriteExt, net::UnixListener},
        };

        let dir = PathBuf::from(format!("/tmp/atc-handoff-exit-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir)?;
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))?;
        let sock_path = dir.join("tab.sock");

        let std_listener = bind_private_unix_listener(&sock_path)?;
        std_listener.set_nonblocking(true)?;
        let listener = UnixListener::from_std(std_listener)?;

        let tab_id = TabId::from_bytes([0x91; 16]);
        let hello = sample_hello(tab_id);
        let hello_for_server = hello.clone();

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept");
            // Send Hello (`harness_exited: false`), followed by a filler event to fill cap-1 `evt_tx`,
            // followed immediately by `HarnessExited` so the supervisor observes `HarnessExited`
            // while blocked on `evt_tx.reserve()`.
            let mut batch = encode_acp_holder_event(&AcpHolderEvent::Hello(hello_for_server))
                .expect("encode hello");
            batch.extend_from_slice(
                &encode_acp_holder_event(&AcpHolderEvent::CommandResult {
                    request_id: AcpHolderRequestId::new(1),
                    result: Ok(()),
                })
                .expect("encode filler"),
            );
            batch.extend_from_slice(
                &encode_acp_holder_event(&AcpHolderEvent::HarnessExited {
                    exit_code: Some(1),
                    signal: None,
                })
                .expect("encode harness exited"),
            );
            stream.write_all(&batch).await.expect("write batch");
            // Keep socket open until test finishes.
            let _ = tokio::time::sleep(Duration::from_secs(5)).await;
        });

        let (client, received_hello) = AcpHolderClient::connect(&sock_path).await?;
        let (evt_tx, _evt_rx) = mpsc::channel(1);
        let mut tasks = JoinSet::new();
        let cmd_tx = spawn_acp_holder_supervisor(
            tab_id,
            sock_path.clone(),
            HolderPid::try_new(received_hello.holder_pid).ok(),
            Some((client, received_hello)),
            evt_tx,
            &mut tasks,
        );

        // Allow supervisor to deliver filler event into cap-1 `evt_tx` and then block sending
        // `HarnessExited` without the coordinator draining `_evt_rx`.
        tokio::time::sleep(Duration::from_millis(50)).await;

        let (reply_tx, reply_rx) = oneshot::channel();
        cmd_tx.send(AcpSupervisorCmd::HandOffForClose { reply_tx })?;
        let handoff = tokio::time::timeout(Duration::from_secs(2), reply_rx).await??;
        assert!(handoff.client.is_some());
        assert_eq!(handoff.harness_pid, Some(1002));
        assert!(
            handoff.harness_exited,
            "HandOffForClose must carry harness_exited = true even when HarnessExited was blocked in evt_tx"
        );

        let mut plan = CloseAcpHolderPlan {
            tab_id,
            workspace_id: WorkspaceId::from_bytes([0x92; 16]),
            holder_socket_path: sock_path,
            holder_pid: None,
            harness_pid: None,
            harness_exited: false,
            spawned_child: None,
            handoff_rx: oneshot::channel().1,
        };
        let handed_client = plan.apply_handoff(handoff);
        assert!(handed_client.is_some());
        assert!(plan.harness_exited);
        assert_eq!(plan.harness_pid, Some(1002));

        server.abort();
        while let Some(res) = tasks.join_next().await {
            res?;
        }
        let _ = fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn active_agent_tab_db_sync_retry_backoff_spaces_retries_and_resets_on_success() {
        let (tx, _rx) = mpsc::unbounded_channel();
        let mut tab = ActiveAgentTab::new_disconnected(
            TabId::from_bytes([0x93; 16]),
            WorkspaceId::from_bytes([0x94; 16]),
            HarnessKind::Agy,
            PathBuf::from("/tmp/dummy.sock"),
            None,
            None,
            tx,
        );
        let t0 = Instant::now();
        assert!(!tab.is_db_sync_dirty());
        assert!(!tab.should_retry_db_sync(t0));

        // 1st failure -> 1s backoff.
        tab.record_db_sync_outcome(true, t0);
        assert!(tab.is_db_sync_dirty());
        assert!(!tab.should_retry_db_sync(t0 + Duration::from_millis(999)));
        assert!(tab.should_retry_db_sync(t0 + Duration::from_secs(1)));

        // 2nd failure -> 2s backoff.
        let t1 = t0 + Duration::from_secs(1);
        tab.record_db_sync_outcome(true, t1);
        assert!(!tab.should_retry_db_sync(t1 + Duration::from_millis(1_999)));
        assert!(tab.should_retry_db_sync(t1 + Duration::from_secs(2)));

        // 3rd, 4th, 5th failures -> 4s, 8s, 15s (capped).
        let t2 = t1 + Duration::from_secs(2);
        tab.record_db_sync_outcome(true, t2);
        assert!(!tab.should_retry_db_sync(t2 + Duration::from_millis(3_999)));
        assert!(tab.should_retry_db_sync(t2 + Duration::from_secs(4)));

        let t3 = t2 + Duration::from_secs(4);
        tab.record_db_sync_outcome(true, t3);
        assert!(!tab.should_retry_db_sync(t3 + Duration::from_millis(7_999)));
        assert!(tab.should_retry_db_sync(t3 + Duration::from_secs(8)));

        let t4 = t3 + Duration::from_secs(8);
        tab.record_db_sync_outcome(true, t4);
        assert!(!tab.should_retry_db_sync(t4 + Duration::from_millis(14_999)));
        assert!(tab.should_retry_db_sync(t4 + Duration::from_secs(15)));

        // Recovery clears dirty state and resets backoff back to 1s.
        let t5 = t4 + Duration::from_secs(15);
        tab.record_db_sync_outcome(false, t5);
        assert!(!tab.is_db_sync_dirty());
        assert!(!tab.should_retry_db_sync(t5));

        tab.record_db_sync_outcome(true, t5);
        assert!(!tab.should_retry_db_sync(t5 + Duration::from_millis(999)));
        assert!(tab.should_retry_db_sync(t5 + Duration::from_secs(1)));
    }
}
