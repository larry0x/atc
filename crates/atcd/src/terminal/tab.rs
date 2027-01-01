use {
    crate::{
        client_conn::ClientId,
        error::DaemonError,
        paths::AtcdPaths,
        store::{HolderPid, PersistedTab},
        terminal::{
            attach::{OutputFrameChunk, TerminalAttachConfig, TerminalSubscription},
            client::HolderClient,
            flow::{ClientInputFlow, HolderCommand, HolderEvent, HolderHello, TerminalWindowSize},
            holder::terminate_session_process_groups,
            ring_log::RetainedScrollback,
        },
    },
    atc_protocol::{RequestId, TabId, WorkspaceId},
    core::time::Duration,
    nix::{
        errno::Errno,
        sys::signal::{Signal, kill, killpg},
        unistd::Pid,
    },
    std::{
        collections::{HashMap, HashSet, VecDeque},
        fs,
        io::ErrorKind,
        path::{Path, PathBuf},
        time::Instant,
    },
    tokio::{
        process::Child,
        sync::{mpsc, oneshot},
        task::JoinSet,
    },
};

/// Shared startup deadline for reattaching all persisted same-boot `pty-holder` sockets in parallel.
pub const STARTUP_REATTACH_DEADLINE: Duration = Duration::from_millis(500);

/// Initial exponential reconnect backoff when a live (for example, `SIGSTOP`-paused) `pty-holder`
/// does not complete its handshake immediately.
pub const HOLDER_RECONNECT_INITIAL_BACKOFF: Duration = Duration::from_millis(50);

/// Maximum exponential reconnect backoff for per-tab `pty-holder` supervision.
pub const HOLDER_RECONNECT_MAX_BACKOFF: Duration = Duration::from_secs(2);

/// Maximum inbound `0x03` terminal input bytes buffered inside `atcd serve` per tab before
/// pausing the sending client reader (on top of `pty-holder`'s own `1`-MiB input buffer).
pub const MAX_TAB_INPUT_QUEUE_BYTES: usize = 1_048_576;

/// Maximum inbound `0x03` terminal input frames buffered inside `atcd serve` per tab before
/// pausing the sending client reader.
pub const MAX_TAB_INPUT_QUEUE_FRAMES: usize = 512;

/// Maximum payload bytes packed into one `HolderCommand::Input` frame to `pty-holder`.
pub const MAX_HOLDER_INPUT_FRAME_BYTES: usize = 65_536;

const HOLDER_CONNECT_ATTEMPT_TIMEOUT: Duration = Duration::from_millis(500);
const HOLDER_SHUTDOWN_WRITE_TIMEOUT: Duration = Duration::from_millis(500);
const HOLDER_FALLBACK_SIGNAL_WAIT: Duration = Duration::from_millis(250);
const HOLDER_CLOSE_EXIT_POLL_INTERVAL: Duration = Duration::from_millis(15);
const ORPHAN_CONNECT_TIMEOUT: Duration = Duration::from_millis(200);

/// Monotonic per-tab attachment generation identifier so stale asynchronous `RingLog` refill
/// completions from an earlier attachment cannot corrupt a freshly reattached subscription.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct AttachmentId(u64);

impl AttachmentId {
    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

/// Single-map algebraic lifecycle phase of a Terminal tab inside `DaemonServer`.
pub enum TerminalTabPhase {
    /// Detached `pty-holder` spawn and initial handshake are in flight; no SQLite row exists yet.
    Creating(CreatingTerminalTab),
    /// Tab is persisted in SQLite, visible in `DaemonSnapshot`, and supervised asynchronously.
    Active(Box<ActiveTerminalTab>),
    /// `CloseTerminalTab` teardown (`SIGCONT`, `Shutdown`, fallback escalation, artifact removal)
    /// is in flight; SQLite row remains until teardown completes.
    Closing(ClosingTerminalTab),
    /// Holder termination and on-disk artifact cleanup already finished, but deleting the SQLite
    /// `tabs` row failed; preserved so retrying `CloseTerminalTab` retries only the SQLite delete
    /// and unblocks `CloseWorkspace`.
    AwaitingDbDelete { workspace_id: WorkspaceId },
}

/// Metadata tracked while a `CreateTerminalTab` spawn task is running.
#[derive(Clone, Debug)]
pub struct CreatingTerminalTab {
    pub workspace_id: WorkspaceId,
    pub requesting_client_id: ClientId,
    pub request_id: RequestId,
    pub initial_size: TerminalWindowSize,
}

/// Metadata tracked while a `CloseTerminalTab` teardown task is running.
#[derive(Clone, Debug)]
pub struct ClosingTerminalTab {
    pub workspace_id: WorkspaceId,
    pub waiters: Vec<(ClientId, RequestId)>,
}

/// Side effects emitted when [`ActiveTerminalTab::ingest_holder_hello`] processes a handshake.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HolderHelloEffects {
    pub title_changed: Option<String>,
    pub holder_pid_changed: Option<HolderPid>,
}

/// Side effects emitted when [`ActiveTerminalTab::ingest_holder_event`] processes one event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HolderEventEffects {
    None,
    OutputAvailable,
    TitleChanged(String),
    Hello(HolderHelloEffects),
}

/// Ownership bundle extracted from [`ActiveTerminalTab::into_close_plan`] for async teardown.
pub struct CloseHolderPlan {
    pub tab_id: TabId,
    pub workspace_id: WorkspaceId,
    pub holder_socket_path: PathBuf,
    pub scrollback_dir: PathBuf,
    pub holder_pid: Option<HolderPid>,
    pub shell_pid: Option<u32>,
    pub spawned_child: Option<Child>,
    pub handoff_rx: oneshot::Receiver<Option<HolderClient>>,
}

struct ClientTerminalAttachment {
    attachment_id: AttachmentId,
    subscription: TerminalSubscription,
    refill_in_flight: bool,
}

/// Coordinator-owned state for one persisted open Terminal tab.
///
/// Stream offsets (`ring_start_offset`, `live_end_offset`) are private and mutated exclusively
/// through [`Self::ingest_holder_hello`] and [`Self::ingest_holder_event`], guaranteeing every
/// attached [`TerminalSubscription`] stays synchronized with the tab's raw `RingLog` offsets.
pub struct ActiveTerminalTab {
    tab_id: TabId,
    workspace_id: WorkspaceId,
    scrollback_dir: PathBuf,
    holder_socket_path: PathBuf,
    holder_pid: Option<HolderPid>,
    shell_pid: Option<u32>,
    child_exit_code: Option<i32>,
    pty_input_closed: bool,
    ring_start_offset: u64,
    live_end_offset: u64,
    current_title: String,
    spawned_child: Option<Child>,
    supervisor_tx: mpsc::UnboundedSender<HolderSupervisorCmd>,
    queued_input_bytes: usize,
    queued_input_frames: usize,
    paused_input_acks: Vec<oneshot::Sender<()>>,
    next_attachment_id: u64,
    attachments: HashMap<ClientId, ClientTerminalAttachment>,
}

impl ActiveTerminalTab {
    /// Constructs an [`ActiveTerminalTab`] from an already-completed [`HolderHello`] handshake.
    #[allow(clippy::too_many_arguments)]
    pub fn new_from_hello(
        tab_id: TabId,
        workspace_id: WorkspaceId,
        scrollback_dir: PathBuf,
        holder_socket_path: PathBuf,
        persisted_title: String,
        hello: &HolderHello,
        spawned_child: Option<Child>,
        supervisor_tx: mpsc::UnboundedSender<HolderSupervisorCmd>,
    ) -> Self {
        let holder_pid = HolderPid::try_new(hello.holder_pid).ok();
        let pty_input_closed = hello.pty_input_closed || hello.child_exit_code.is_some();
        Self {
            tab_id,
            workspace_id,
            scrollback_dir,
            holder_socket_path,
            holder_pid,
            shell_pid: Some(hello.shell_pid),
            child_exit_code: hello.child_exit_code,
            pty_input_closed,
            ring_start_offset: hello.ring_start_offset,
            live_end_offset: hello.ring_end_offset,
            current_title: persisted_title,
            spawned_child,
            supervisor_tx,
            queued_input_bytes: 0,
            queued_input_frames: 0,
            paused_input_acks: Vec::new(),
            next_attachment_id: 1,
            attachments: HashMap::new(),
        }
    }

    /// Constructs an [`ActiveTerminalTab`] whose `pty-holder` could not connect within the startup
    /// deadline (for example, a `SIGSTOP`-paused live holder), seeding offsets from disk `RingLog`.
    #[allow(clippy::too_many_arguments)]
    pub fn new_disconnected(
        tab_id: TabId,
        workspace_id: WorkspaceId,
        scrollback_dir: PathBuf,
        holder_socket_path: PathBuf,
        persisted_title: String,
        holder_pid: Option<HolderPid>,
        disk_ring_start: u64,
        disk_ring_end: u64,
        supervisor_tx: mpsc::UnboundedSender<HolderSupervisorCmd>,
    ) -> Self {
        Self {
            tab_id,
            workspace_id,
            scrollback_dir,
            holder_socket_path,
            holder_pid,
            shell_pid: None,
            child_exit_code: None,
            pty_input_closed: false,
            ring_start_offset: disk_ring_start,
            live_end_offset: disk_ring_end,
            current_title: persisted_title,
            spawned_child: None,
            supervisor_tx,
            queued_input_bytes: 0,
            queued_input_frames: 0,
            paused_input_acks: Vec::new(),
            next_attachment_id: 1,
            attachments: HashMap::new(),
        }
    }

    pub const fn tab_id(&self) -> TabId {
        self.tab_id
    }

    pub const fn workspace_id(&self) -> WorkspaceId {
        self.workspace_id
    }

    pub fn scrollback_dir(&self) -> &Path {
        &self.scrollback_dir
    }

    pub fn holder_socket_path(&self) -> &Path {
        &self.holder_socket_path
    }

    pub const fn holder_pid(&self) -> Option<HolderPid> {
        self.holder_pid
    }

    pub const fn shell_pid(&self) -> Option<u32> {
        self.shell_pid
    }

    pub const fn live_end_offset(&self) -> u64 {
        self.live_end_offset
    }

    pub fn attached_client_ids(&self) -> Vec<ClientId> {
        self.attachments.keys().copied().collect()
    }

    pub fn set_persisted_title(&mut self, title: String) {
        self.current_title = title;
    }

    /// Single-pipeline ingestion for initial or reattached [`HolderHello`] metadata.
    pub fn ingest_holder_hello(&mut self, hello: &HolderHello) -> HolderHelloEffects {
        let mut holder_pid_changed = None;
        if let Ok(new_pid) = HolderPid::try_new(hello.holder_pid)
            && self.holder_pid != Some(new_pid)
        {
            self.holder_pid = Some(new_pid);
            holder_pid_changed = Some(new_pid);
        }

        self.shell_pid = Some(hello.shell_pid);
        self.child_exit_code = hello.child_exit_code;
        self.pty_input_closed = hello.pty_input_closed || hello.child_exit_code.is_some();
        self.ring_start_offset = self.ring_start_offset.max(hello.ring_start_offset);
        self.live_end_offset = self.live_end_offset.max(hello.ring_end_offset);

        let child_exited = self.child_exit_code.is_some();
        for att in self.attachments.values_mut() {
            att.subscription
                .notify_holder_reattached(self.live_end_offset, child_exited);
        }
        if self.pty_input_closed {
            self.paused_input_acks.clear();
        }

        let title_changed =
            if !hello.current_title.is_empty() && hello.current_title != self.current_title {
                Some(hello.current_title.clone())
            } else {
                None
            };

        HolderHelloEffects {
            title_changed,
            holder_pid_changed,
        }
    }

    /// Single-pipeline ingestion for live [`HolderEvent`] notifications from `pty-holder`.
    pub fn ingest_holder_event(&mut self, event: HolderEvent) -> HolderEventEffects {
        match event {
            HolderEvent::Hello(hello) => {
                HolderEventEffects::Hello(self.ingest_holder_hello(&hello))
            },
            HolderEvent::Output {
                stream_offset,
                data,
            } => {
                let end = stream_offset.saturating_add(data.len() as u64);
                self.live_end_offset = self.live_end_offset.max(end);
                for att in self.attachments.values_mut() {
                    att.subscription.on_live_output(stream_offset, &data);
                }
                HolderEventEffects::OutputAvailable
            },
            HolderEvent::TitleChanged { title } => {
                if !title.is_empty() && title != self.current_title {
                    HolderEventEffects::TitleChanged(title)
                } else {
                    HolderEventEffects::None
                }
            },
            HolderEvent::ChildExited { exit_code } => {
                self.child_exit_code = Some(exit_code);
                self.pty_input_closed = true;
                self.paused_input_acks.clear();
                HolderEventEffects::None
            },
            HolderEvent::PtyInputClosed { .. } => {
                self.pty_input_closed = true;
                self.paused_input_acks.clear();
                HolderEventEffects::None
            },
            HolderEvent::InputConsumed { .. } => HolderEventEffects::None,
        }
    }

    /// Attaches (or cleanly re-attaches) `client_id` to this tab and returns the `ring_offset`
    /// watermark reported in `ResponseBody::TerminalAttached`.
    pub fn attach_client(
        &mut self,
        client_id: ClientId,
        attach_config: TerminalAttachConfig,
    ) -> u64 {
        let attachment_id = AttachmentId(self.next_attachment_id);
        self.next_attachment_id = self.next_attachment_id.saturating_add(1);
        let subscription = TerminalSubscription::new(
            attach_config,
            self.ring_start_offset,
            self.live_end_offset,
            self.child_exit_code.is_some(),
        );
        self.attachments
            .insert(client_id, ClientTerminalAttachment {
                attachment_id,
                subscription,
                refill_in_flight: false,
            });
        self.live_end_offset
    }

    pub fn detach_client(&mut self, client_id: ClientId) {
        self.attachments.remove(&client_id);
    }

    pub fn on_client_ack(&mut self, client_id: ClientId, consumed_offset: u64) {
        if let Some(att) = self.attachments.get_mut(&client_id) {
            att.subscription.on_client_ack(consumed_offset);
        }
    }

    pub fn has_emittable_output(&self, client_id: ClientId) -> bool {
        self.attachments
            .get(&client_id)
            .is_some_and(|att| att.subscription.has_emittable_output())
    }

    pub fn pop_next_output_chunk(&mut self, client_id: ClientId) -> Option<OutputFrameChunk> {
        self.attachments
            .get_mut(&client_id)
            .and_then(|att| att.subscription.pop_next_output_chunk())
    }

    /// Claims a due `RingLog` spill refill for `client_id`, returning
    /// `(attachment_id, from_offset, max_bytes)`.
    pub fn take_due_spill_refill(
        &mut self,
        client_id: ClientId,
        now: Instant,
    ) -> Option<(AttachmentId, u64, usize)> {
        let att = self.attachments.get_mut(&client_id)?;
        if att.refill_in_flight {
            return None;
        }
        let from_offset = att.subscription.spill_refill_offset(now)?;
        let max_bytes = att.subscription.queue_headroom();
        if max_bytes == 0 {
            return None;
        }
        att.refill_in_flight = true;
        Some((att.attachment_id, from_offset, max_bytes))
    }

    /// Completes an asynchronous `RingLog` spill refill for `client_id`.
    ///
    /// Ignores completions whose `attachment_id` does not match the client's current attachment
    /// (preventing a stale refill from an earlier detach/reattach generation from clearing
    /// `refill_in_flight` or skipping the beginning of the new replay). Returns `true` when the
    /// completion matched the active attachment.
    pub fn complete_spill_refill(
        &mut self,
        client_id: ClientId,
        attachment_id: AttachmentId,
        result: Result<RetainedScrollback, DaemonError>,
        now: Instant,
    ) -> bool {
        let Some(att) = self.attachments.get_mut(&client_id) else {
            return false;
        };
        if att.attachment_id != attachment_id {
            return false;
        }
        att.refill_in_flight = false;
        match result {
            Ok(retained) => {
                let outcome = att
                    .subscription
                    .ingest_ring_slice(retained.start_offset, &retained.bytes);
                if outcome.raw_bytes_advanced == 0 && !outcome.caught_up {
                    att.subscription.record_spill_read_error(now);
                }
            },
            Err(err) => {
                tracing::debug!(
                    tab_id = %self.tab_id,
                    client_id = client_id.as_u64(),
                    %err,
                    "RingLog spill refill read failed; entering exponential backoff"
                );
                att.subscription.record_spill_read_error(now);
            },
        }
        true
    }

    pub fn earliest_backoff_deadline(&self) -> Option<Instant> {
        self.attachments
            .values()
            .filter(|att| !att.refill_in_flight)
            .filter_map(|att| att.subscription.next_backoff_deadline())
            .min()
    }

    /// Enqueues inbound `0x03` PTY bytes toward the tab's `HolderSupervisor`, holding
    /// `backpressure_ack` only when this tab's bounded input backlog exceeds capacity.
    pub fn enqueue_input(&mut self, data: Vec<u8>, backpressure_ack: oneshot::Sender<()>) {
        if data.is_empty() || self.pty_input_closed {
            drop(backpressure_ack);
            return;
        }
        let len = data.len();
        if self
            .supervisor_tx
            .send(HolderSupervisorCmd::Input { data })
            .is_err()
        {
            drop(backpressure_ack);
            return;
        }
        self.queued_input_bytes = self.queued_input_bytes.saturating_add(len);
        self.queued_input_frames = self.queued_input_frames.saturating_add(1);
        if self.queued_input_bytes > MAX_TAB_INPUT_QUEUE_BYTES
            || self.queued_input_frames >= MAX_TAB_INPUT_QUEUE_FRAMES
        {
            self.paused_input_acks.push(backpressure_ack);
        } else {
            drop(backpressure_ack);
        }
    }

    /// Records bytes and frames forwarded (or discarded on PTY close) by the supervisor, waking
    /// paused client readers once backlog drops below the hysteresis threshold.
    pub fn on_input_drained(&mut self, bytes: usize, frames: usize) {
        self.queued_input_bytes = self.queued_input_bytes.saturating_sub(bytes);
        self.queued_input_frames = self.queued_input_frames.saturating_sub(frames);
        if self.queued_input_bytes <= MAX_TAB_INPUT_QUEUE_BYTES / 2
            && self.queued_input_frames <= MAX_TAB_INPUT_QUEUE_FRAMES / 2
        {
            self.paused_input_acks.clear();
        }
    }

    pub fn send_resize(&self, size: TerminalWindowSize) {
        if let Err(err) = self.supervisor_tx.send(HolderSupervisorCmd::Resize(size)) {
            tracing::debug!(tab_id = %self.tab_id, %err, "holder supervisor already stopped before Resize");
        }
    }

    /// Tells the supervisor to drop its socket cleanly on daemon shutdown without stopping `pty-holder`.
    pub fn disconnect_for_restart(&self) {
        if let Err(err) = self
            .supervisor_tx
            .send(HolderSupervisorCmd::DisconnectForRestart)
        {
            tracing::debug!(
                tab_id = %self.tab_id,
                %err,
                "holder supervisor already stopped before DisconnectForRestart"
            );
        }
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
                    tracing::debug!(tab_id = %self.tab_id, %err, "try_wait on spawned pty-holder failed");
                },
            }
        }
    }

    /// Transitions this active tab into an owned [`CloseHolderPlan`] and signals its supervisor
    /// to hand off any connected [`HolderClient`].
    pub fn into_close_plan(mut self) -> CloseHolderPlan {
        self.paused_input_acks.clear();
        let (reply_tx, handoff_rx) = oneshot::channel();
        if let Err(err) = self
            .supervisor_tx
            .send(HolderSupervisorCmd::HandOffForClose { reply_tx })
        {
            tracing::debug!(
                tab_id = %self.tab_id,
                %err,
                "holder supervisor already stopped before HandOffForClose"
            );
        }
        CloseHolderPlan {
            tab_id: self.tab_id,
            workspace_id: self.workspace_id,
            holder_socket_path: self.holder_socket_path,
            scrollback_dir: self.scrollback_dir,
            holder_pid: self.holder_pid,
            shell_pid: self.shell_pid,
            spawned_child: self.spawned_child,
            handoff_rx,
        }
    }
}

/// Commands sent from the coordinator actor to one tab's asynchronous holder supervisor task.
pub enum HolderSupervisorCmd {
    Input {
        data: Vec<u8>,
    },
    Resize(TerminalWindowSize),
    DisconnectForRestart,
    HandOffForClose {
        reply_tx: oneshot::Sender<Option<HolderClient>>,
    },
}

/// Events emitted by one tab's asynchronous holder supervisor task back to the coordinator actor.
#[derive(Debug)]
pub enum HolderSupervisorEvent {
    Reconnected {
        tab_id: TabId,
        hello: HolderHello,
    },
    HolderEvent {
        tab_id: TabId,
        event: HolderEvent,
    },
    InputDrained {
        tab_id: TabId,
        bytes: usize,
        frames: usize,
    },
    Disconnected {
        tab_id: TabId,
    },
    ConfirmedDead {
        tab_id: TabId,
    },
}

/// Spawns one asynchronous `pty-holder` supervisor task into `tasks` and returns its command handle.
pub fn spawn_holder_supervisor(
    tab_id: TabId,
    holder_socket_path: PathBuf,
    holder_pid: Option<HolderPid>,
    initial_connection: Option<(HolderClient, HolderHello)>,
    evt_tx: mpsc::Sender<HolderSupervisorEvent>,
    tasks: &mut JoinSet<()>,
) -> mpsc::UnboundedSender<HolderSupervisorCmd> {
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
    tasks.spawn(run_holder_supervisor(
        tab_id,
        holder_socket_path,
        holder_pid,
        initial_connection,
        cmd_rx,
        evt_tx,
    ));
    cmd_tx
}

async fn run_holder_supervisor(
    tab_id: TabId,
    holder_socket_path: PathBuf,
    mut holder_pid: Option<HolderPid>,
    initial_connection: Option<(HolderClient, HolderHello)>,
    mut cmd_rx: mpsc::UnboundedReceiver<HolderSupervisorCmd>,
    evt_tx: mpsc::Sender<HolderSupervisorEvent>,
) {
    let (mut client, mut input_flow, mut backoff) = match initial_connection {
        Some((c, hello)) => {
            if let Ok(pid) = HolderPid::try_new(hello.holder_pid) {
                holder_pid = Some(pid);
            }
            let flow = ClientInputFlow::from_hello(&hello);
            (Some(c), Some(flow), HOLDER_RECONNECT_INITIAL_BACKOFF)
        },
        None => (None, None, HOLDER_RECONNECT_INITIAL_BACKOFF),
    };

    let mut pending_input: VecDeque<u8> = VecDeque::new();
    let mut pending_input_frames: VecDeque<usize> = VecDeque::new();
    let mut pending_resize: Option<TerminalWindowSize> = None;

    loop {
        if let (Some(active_client), Some(flow)) = (client.as_mut(), input_flow.as_mut()) {
            // Connected phase: pack pending Resize/Input frames within `ClientInputFlow` credits
            // and concurrently drive `HolderReader::next_event` + `HolderWriter::flush_pending`.
            if let Some(size) = pending_resize.take()
                && let Err(err) = active_client
                    .writer_mut()
                    .queue_command(&HolderCommand::Resize(size))
            {
                tracing::debug!(tab_id = %tab_id, %err, "failed to encode HolderCommand::Resize");
                pending_resize = Some(size);
                client = None;
                input_flow = None;
                if !send_supervisor_event(
                    &evt_tx,
                    &mut cmd_rx,
                    &mut client,
                    &mut pending_input,
                    &mut pending_input_frames,
                    &mut pending_resize,
                    HolderSupervisorEvent::Disconnected { tab_id },
                )
                .await
                {
                    return;
                }
                continue;
            }

            let mut drained_bytes = 0_usize;
            let mut drained_frames = 0_usize;
            let mut encode_failed = false;

            while !pending_input.is_empty()
                && active_client.writer_mut().pending_len() < MAX_HOLDER_INPUT_FRAME_BYTES
            {
                match flow.reserve_chunk(pending_input.len(), MAX_HOLDER_INPUT_FRAME_BYTES) {
                    Ok(0) => break,
                    Ok(grant) => {
                        let chunk: Vec<u8> = pending_input.drain(..grant).collect();
                        let completed =
                            consume_input_frame_accounting(&mut pending_input_frames, grant);
                        drained_bytes = drained_bytes.saturating_add(grant);
                        drained_frames = drained_frames.saturating_add(completed);
                        if let Err(err) = active_client
                            .writer_mut()
                            .queue_command(&HolderCommand::Input(chunk))
                        {
                            tracing::debug!(tab_id = %tab_id, %err, "failed to encode HolderCommand::Input");
                            encode_failed = true;
                            break;
                        }
                    },
                    Err(_) => {
                        let discarded_bytes = pending_input.len();
                        let discarded_frames = pending_input_frames.len();
                        pending_input.clear();
                        pending_input_frames.clear();
                        drained_bytes = drained_bytes.saturating_add(discarded_bytes);
                        drained_frames = drained_frames.saturating_add(discarded_frames);
                        break;
                    },
                }
            }

            if (drained_bytes > 0 || drained_frames > 0)
                && !send_supervisor_event(
                    &evt_tx,
                    &mut cmd_rx,
                    &mut client,
                    &mut pending_input,
                    &mut pending_input_frames,
                    &mut pending_resize,
                    HolderSupervisorEvent::InputDrained {
                        tab_id,
                        bytes: drained_bytes,
                        frames: drained_frames,
                    },
                )
                .await
            {
                return;
            }

            if encode_failed {
                client = None;
                input_flow = None;
                if !send_supervisor_event(
                    &evt_tx,
                    &mut cmd_rx,
                    &mut client,
                    &mut pending_input,
                    &mut pending_input_frames,
                    &mut pending_resize,
                    HolderSupervisorEvent::Disconnected { tab_id },
                )
                .await
                {
                    return;
                }
                continue;
            }

            // Re-borrow after potential `send_supervisor_event` above.
            let Some(active_client) = client.as_mut() else {
                continue;
            };
            let (reader, writer) = active_client.split_mut();
            let has_pending_write = writer.has_pending_bytes();

            enum ConnectedStep {
                Cmd(Option<HolderSupervisorCmd>),
                Event(Result<Option<HolderEvent>, DaemonError>),
                Flushed(Result<(), DaemonError>),
            }

            let step = tokio::select! {
                biased;
                cmd = cmd_rx.recv() => ConnectedStep::Cmd(cmd),
                evt = reader.next_event() => ConnectedStep::Event(evt),
                res = writer.flush_pending(), if has_pending_write => ConnectedStep::Flushed(res),
            };

            match step {
                ConnectedStep::Cmd(Some(HolderSupervisorCmd::Input { data })) => {
                    if input_flow.as_ref().is_some_and(ClientInputFlow::is_closed) {
                        let bytes = data.len();
                        if !send_supervisor_event(
                            &evt_tx,
                            &mut cmd_rx,
                            &mut client,
                            &mut pending_input,
                            &mut pending_input_frames,
                            &mut pending_resize,
                            HolderSupervisorEvent::InputDrained {
                                tab_id,
                                bytes,
                                frames: 1,
                            },
                        )
                        .await
                        {
                            return;
                        }
                    } else if !data.is_empty() {
                        pending_input_frames.push_back(data.len());
                        pending_input.extend(data);
                    }
                },
                ConnectedStep::Cmd(Some(HolderSupervisorCmd::Resize(size))) => {
                    pending_resize = Some(size);
                },
                ConnectedStep::Cmd(Some(HolderSupervisorCmd::DisconnectForRestart) | None) => {
                    return;
                },
                ConnectedStep::Cmd(Some(HolderSupervisorCmd::HandOffForClose { reply_tx })) => {
                    if reply_tx.send(client.take()).is_err() {
                        tracing::debug!(tab_id = %tab_id, "close waiter dropped before holder handoff");
                    }
                    return;
                },
                ConnectedStep::Event(Ok(Some(event))) => {
                    if let Some(flow) = input_flow.as_mut() {
                        flow.observe_event(&event);
                        if flow.is_closed() && !pending_input.is_empty() {
                            let bytes = pending_input.len();
                            let frames = pending_input_frames.len();
                            pending_input.clear();
                            pending_input_frames.clear();
                            if !send_supervisor_event(
                                &evt_tx,
                                &mut cmd_rx,
                                &mut client,
                                &mut pending_input,
                                &mut pending_input_frames,
                                &mut pending_resize,
                                HolderSupervisorEvent::InputDrained {
                                    tab_id,
                                    bytes,
                                    frames,
                                },
                            )
                            .await
                            {
                                return;
                            }
                        }
                    }
                    if !send_supervisor_event(
                        &evt_tx,
                        &mut cmd_rx,
                        &mut client,
                        &mut pending_input,
                        &mut pending_input_frames,
                        &mut pending_resize,
                        HolderSupervisorEvent::HolderEvent { tab_id, event },
                    )
                    .await
                    {
                        return;
                    }
                },
                ConnectedStep::Event(Ok(None) | Err(_)) | ConnectedStep::Flushed(Err(_)) => {
                    client = None;
                    input_flow = None;
                    backoff = HOLDER_RECONNECT_INITIAL_BACKOFF;
                    if !send_supervisor_event(
                        &evt_tx,
                        &mut cmd_rx,
                        &mut client,
                        &mut pending_input,
                        &mut pending_input_frames,
                        &mut pending_resize,
                        HolderSupervisorEvent::Disconnected { tab_id },
                    )
                    .await
                    {
                        return;
                    }
                },
                ConnectedStep::Flushed(Ok(())) => {},
            }
        } else {
            // Disconnected phase: wait `backoff` (interruptible by commands), then attempt
            // non-blocking `HolderClient::connect` with confirmed-dead pruning detection.
            let sleep_until = tokio::time::Instant::now() + backoff;
            loop {
                tokio::select! {
                    biased;
                    cmd = cmd_rx.recv() => {
                        match cmd {
                            Some(HolderSupervisorCmd::Input { data }) => {
                                if !data.is_empty() {
                                    pending_input_frames.push_back(data.len());
                                    pending_input.extend(data);
                                }
                            },
                            Some(HolderSupervisorCmd::Resize(size)) => {
                                pending_resize = Some(size);
                            },
                            Some(HolderSupervisorCmd::DisconnectForRestart) | None => return,
                            Some(HolderSupervisorCmd::HandOffForClose { reply_tx }) => {
                                if reply_tx.send(None).is_err() {
                                    tracing::debug!(tab_id = %tab_id, "close waiter dropped before disconnected handoff");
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
                HolderClient::connect(&holder_socket_path),
            );
            tokio::pin!(connect_fut);

            let connect_outcome = loop {
                tokio::select! {
                    biased;
                    cmd = cmd_rx.recv() => {
                        match cmd {
                            Some(HolderSupervisorCmd::Input { data }) => {
                                if !data.is_empty() {
                                    pending_input_frames.push_back(data.len());
                                    pending_input.extend(data);
                                }
                            },
                            Some(HolderSupervisorCmd::Resize(size)) => {
                                pending_resize = Some(size);
                            },
                            Some(HolderSupervisorCmd::DisconnectForRestart) | None => return,
                            Some(HolderSupervisorCmd::HandOffForClose { reply_tx }) => {
                                if reply_tx.send(None).is_err() {
                                    tracing::debug!(tab_id = %tab_id, "close waiter dropped during reconnect attempt");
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
                    if let Ok(pid) = HolderPid::try_new(hello.holder_pid) {
                        holder_pid = Some(pid);
                    }
                    let new_flow = ClientInputFlow::from_hello(&hello);
                    if new_flow.is_closed() && !pending_input.is_empty() {
                        let bytes = pending_input.len();
                        let frames = pending_input_frames.len();
                        pending_input.clear();
                        pending_input_frames.clear();
                        if !send_supervisor_event(
                            &evt_tx,
                            &mut cmd_rx,
                            &mut client,
                            &mut pending_input,
                            &mut pending_input_frames,
                            &mut pending_resize,
                            HolderSupervisorEvent::InputDrained {
                                tab_id,
                                bytes,
                                frames,
                            },
                        )
                        .await
                        {
                            return;
                        }
                    }
                    client = Some(new_client);
                    input_flow = Some(new_flow);
                    backoff = HOLDER_RECONNECT_INITIAL_BACKOFF;
                    if !send_supervisor_event(
                        &evt_tx,
                        &mut cmd_rx,
                        &mut client,
                        &mut pending_input,
                        &mut pending_input_frames,
                        &mut pending_resize,
                        HolderSupervisorEvent::Reconnected { tab_id, hello },
                    )
                    .await
                    {
                        return;
                    }
                },
                Ok(Err(err)) if is_confirmed_dead_connect_error(&err) => {
                    let _ = send_supervisor_event(
                        &evt_tx,
                        &mut cmd_rx,
                        &mut client,
                        &mut pending_input,
                        &mut pending_input_frames,
                        &mut pending_resize,
                        HolderSupervisorEvent::ConfirmedDead { tab_id },
                    )
                    .await;
                    return;
                },
                Ok(Err(_)) | Err(_) => {
                    if holder_pid.is_some_and(is_pid_confirmed_dead) {
                        let _ = send_supervisor_event(
                            &evt_tx,
                            &mut cmd_rx,
                            &mut client,
                            &mut pending_input,
                            &mut pending_input_frames,
                            &mut pending_resize,
                            HolderSupervisorEvent::ConfirmedDead { tab_id },
                        )
                        .await;
                        return;
                    }
                    backoff = backoff.saturating_mul(2).min(HOLDER_RECONNECT_MAX_BACKOFF);
                },
            }
        }
    }
}

fn consume_input_frame_accounting(frames: &mut VecDeque<usize>, mut grant: usize) -> usize {
    let mut completed = 0_usize;
    while grant > 0 {
        let Some(front) = frames.front_mut() else {
            break;
        };
        if *front <= grant {
            grant -= *front;
            let _ = frames.pop_front();
            completed += 1;
        } else {
            *front -= grant;
            grant = 0;
        }
    }
    completed
}

async fn send_supervisor_event(
    evt_tx: &mpsc::Sender<HolderSupervisorEvent>,
    cmd_rx: &mut mpsc::UnboundedReceiver<HolderSupervisorCmd>,
    client: &mut Option<HolderClient>,
    pending_input: &mut VecDeque<u8>,
    pending_input_frames: &mut VecDeque<usize>,
    pending_resize: &mut Option<TerminalWindowSize>,
    event: HolderSupervisorEvent,
) -> bool {
    let mut pending_evt = Some(event);
    while let Some(evt) = pending_evt.take() {
        let permit = tokio::select! {
            biased;
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(HolderSupervisorCmd::Input { data }) => {
                        if !data.is_empty() {
                            pending_input_frames.push_back(data.len());
                            pending_input.extend(data);
                        }
                        pending_evt = Some(evt);
                        continue;
                    },
                    Some(HolderSupervisorCmd::Resize(size)) => {
                        *pending_resize = Some(size);
                        pending_evt = Some(evt);
                        continue;
                    },
                    Some(HolderSupervisorCmd::DisconnectForRestart) | None => {
                        return false;
                    },
                    Some(HolderSupervisorCmd::HandOffForClose { reply_tx }) => {
                        if reply_tx.send(client.take()).is_err() {
                            tracing::debug!("close waiter dropped before holder handoff");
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

/// Outcome of attempting to reattach one persisted same-boot Terminal tab during daemon startup.
pub enum StartupReattachOutcome {
    Connected {
        tab: PersistedTab,
        client: HolderClient,
        hello: HolderHello,
    },
    /// Holder did not respond before the shared startup deadline, but is NOT confirmed dead
    /// (for example, `SIGSTOP`-paused): preserve the tab and retry in the background.
    Deferred { tab: PersistedTab },
    /// Holder termination was positively confirmed (`ENOENT`, `ECONNREFUSED`, `ESRCH`, or Linux
    /// zombie/dead state): safe to prune the tab row and remove on-disk artifacts.
    ConfirmedDead { tab: PersistedTab },
}

/// Attempts to reattach every persisted same-boot Terminal tab concurrently inside a `JoinSet`
/// bounded by ONE shared `deadline` (default `500` milliseconds).
pub async fn reattach_persisted_tabs_in_parallel(
    paths: &AtcdPaths,
    persisted_tabs: Vec<PersistedTab>,
    shared_timeout: Duration,
) -> Vec<StartupReattachOutcome> {
    if persisted_tabs.is_empty() {
        return Vec::new();
    }

    let deadline = tokio::time::Instant::now() + shared_timeout;
    let mut join_set = JoinSet::new();

    for tab in persisted_tabs {
        let sock_path = paths.holder_socket_path(tab.record.tab_id);
        join_set.spawn(async move {
            let connect_res =
                tokio::time::timeout_at(deadline, HolderClient::connect(&sock_path)).await;
            match connect_res {
                Ok(Ok((client, hello))) => StartupReattachOutcome::Connected { tab, client, hello },
                Ok(Err(err)) if is_confirmed_dead_connect_error(&err) => {
                    StartupReattachOutcome::ConfirmedDead { tab }
                },
                Ok(Err(_)) | Err(_) => {
                    if tab.holder_pid.is_some_and(is_pid_confirmed_dead) {
                        StartupReattachOutcome::ConfirmedDead { tab }
                    } else {
                        StartupReattachOutcome::Deferred { tab }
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
                tracing::debug!(%err, "startup tab reattachment task terminated abnormally");
            },
        }
    }
    outcomes
}

/// Sweeps orphaned `holders/<tab_id>.sock` sockets and `scrollback/<tab_id>/` directories on disk
/// whose `TabId` is absent from `known_tabs`, shutting down any still-running orphaned holders.
pub async fn sweep_same_boot_orphans(
    paths: &AtcdPaths,
    known_tabs: &HashSet<TabId>,
    shutdown_grace: Duration,
) {
    let mut orphan_sockets: Vec<(TabId, PathBuf)> = Vec::new();
    if let Ok(entries) = fs::read_dir(&paths.holders_dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            let Some(file_name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            let Some(stem) = file_name.strip_suffix(".sock") else {
                continue;
            };
            let Ok(tab_id) = TabId::try_new(stem) else {
                continue;
            };
            if known_tabs.contains(&tab_id) {
                continue;
            }
            if fs::symlink_metadata(&path)
                .map(|m| m.file_type().is_symlink())
                .unwrap_or(true)
            {
                continue;
            }
            orphan_sockets.push((tab_id, path));
        }
    }

    let mut preserved_orphan_tabs: HashSet<TabId> = HashSet::new();
    for (tab_id, sock_path) in orphan_sockets {
        let scrollback_dir = paths.tab_scrollback_dir(tab_id);
        let maybe_connected =
            tokio::time::timeout(ORPHAN_CONNECT_TIMEOUT, HolderClient::connect(&sock_path)).await;
        match maybe_connected {
            Ok(Ok((client, hello))) => {
                let holder_pid = HolderPid::try_new(hello.holder_pid).ok();
                terminate_holder_and_cleanup(
                    tab_id,
                    sock_path,
                    scrollback_dir,
                    holder_pid,
                    Some(hello.shell_pid),
                    Some(client),
                    None,
                    shutdown_grace,
                )
                .await;
            },
            Ok(Err(err)) if is_confirmed_dead_connect_error(&err) => {
                remove_file_if_not_symlink(&sock_path);
            },
            Ok(Err(err)) => {
                tracing::debug!(
                    %tab_id,
                    %err,
                    "preserving orphan holder socket and scrollback after non-confirmed-dead error"
                );
                preserved_orphan_tabs.insert(tab_id);
            },
            Err(_) => {
                tracing::debug!(
                    %tab_id,
                    "preserving orphan holder socket and scrollback after handshake timeout"
                );
                preserved_orphan_tabs.insert(tab_id);
            },
        }
    }

    if let Ok(entries) = fs::read_dir(&paths.scrollback_dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            let Some(file_name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            let Ok(tab_id) = TabId::try_new(&file_name) else {
                continue;
            };
            if known_tabs.contains(&tab_id) || preserved_orphan_tabs.contains(&tab_id) {
                continue;
            }
            remove_dir_all_if_not_symlink(&path);
        }
    }
}

/// Removes `holders/<tab_id>.sock` and `scrollback/<tab_id>/` without following symlinks.
pub fn cleanup_tab_artifacts(paths: &AtcdPaths, tab_id: TabId) {
    remove_file_if_not_symlink(&paths.holder_socket_path(tab_id));
    remove_dir_all_if_not_symlink(&paths.tab_scrollback_dir(tab_id));
}

/// Executes the fail-safe `CloseTerminalTab` teardown protocol (`docs/kernel-notes.md` Section 4):
/// 1. Send `SIGCONT` to `holder_pid` **prior** to transmitting `HolderCommand::Shutdown` so a
///    `SIGSTOP`-paused `pty-holder` wakes and executes its own session-wide shutdown.
/// 2. Transmit `HolderCommand::Shutdown` (connecting briefly if not already connected) and wait
///    for clean EOF / holder termination within `shutdown_grace + 1s`.
/// 3. Escalate `SIGCONT` + `SIGTERM` -> `SIGKILL` against `holder_pid` if still alive, and invoke
///    [`terminate_session_process_groups`] directly over `shell_pid` whenever fallback escalation
///    occurred or `shell_pid`'s process group still survives.
/// 4. Reap any direct `spawned_child` handle and delete `holders/<tab_id>.sock` and `scrollback/<tab_id>/`.
#[allow(clippy::too_many_arguments)]
pub async fn terminate_holder_and_cleanup(
    tab_id: TabId,
    holder_socket_path: PathBuf,
    scrollback_dir: PathBuf,
    mut holder_pid: Option<HolderPid>,
    mut shell_pid: Option<u32>,
    mut connected_client: Option<HolderClient>,
    mut spawned_child: Option<Child>,
    shutdown_grace: Duration,
) {
    // Step 1: Resume any `SIGSTOP`-paused `pty-holder` BEFORE sending `Shutdown` or waiting.
    if let Some(hpid) = holder_pid {
        send_signal_ignore_esrch(hpid, Signal::SIGCONT);
    }

    // Step 2: Obtain a `HolderClient` if not already connected.
    if connected_client.is_none()
        && let Ok(Ok((client, hello))) = tokio::time::timeout(
            HOLDER_CONNECT_ATTEMPT_TIMEOUT,
            HolderClient::connect(&holder_socket_path),
        )
        .await
    {
        if let Ok(pid) = HolderPid::try_new(hello.holder_pid) {
            holder_pid = Some(pid);
            send_signal_ignore_esrch(pid, Signal::SIGCONT);
        }
        shell_pid = Some(hello.shell_pid);
        connected_client = Some(client);
    }

    let mut clean_shutdown_completed = false;
    if let Some(mut client) = connected_client.take() {
        let send_res = tokio::time::timeout(HOLDER_SHUTDOWN_WRITE_TIMEOUT, async {
            client.flush_pending().await?;
            client.send_shutdown().await
        })
        .await;

        if matches!(send_res, Ok(Ok(()))) {
            // Wait for `pty-holder` to execute its full SIGHUP -> SIGTERM -> SIGKILL child
            // shutdown and close the socket cleanly.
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
                    Ok(Ok(Some(_))) => continue,
                    Ok(Err(_)) | Err(_) => break,
                }
            }
        }
    }

    // Step 3: Wait briefly for holder exit/reaping when `Shutdown` succeeded; otherwise escalate
    // SIGCONT+SIGTERM -> SIGKILL immediately so an abandoned pre-readiness process cannot finish
    // launching a child shell during an idle wait window.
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
            tracing::debug!(tab_id = %tab_id, %err, "fallback kill on spawned pty-holder failed");
        }
        let _ =
            wait_for_holder_exit(holder_pid, &mut spawned_child, HOLDER_FALLBACK_SIGNAL_WAIT).await;
    }

    // Step 4: Session-wide child PGID fallback whenever `Shutdown` did not finish cleanly OR any
    // process in `shell_pid`'s session still responds to `killpg(..., None)`.
    if let Some(spid_raw) = shell_pid
        && let Ok(spid_i32) = i32::try_from(spid_raw)
        && spid_i32 > 0
    {
        let session_pid = Pid::from_raw(spid_i32);
        let session_still_alive = !matches!(killpg(session_pid, None), Err(Errno::ESRCH));
        if !clean_shutdown_completed || session_still_alive {
            let fallback_grace = shutdown_grace.min(Duration::from_millis(300));
            if let Err(err) = tokio::task::spawn_blocking(move || {
                terminate_session_process_groups(session_pid, &[], fallback_grace);
            })
            .await
            {
                tracing::debug!(tab_id = %tab_id, %err, "session fallback teardown task failed");
            }
        }
    }

    // Step 5: Reap direct child handle if still attached and remove on-disk artifacts.
    if let Some(mut child) = spawned_child.take() {
        match child.try_wait() {
            Ok(Some(_)) => {},
            _ => {
                if let Err(kill_err) = child.kill().await {
                    tracing::debug!(tab_id = %tab_id, %kill_err, "final SIGKILL+wait on spawned pty-holder failed");
                }
            },
        }
    }

    remove_file_if_not_symlink(&holder_socket_path);
    remove_dir_all_if_not_symlink(&scrollback_dir);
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

fn send_signal_ignore_esrch(pid: HolderPid, signal: Signal) {
    if let Err(err) = kill(Pid::from_raw(pid.as_raw()), signal)
        && err != Errno::ESRCH
    {
        tracing::debug!(pid = pid.as_raw(), ?signal, %err, "signal to pty-holder failed");
    }
}

/// Returns `true` strictly when a non-blocking `UnixStream::connect` failed with `ENOENT` or
/// `ECONNREFUSED`, proving no live `pty-holder` listener is bound to `holders/<tab_id>.sock`.
pub fn is_confirmed_dead_connect_error(err: &DaemonError) -> bool {
    match err {
        DaemonError::PathIo { source, .. } | DaemonError::Io { source, .. } => {
            matches!(
                source.kind(),
                ErrorKind::NotFound | ErrorKind::ConnectionRefused
            )
        },
        _ => false,
    }
}

/// Returns `true` strictly when OS process inspection proves `pid` has exited (`ESRCH`, or Linux
/// `/proc/<pid>/stat` state `'Z'`/`'X'`/`'x'`). Never treats `SIGSTOP` (`'T'`/`'t'`) as dead.
pub fn is_pid_confirmed_dead(pid: HolderPid) -> bool {
    match kill(Pid::from_raw(pid.as_raw()), None) {
        Err(Errno::ESRCH) => true,
        Err(_) => false,
        Ok(()) => is_proc_zombie_or_dead(pid.as_raw()),
    }
}

#[cfg(target_os = "linux")]
fn is_proc_zombie_or_dead(pid: i32) -> bool {
    let path = format!("/proc/{pid}/stat");
    match fs::read_to_string(path) {
        Ok(contents) => parse_linux_proc_stat_state(&contents)
            .is_some_and(|state| matches!(state, 'Z' | 'X' | 'x')),
        Err(err) => err.kind() == ErrorKind::NotFound,
    }
}

#[cfg(not(target_os = "linux"))]
const fn is_proc_zombie_or_dead(_pid: i32) -> bool {
    false
}

/// Pure parser extracting the single-character process state from Linux `/proc/<pid>/stat`
/// (tolerating arbitrary spaces or `')'` characters inside the parenthesized `comm` field).
pub fn parse_linux_proc_stat_state(stat_line: &str) -> Option<char> {
    let close_paren = stat_line.rfind(')')?;
    stat_line[close_paren + 1..].trim_start().chars().next()
}

fn remove_file_if_not_symlink(path: &Path) {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => {
            tracing::warn!(path = %path.display(), "refusing to unlink symlink during tab cleanup");
        },
        Ok(_) => {
            if let Err(err) = fs::remove_file(path)
                && err.kind() != ErrorKind::NotFound
            {
                tracing::debug!(path = %path.display(), %err, "failed to remove tab artifact file");
            }
        },
        Err(_) => {},
    }
}

fn remove_dir_all_if_not_symlink(path: &Path) {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => {
            tracing::warn!(path = %path.display(), "refusing to remove symlink directory during tab cleanup");
        },
        Ok(meta) if meta.file_type().is_dir() => {
            if let Err(err) = fs::remove_dir_all(path)
                && err.kind() != ErrorKind::NotFound
            {
                tracing::debug!(path = %path.display(), %err, "failed to remove tab scrollback directory");
            }
        },
        _ => {},
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_linux_proc_stat_handles_stopped_zombie_and_parens_in_comm() {
        assert_eq!(
            parse_linux_proc_stat_state("1234 (atcd) T 1 1234 1234 0 -1"),
            Some('T')
        );
        assert_eq!(
            parse_linux_proc_stat_state("1234 (atcd (worker) 1) Z 1 1234 1234 0 -1"),
            Some('Z')
        );
        assert_eq!(
            parse_linux_proc_stat_state("1234 (atcd) S 1 1234 1234 0 -1"),
            Some('S')
        );
        assert_eq!(parse_linux_proc_stat_state("malformed"), None);
    }

    #[test]
    fn confirmed_dead_connect_error_classifies_enoent_and_econnrefused_only() {
        let enoent = DaemonError::PathIo {
            context: "connect",
            path: PathBuf::from("/tmp/missing.sock"),
            source: std::io::Error::new(ErrorKind::NotFound, "not found"),
        };
        let refused = DaemonError::PathIo {
            context: "connect",
            path: PathBuf::from("/tmp/dead.sock"),
            source: std::io::Error::new(ErrorKind::ConnectionRefused, "refused"),
        };
        let would_block = DaemonError::PathIo {
            context: "connect",
            path: PathBuf::from("/tmp/paused.sock"),
            source: std::io::Error::new(ErrorKind::WouldBlock, "would block"),
        };
        let timed_out = DaemonError::Io {
            context: "connect",
            source: std::io::Error::new(ErrorKind::TimedOut, "timed out"),
        };

        assert!(is_confirmed_dead_connect_error(&enoent));
        assert!(is_confirmed_dead_connect_error(&refused));
        assert!(!is_confirmed_dead_connect_error(&would_block));
        assert!(!is_confirmed_dead_connect_error(&timed_out));
    }

    #[test]
    fn input_frame_accounting_tracks_partial_and_multi_frame_grants() {
        let mut frames = VecDeque::from([10_usize, 20, 5]);
        assert_eq!(consume_input_frame_accounting(&mut frames, 15), 1);
        assert_eq!(frames, VecDeque::from([15, 5]));
        assert_eq!(consume_input_frame_accounting(&mut frames, 20), 2);
        assert!(frames.is_empty());
    }

    #[test]
    fn stale_refill_completion_from_prior_attachment_does_not_skip_new_replay_or_clear_in_flight() {
        let tab_id = TabId::from_bytes([0xaa; 16]);
        let ws_id = WorkspaceId::from_bytes([0xbb; 16]);
        let (sup_tx, _sup_rx) = mpsc::unbounded_channel();
        let mut tab = ActiveTerminalTab::new_disconnected(
            tab_id,
            ws_id,
            PathBuf::from("/tmp/scrollback"),
            PathBuf::from("/tmp/holder.sock"),
            "Terminal".to_owned(),
            None,
            0,
            100,
            sup_tx,
        );

        let cid = ClientId::new(7);
        let now = Instant::now();
        let _ = tab.attach_client(cid, TerminalAttachConfig::default());
        let (att_id_1, off_1, _) = tab
            .take_due_spill_refill(cid, now)
            .expect("first attachment refill due");
        assert_eq!(off_1, 0);

        // Detach and reattach while `att_id_1`'s async refill is still in flight.
        tab.detach_client(cid);
        let _ = tab.attach_client(cid, TerminalAttachConfig::default());
        let (att_id_2, off_2, _) = tab
            .take_due_spill_refill(cid, now)
            .expect("second attachment refill due");
        assert_ne!(att_id_1, att_id_2);
        assert_eq!(off_2, 0);

        // Stale completion from `att_id_1` at later offset `60` MUST be rejected without clearing
        // `refill_in_flight` or advancing `att_id_2`'s subscription past `0..60`.
        let stale = RetainedScrollback {
            start_offset: 60,
            end_offset: 100,
            bytes: vec![b'Z'; 40],
        };
        assert!(!tab.complete_spill_refill(cid, att_id_1, Ok(stale), now));
        assert_eq!(
            tab.take_due_spill_refill(cid, now),
            None,
            "stale completion must not clear refill_in_flight for att_id_2"
        );
        assert_eq!(tab.pop_next_output_chunk(cid), None);

        // Genuine completion for `att_id_2` starting at offset `0` delivers all 100 bytes intact.
        let full_payload: Vec<u8> = (0_u8..100).map(|i| b'a' + (i % 26)).collect();
        let fresh = RetainedScrollback {
            start_offset: 0,
            end_offset: 100,
            bytes: full_payload.clone(),
        };
        assert!(tab.complete_spill_refill(cid, att_id_2, Ok(fresh), now));
        let chunk = tab
            .pop_next_output_chunk(cid)
            .expect("fresh completion must deliver full replay from offset 0");
        assert_eq!(chunk.stream_offset, 0);
        assert_eq!(chunk.data, full_payload);
    }
}
