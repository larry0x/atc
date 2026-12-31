use {
    crate::{
        error::DaemonError,
        holder_ipc::NonblockingFramedConn,
        paths::AtcdPaths,
        pty_flow::{
            ClientInputFlow, HolderCommand, HolderEvent, HolderHello, TerminalWindowSize,
            decode_holder_event, encode_holder_command_parts,
        },
        pty_holder::{
            HOLDER_CLIENT_OUT_BUF_BYTES, HolderConnectAttempt, PtyHolderClient,
            PtyHolderLaunchSpec, spawn_pty_holder,
        },
        store::{HolderPid, StateStore, current_utc_timestamp},
    },
    atc_protocol::{TabDetails, TabId, WorkspaceId},
    core::time::Duration,
    nix::{
        errno::Errno,
        poll::{PollFd, PollFlags, PollTimeout, poll},
        sys::signal::{Signal, kill},
        unistd::Pid,
    },
    std::{
        collections::{BTreeMap, VecDeque},
        fs,
        io::ErrorKind,
        path::Path,
        process::Child,
        time::Instant,
    },
};

/// Soft per-tab pending-input watermark $Q_{\text{soft}} = 2{,}097{,}152$ (`2` mebibytes).
pub const SOFT_MAX_TAB_PENDING_INPUT_BYTES: usize = 2 * 1_048_576;

/// Hard multi-writer per-tab pending-input ceiling $Q_{\text{hard}} = 67{,}108{,}864$ (`64` mebibytes).
pub const HARD_MAX_TAB_PENDING_INPUT_BYTES: usize = 64 * 1_048_576;

/// Initial exponential-backoff interval (`50` milliseconds) when `connect(2)` returns `EAGAIN`.
pub const INITIAL_RECONNECT_DELAY: Duration = Duration::from_millis(50);

/// Maximum exponential-backoff interval (`1` second) during event-driven holder reconnection.
pub const MAX_RECONNECT_DELAY: Duration = Duration::from_secs(1);

/// Maximum `16`-KiB chunks read from one `holders/<tab_id>.sock` per `poll(2)` turn.
pub const MAX_HOLDER_READ_CHUNKS_PER_TURN: usize = 32;

/// Maximum `4`-KiB input frames queued to one `holders/<tab_id>.sock` per `poll(2)` turn.
pub const MAX_HOLDER_INPUT_CHUNKS_PER_TURN: usize = 64;

const HOLDER_INPUT_CHUNK_LEN: usize = 4_096;
const SHUTDOWN_WAIT_POLL_INTERVAL: Duration = Duration::from_millis(15);

/// Active non-blocking IPC state while `atcd serve` is connected to `holders/<tab_id>.sock`.
#[derive(Debug)]
pub struct ConnectedHolder {
    pub conn: NonblockingFramedConn,
    pub input_flow: ClientInputFlow,
    pub live_end_offset: u64,
    pub child_exit_code: Option<i32>,
    pub pending_resize: Option<TerminalWindowSize>,
}

impl ConnectedHolder {
    /// Converts a handshake-completed [`PtyHolderClient`] into a [`ConnectedHolder`], preserving
    /// unread decoder bytes, unflushed outbound bytes, and any [`HolderEvent`]s decoded behind [`HolderHello`].
    pub fn from_ready_client(
        client: PtyHolderClient,
        hello: &HolderHello,
    ) -> Result<(Self, VecDeque<HolderEvent>), DaemonError> {
        let parts = client.into_parts();
        let conn = NonblockingFramedConn::from_parts(
            parts.stream,
            parts.decoder,
            parts.out_buf,
            HOLDER_CLIENT_OUT_BUF_BYTES,
        )?;
        Ok((
            Self {
                conn,
                input_flow: parts.input_flow,
                live_end_offset: hello.ring_end_offset,
                child_exit_code: parts.child_exit_code.or(hello.child_exit_code),
                pending_resize: None,
            },
            parts.pending_events,
        ))
    }

    /// Queues or coalesces a [`HolderCommand::Resize`] control frame and attempts an immediate
    /// non-blocking flush, returning `false` solely if the holder socket itself is closed/broken.
    pub fn send_resize_nonblocking(&mut self, size: TerminalWindowSize) -> bool {
        if self.conn.is_write_broken() || self.conn.is_read_closed() {
            return false;
        }
        self.pending_resize = Some(size);
        self.flush_pending_resize();
        !self.conn.is_write_broken()
    }

    /// Flushes any deferred coalesced [`HolderCommand::Resize`] once space exists in `self.conn`.
    pub fn flush_pending_resize(&mut self) {
        let Some(size) = self.pending_resize else {
            return;
        };
        let _ = self.conn.flush_nonblocking();
        let (tag, payload) = encode_holder_command_parts(&HolderCommand::Resize(size));
        if matches!(self.conn.enqueue_frame(tag, &payload), Ok(true)) {
            self.pending_resize = None;
            let _ = self.conn.flush_nonblocking();
        }
    }

    /// Drains as many `4`-KiB chunks from `pending_input` into `self.conn` as fit in `input_flow`'s
    /// credit window and the non-blocking Unix domain socket send buffer.
    ///
    /// Returns `true` if `MAX_HOLDER_INPUT_CHUNKS_PER_TURN` was exhausted while more bytes could be sent.
    pub fn flush_pending_input(&mut self, pending_input: &mut VecDeque<u8>) -> bool {
        let _ = self.conn.flush_nonblocking();
        if self.input_flow.is_closed() {
            pending_input.clear();
            return false;
        }
        if pending_input.is_empty()
            || self.conn.is_write_broken()
            || self.conn.is_read_closed()
            || self.conn.has_pending_writes()
            || self.input_flow.available_window() == 0
        {
            return false;
        }

        let mut chunks_sent = 0_usize;
        let mut chunk_scratch = Vec::with_capacity(HOLDER_INPUT_CHUNK_LEN);

        while !pending_input.is_empty()
            && !self.conn.is_write_broken()
            && !self.conn.has_pending_writes()
            && self.input_flow.available_window() > 0
            && chunks_sent < MAX_HOLDER_INPUT_CHUNKS_PER_TURN
        {
            let requested = pending_input.len().min(HOLDER_INPUT_CHUNK_LEN);
            let grant = match self
                .input_flow
                .reserve_chunk(requested, HOLDER_INPUT_CHUNK_LEN)
            {
                Ok(0) => break,
                Ok(n) if self.conn.can_enqueue_payload(n) => n,
                Ok(_) => break,
                Err(_) => {
                    pending_input.clear();
                    return false;
                },
            };

            chunk_scratch.clear();
            chunk_scratch.extend(pending_input.drain(..grant));
            let (tag, payload) = encode_holder_command_parts(&HolderCommand::Input(
                core::mem::take(&mut chunk_scratch),
            ));
            match self.conn.enqueue_frame(tag, &payload) {
                Ok(true) => {
                    chunks_sent += 1;
                    let _ = self.conn.flush_nonblocking();
                },
                Ok(false) | Err(_) => {
                    self.conn.mark_write_broken();
                    return false;
                },
            }
        }

        chunks_sent == MAX_HOLDER_INPUT_CHUNKS_PER_TURN
            && !pending_input.is_empty()
            && !self.conn.has_pending_writes()
            && self.input_flow.available_window() > 0
    }

    /// Reads up to `MAX_HOLDER_READ_CHUNKS_PER_TURN` slices and decodes all ready [`HolderEvent`]s.
    ///
    /// Returns `(decoded_events, read_budget_exhausted)`.
    pub fn read_and_decode_events(&mut self) -> (Vec<HolderEvent>, bool) {
        let mut events = Vec::new();
        self.drain_buffered_frames(&mut events);

        let budget_exhausted = match self
            .conn
            .read_available_chunks(MAX_HOLDER_READ_CHUNKS_PER_TURN)
        {
            Ok(outcome) => {
                self.drain_buffered_frames(&mut events);
                outcome.budget_exhausted
            },
            Err(_) => {
                self.drain_buffered_frames(&mut events);
                false
            },
        };
        (events, budget_exhausted)
    }

    fn drain_buffered_frames(&mut self, out: &mut Vec<HolderEvent>) {
        while let Ok(Some((tag, payload))) = self.conn.next_raw_frame() {
            match decode_holder_event(tag, &payload) {
                Ok(event) => {
                    self.input_flow.observe_event(&event);
                    match &event {
                        HolderEvent::Output {
                            stream_offset,
                            data,
                        } => {
                            let end = stream_offset.saturating_add(data.len() as u64);
                            self.live_end_offset = self.live_end_offset.max(end);
                            out.push(event);
                        },
                        HolderEvent::TitleChanged { .. } => {
                            out.push(event);
                        },
                        HolderEvent::ChildExited { exit_code } => {
                            self.child_exit_code = Some(*exit_code);
                            out.push(event);
                        },
                        HolderEvent::Hello(hello) => {
                            self.live_end_offset = self.live_end_offset.max(hello.ring_end_offset);
                            self.child_exit_code = hello.child_exit_code;
                        },
                        HolderEvent::InputConsumed { .. } | HolderEvent::PtyInputClosed { .. } => {
                        },
                    }
                },
                Err(_) => {
                    self.conn.mark_protocol_error();
                    break;
                },
            }
        }
    }
}

/// Event-driven `poll(2)` reconnection step for a disconnected `pty-holder` (`0` worker threads).
#[derive(Debug)]
pub enum ReconnectStep {
    /// One connected non-blocking `AF_UNIX` socket registered for `POLLIN` awaiting [`HolderHello`].
    AwaitingHello { client: Box<PtyHolderClient> },
    /// Scheduled retry after `next_retry_at` (used when Linux returns `EAGAIN` on a full backlog).
    Backoff {
        retry_delay: Duration,
        next_retry_at: Instant,
    },
}

/// Disconnected holder reconnection state preserving the most recent `ResizeTerminalTab` dimensions.
#[derive(Debug)]
pub struct ReconnectState {
    pub pending_resize: Option<TerminalWindowSize>,
    pub step: ReconnectStep,
}

impl ReconnectState {
    pub fn new_awaiting_hello(
        client: Box<PtyHolderClient>,
        pending_resize: Option<TerminalWindowSize>,
    ) -> Self {
        Self {
            pending_resize,
            step: ReconnectStep::AwaitingHello { client },
        }
    }

    pub fn new_backoff(now: Instant, pending_resize: Option<TerminalWindowSize>) -> Self {
        Self {
            pending_resize,
            step: ReconnectStep::Backoff {
                retry_delay: INITIAL_RECONNECT_DELAY,
                next_retry_at: now + INITIAL_RECONNECT_DELAY,
            },
        }
    }
}

/// Algebraic lifecycle phase of a single Terminal tab inside `DaemonServer::tabs`.
#[derive(Debug)]
pub enum TerminalTabPhase {
    /// Off-thread `spawn_pty_holder` is executing; persisted SQLite row is inserted on completion.
    Creating,
    /// Actively connected to `holders/<tab_id>.sock`.
    Connected(Box<ConnectedHolder>),
    /// Disconnected from `holders/<tab_id>.sock` and reconnecting on the `poll(2)` coordinator loop.
    Reconnecting(ReconnectState),
    /// Off-thread `CloseTerminalTab` teardown is terminating the holder and child process group.
    Closing,
}

/// Single-map runtime record for one creating, open, reconnecting, or closing Terminal tab.
#[derive(Debug)]
pub struct ManagedTerminalTab {
    pub workspace_id: WorkspaceId,
    pub holder_pid: Option<HolderPid>,
    pub spawned_child: Option<Child>,
    pub pending_input: VecDeque<u8>,
    pub phase: TerminalTabPhase,
}

/// Result produced by the off-thread `CreateTerminalTab` worker.
pub struct SpawnedTerminalOutcome {
    pub holder_pid: HolderPid,
    pub child: Child,
    pub connect_attempt: HolderConnectAttempt,
}

/// Existing holder socket (if any) handed off to the off-thread `CloseTerminalTab` worker.
pub enum ClosingHolderConnection {
    None,
    Connected(Box<NonblockingFramedConn>),
    AwaitingHello(Box<PtyHolderClient>),
}

/// Outcome of classifying a holder `connect(2)` or `HolderHello` failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HolderFailureDisposition {
    /// Holder process or listener has terminated; prune SQLite row and clean tab artifacts.
    ConfirmedDead { unlink_socket: bool },
    /// Holder process remains alive (e.g., paused via `SIGSTOP`); retry non-blockingly with backoff.
    Retryable,
}

/// Result of parallel same-boot startup reattachment across all persisted Terminal tabs.
pub struct StartupReattachOutcome {
    pub tabs: BTreeMap<TabId, ManagedTerminalTab>,
    pub initial_events: Vec<(TabId, VecDeque<HolderEvent>)>,
}

/// Spawns `atcd pty-holder` and connects non-blockingly (cleaning up the spawned holder on connect failure).
pub fn spawn_and_connect_terminal_holder(
    atcd_executable: &Path,
    spec: &PtyHolderLaunchSpec,
    connect_timeout: Duration,
) -> Result<SpawnedTerminalOutcome, DaemonError> {
    let spawned = spawn_pty_holder(atcd_executable, spec)?;
    match PtyHolderClient::connect_or_pending(&spec.holder_socket_path, connect_timeout) {
        Ok(connect_attempt) => Ok(SpawnedTerminalOutcome {
            holder_pid: spawned.holder_pid,
            child: spawned.child,
            connect_attempt,
        }),
        Err(err) => {
            terminate_and_cleanup_terminal_holder(
                spec.tab_id,
                &spec.holder_socket_path,
                &spec.scrollback_dir,
                ClosingHolderConnection::None,
                Some(spawned.holder_pid),
                Some(spawned.child),
                Duration::from_millis(spec.shutdown_grace_ms),
            );
            Err(err)
        },
    }
}

/// Sends `HolderCommand::Shutdown`, waits for `pty-holder` to terminate its child session process
/// groups, escalates if the holder itself hangs, and deletes `holders/<tab_id>.sock` and `scrollback/<tab_id>/`.
pub fn terminate_and_cleanup_terminal_holder(
    _tab_id: TabId,
    socket_path: &Path,
    scrollback_dir: &Path,
    conn: ClosingHolderConnection,
    holder_pid: Option<HolderPid>,
    mut spawned_child: Option<Child>,
    grace_timeout: Duration,
) {
    let shutdown_wait_deadline = Instant::now() + grace_timeout + Duration::from_secs(1);

    let sent_shutdown = match conn {
        ClosingHolderConnection::Connected(mut framed) => {
            send_shutdown_and_wait_eof(&mut framed, shutdown_wait_deadline)
        },
        ClosingHolderConnection::AwaitingHello(client) => {
            let parts = client.into_parts();
            if let Ok(mut framed) = NonblockingFramedConn::from_parts(
                parts.stream,
                parts.decoder,
                parts.out_buf,
                HOLDER_CLIENT_OUT_BUF_BYTES,
            ) {
                send_shutdown_and_wait_eof(&mut framed, shutdown_wait_deadline)
            } else {
                false
            }
        },
        ClosingHolderConnection::None => false,
    };

    if !sent_shutdown
        && let Ok(
            HolderConnectAttempt::Ready { client, .. }
            | HolderConnectAttempt::AwaitingHello(client),
        ) = PtyHolderClient::connect_or_pending(socket_path, Duration::from_millis(250))
    {
        let parts = client.into_parts();
        if let Ok(mut framed) = NonblockingFramedConn::from_parts(
            parts.stream,
            parts.decoder,
            parts.out_buf,
            HOLDER_CLIENT_OUT_BUF_BYTES,
        ) {
            let _ = send_shutdown_and_wait_eof(&mut framed, shutdown_wait_deadline);
        }
    }

    // Wait for `pty-holder` process itself to exit cleanly after finishing process-group cleanup.
    while Instant::now() < shutdown_wait_deadline {
        if reap_if_exited(&mut spawned_child) {
            break;
        }
        if spawned_child.is_none() && holder_pid.is_none_or(is_holder_pid_confirmed_dead) {
            break;
        }
        std::thread::sleep(SHUTDOWN_WAIT_POLL_INTERVAL);
    }

    // Safety fallback if `pty-holder` itself was paused (`SIGSTOP`) or unresponsive past deadline.
    if let Some(pid) = holder_pid
        && !is_holder_pid_confirmed_dead(pid)
    {
        let raw = Pid::from_raw(pid.as_raw());
        let _ = kill(raw, Signal::SIGCONT);
        let _ = kill(raw, Signal::SIGTERM);
        let term_dl = Instant::now() + Duration::from_millis(200);
        while Instant::now() < term_dl {
            if reap_if_exited(&mut spawned_child) || is_holder_pid_confirmed_dead(pid) {
                break;
            }
            std::thread::sleep(SHUTDOWN_WAIT_POLL_INTERVAL);
        }
        if !is_holder_pid_confirmed_dead(pid) {
            let _ = kill(raw, Signal::SIGKILL);
        }
    }
    if let Some(mut child) = spawned_child {
        let _ = child.kill();
        let _ = child.wait();
    }

    cleanup_tab_disk_artifacts(socket_path, scrollback_dir, true);
}

fn send_shutdown_and_wait_eof(conn: &mut NonblockingFramedConn, deadline: Instant) -> bool {
    let (tag, payload) = encode_holder_command_parts(&HolderCommand::Shutdown);
    let Ok(true) = conn.enqueue_frame(tag, &payload) else {
        return false;
    };
    let _ = conn.flush_nonblocking();

    while conn.has_pending_writes() && !conn.is_write_broken() {
        let Ok(true) = conn.poll_until(PollFlags::POLLOUT, Some(deadline)) else {
            return false;
        };
        let _ = conn.flush_nonblocking();
    }
    if conn.is_write_broken() {
        return false;
    }

    while !conn.is_read_closed() {
        let _ = conn.read_available_chunks(16);
        while let Ok(Some(_)) = conn.next_raw_frame() {}
        if conn.is_read_closed() {
            break;
        }
        let Ok(true) = conn.poll_until(PollFlags::POLLIN, Some(deadline)) else {
            break;
        };
    }
    true
}

/// Reattaches to all surviving same-boot `holders/<tab_id>.sock` processes concurrently within a
/// **single shared `startup_timeout` window** (`<= 500` ms total regardless of paused tab count),
/// pruning confirmed-dead rows and placing live paused holders directly into `AwaitingHello`.
pub fn reattach_or_prune_same_boot_tabs_parallel(
    paths: &AtcdPaths,
    store: &mut StateStore,
    startup_timeout: Duration,
) -> Result<StartupReattachOutcome, DaemonError> {
    struct PendingHelloTab {
        tab_id: TabId,
        workspace_id: WorkspaceId,
        persisted_title: String,
        persisted_pid: Option<HolderPid>,
        client: Box<PtyHolderClient>,
    }

    struct ReadyStartupTab {
        tab_id: TabId,
        workspace_id: WorkspaceId,
        persisted_title: String,
        persisted_pid: Option<HolderPid>,
        client: Box<PtyHolderClient>,
        hello: HolderHello,
    }

    let persisted_tabs = store.list_tabs()?;
    let now = Instant::now();
    let deadline = now + startup_timeout;

    let mut managed_tabs = BTreeMap::new();
    let mut initial_events = Vec::new();
    let mut awaiting: Vec<PendingHelloTab> = Vec::new();
    let mut ready: Vec<ReadyStartupTab> = Vec::new();

    for persisted in persisted_tabs {
        if !matches!(persisted.record.details, TabDetails::Terminal) {
            continue;
        }
        let tab_id = persisted.record.tab_id;
        let workspace_id = persisted.record.workspace_id;
        let socket_path = paths.holder_socket_path(tab_id);
        let scrollback_dir = paths.tab_scrollback_dir(tab_id);

        if persisted
            .holder_pid
            .is_some_and(is_holder_pid_confirmed_dead)
        {
            prune_persisted_tab(store, tab_id, &socket_path, &scrollback_dir, true)?;
            continue;
        }

        let mut no_child = None;
        match PtyHolderClient::connect_nonblocking_immediate(&socket_path) {
            Ok(HolderConnectAttempt::Ready { client, hello }) => {
                ready.push(ReadyStartupTab {
                    tab_id,
                    workspace_id,
                    persisted_title: persisted.record.title,
                    persisted_pid: persisted.holder_pid,
                    client,
                    hello,
                });
            },
            Ok(HolderConnectAttempt::AwaitingHello(client)) => {
                awaiting.push(PendingHelloTab {
                    tab_id,
                    workspace_id,
                    persisted_title: persisted.record.title,
                    persisted_pid: persisted.holder_pid,
                    client,
                });
            },
            Err(err) => match classify_holder_failure(&err, persisted.holder_pid, &mut no_child) {
                HolderFailureDisposition::ConfirmedDead { unlink_socket } => {
                    prune_persisted_tab(
                        store,
                        tab_id,
                        &socket_path,
                        &scrollback_dir,
                        unlink_socket,
                    )?;
                },
                HolderFailureDisposition::Retryable => {
                    managed_tabs.insert(tab_id, ManagedTerminalTab {
                        workspace_id,
                        holder_pid: persisted.holder_pid,
                        spawned_child: None,
                        pending_input: VecDeque::new(),
                        phase: TerminalTabPhase::Reconnecting(ReconnectState::new_backoff(
                            Instant::now(),
                            None,
                        )),
                    });
                },
            },
        }
    }

    // Poll all `AwaitingHello` sockets concurrently within the single shared `deadline`.
    while !awaiting.is_empty() {
        let now_loop = Instant::now();
        if now_loop >= deadline {
            break;
        }
        let rem_ms = deadline
            .duration_since(now_loop)
            .as_millis()
            .clamp(1, 30_000) as u16;
        let poll_result = {
            let mut pfds: Vec<PollFd<'_>> = awaiting
                .iter()
                .map(|entry| PollFd::new(entry.client.as_fd(), PollFlags::POLLIN))
                .collect();
            poll(&mut pfds, PollTimeout::from(rem_ms))
        };
        match poll_result {
            Ok(0) => {
                if Instant::now() >= deadline {
                    break;
                }
            },
            Ok(_) | Err(Errno::EINTR) => {},
            Err(source) => {
                return Err(DaemonError::Nix {
                    context: "polling parallel startup holder connections",
                    source,
                });
            },
        }

        let mut next_awaiting = Vec::with_capacity(awaiting.len());
        for mut entry in awaiting {
            let mut no_child = None;
            match entry.client.try_poll_initial_hello_nonblocking() {
                Ok(Some(hello)) => {
                    ready.push(ReadyStartupTab {
                        tab_id: entry.tab_id,
                        workspace_id: entry.workspace_id,
                        persisted_title: entry.persisted_title,
                        persisted_pid: entry.persisted_pid,
                        client: entry.client,
                        hello,
                    });
                },
                Ok(None) => {
                    if entry
                        .persisted_pid
                        .is_some_and(is_holder_pid_confirmed_dead)
                    {
                        prune_persisted_tab(
                            store,
                            entry.tab_id,
                            &paths.holder_socket_path(entry.tab_id),
                            &paths.tab_scrollback_dir(entry.tab_id),
                            true,
                        )?;
                    } else {
                        next_awaiting.push(entry);
                    }
                },
                Err(err) => {
                    match classify_holder_failure(&err, entry.persisted_pid, &mut no_child) {
                        HolderFailureDisposition::ConfirmedDead { unlink_socket } => {
                            prune_persisted_tab(
                                store,
                                entry.tab_id,
                                &paths.holder_socket_path(entry.tab_id),
                                &paths.tab_scrollback_dir(entry.tab_id),
                                unlink_socket,
                            )?;
                        },
                        HolderFailureDisposition::Retryable => {
                            managed_tabs.insert(entry.tab_id, ManagedTerminalTab {
                                workspace_id: entry.workspace_id,
                                holder_pid: entry.persisted_pid,
                                spawned_child: None,
                                pending_input: VecDeque::new(),
                                phase: TerminalTabPhase::Reconnecting(ReconnectState::new_backoff(
                                    Instant::now(),
                                    None,
                                )),
                            });
                        },
                    }
                },
            }
        }
        awaiting = next_awaiting;
    }

    // Any live holder still paused after the shared startup deadline keeps its single waiting
    // socket registered in `Reconnecting(AwaitingHello)` on the main `poll(2)` loop!
    for entry in awaiting {
        if entry
            .persisted_pid
            .is_some_and(is_holder_pid_confirmed_dead)
        {
            prune_persisted_tab(
                store,
                entry.tab_id,
                &paths.holder_socket_path(entry.tab_id),
                &paths.tab_scrollback_dir(entry.tab_id),
                true,
            )?;
        } else {
            managed_tabs.insert(entry.tab_id, ManagedTerminalTab {
                workspace_id: entry.workspace_id,
                holder_pid: entry.persisted_pid,
                spawned_child: None,
                pending_input: VecDeque::new(),
                phase: TerminalTabPhase::Reconnecting(ReconnectState::new_awaiting_hello(
                    entry.client,
                    None,
                )),
            });
        }
    }

    for entry in ready {
        let reported_pid = HolderPid::try_new(entry.hello.holder_pid).ok();
        let effective_pid = reported_pid.or(entry.persisted_pid);
        if effective_pid != entry.persisted_pid {
            let ts = current_utc_timestamp()?;
            let _ = store.update_tab_holder_pid(entry.tab_id, effective_pid, &ts)?;
        }
        if entry.hello.current_title != entry.persisted_title {
            let ts = current_utc_timestamp()?;
            let _ =
                store.update_terminal_tab_title(entry.tab_id, &entry.hello.current_title, &ts)?;
        }
        let (connected, buffered_events) =
            ConnectedHolder::from_ready_client(*entry.client, &entry.hello)?;
        if !buffered_events.is_empty() {
            initial_events.push((entry.tab_id, buffered_events));
        }
        managed_tabs.insert(entry.tab_id, ManagedTerminalTab {
            workspace_id: entry.workspace_id,
            holder_pid: effective_pid,
            spawned_child: None,
            pending_input: VecDeque::new(),
            phase: TerminalTabPhase::Connected(Box::new(connected)),
        });
    }

    Ok(StartupReattachOutcome {
        tabs: managed_tabs,
        initial_events,
    })
}

fn prune_persisted_tab(
    store: &mut StateStore,
    tab_id: TabId,
    socket_path: &Path,
    scrollback_dir: &Path,
    unlink_socket: bool,
) -> Result<(), DaemonError> {
    let _ = store.delete_tab(tab_id);
    cleanup_tab_disk_artifacts(socket_path, scrollback_dir, unlink_socket);
    Ok(())
}

/// Reaps `spawned_child` non-blockingly if it has exited, returning `true` when termination is confirmed.
pub fn reap_if_exited(spawned_child: &mut Option<Child>) -> bool {
    let Some(child) = spawned_child else {
        return false;
    };
    match child.try_wait() {
        Ok(Some(_)) => {
            *spawned_child = None;
            true
        },
        Ok(None) | Err(_) => false,
    }
}

/// Checks whether an external `HolderPid` has definitely exited (`ESRCH` or Linux `'Z'` / `'X'`).
pub fn is_holder_pid_confirmed_dead(pid: HolderPid) -> bool {
    match kill(Pid::from_raw(pid.as_raw()), None) {
        Err(Errno::ESRCH) => true,
        Err(_) => false,
        Ok(()) => is_linux_pid_zombie_or_dead(pid.as_raw()),
    }
}

#[cfg(target_os = "linux")]
fn is_linux_pid_zombie_or_dead(raw_pid: i32) -> bool {
    let stat_path = format!("/proc/{raw_pid}/stat");
    let Ok(stat_text) = fs::read_to_string(stat_path) else {
        return false;
    };
    let Some(rparen) = stat_text.rfind(')') else {
        return false;
    };
    stat_text[rparen + 1..]
        .split_whitespace()
        .next()
        .is_some_and(|state| matches!(state, "Z" | "X" | "x"))
}

#[cfg(not(target_os = "linux"))]
fn is_linux_pid_zombie_or_dead(_raw_pid: i32) -> bool {
    false
}

/// Classifies a non-blocking holder connection or `HolderHello` error into confirmed termination
/// versus retryable backoff (`docs/roadmap.md` PR 2.4 invariants).
pub fn classify_holder_failure(
    err: &DaemonError,
    holder_pid: Option<HolderPid>,
    spawned_child: &mut Option<Child>,
) -> HolderFailureDisposition {
    if reap_if_exited(spawned_child) || holder_pid.is_some_and(is_holder_pid_confirmed_dead) {
        return HolderFailureDisposition::ConfirmedDead {
            unlink_socket: true,
        };
    }

    match err {
        DaemonError::PathIo { source, .. }
            if matches!(
                source.kind(),
                ErrorKind::NotFound | ErrorKind::ConnectionRefused
            ) =>
        {
            HolderFailureDisposition::ConfirmedDead {
                unlink_socket: true,
            }
        },
        DaemonError::PeerUidMismatch { .. } | DaemonError::ExistingPathNotSocket { .. } => {
            HolderFailureDisposition::ConfirmedDead {
                unlink_socket: false,
            }
        },
        _ if holder_pid.is_none() && spawned_child.is_none() => {
            HolderFailureDisposition::ConfirmedDead {
                unlink_socket: true,
            }
        },
        _ => HolderFailureDisposition::Retryable,
    }
}

/// Removes `holders/<tab_id>.sock` (if `unlink_socket` is `true`) and `scrollback/<tab_id>/`.
pub fn cleanup_tab_disk_artifacts(socket_path: &Path, scrollback_dir: &Path, unlink_socket: bool) {
    if unlink_socket
        && let Ok(meta) = fs::symlink_metadata(socket_path)
        && !meta.file_type().is_dir()
    {
        let _ = fs::remove_file(socket_path);
    }
    if let Ok(meta) = fs::symlink_metadata(scrollback_dir)
        && meta.file_type().is_dir()
    {
        let _ = fs::remove_dir_all(scrollback_dir);
    }
}

#[cfg(test)]
mod tests {
    use {super::*, std::path::PathBuf};

    #[test]
    fn classify_holder_failure_distinguishes_confirmed_dead_from_paused_live_holder()
    -> Result<(), DaemonError> {
        let self_pid = HolderPid::try_new(Pid::this().as_raw())?;
        let mut no_child = None;

        // `WouldBlock` (`EAGAIN`) or `TimedOut` on a live PID is retryable, never pruning the tab.
        let eagain_err = DaemonError::PathIo {
            context: "connecting to pty-holder Unix domain socket",
            path: PathBuf::from("/tmp/holder.sock"),
            source: std::io::Error::from(ErrorKind::WouldBlock),
        };
        assert_eq!(
            classify_holder_failure(&eagain_err, Some(self_pid), &mut no_child),
            HolderFailureDisposition::Retryable
        );

        let eof_err = DaemonError::HolderProtocol {
            context: "reading initial HolderHello",
            detail: "closed".to_owned(),
        };
        assert_eq!(
            classify_holder_failure(&eof_err, Some(self_pid), &mut no_child),
            HolderFailureDisposition::Retryable
        );

        // `NotFound` (`ENOENT`) and `ConnectionRefused` (`ECONNREFUSED`) confirm listener closure.
        for kind in [ErrorKind::NotFound, ErrorKind::ConnectionRefused] {
            let dead_err = DaemonError::PathIo {
                context: "connecting to pty-holder Unix domain socket",
                path: PathBuf::from("/tmp/holder.sock"),
                source: std::io::Error::from(kind),
            };
            assert_eq!(
                classify_holder_failure(&dead_err, Some(self_pid), &mut no_child),
                HolderFailureDisposition::ConfirmedDead {
                    unlink_socket: true,
                }
            );
        }

        // `PeerUidMismatch` marks unrecoverable without unlinking another UID's path.
        let uid_err = DaemonError::PeerUidMismatch {
            expected_uid: 501,
            peer_uid: 502,
        };
        assert_eq!(
            classify_holder_failure(&uid_err, Some(self_pid), &mut no_child),
            HolderFailureDisposition::ConfirmedDead {
                unlink_socket: false,
            }
        );
        Ok(())
    }
}
