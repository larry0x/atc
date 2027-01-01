mod accept;
mod agent;
mod state;
mod terminal;
mod watch;
mod workspace_rpc;

use {
    self::{
        accept::{BoundUnixSocketGuard, run_tcp_accept_loop, run_unix_accept_loop},
        agent::earliest_agent_db_sync_deadline,
        state::{AcceptedPeer, ClientEntry, ClientPhase, CoordinatorEvent, CoordinatorRuntime},
        terminal::{earliest_spill_backoff_deadline, pump_tab_by_id},
    },
    crate::{
        acp::{
            AcpSupervisorEvent, AgentTabPhase, DEFAULT_ACP_HANDSHAKE_TIMEOUT,
            DEFAULT_ACP_HOLDER_READINESS_TIMEOUT, DEFAULT_ACP_SHUTDOWN_GRACE_TIMEOUT,
        },
        boot_id::read_current_boot_id,
        client_conn::{ClientConnEvent, ClientId, ControlSendError, spawn_client_io_tasks},
        config::{AtcdConfig, load_atcd_config},
        error::DaemonError,
        fd_util::set_fd_cloexec,
        git::ops::{DEFAULT_GIT_COMMAND_TIMEOUT, GitEnv},
        harnesses::DEFAULT_VERSION_PROBE_TIMEOUT,
        paths::AtcdPaths,
        rpc_dispatch::{RequestDispatch, classify_request},
        store::{BootReconciliationReport, StateStore},
        terminal::{
            attach::TerminalAttachConfig,
            holder::{
                DEFAULT_HOLDER_READINESS_TIMEOUT, DEFAULT_SHUTDOWN_GRACE_TIMEOUT,
                HolderShellCommand,
            },
            ring_log::MAX_SEGMENT_PAYLOAD_LEN,
            tab::{HolderSupervisorEvent, STARTUP_REATTACH_DEADLINE, TerminalTabPhase},
        },
        transport::{
            DaemonInstanceLock, bind_private_unix_listener_under_lock, bind_validated_tcp_listeners,
        },
        workspace::{
            coalescer::WatchCoalescerConfig,
            files::FileWriteLocks,
            watch::{WATCH_EVENT_CHANNEL_CAPACITY, WorkspaceWatchSignal},
        },
    },
    atc_protocol::{
        BootId, ClientControl, ClientFrame, DaemonEvent, PROTOCOL_VERSION, RequestId, ResponseBody,
        RpcError, RpcErrorCode, SeqNo, SequencedSnapshot, ServerControl, TabId,
    },
    core::{future::Future, time::Duration},
    std::{
        collections::HashSet,
        ffi::OsString,
        net::SocketAddr,
        path::{Path, PathBuf},
        sync::Arc,
        time::Instant,
    },
    tokio::{
        net::{TcpListener, UnixListener},
        sync::{mpsc, watch as tokio_watch},
        task::JoinSet,
    },
};

const COORDINATOR_CHANNEL_CAPACITY: usize = 512;
const TAB_SUPERVISOR_CHANNEL_CAPACITY: usize = 512;
const MAX_IN_FLIGHT_RPCS_PER_CLIENT: usize = 32;
const SHUTDOWN_TASK_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

/// Optional runtime overrides for [`DaemonServer::bind`], primarily used for deterministic tests
/// without mutating process-global environment variables.
#[derive(Clone, Debug)]
pub struct ServeOptions {
    pub boot_id_override: Option<BootId>,
    pub harness_probe_timeout: Duration,
    pub harness_path_env_override: Option<Option<OsString>>,
    pub harness_cwd_override: Option<PathBuf>,
    pub atcd_executable_override: Option<PathBuf>,
    pub terminal_shell_override: Option<HolderShellCommand>,
    pub terminal_shutdown_grace: Duration,
    pub terminal_readiness_timeout: Duration,
    pub terminal_max_segment_payload_len: usize,
    pub terminal_attach_config: TerminalAttachConfig,
    pub acp_handshake_timeout: Duration,
    pub acp_readiness_timeout: Duration,
    pub acp_shutdown_grace: Duration,
    pub startup_reattach_timeout: Duration,
    pub git_env: GitEnv,
    pub git_command_timeout: Duration,
    pub watch_coalescer_config: WatchCoalescerConfig,
}

impl Default for ServeOptions {
    fn default() -> Self {
        Self {
            boot_id_override: None,
            harness_probe_timeout: DEFAULT_VERSION_PROBE_TIMEOUT,
            harness_path_env_override: None,
            harness_cwd_override: None,
            atcd_executable_override: None,
            terminal_shell_override: None,
            terminal_shutdown_grace: DEFAULT_SHUTDOWN_GRACE_TIMEOUT,
            terminal_readiness_timeout: DEFAULT_HOLDER_READINESS_TIMEOUT,
            terminal_max_segment_payload_len: MAX_SEGMENT_PAYLOAD_LEN,
            terminal_attach_config: TerminalAttachConfig::default(),
            acp_handshake_timeout: DEFAULT_ACP_HANDSHAKE_TIMEOUT,
            acp_readiness_timeout: DEFAULT_ACP_HOLDER_READINESS_TIMEOUT,
            acp_shutdown_grace: DEFAULT_ACP_SHUTDOWN_GRACE_TIMEOUT,
            startup_reattach_timeout: STARTUP_REATTACH_DEADLINE,
            git_env: GitEnv::default(),
            git_command_timeout: DEFAULT_GIT_COMMAND_TIMEOUT,
            watch_coalescer_config: WatchCoalescerConfig::default(),
        }
    }
}

/// Headless asynchronous `atcd serve` coordinator server.
///
/// Field drop order is significant: `unix_socket_guard` is declared **before** `_instance_lock`
/// so Rust always unlinks `atcd.sock` while `atcd.lock` is still held exclusively.
pub struct DaemonServer {
    unix_listener: Option<UnixListener>,
    unix_socket_guard: Option<BoundUnixSocketGuard>,
    tcp_listeners: Vec<TcpListener>,
    bound_tcp_addrs: Vec<SocketAddr>,
    _instance_lock: DaemonInstanceLock,
    paths: AtcdPaths,
    config: AtcdConfig,
    boot_id: BootId,
    options: ServeOptions,
    reconciliation_report: BootReconciliationReport,
    store: StateStore,
    sequenced_snapshot: SequencedSnapshot,
    file_write_locks: FileWriteLocks,
}

impl DaemonServer {
    /// Initializes `atcd serve` in strict fail-closed order:
    /// 1. Ensure mode-`0700` state directories exist (refusing symlinks and config overlap).
    /// 2. Acquire exclusive non-blocking [`DaemonInstanceLock`] on `atcd.lock`.
    /// 3. Bind all configured Unix (`atcd.sock`) and validated Tailscale/loopback TCP listeners.
    /// 4. Open and boot-reconcile SQLite `state.db`, then load the initial [`SequencedSnapshot`].
    pub fn bind(
        paths: AtcdPaths,
        config: AtcdConfig,
        options: ServeOptions,
    ) -> Result<Self, DaemonError> {
        paths.ensure_state_dirs()?;
        let instance_lock = DaemonInstanceLock::acquire(&paths.daemon_lock_path)?;

        let (unix_listener, unix_socket_guard) = if config.listen.unix_socket {
            let std_listener =
                bind_private_unix_listener_under_lock(&paths.unix_socket_path, &instance_lock)?;
            let guard = BoundUnixSocketGuard {
                path: paths.unix_socket_path.clone(),
            };
            std_listener
                .set_nonblocking(true)
                .map_err(|source| DaemonError::PathIo {
                    context: "setting O_NONBLOCK on atcd Unix listener",
                    path: paths.unix_socket_path.clone(),
                    source,
                })?;
            let tokio_listener =
                UnixListener::from_std(std_listener).map_err(|source| DaemonError::PathIo {
                    context: "adopting atcd Unix listener into tokio",
                    path: paths.unix_socket_path.clone(),
                    source,
                })?;
            (Some(tokio_listener), Some(guard))
        } else {
            (None, None)
        };

        let mut tcp_listeners = Vec::new();
        let mut bound_tcp_addrs = Vec::new();
        if let Some(tcp_target) = &config.listen.tcp {
            for std_listener in bind_validated_tcp_listeners(tcp_target)? {
                set_fd_cloexec(&std_listener)?;
                std_listener
                    .set_nonblocking(true)
                    .map_err(|source| DaemonError::Io {
                        context: "setting O_NONBLOCK on atcd TCP listener",
                        source,
                    })?;
                let local_addr = std_listener
                    .local_addr()
                    .map_err(|source| DaemonError::Io {
                        context: "reading bound TCP listener local address",
                        source,
                    })?;
                let tokio_listener =
                    TcpListener::from_std(std_listener).map_err(|source| DaemonError::Io {
                        context: "adopting atcd TCP listener into tokio",
                        source,
                    })?;
                tcp_listeners.push(tokio_listener);
                bound_tcp_addrs.push(local_addr);
            }
        }

        let boot_id = match &options.boot_id_override {
            Some(override_id) => override_id.clone(),
            None => read_current_boot_id()?,
        };

        let (mut store, reconciliation_report) = StateStore::open_and_reconcile(&paths, &boot_id)?;
        let configured_harnesses = config.harnesses.configured_harnesses();
        let sequenced_snapshot = store.load_sequenced_snapshot(&configured_harnesses)?;

        Ok(Self {
            unix_listener,
            unix_socket_guard,
            tcp_listeners,
            bound_tcp_addrs,
            _instance_lock: instance_lock,
            paths,
            config,
            boot_id,
            options,
            reconciliation_report,
            store,
            sequenced_snapshot,
            file_write_locks: FileWriteLocks::default(),
        })
    }

    pub fn bound_unix_socket_path(&self) -> Option<&Path> {
        self.unix_socket_guard.as_ref().map(|g| g.path.as_path())
    }

    pub fn bound_tcp_addrs(&self) -> &[SocketAddr] {
        &self.bound_tcp_addrs
    }

    pub fn boot_id(&self) -> &BootId {
        &self.boot_id
    }

    pub fn reconciliation_report(&self) -> &BootReconciliationReport {
        &self.reconciliation_report
    }

    /// Runs the coordinator actor until `SIGINT` or `SIGTERM` is received.
    pub async fn run_until_os_signal(self) -> Result<(), DaemonError> {
        let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .map_err(|source| DaemonError::Io {
                context: "installing SIGTERM handler for atcd serve",
                source,
            })?;
        let mut sigint = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
            .map_err(|source| DaemonError::Io {
                context: "installing SIGINT handler for atcd serve",
                source,
            })?;

        self.run_until(async move {
            tokio::select! {
                _ = sigterm.recv() => {},
                _ = sigint.recv() => {},
            }
        })
        .await
    }

    /// Runs startup same-boot holder reattachment and orphan sweep, then drives the coordinator
    /// actor and all listener/client/tab/worker tasks until `shutdown` resolves, followed by
    /// bounded structured graceful shutdown preserving live `pty-holder` sessions.
    pub async fn run_until<F>(mut self, shutdown: F) -> Result<(), DaemonError>
    where
        F: Future<Output = ()>,
    {
        let (coord_tx, mut coord_rx) =
            mpsc::channel::<CoordinatorEvent>(COORDINATOR_CHANNEL_CAPACITY);
        let (client_evt_tx, mut client_evt_rx) =
            mpsc::channel::<ClientConnEvent>(COORDINATOR_CHANNEL_CAPACITY);
        let (tab_evt_tx, mut tab_evt_rx) =
            mpsc::channel::<HolderSupervisorEvent>(TAB_SUPERVISOR_CHANNEL_CAPACITY);
        let (agent_evt_tx, mut agent_evt_rx) =
            mpsc::channel::<AcpSupervisorEvent>(TAB_SUPERVISOR_CHANNEL_CAPACITY);
        let (watch_tx, mut watch_rx) =
            mpsc::channel::<WorkspaceWatchSignal>(WATCH_EVENT_CHANNEL_CAPACITY);
        let (shutdown_tx, shutdown_rx) = tokio_watch::channel(false);

        let mut rt = CoordinatorRuntime::new(
            coord_tx,
            client_evt_tx,
            tab_evt_tx,
            agent_evt_tx,
            watch_tx,
            shutdown_rx,
        );

        tokio::pin!(shutdown);

        // Step 0: Parallel same-boot Terminal tab reattachment (one shared 500-ms deadline),
        // confirmed-dead pruning, same-boot orphan sweep, startup Git summaries, and workspace
        // watcher startup BEFORE accepting client connections so initial `GetSnapshot` reflects
        // exact surviving tabs and live Git metadata deterministically.
        let startup_aborted = tokio::select! {
            biased;
            () = &mut shutdown => true,
            res = async {
                self.reattach_and_sweep_at_startup(&mut rt).await?;
                self.populate_startup_git_summaries_and_watchers(&mut rt.watch_state)
                    .await
            } => {
                res?;
                false
            }
        };

        if !startup_aborted {
            if let Some(unix_listener) = self.unix_listener.take() {
                let tx = rt.coord_tx.clone();
                let rx = rt.shutdown_rx.clone();
                rt.listener_tasks
                    .spawn(run_unix_accept_loop(unix_listener, tx, rx));
            }

            for tcp_listener in self.tcp_listeners.drain(..) {
                let tx = rt.coord_tx.clone();
                let rx = rt.shutdown_rx.clone();
                rt.listener_tasks
                    .spawn(run_tcp_accept_loop(tcp_listener, tx, rx));
            }

            loop {
                let next_timer = earliest_optional_instant(
                    earliest_optional_instant(
                        earliest_spill_backoff_deadline(&rt.tabs),
                        rt.watch_state.earliest_flush_deadline(),
                    ),
                    earliest_agent_db_sync_deadline(&rt.agent_tabs),
                );

                tokio::select! {
                    () = &mut shutdown => {
                        break;
                    }
                    () = sleep_until_optional_instant(next_timer) => {
                        self.pump_due_spill_refills(&mut rt);
                        self.pump_due_watch_flushes(&mut rt);
                        self.pump_due_agent_db_sync_flushes(&mut rt);
                    }
                    Some(join_res) = rt.client_tasks.join_next(), if !rt.client_tasks.is_empty() => {
                        if let Err(err) = join_res {
                            tracing::debug!(%err, "client I/O task terminated abnormally");
                        }
                    }
                    Some(join_res) = rt.rpc_tasks.join_next(), if !rt.rpc_tasks.is_empty() => {
                        if let Err(err) = join_res {
                            tracing::debug!(%err, "async RPC worker task terminated abnormally");
                        }
                    }
                    Some(join_res) = rt.tab_supervisor_tasks.join_next(), if !rt.tab_supervisor_tasks.is_empty() => {
                        if let Err(err) = join_res {
                            tracing::debug!(%err, "holder supervisor task terminated abnormally");
                        }
                    }
                    Some(join_res) = rt.agent_supervisor_tasks.join_next(), if !rt.agent_supervisor_tasks.is_empty() => {
                        if let Err(err) = join_res {
                            tracing::debug!(%err, "ACP holder supervisor task terminated abnormally");
                        }
                    }
                    Some(join_res) = rt.ring_refill_tasks.join_next(), if !rt.ring_refill_tasks.is_empty() => {
                        if let Err(err) = join_res {
                            tracing::debug!(%err, "RingLog spill refill task terminated abnormally");
                        }
                    }
                    Some(join_res) = rt.watch_state.teardown_tasks.join_next(), if !rt.watch_state.teardown_tasks.is_empty() => {
                        if let Err(err) = join_res {
                            tracing::debug!(%err, "workspace watcher teardown task failed");
                        }
                    }
                    Some(join_res) = rt.watch_state.sync_tasks.join_next(), if !rt.watch_state.sync_tasks.is_empty() => {
                        match join_res {
                            Ok(completed) => {
                                self.handle_watch_sync_completed(completed, &mut rt);
                            },
                            Err(err) => {
                                tracing::debug!(%err, "workspace external watch sync task failed");
                            },
                        }
                    }
                    Some(join_res) = rt.git_refresh_tasks.join_next(), if !rt.git_refresh_tasks.is_empty() => {
                        match join_res {
                            Ok(completed) => {
                                self.handle_git_refresh_completed(completed, &mut rt);
                            },
                            Err(err) => {
                                tracing::debug!(%err, "workspace git summary refresh task failed");
                            },
                        }
                    }
                    Some(signal) = watch_rx.recv() => {
                        self.handle_watch_signals(signal, &mut watch_rx, &mut rt);
                    }
                    Some(join_res) = rt.create_tab_tasks.join_next(), if !rt.create_tab_tasks.is_empty() => {
                        match join_res {
                            Ok(result) => {
                                self.handle_create_tab_spawned(result, &mut rt);
                            },
                            Err(err) => {
                                tracing::debug!(%err, "CreateTerminalTab spawn task failed");
                            },
                        }
                    }
                    Some(join_res) = rt.close_tab_tasks.join_next(), if !rt.close_tab_tasks.is_empty() => {
                        match join_res {
                            Ok(tab_id) => {
                                self.handle_close_tab_completed(tab_id, &mut rt);
                            },
                            Err(err) => {
                                tracing::debug!(%err, "CloseTerminalTab teardown task failed");
                            },
                        }
                    }
                    Some(join_res) = rt.create_agent_tab_tasks.join_next(), if !rt.create_agent_tab_tasks.is_empty() => {
                        match join_res {
                            Ok(result) => {
                                self.handle_create_agent_tab_completed(result, &mut rt);
                            },
                            Err(err) => {
                                tracing::debug!(%err, "CreateAgentTab spawn task failed");
                            },
                        }
                    }
                    Some(join_res) = rt.close_agent_tab_tasks.join_next(), if !rt.close_agent_tab_tasks.is_empty() => {
                        match join_res {
                            Ok(tab_id) => {
                                self.handle_close_agent_tab_completed(tab_id, &mut rt);
                            },
                            Err(err) => {
                                tracing::debug!(%err, "CloseAgentTab teardown task failed");
                            },
                        }
                    }
                    Some(sup_evt) = tab_evt_rx.recv() => {
                        self.handle_supervisor_event(sup_evt, &mut rt);
                    }
                    Some(agent_evt) = agent_evt_rx.recv() => {
                        self.handle_agent_supervisor_event(agent_evt, &mut rt);
                    }
                    Some(client_evt) = client_evt_rx.recv() => {
                        self.handle_coordinator_event(
                            CoordinatorEvent::Client(client_evt),
                            &mut rt,
                        );
                    }
                    Some(event) = coord_rx.recv() => {
                        self.handle_coordinator_event(event, &mut rt);
                    }
                }
            }
        }

        // Structured graceful shutdown:
        // 1. Signal accept loops to stop.
        shutdown_tx.send_replace(true);
        // 2. Abort every client reader/writer pair and drop all channels so stalled peers exit promptly.
        for (_, entry) in rt.clients.drain() {
            entry.channel.abort();
        }
        // 3. Disconnect all active tab supervisors WITHOUT sending `Shutdown` so surviving
        //    `pty-holder` and `acp-holder` sessions continue uninterrupted across same-boot restart.
        for phase in rt.tabs.values() {
            if let TerminalTabPhase::Active(tab) = phase {
                tab.disconnect_for_restart();
            }
        }
        for phase in rt.agent_tabs.values() {
            if let AgentTabPhase::Active(tab) = phase {
                tab.disconnect_for_restart();
            }
        }
        // 4. Stop and drop all workspace filesystem watchers and abort cancellable background tasks.
        rt.watch_state.teardown_all();
        rt.git_refresh_tasks.abort_all();
        rt.rpc_tasks.abort_all();
        rt.ring_refill_tasks.abort_all();

        // 5-6. Drain in-flight create/close tasks for Terminal and Agent tabs cleanly.
        self.drain_terminal_tabs_on_shutdown(&mut rt).await;
        self.drain_agent_tabs_on_shutdown(&mut rt).await;

        // 7. Drain remaining JoinSets within a bounded deadline, aborting stragglers if needed.
        drain_join_set(&mut rt.git_refresh_tasks, SHUTDOWN_TASK_DRAIN_TIMEOUT).await;
        drain_join_set(&mut rt.watch_state.sync_tasks, SHUTDOWN_TASK_DRAIN_TIMEOUT).await;
        drain_join_set(
            &mut rt.watch_state.teardown_tasks,
            SHUTDOWN_TASK_DRAIN_TIMEOUT,
        )
        .await;
        drain_join_set(&mut rt.tab_supervisor_tasks, SHUTDOWN_TASK_DRAIN_TIMEOUT).await;
        drain_join_set(&mut rt.agent_supervisor_tasks, SHUTDOWN_TASK_DRAIN_TIMEOUT).await;
        drain_join_set(&mut rt.rpc_tasks, SHUTDOWN_TASK_DRAIN_TIMEOUT).await;
        drain_join_set(&mut rt.ring_refill_tasks, SHUTDOWN_TASK_DRAIN_TIMEOUT).await;
        drain_join_set(&mut rt.listener_tasks, SHUTDOWN_TASK_DRAIN_TIMEOUT).await;
        drain_join_set(&mut rt.client_tasks, SHUTDOWN_TASK_DRAIN_TIMEOUT).await;

        // Persist the latest in-memory sequence counter (including ephemeral `WorkspaceFilesChanged`
        // and live `git_summary` `WorkspaceUpserted` events) so a same-boot restart stays monotonic.
        if let Err(err) = self.store.record_event_seq(self.sequenced_snapshot.seq()) {
            tracing::debug!(%err, "failed to record final event sequence on shutdown");
        }

        // `self` drops here: `unix_socket_guard` unlinks `atcd.sock` BEFORE `_instance_lock` unlocks `atcd.lock`.
        Ok(())
    }

    fn handle_coordinator_event(&mut self, event: CoordinatorEvent, rt: &mut CoordinatorRuntime) {
        match event {
            CoordinatorEvent::Accepted(peer) => {
                let client_id = ClientId::new(rt.next_client_id);
                rt.next_client_id = rt.next_client_id.saturating_add(1);
                let channel = match peer {
                    AcceptedPeer::Unix(stream) => {
                        let (r, w) = stream.into_split();
                        spawn_client_io_tasks(
                            client_id,
                            r,
                            w,
                            rt.client_evt_tx.clone(),
                            &mut rt.client_tasks,
                        )
                    },
                    AcceptedPeer::Tcp(stream) => {
                        let (r, w) = stream.into_split();
                        spawn_client_io_tasks(
                            client_id,
                            r,
                            w,
                            rt.client_evt_tx.clone(),
                            &mut rt.client_tasks,
                        )
                    },
                };
                rt.clients.insert(client_id, ClientEntry {
                    phase: ClientPhase::AwaitingHello,
                    channel,
                    read_eof: false,
                    in_flight_rpcs: 0,
                    attached_tabs: HashSet::new(),
                });
            },
            CoordinatorEvent::Client(client_evt) => match client_evt {
                ClientConnEvent::Frame { client_id, frame } => {
                    self.handle_client_frame(client_id, frame, rt);
                },
                ClientConnEvent::TerminalInput {
                    client_id,
                    tab_id,
                    data,
                    backpressure_ack,
                } => {
                    let Some(phase) = rt.clients.get(&client_id).map(|e| e.phase) else {
                        drop(backpressure_ack);
                        return;
                    };
                    if matches!(phase, ClientPhase::AwaitingHello) {
                        drop(backpressure_ack);
                        disconnect_client(rt, client_id);
                        return;
                    }
                    if let Some(TerminalTabPhase::Active(tab)) = rt.tabs.get_mut(&tab_id) {
                        tab.enqueue_input(data, backpressure_ack);
                    } else {
                        drop(backpressure_ack);
                    }
                },
                ClientConnEvent::TerminalWritable { client_id } => {
                    let tab_ids: Vec<TabId> = rt
                        .clients
                        .get(&client_id)
                        .map(|entry| entry.attached_tabs.iter().copied().collect())
                        .unwrap_or_default();
                    for tab_id in tab_ids {
                        if !pump_tab_by_id(rt, tab_id, client_id) {
                            disconnect_client(rt, client_id);
                            break;
                        }
                    }
                },
                ClientConnEvent::ReadEof { client_id } => {
                    if let Some(entry) = rt.clients.get_mut(&client_id) {
                        entry.read_eof = true;
                    }
                    finalize_half_closed_client_if_ready(rt, client_id);
                },
                ClientConnEvent::ProtocolError { client_id, detail } => {
                    tracing::debug!(client_id = client_id.as_u64(), %detail, "disconnecting client after protocol error");
                    disconnect_client(rt, client_id);
                },
                ClientConnEvent::WriteFailed { client_id } => {
                    disconnect_client(rt, client_id);
                },
            },
            CoordinatorEvent::AsyncRpcCompleted {
                client_id,
                request_id,
                outcome,
            } => {
                self.handle_async_rpc_completed(client_id, request_id, outcome, rt);
            },
            CoordinatorEvent::RingRefillCompleted {
                tab_id,
                client_id,
                attachment_id,
                result,
            } => {
                let matched = if let Some(TerminalTabPhase::Active(tab)) = rt.tabs.get_mut(&tab_id)
                {
                    tab.complete_spill_refill(client_id, attachment_id, result, Instant::now())
                } else {
                    false
                };
                if matched && !pump_tab_by_id(rt, tab_id, client_id) {
                    disconnect_client(rt, client_id);
                }
            },
        }
    }

    fn handle_client_frame(
        &mut self,
        client_id: ClientId,
        frame: ClientFrame,
        rt: &mut CoordinatorRuntime,
    ) {
        let Some(phase) = rt.clients.get(&client_id).map(|entry| entry.phase) else {
            return;
        };

        match (phase, frame) {
            (
                ClientPhase::AwaitingHello,
                ClientFrame::Control(ClientControl::Hello {
                    protocol_version, ..
                }),
            ) => {
                if protocol_version != PROTOCOL_VERSION {
                    tracing::debug!(
                        client_id = client_id.as_u64(),
                        protocol_version,
                        expected = PROTOCOL_VERSION,
                        "rejecting client with unsupported protocol version"
                    );
                    disconnect_client(rt, client_id);
                    return;
                }
                let hello = ServerControl::Hello {
                    protocol_version: PROTOCOL_VERSION,
                    machine_name: self.config.machine_name.clone(),
                    boot_id: self.boot_id.clone(),
                };
                if let Some(entry) = rt.clients.get_mut(&client_id) {
                    entry.phase = ClientPhase::Handshaked { subscribed: false };
                    if !entry.channel.try_send_control(&hello) {
                        disconnect_client(rt, client_id);
                    }
                }
            },
            (ClientPhase::AwaitingHello, _) => {
                tracing::debug!(
                    client_id = client_id.as_u64(),
                    "disconnecting client sending non-Hello frame before handshake"
                );
                disconnect_client(rt, client_id);
            },
            (ClientPhase::Handshaked { .. }, ClientFrame::Control(ClientControl::Hello { .. })) => {
                tracing::debug!(
                    client_id = client_id.as_u64(),
                    "disconnecting client sending duplicate Hello after handshake"
                );
                disconnect_client(rt, client_id);
            },
            (
                ClientPhase::Handshaked { .. },
                ClientFrame::Control(ClientControl::Request { id, op }),
            ) => {
                self.dispatch_client_request(client_id, id, op, rt);
            },
            (
                ClientPhase::Handshaked { .. },
                ClientFrame::TerminalAck {
                    tab_id,
                    consumed_offset,
                },
            ) => {
                if let Some(TerminalTabPhase::Active(tab)) = rt.tabs.get_mut(&tab_id) {
                    tab.on_client_ack(client_id, consumed_offset);
                    if !pump_tab_by_id(rt, tab_id, client_id) {
                        disconnect_client(rt, client_id);
                    }
                }
            },
            (ClientPhase::Handshaked { .. }, ClientFrame::TerminalInput { .. }) => {
                // `run_client_reader` routes `0x03` frames via `ClientConnEvent::TerminalInput`.
            },
        }
    }

    fn dispatch_client_request(
        &mut self,
        client_id: ClientId,
        request_id: RequestId,
        op: atc_protocol::RequestOp,
        rt: &mut CoordinatorRuntime,
    ) {
        match classify_request(op, &self.config.harnesses) {
            RequestDispatch::GetSnapshot => {
                if let Some(entry) = rt.clients.get_mut(&client_id) {
                    entry.phase = ClientPhase::Handshaked { subscribed: true };
                    let resp = ServerControl::Response {
                        id: request_id,
                        result: Ok(ResponseBody::Snapshot {
                            seq: self.sequenced_snapshot.seq(),
                            snapshot: self.sequenced_snapshot.snapshot().clone(),
                        }),
                    };
                    if !entry.channel.try_send_control(&resp) {
                        disconnect_client(rt, client_id);
                    }
                }
            },
            RequestDispatch::AsyncMatchWorkspacePaths { sub_prefix } => {
                self.dispatch_match_workspace_paths(client_id, request_id, sub_prefix, rt);
            },
            RequestDispatch::CloseWorkspace { workspace_id } => {
                self.dispatch_close_workspace(client_id, request_id, workspace_id, rt);
            },
            RequestDispatch::AsyncCreateWorkspace { sub_path } => {
                self.dispatch_create_workspace(client_id, request_id, sub_path, rt);
            },
            RequestDispatch::AsyncListHarnesses => {
                self.dispatch_list_harnesses(client_id, request_id, rt);
            },
            RequestDispatch::AsyncCreateTerminalTab { workspace_id, size } => {
                self.dispatch_create_terminal_tab(client_id, request_id, workspace_id, size, rt);
            },
            RequestDispatch::AttachTerminalTab { tab_id } => {
                self.dispatch_attach_terminal_tab(client_id, request_id, tab_id, rt);
            },
            RequestDispatch::DetachTerminalTab { tab_id } => {
                self.dispatch_detach_terminal_tab(client_id, request_id, tab_id, rt);
            },
            RequestDispatch::ResizeTerminalTab { tab_id, size } => {
                self.dispatch_resize_terminal_tab(client_id, request_id, tab_id, size, rt);
            },
            RequestDispatch::AsyncCloseTerminalTab { tab_id } => {
                self.dispatch_close_terminal_tab(client_id, request_id, tab_id, rt);
            },
            RequestDispatch::AsyncCreateAgentTab {
                workspace_id,
                harness,
            } => {
                self.dispatch_create_agent_tab(client_id, request_id, workspace_id, harness, rt);
            },
            RequestDispatch::GetAgentTabState { tab_id } => {
                self.dispatch_get_agent_tab_state(client_id, request_id, tab_id, rt);
            },
            RequestDispatch::SendAgentPrompt { tab_id, blocks } => {
                self.dispatch_send_agent_prompt(client_id, request_id, tab_id, blocks, rt);
            },
            RequestDispatch::CancelAgentTurn { tab_id } => {
                self.dispatch_cancel_agent_turn(client_id, request_id, tab_id, rt);
            },
            RequestDispatch::AsyncCloseAgentTab { tab_id } => {
                self.dispatch_close_agent_tab(client_id, request_id, tab_id, rt);
            },
            RequestDispatch::AsyncReadWorkspaceTree { workspace_id } => {
                self.dispatch_read_workspace_tree(client_id, request_id, workspace_id, rt);
            },
            RequestDispatch::AsyncReadGitChanges { workspace_id } => {
                self.dispatch_read_git_changes(client_id, request_id, workspace_id, rt);
            },
            RequestDispatch::AsyncReadGitDiff {
                workspace_id,
                section,
                rel_path,
            } => {
                self.dispatch_read_git_diff(
                    client_id,
                    request_id,
                    workspace_id,
                    section,
                    rel_path,
                    rt,
                );
            },
            RequestDispatch::AsyncReadFile {
                workspace_id,
                rel_path,
            } => {
                self.dispatch_read_file(client_id, request_id, workspace_id, rel_path, rt);
            },
            RequestDispatch::AsyncWriteFile {
                workspace_id,
                rel_path,
                content,
                expected_sha256,
            } => {
                self.dispatch_write_file(
                    client_id,
                    request_id,
                    workspace_id,
                    rel_path,
                    content,
                    expected_sha256,
                    rt,
                );
            },
            RequestDispatch::ImmediateError(rpc_err) => {
                send_response(rt, client_id, request_id, Err(rpc_err));
            },
        }
    }

    fn emit_in_memory_event(&mut self, rt: &mut CoordinatorRuntime, event: DaemonEvent) {
        let Some(next_seq) = self.sequenced_snapshot.seq().next() else {
            tracing::warn!("daemon event sequence counter overflowed; skipping ephemeral event");
            return;
        };
        if let Err(err) = self.sequenced_snapshot.apply(next_seq, &event) {
            tracing::debug!(%err, "failed to apply in-memory workspace event to snapshot");
            return;
        }
        self.broadcast_event(rt, next_seq, event);
    }

    fn broadcast_event(&self, rt: &mut CoordinatorRuntime, seq: SeqNo, event: DaemonEvent) {
        let msg = ServerControl::Event { seq, event };
        let mut slow_clients = Vec::new();
        for (&client_id, entry) in &rt.clients {
            if matches!(entry.phase, ClientPhase::Handshaked { subscribed: true })
                && !entry.channel.try_send_control(&msg)
            {
                slow_clients.push(client_id);
            }
        }
        for client_id in slow_clients {
            disconnect_client(rt, client_id);
        }
    }
}

fn admit_async_rpc(
    rt: &mut CoordinatorRuntime,
    client_id: ClientId,
    request_id: RequestId,
) -> Option<tokio::sync::OwnedSemaphorePermit> {
    let entry = rt.clients.get_mut(&client_id)?;
    if entry.in_flight_rpcs >= MAX_IN_FLIGHT_RPCS_PER_CLIENT {
        send_response(
            rt,
            client_id,
            request_id,
            Err(RpcError::new(
                RpcErrorCode::IoError,
                "too many concurrent in-flight asynchronous RPC requests",
            )),
        );
        return None;
    }
    let Ok(permit) = Arc::clone(&rt.rpc_permits).try_acquire_owned() else {
        send_response(
            rt,
            client_id,
            request_id,
            Err(RpcError::new(
                RpcErrorCode::IoError,
                "daemon asynchronous request capacity exhausted",
            )),
        );
        return None;
    };
    entry.in_flight_rpcs += 1;
    Some(permit)
}

fn earliest_optional_instant(
    lhs: Option<tokio::time::Instant>,
    rhs: Option<tokio::time::Instant>,
) -> Option<tokio::time::Instant> {
    match (lhs, rhs) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

async fn sleep_until_optional_instant(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(dl) => tokio::time::sleep_until(dl).await,
        None => core::future::pending::<()>().await,
    }
}

fn send_response(
    rt: &mut CoordinatorRuntime,
    client_id: ClientId,
    request_id: RequestId,
    result: Result<ResponseBody, RpcError>,
) {
    let was_ok = result.is_ok();
    let resp = ServerControl::Response {
        id: request_id,
        result,
    };
    let send_res = match rt.clients.get(&client_id) {
        Some(entry) => entry.channel.try_send_control_detailed(&resp),
        None => return,
    };
    match send_res {
        Ok(()) => {},
        Err(ControlSendError::Encode(err)) if was_ok => {
            tracing::warn!(
                client_id = client_id.as_u64(),
                request_id = request_id.get(),
                %err,
                "RPC response exceeded wire encoding limits; returning bounded IoError"
            );
            let fallback = ServerControl::Response {
                id: request_id,
                result: Err(RpcError::new(
                    RpcErrorCode::IoError,
                    &format!("RPC response exceeds maximum frame payload length: {err}"),
                )),
            };
            let fallback_ok = rt
                .clients
                .get(&client_id)
                .is_some_and(|entry| entry.channel.try_send_control(&fallback));
            if !fallback_ok {
                disconnect_client(rt, client_id);
            }
        },
        Err(ControlSendError::Encode(_) | ControlSendError::ChannelFullOrClosed) => {
            disconnect_client(rt, client_id);
        },
    }
}

fn finalize_half_closed_client_if_ready(rt: &mut CoordinatorRuntime, client_id: ClientId) {
    let should_finalize = rt
        .clients
        .get(&client_id)
        .is_some_and(|entry| entry.read_eof && entry.in_flight_rpcs == 0);
    if should_finalize && let Some(entry) = rt.clients.remove(&client_id) {
        for tab_id in entry.attached_tabs {
            if let Some(TerminalTabPhase::Active(tab)) = rt.tabs.get_mut(&tab_id) {
                tab.detach_client(client_id);
            }
        }
    }
}

fn disconnect_client(rt: &mut CoordinatorRuntime, client_id: ClientId) {
    if let Some(entry) = rt.clients.remove(&client_id) {
        entry.channel.abort();
        for tab_id in entry.attached_tabs {
            if let Some(TerminalTabPhase::Active(tab)) = rt.tabs.get_mut(&tab_id) {
                tab.detach_client(client_id);
            }
        }
        for phase in rt.agent_tabs.values_mut() {
            if let AgentTabPhase::Active(tab) = phase {
                tab.cancel_client_requests(client_id);
            }
        }
    }
}

async fn drain_join_set<T: 'static>(set: &mut JoinSet<T>, timeout: Duration) {
    let drain_res = tokio::time::timeout(timeout, async {
        while let Some(res) = set.join_next().await {
            if let Err(err) = res
                && !err.is_cancelled()
            {
                tracing::debug!(%err, "background task exited with join error during shutdown");
            }
        }
    })
    .await;
    if drain_res.is_err() {
        set.abort_all();
        while set.join_next().await.is_some() {}
    }
}

/// Entrypoint for `atcd serve`: builds the Tokio runtime, loads XDG paths and read-only
/// `atcd/config.toml`, binds `DaemonServer`, and serves until `SIGINT` or `SIGTERM`.
pub fn run_serve_cli() -> Result<(), DaemonError> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|source| DaemonError::Io {
            context: "building Tokio multi-thread runtime for atcd serve",
            source,
        })?;

    let result = runtime.block_on(async {
        let paths = AtcdPaths::from_env()?;
        let config = load_atcd_config(&paths.config_file)?;
        let server = DaemonServer::bind(paths, config, ServeOptions::default())?;
        server.run_until_os_signal().await
    });
    // Bound runtime teardown so a stalled `spawn_blocking` filesystem call cannot block exit
    // indefinitely after `SIGINT` / `SIGTERM`.
    runtime.shutdown_timeout(SHUTDOWN_TASK_DRAIN_TIMEOUT);
    result
}

#[cfg(test)]
mod tests {
    use {
        super::{
            state::{GitRefreshCompleted, PreparedWorkspaceWatch, WorkspaceWatchState},
            *,
        },
        crate::{
            config::{HarnessesConfig, ListenConfig},
            git::ops::GitSummaryProbeOutcome,
            rpc_dispatch::commit_create_workspace_with_id,
            store::CanonicalWorkspacePath,
            workspace::{
                coalescer::{RawWatchEvent, RawWatchEventKind, WatchTargets},
                watch::WorkspaceWatcherHandle,
            },
        },
        atc_protocol::{HomeSubPath, MachineName, RelFilePath, WorkspaceGitSummary, WorkspaceId},
        std::{
            fs,
            sync::atomic::{AtomicU64, Ordering},
        },
    };

    static SERVE_UNIT_SEQ: AtomicU64 = AtomicU64::new(0);

    fn make_test_runtime() -> (CoordinatorRuntime, mpsc::Sender<WorkspaceWatchSignal>) {
        let (coord_tx, _coord_rx) = mpsc::channel(16);
        let (client_evt_tx, _client_evt_rx) = mpsc::channel(16);
        let (tab_evt_tx, _tab_evt_rx) = mpsc::channel(16);
        let (agent_evt_tx, _agent_evt_rx) = mpsc::channel(16);
        let (watch_tx, _watch_rx) = mpsc::channel(32);
        let (_shutdown_tx, shutdown_rx) = tokio_watch::channel(false);
        let rt = CoordinatorRuntime::new(
            coord_tx,
            client_evt_tx,
            tab_evt_tx,
            agent_evt_tx,
            watch_tx.clone(),
            shutdown_rx,
        );
        (rt, watch_tx)
    }

    #[test]
    fn watch_state_buffers_and_replays_early_events_for_pending_create_workspace()
    -> Result<(), Box<dyn core::error::Error>> {
        let (tx, _rx) = mpsc::channel(16);
        let mut state = WorkspaceWatchState::new(tx);
        let ws_id = WorkspaceId::from_bytes([0x44; 16]);
        let unknown_id = WorkspaceId::from_bytes([0x55; 16]);
        let root = PathBuf::from("/tmp/fake-early-ws");
        let git_dir = root.join(".git");
        let now = Instant::now();

        state.register_pending_create(ws_id);
        // Signal for pending create is buffered; signal for unknown workspace is ignored.
        state.ingest_signal(
            WorkspaceWatchSignal {
                workspace_id: ws_id,
                event: RawWatchEvent::Paths {
                    kind: RawWatchEventKind::Mutation,
                    paths: vec![root.join("early.rs"), git_dir.join("HEAD")],
                    need_rescan: false,
                },
            },
            now,
        );
        state.ingest_signal(
            WorkspaceWatchSignal {
                workspace_id: unknown_id,
                event: RawWatchEvent::Overflow,
            },
            now,
        );

        let early = state.take_pending_create(ws_id);
        assert_eq!(early.len(), 1);
        assert!(state.pending_creates.is_empty());

        let targets = WatchTargets::new(root.clone(), Some(git_dir.clone()), Some(git_dir));
        let prepared = PreparedWorkspaceWatch {
            workspace_id: ws_id,
            canonical_path: CanonicalWorkspacePath::try_new("/tmp/fake-early-ws")?,
            targets,
            watcher: None,
            git_summary: None,
        };
        state.insert_prepared(prepared, WatchCoalescerConfig::default(), early, now);

        let active = state
            .watchers
            .get_mut(&ws_id)
            .ok_or("expected installed workspace watch")?;
        let batch = active
            .coalescer
            .flush_if_ready(now + Duration::from_millis(100))
            .ok_or("expected replayed early batch to flush")?;
        assert_eq!(batch.changed_paths, vec![RelFilePath::try_new("early.rs")?]);
        assert!(batch.git_changed);
        Ok(())
    }

    #[tokio::test]
    async fn failed_git_probe_preserves_existing_git_summary_and_external_watch_targets()
    -> Result<(), Box<dyn core::error::Error>> {
        let id = SERVE_UNIT_SEQ.fetch_add(1, Ordering::Relaxed);
        let root = PathBuf::from(format!(
            "/tmp/atc-probe-preserve-{}-{id}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        let home = root.join("home");
        let repo_sub = home.join("mono/sub");
        let ext_git = home.join("mono/.git");
        fs::create_dir_all(&repo_sub)?;
        fs::create_dir_all(ext_git.join("refs/heads"))?;

        let paths = AtcdPaths::from_roots(home, root.join("cfg"), root.join("state"));
        let cfg = AtcdConfig {
            machine_name: MachineName::try_new("probe-preserve")?,
            listen: ListenConfig {
                unix_socket: true,
                tcp: None,
            },
            harnesses: HarnessesConfig::default(),
        };
        let opts = ServeOptions {
            boot_id_override: Some(BootId::try_new("boot-preserve-1")?),
            ..ServeOptions::default()
        };
        let mut server = DaemonServer::bind(paths, cfg, opts)?;

        let ws_id = WorkspaceId::from_bytes([0x66; 16]);
        let canon =
            CanonicalWorkspacePath::try_new(fs::canonicalize(&repo_sub)?.to_str().ok_or("utf8")?)?;
        let ext_git_canon = fs::canonicalize(&ext_git)?;
        let initial_summary = Some(WorkspaceGitSummary {
            head_branch: Some("main".to_owned()),
            ahead_of_default: Some(2),
            behind_default: Some(0),
        });
        let _ = commit_create_workspace_with_id(
            &mut server.store,
            &mut server.sequenced_snapshot,
            ws_id,
            &HomeSubPath::try_new("mono/sub")?,
            &canon,
            initial_summary.clone(),
        )
        .map_err(|err| format!("commit workspace failed: {err:?}"))?;

        let (mut rt, _watch_tx) = make_test_runtime();
        let initial_targets = WatchTargets::new(
            canon.as_path().to_path_buf(),
            Some(ext_git_canon.clone()),
            Some(ext_git_canon),
        );
        rt.watch_state.insert_prepared(
            PreparedWorkspaceWatch {
                workspace_id: ws_id,
                canonical_path: canon,
                targets: initial_targets.clone(),
                watcher: None,
                git_summary: initial_summary.clone(),
            },
            WatchCoalescerConfig::default(),
            Vec::new(),
            Instant::now(),
        );

        // A transient `ProbeFailed` completion MUST keep `git_summary` and external watch targets
        // intact (never clearing `git_summary` or removing external watches).
        server.handle_git_refresh_completed(
            GitRefreshCompleted {
                workspace_id: ws_id,
                outcome: GitSummaryProbeOutcome::ProbeFailed,
            },
            &mut rt,
        );

        let ws_record = server
            .sequenced_snapshot
            .snapshot()
            .workspaces
            .iter()
            .find(|w| w.workspace_id == ws_id)
            .ok_or("missing workspace record")?;
        assert_eq!(ws_record.git_summary, initial_summary);
        let active = rt
            .watch_state
            .watchers
            .get(&ws_id)
            .ok_or("missing active watch")?;
        assert_eq!(active.coalescer.targets(), &initial_targets);
        assert!(active.has_external_watches);

        // By contrast, a confirmed `NotAGitRepo` clears `git_summary` and external watch targets.
        server.handle_git_refresh_completed(
            GitRefreshCompleted {
                workspace_id: ws_id,
                outcome: GitSummaryProbeOutcome::NotAGitRepo,
            },
            &mut rt,
        );
        let ws_record_after = server
            .sequenced_snapshot
            .snapshot()
            .workspaces
            .iter()
            .find(|w| w.workspace_id == ws_id)
            .ok_or("missing workspace record")?;
        assert_eq!(ws_record_after.git_summary, None);
        let active_after = rt
            .watch_state
            .watchers
            .get(&ws_id)
            .ok_or("missing active watch")?;
        assert_eq!(active_after.coalescer.targets().git_dir, None);
        assert_eq!(active_after.coalescer.targets().git_common_dir, None);

        drop(server);
        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[tokio::test]
    async fn queued_external_watch_cleanup_runs_when_targets_clear_during_in_flight_sync()
    -> Result<(), Box<dyn core::error::Error>> {
        // Use a short `/tmp` root so Unix `sun_path` stays well under the 104-byte macOS limit.
        let id = SERVE_UNIT_SEQ.fetch_add(1, Ordering::Relaxed);
        let root = PathBuf::from(format!(
            "/tmp/atc-watch-cleanup-race-{}-{id}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        let home = root.join("home");
        let repo_sub = home.join("mono/sub");
        let ext_git = home.join("mono/.git");
        fs::create_dir_all(&repo_sub)?;
        fs::create_dir_all(ext_git.join("refs/heads"))?;
        fs::create_dir_all(ext_git.join("info"))?;

        let paths = AtcdPaths::from_roots(home, root.join("cfg"), root.join("state"));
        let cfg = AtcdConfig {
            machine_name: MachineName::try_new("watch-cleanup-race")?,
            listen: ListenConfig {
                unix_socket: true,
                tcp: None,
            },
            harnesses: HarnessesConfig::default(),
        };
        let opts = ServeOptions {
            boot_id_override: Some(BootId::try_new("boot-cleanup-race-1")?),
            ..ServeOptions::default()
        };
        let mut server = DaemonServer::bind(paths, cfg, opts)?;

        let ws_id = WorkspaceId::from_bytes([0x77; 16]);
        let canon =
            CanonicalWorkspacePath::try_new(fs::canonicalize(&repo_sub)?.to_str().ok_or("utf8")?)?;
        let ext_git_canon = fs::canonicalize(&ext_git)?;
        let _ = commit_create_workspace_with_id(
            &mut server.store,
            &mut server.sequenced_snapshot,
            ws_id,
            &HomeSubPath::try_new("mono/sub")?,
            &canon,
            None,
        )
        .map_err(|err| format!("commit workspace failed: {err:?}"))?;

        let (mut rt, watch_tx) = make_test_runtime();
        let initial_targets = WatchTargets::new(
            canon.as_path().to_path_buf(),
            Some(ext_git_canon.clone()),
            Some(ext_git_canon),
        );
        let handle = WorkspaceWatcherHandle::start(ws_id, &initial_targets, watch_tx);
        rt.watch_state.insert_prepared(
            PreparedWorkspaceWatch {
                workspace_id: ws_id,
                canonical_path: canon,
                targets: initial_targets,
                watcher: Some(handle.clone()),
                git_summary: None,
            },
            WatchCoalescerConfig::default(),
            Vec::new(),
            Instant::now(),
        );

        // Simulate an in-flight external watch sync that had external OS watches active.
        rt.watch_state.schedule_external_watch_sync(ws_id);
        let first_completed = rt
            .watch_state
            .sync_tasks
            .join_next()
            .await
            .ok_or("expected initial sync task")??;
        assert!(first_completed.outcome.has_active_external_watches);

        // Before `first_completed` is delivered to the coordinator, the workspace stops being a
        // Git repo (`NotAGitRepo`), clearing `coalescer.targets()` and queuing a dirty resync.
        server.handle_git_refresh_completed(
            GitRefreshCompleted {
                workspace_id: ws_id,
                outcome: GitSummaryProbeOutcome::NotAGitRepo,
            },
            &mut rt,
        );
        assert!(
            rt.watch_state
                .watchers
                .get(&ws_id)
                .is_some_and(|w| w.watch_sync_in_flight && w.watch_sync_dirty)
        );

        // Deliver the earlier worker completion; it MUST keep `has_external_watches = true` from
        // the worker's outcome and launch the queued cleanup sync to unwatch the old OS paths.
        server.handle_watch_sync_completed(first_completed, &mut rt);
        let cleanup_completed = rt
            .watch_state
            .sync_tasks
            .join_next()
            .await
            .ok_or("expected queued cleanup sync task to be scheduled")??;
        assert!(!cleanup_completed.outcome.has_active_external_watches);
        assert!(!cleanup_completed.outcome.restored_watches);

        server.handle_watch_sync_completed(cleanup_completed, &mut rt);
        let active = rt
            .watch_state
            .watchers
            .get(&ws_id)
            .ok_or("missing active watch")?;
        assert!(!active.has_external_watches);
        assert!(!active.watch_sync_in_flight);
        assert!(!active.watch_sync_dirty);
        assert!(rt.watch_state.sync_tasks.is_empty());

        handle.close();
        drop(server);
        fs::remove_dir_all(&root)?;
        Ok(())
    }
}
