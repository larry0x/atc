use {
    crate::{
        boot_id::read_current_boot_id,
        client_conn::{
            ClientChannel, ClientConnEvent, ClientId, spawn_client_io_tasks, wait_until_aborted,
        },
        config::{AtcdConfig, load_atcd_config},
        error::DaemonError,
        fd_util::set_fd_cloexec,
        harnesses::{DEFAULT_VERSION_PROBE_TIMEOUT, list_harnesses, list_harnesses_with_env},
        paths::AtcdPaths,
        rpc_dispatch::{
            RequestDispatch, classify_request, commit_close_workspace, commit_create_workspace,
        },
        store::{BootReconciliationReport, CanonicalWorkspacePath, StateStore},
        transport::{
            DaemonInstanceLock, bind_private_unix_listener_under_lock,
            bind_validated_tcp_listeners, validate_peer_ip, verify_peer_uid_value,
        },
        workspace_ops::resolve_or_create_workspace_dir,
    },
    atc_protocol::{
        BootId, ClientControl, ClientFrame, DaemonEvent, HarnessAvailability, HomeSubPath,
        PROTOCOL_VERSION, RequestId, ResponseBody, RpcError, RpcErrorCode, SeqNo,
        SequencedSnapshot, ServerControl,
    },
    core::{future::Future, time::Duration},
    std::{
        collections::HashMap,
        ffi::OsString,
        fs,
        net::SocketAddr,
        path::{Path, PathBuf},
        sync::Arc,
    },
    tokio::{
        net::{TcpListener, TcpStream, UnixListener, UnixStream},
        sync::{Semaphore, mpsc, watch},
        task::JoinSet,
    },
};

const COORDINATOR_CHANNEL_CAPACITY: usize = 512;
const MAX_IN_FLIGHT_RPCS_PER_CLIENT: usize = 32;
const MAX_CONCURRENT_ASYNC_RPCS: usize = 64;
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(50);
const SHUTDOWN_TASK_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

/// Optional runtime overrides for [`DaemonServer::bind`], primarily used for deterministic tests
/// without mutating process-global environment variables.
#[derive(Clone, Debug)]
pub struct ServeOptions {
    pub boot_id_override: Option<BootId>,
    pub harness_probe_timeout: Duration,
    pub harness_path_env_override: Option<Option<OsString>>,
    pub harness_cwd_override: Option<PathBuf>,
}

impl Default for ServeOptions {
    fn default() -> Self {
        Self {
            boot_id_override: None,
            harness_probe_timeout: DEFAULT_VERSION_PROBE_TIMEOUT,
            harness_path_env_override: None,
            harness_cwd_override: None,
        }
    }
}

/// Drops the bound Unix socket path while [`DaemonInstanceLock`] is still held by [`DaemonServer`].
#[derive(Debug)]
struct BoundUnixSocketGuard {
    path: PathBuf,
}

impl Drop for BoundUnixSocketGuard {
    fn drop(&mut self) {
        if let Err(err) = fs::remove_file(&self.path)
            && err.kind() != std::io::ErrorKind::NotFound
        {
            tracing::debug!(
                path = %self.path.display(),
                %err,
                "failed to unlink atcd Unix socket on shutdown"
            );
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ClientPhase {
    AwaitingHello,
    Handshaked { subscribed: bool },
}

struct ClientEntry {
    phase: ClientPhase,
    channel: ClientChannel,
    read_eof: bool,
    in_flight_rpcs: usize,
}

enum AcceptedPeer {
    Unix(UnixStream),
    Tcp(TcpStream),
}

enum AsyncRpcOutcome {
    CreateWorkspace {
        sub_path: HomeSubPath,
        result: Result<CanonicalWorkspacePath, RpcError>,
    },
    ListHarnesses {
        harnesses: Vec<HarnessAvailability>,
    },
}

enum CoordinatorEvent {
    Accepted(AcceptedPeer),
    Client(ClientConnEvent),
    AsyncRpcCompleted {
        client_id: ClientId,
        request_id: RequestId,
        outcome: AsyncRpcOutcome,
    },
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

    /// Runs the coordinator actor and all listener/client/worker tasks until `shutdown` resolves,
    /// then performs bounded structured graceful shutdown and releases listeners and `atcd.lock`.
    pub async fn run_until<F>(mut self, shutdown: F) -> Result<(), DaemonError>
    where
        F: Future<Output = ()>,
    {
        let (coord_tx, mut coord_rx) =
            mpsc::channel::<CoordinatorEvent>(COORDINATOR_CHANNEL_CAPACITY);
        let (client_evt_tx, mut client_evt_rx) =
            mpsc::channel::<ClientConnEvent>(COORDINATOR_CHANNEL_CAPACITY);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let mut listener_tasks = JoinSet::new();
        let mut client_tasks = JoinSet::new();
        let mut rpc_tasks = JoinSet::new();

        if let Some(unix_listener) = self.unix_listener.take() {
            let tx = coord_tx.clone();
            let rx = shutdown_rx.clone();
            listener_tasks.spawn(run_unix_accept_loop(unix_listener, tx, rx));
        }

        for tcp_listener in self.tcp_listeners.drain(..) {
            let tx = coord_tx.clone();
            let rx = shutdown_rx.clone();
            listener_tasks.spawn(run_tcp_accept_loop(tcp_listener, tx, rx));
        }

        let mut clients: HashMap<ClientId, ClientEntry> = HashMap::new();
        let mut next_client_id: u64 = 1;
        let rpc_permits = Arc::new(Semaphore::new(MAX_CONCURRENT_ASYNC_RPCS));

        tokio::pin!(shutdown);

        loop {
            tokio::select! {
                () = &mut shutdown => {
                    break;
                }
                Some(join_res) = client_tasks.join_next(), if !client_tasks.is_empty() => {
                    if let Err(err) = join_res {
                        tracing::debug!(%err, "client I/O task terminated abnormally");
                    }
                }
                Some(join_res) = rpc_tasks.join_next(), if !rpc_tasks.is_empty() => {
                    if let Err(err) = join_res {
                        tracing::debug!(%err, "async RPC worker task terminated abnormally");
                    }
                }
                Some(client_evt) = client_evt_rx.recv() => {
                    self.handle_coordinator_event(
                        CoordinatorEvent::Client(client_evt),
                        &mut clients,
                        &mut next_client_id,
                        &coord_tx,
                        &client_evt_tx,
                        &rpc_permits,
                        &mut client_tasks,
                        &mut rpc_tasks,
                    );
                }
                Some(event) = coord_rx.recv() => {
                    self.handle_coordinator_event(
                        event,
                        &mut clients,
                        &mut next_client_id,
                        &coord_tx,
                        &client_evt_tx,
                        &rpc_permits,
                        &mut client_tasks,
                        &mut rpc_tasks,
                    );
                }
            }
        }

        // Structured graceful shutdown:
        // 1. Signal accept loops to stop.
        shutdown_tx.send_replace(true);
        // 2. Abort every client reader/writer pair and drop all channels so stalled peers exit promptly.
        for (_, entry) in clients.drain() {
            entry.channel.abort();
        }
        // 3. Abort any in-flight async RPC workers (drops `ProcessGroupChild` -> `killpg(SIGKILL)`).
        rpc_tasks.abort_all();
        // 4. Drain all JoinSets within a bounded deadline, aborting stragglers if needed.
        drain_join_set(&mut rpc_tasks, SHUTDOWN_TASK_DRAIN_TIMEOUT).await;
        drain_join_set(&mut listener_tasks, SHUTDOWN_TASK_DRAIN_TIMEOUT).await;
        drain_join_set(&mut client_tasks, SHUTDOWN_TASK_DRAIN_TIMEOUT).await;

        // `self` drops here: `unix_socket_guard` unlinks `atcd.sock` BEFORE `_instance_lock` unlocks `atcd.lock`.
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_coordinator_event(
        &mut self,
        event: CoordinatorEvent,
        clients: &mut HashMap<ClientId, ClientEntry>,
        next_client_id: &mut u64,
        coord_tx: &mpsc::Sender<CoordinatorEvent>,
        client_evt_tx: &mpsc::Sender<ClientConnEvent>,
        rpc_permits: &Arc<Semaphore>,
        client_tasks: &mut JoinSet<()>,
        rpc_tasks: &mut JoinSet<()>,
    ) {
        match event {
            CoordinatorEvent::Accepted(peer) => {
                let client_id = ClientId::new(*next_client_id);
                *next_client_id = next_client_id.saturating_add(1);
                let channel = match peer {
                    AcceptedPeer::Unix(stream) => {
                        let (r, w) = stream.into_split();
                        spawn_client_io_tasks(client_id, r, w, client_evt_tx.clone(), client_tasks)
                    },
                    AcceptedPeer::Tcp(stream) => {
                        let (r, w) = stream.into_split();
                        spawn_client_io_tasks(client_id, r, w, client_evt_tx.clone(), client_tasks)
                    },
                };
                clients.insert(client_id, ClientEntry {
                    phase: ClientPhase::AwaitingHello,
                    channel,
                    read_eof: false,
                    in_flight_rpcs: 0,
                });
            },
            CoordinatorEvent::Client(client_evt) => match client_evt {
                ClientConnEvent::Frame { client_id, frame } => {
                    self.handle_client_frame(
                        client_id,
                        frame,
                        clients,
                        coord_tx,
                        rpc_permits,
                        rpc_tasks,
                    );
                },
                ClientConnEvent::ReadEof { client_id } => {
                    let should_remove = if let Some(entry) = clients.get_mut(&client_id) {
                        entry.read_eof = true;
                        entry.in_flight_rpcs == 0
                    } else {
                        false
                    };
                    if should_remove {
                        clients.remove(&client_id);
                    }
                },
                ClientConnEvent::ProtocolError { client_id, detail } => {
                    tracing::debug!(client_id = client_id.as_u64(), %detail, "disconnecting client after protocol error");
                    disconnect_client(clients, client_id);
                },
                ClientConnEvent::WriteFailed { client_id } => {
                    disconnect_client(clients, client_id);
                },
            },
            CoordinatorEvent::AsyncRpcCompleted {
                client_id,
                request_id,
                outcome,
            } => {
                self.handle_async_rpc_completed(client_id, request_id, outcome, clients);
            },
        }
    }

    fn handle_client_frame(
        &mut self,
        client_id: ClientId,
        frame: ClientFrame,
        clients: &mut HashMap<ClientId, ClientEntry>,
        coord_tx: &mpsc::Sender<CoordinatorEvent>,
        rpc_permits: &Arc<Semaphore>,
        rpc_tasks: &mut JoinSet<()>,
    ) {
        let Some(phase) = clients.get(&client_id).map(|entry| entry.phase) else {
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
                    disconnect_client(clients, client_id);
                    return;
                }
                let hello = ServerControl::Hello {
                    protocol_version: PROTOCOL_VERSION,
                    machine_name: self.config.machine_name.clone(),
                    boot_id: self.boot_id.clone(),
                };
                if let Some(entry) = clients.get_mut(&client_id) {
                    entry.phase = ClientPhase::Handshaked { subscribed: false };
                    if !entry.channel.try_send_control(&hello) {
                        disconnect_client(clients, client_id);
                    }
                }
            },
            (ClientPhase::AwaitingHello, _) => {
                tracing::debug!(
                    client_id = client_id.as_u64(),
                    "disconnecting client sending non-Hello frame before handshake"
                );
                disconnect_client(clients, client_id);
            },
            (ClientPhase::Handshaked { .. }, ClientFrame::Control(ClientControl::Hello { .. })) => {
                tracing::debug!(
                    client_id = client_id.as_u64(),
                    "disconnecting client sending duplicate Hello after handshake"
                );
                disconnect_client(clients, client_id);
            },
            (
                ClientPhase::Handshaked { .. },
                ClientFrame::Control(ClientControl::Request { id, op }),
            ) => {
                self.dispatch_client_request(
                    client_id,
                    id,
                    op,
                    clients,
                    coord_tx,
                    rpc_permits,
                    rpc_tasks,
                );
            },
            (
                ClientPhase::Handshaked { .. },
                ClientFrame::TerminalInput { .. } | ClientFrame::TerminalAck { .. },
            ) => {
                // Terminal streaming frames (`0x03`/`0x04`) are wired in PR 2.8; ignore safely for
                // unknown/unattached tabs without disconnecting the control connection.
            },
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn dispatch_client_request(
        &mut self,
        client_id: ClientId,
        request_id: RequestId,
        op: atc_protocol::RequestOp,
        clients: &mut HashMap<ClientId, ClientEntry>,
        coord_tx: &mpsc::Sender<CoordinatorEvent>,
        rpc_permits: &Arc<Semaphore>,
        rpc_tasks: &mut JoinSet<()>,
    ) {
        match classify_request(op, &self.config.harnesses) {
            RequestDispatch::GetSnapshot => {
                if let Some(entry) = clients.get_mut(&client_id) {
                    entry.phase = ClientPhase::Handshaked { subscribed: true };
                    let resp = ServerControl::Response {
                        id: request_id,
                        result: Ok(ResponseBody::Snapshot {
                            seq: self.sequenced_snapshot.seq(),
                            snapshot: self.sequenced_snapshot.snapshot().clone(),
                        }),
                    };
                    if !entry.channel.try_send_control(&resp) {
                        disconnect_client(clients, client_id);
                    }
                }
            },
            RequestDispatch::CloseWorkspace { workspace_id } => {
                match commit_close_workspace(
                    &mut self.store,
                    &mut self.sequenced_snapshot,
                    workspace_id,
                ) {
                    Ok((body, (seq, event))) => {
                        self.broadcast_event(clients, seq, event);
                        send_response(clients, client_id, request_id, Ok(body));
                    },
                    Err(rpc_err) => {
                        send_response(clients, client_id, request_id, Err(rpc_err));
                    },
                }
            },
            RequestDispatch::AsyncCreateWorkspace { sub_path } => {
                let Some(entry) = clients.get_mut(&client_id) else {
                    return;
                };
                if entry.in_flight_rpcs >= MAX_IN_FLIGHT_RPCS_PER_CLIENT {
                    send_response(
                        clients,
                        client_id,
                        request_id,
                        Err(RpcError::new(
                            RpcErrorCode::IoError,
                            "too many concurrent in-flight asynchronous RPC requests",
                        )),
                    );
                    return;
                }
                let Ok(permit) = Arc::clone(rpc_permits).try_acquire_owned() else {
                    send_response(
                        clients,
                        client_id,
                        request_id,
                        Err(RpcError::new(
                            RpcErrorCode::IoError,
                            "daemon asynchronous request capacity exhausted",
                        )),
                    );
                    return;
                };
                entry.in_flight_rpcs += 1;

                let home_dir = self.paths.home_dir.clone();
                let tx = coord_tx.clone();
                rpc_tasks.spawn(async move {
                    let _permit = permit;
                    let sub_clone = sub_path.clone();
                    let result = match tokio::task::spawn_blocking(move || {
                        resolve_or_create_workspace_dir(&home_dir, &sub_clone)
                    })
                    .await
                    {
                        Ok(res) => res,
                        Err(err) => Err(RpcError::new(
                            RpcErrorCode::IoError,
                            &format!("workspace resolution task failed: {err}"),
                        )),
                    };
                    if let Err(err) = tx
                        .send(CoordinatorEvent::AsyncRpcCompleted {
                            client_id,
                            request_id,
                            outcome: AsyncRpcOutcome::CreateWorkspace { sub_path, result },
                        })
                        .await
                    {
                        tracing::debug!(
                            client_id = client_id.as_u64(),
                            %err,
                            "coordinator closed before CreateWorkspace completion"
                        );
                    }
                });
            },
            RequestDispatch::AsyncListHarnesses => {
                let Some(entry) = clients.get_mut(&client_id) else {
                    return;
                };
                if entry.in_flight_rpcs >= MAX_IN_FLIGHT_RPCS_PER_CLIENT {
                    send_response(
                        clients,
                        client_id,
                        request_id,
                        Err(RpcError::new(
                            RpcErrorCode::IoError,
                            "too many concurrent in-flight asynchronous RPC requests",
                        )),
                    );
                    return;
                }
                let Ok(permit) = Arc::clone(rpc_permits).try_acquire_owned() else {
                    send_response(
                        clients,
                        client_id,
                        request_id,
                        Err(RpcError::new(
                            RpcErrorCode::IoError,
                            "daemon asynchronous request capacity exhausted",
                        )),
                    );
                    return;
                };
                entry.in_flight_rpcs += 1;

                let mut abort_rx = entry.channel.subscribe_abort();
                let harnesses_cfg = self.config.harnesses.clone();
                let timeout = self.options.harness_probe_timeout;
                let path_override = self.options.harness_path_env_override.clone();
                let cwd_override = self.options.harness_cwd_override.clone();
                let tx = coord_tx.clone();
                rpc_tasks.spawn(async move {
                    let _permit = permit;
                    let probe_fut = async {
                        match (path_override, cwd_override) {
                            (Some(path_env), Some(cwd)) => {
                                list_harnesses_with_env(
                                    &harnesses_cfg,
                                    path_env.as_deref(),
                                    &cwd,
                                    timeout,
                                )
                                .await
                            },
                            (Some(path_env), None) => {
                                let cwd =
                                    std::env::current_dir().unwrap_or_else(|_| PathBuf::from("/"));
                                list_harnesses_with_env(
                                    &harnesses_cfg,
                                    path_env.as_deref(),
                                    &cwd,
                                    timeout,
                                )
                                .await
                            },
                            (None, Some(cwd)) => {
                                let path_env = std::env::var_os("PATH");
                                list_harnesses_with_env(
                                    &harnesses_cfg,
                                    path_env.as_deref(),
                                    &cwd,
                                    timeout,
                                )
                                .await
                            },
                            (None, None) => list_harnesses(&harnesses_cfg, timeout).await,
                        }
                    };

                    let harnesses = tokio::select! {
                        biased;
                        () = wait_until_aborted(&mut abort_rx) => return,
                        res = probe_fut => res,
                    };
                    if let Err(err) = tx
                        .send(CoordinatorEvent::AsyncRpcCompleted {
                            client_id,
                            request_id,
                            outcome: AsyncRpcOutcome::ListHarnesses { harnesses },
                        })
                        .await
                    {
                        tracing::debug!(
                            client_id = client_id.as_u64(),
                            %err,
                            "coordinator closed before ListHarnesses completion"
                        );
                    }
                });
            },
            RequestDispatch::ImmediateError(rpc_err) => {
                send_response(clients, client_id, request_id, Err(rpc_err));
            },
        }
    }

    fn handle_async_rpc_completed(
        &mut self,
        client_id: ClientId,
        request_id: RequestId,
        outcome: AsyncRpcOutcome,
        clients: &mut HashMap<ClientId, ClientEntry>,
    ) {
        if let Some(entry) = clients.get_mut(&client_id) {
            entry.in_flight_rpcs = entry.in_flight_rpcs.saturating_sub(1);
        }

        match outcome {
            AsyncRpcOutcome::CreateWorkspace { sub_path, result } => match result {
                Ok(canonical_path) => {
                    match commit_create_workspace(
                        &mut self.store,
                        &mut self.sequenced_snapshot,
                        &sub_path,
                        &canonical_path,
                    ) {
                        Ok((body, (seq, event))) => {
                            self.broadcast_event(clients, seq, event);
                            send_response(clients, client_id, request_id, Ok(body));
                        },
                        Err(rpc_err) => {
                            send_response(clients, client_id, request_id, Err(rpc_err));
                        },
                    }
                },
                Err(rpc_err) => {
                    send_response(clients, client_id, request_id, Err(rpc_err));
                },
            },
            AsyncRpcOutcome::ListHarnesses { harnesses } => {
                send_response(
                    clients,
                    client_id,
                    request_id,
                    Ok(ResponseBody::Harnesses { harnesses }),
                );
            },
        }

        // If the client had half-closed its read side and this was its final in-flight async RPC,
        // drop `ClientEntry` now so the writer flushes the queued response and sends clean `FIN`.
        let should_finalize_half_close = clients
            .get(&client_id)
            .is_some_and(|entry| entry.read_eof && entry.in_flight_rpcs == 0);
        if should_finalize_half_close {
            clients.remove(&client_id);
        }
    }

    fn broadcast_event(
        &self,
        clients: &mut HashMap<ClientId, ClientEntry>,
        seq: SeqNo,
        event: DaemonEvent,
    ) {
        let msg = ServerControl::Event { seq, event };
        let mut slow_clients = Vec::new();
        for (&client_id, entry) in clients.iter() {
            if matches!(entry.phase, ClientPhase::Handshaked { subscribed: true })
                && !entry.channel.try_send_control(&msg)
            {
                slow_clients.push(client_id);
            }
        }
        for client_id in slow_clients {
            disconnect_client(clients, client_id);
        }
    }
}

fn send_response(
    clients: &mut HashMap<ClientId, ClientEntry>,
    client_id: ClientId,
    request_id: RequestId,
    result: Result<ResponseBody, RpcError>,
) {
    let resp = ServerControl::Response {
        id: request_id,
        result,
    };
    let send_ok = clients
        .get(&client_id)
        .is_some_and(|entry| entry.channel.try_send_control(&resp));
    if !send_ok {
        disconnect_client(clients, client_id);
    }
}

fn disconnect_client(clients: &mut HashMap<ClientId, ClientEntry>, client_id: ClientId) {
    if let Some(entry) = clients.remove(&client_id) {
        entry.channel.abort();
    }
}

async fn run_unix_accept_loop(
    listener: UnixListener,
    coord_tx: mpsc::Sender<CoordinatorEvent>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let expected_uid = nix::unistd::Uid::effective().as_raw();
    loop {
        let accept_res = tokio::select! {
            biased;
            _ = shutdown_rx.wait_for(|&stopped| stopped) => break,
            res = listener.accept() => res,
        };
        match accept_res {
            Ok((stream, _)) => {
                if let Err(err) = set_fd_cloexec(&stream) {
                    tracing::debug!(%err, "failed to set FD_CLOEXEC on accepted Unix client");
                    continue;
                }
                match stream.peer_cred() {
                    Ok(cred) => {
                        if let Err(err) = verify_peer_uid_value(expected_uid, cred.uid()) {
                            tracing::warn!(%err, "rejected Unix client with mismatched UID");
                            continue;
                        }
                    },
                    Err(err) => {
                        tracing::debug!(%err, "failed to read Unix client peer credentials");
                        continue;
                    },
                }
                if coord_tx
                    .send(CoordinatorEvent::Accepted(AcceptedPeer::Unix(stream)))
                    .await
                    .is_err()
                {
                    break;
                }
            },
            Err(err) => {
                tracing::debug!(%err, "Unix listener accept error");
                tokio::select! {
                    _ = shutdown_rx.wait_for(|&stopped| stopped) => break,
                    () = tokio::time::sleep(ACCEPT_ERROR_BACKOFF) => {},
                }
            },
        }
    }
}

async fn run_tcp_accept_loop(
    listener: TcpListener,
    coord_tx: mpsc::Sender<CoordinatorEvent>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    loop {
        let accept_res = tokio::select! {
            biased;
            _ = shutdown_rx.wait_for(|&stopped| stopped) => break,
            res = listener.accept() => res,
        };
        match accept_res {
            Ok((stream, peer_addr)) => {
                if let Err(err) = validate_peer_ip(peer_addr.ip()) {
                    tracing::warn!(%err, %peer_addr, "rejected TCP client from forbidden peer IP");
                    continue;
                }
                if let Err(err) = set_fd_cloexec(&stream) {
                    tracing::debug!(%err, "failed to set FD_CLOEXEC on accepted TCP client");
                    continue;
                }
                if let Err(err) = stream.set_nodelay(true) {
                    tracing::debug!(%err, "failed to enable TCP_NODELAY on accepted TCP client");
                }
                if coord_tx
                    .send(CoordinatorEvent::Accepted(AcceptedPeer::Tcp(stream)))
                    .await
                    .is_err()
                {
                    break;
                }
            },
            Err(err) => {
                tracing::debug!(%err, "TCP listener accept error");
                tokio::select! {
                    _ = shutdown_rx.wait_for(|&stopped| stopped) => break,
                    () = tokio::time::sleep(ACCEPT_ERROR_BACKOFF) => {},
                }
            },
        }
    }
}

async fn drain_join_set(set: &mut JoinSet<()>, timeout: Duration) {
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
/// `atcd.toml`, binds `DaemonServer`, and serves until `SIGINT` or `SIGTERM`.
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
