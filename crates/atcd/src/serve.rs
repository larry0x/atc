use {
    crate::{
        boot_id::read_current_boot_id,
        client_conn::{
            ClientChannel, ClientConnEvent, ClientId, ControlSendError, TerminalReserveError,
            spawn_client_io_tasks, wait_until_aborted,
        },
        config::{AtcdConfig, load_atcd_config},
        error::DaemonError,
        fd_util::set_fd_cloexec,
        file_ops::{FileWriteLocks, read_workspace_file, write_workspace_file},
        git_ops::{
            DEFAULT_GIT_COMMAND_TIMEOUT, GitEnv, GitSummaryProbeOutcome,
            compute_workspace_git_summary_and_context, probe_git_context, read_git_changes,
            read_git_diff_cancellable,
        },
        harnesses::{DEFAULT_VERSION_PROBE_TIMEOUT, list_harnesses, list_harnesses_with_env},
        holder_client::HolderClient,
        paths::AtcdPaths,
        pty_flow::HolderHello,
        pty_holder::{
            AsyncSpawnedPtyHolder, DEFAULT_HOLDER_READINESS_TIMEOUT,
            DEFAULT_SHUTDOWN_GRACE_TIMEOUT, HolderShellCommand, PtyHolderLaunchSpec,
            spawn_pty_holder_async,
        },
        ring_log::{MAX_SEGMENT_PAYLOAD_LEN, RetainedScrollback, RingLog},
        rpc_dispatch::{
            RequestDispatch, classify_request, commit_close_workspace, commit_create_terminal_tab,
            commit_create_workspace_with_id, commit_remove_terminal_tab,
            commit_update_terminal_tab_title, map_daemon_error_to_rpc,
        },
        store::{
            BootReconciliationReport, CanonicalWorkspacePath, StateStore, current_utc_timestamp,
            generate_tab_id, generate_workspace_id,
        },
        terminal_attach::TerminalAttachConfig,
        terminal_stream::DEFAULT_TERMINAL_TAB_TITLE,
        terminal_tab::{
            ActiveTerminalTab, AttachmentId, ClosingTerminalTab, CreatingTerminalTab,
            HolderEventEffects, HolderSupervisorEvent, STARTUP_REATTACH_DEADLINE,
            StartupReattachOutcome, TerminalTabPhase, cleanup_tab_artifacts,
            reattach_persisted_tabs_in_parallel, spawn_holder_supervisor, sweep_same_boot_orphans,
            terminate_holder_and_cleanup,
        },
        transport::{
            DaemonInstanceLock, bind_private_unix_listener_under_lock,
            bind_validated_tcp_listeners, validate_peer_ip, verify_peer_uid_value,
        },
        tree_ops::read_workspace_tree_cancellable,
        watch_coalescer::{
            RawWatchEvent, WatchCoalescerConfig, WatchTargets, WorkspaceWatchCoalescer,
        },
        workspace_ops::{match_workspace_paths, resolve_or_create_workspace_dir},
        workspace_watch::{
            ExternalWatchSyncOutcome, WATCH_EVENT_CHANNEL_CAPACITY, WorkspaceWatchSignal,
            WorkspaceWatcherHandle, compute_external_git_watch_specs,
            watch_targets_from_git_context,
        },
    },
    atc_protocol::{
        BootId, ClientControl, ClientFrame, DaemonEvent, FileDiff, FileReadResult, GitChanges,
        HarnessAvailability, HomeSubPath, PROTOCOL_VERSION, RequestId, ResponseBody, RpcError,
        RpcErrorCode, SeqNo, SequencedSnapshot, ServerControl, TabDetails, TabId,
        WorkspaceGitSummary, WorkspaceId, WorkspacePathMatches, WorkspaceTree, WriteFileResult,
    },
    core::{future::Future, time::Duration},
    std::{
        collections::{HashMap, HashSet},
        ffi::OsString,
        fs,
        net::SocketAddr,
        path::{Path, PathBuf},
        sync::Arc,
        time::Instant,
    },
    tokio::{
        net::{TcpListener, TcpStream, UnixListener, UnixStream},
        sync::{Semaphore, mpsc, watch},
        task::JoinSet,
    },
};

const COORDINATOR_CHANNEL_CAPACITY: usize = 512;
const TAB_SUPERVISOR_CHANNEL_CAPACITY: usize = 512;
const MAX_IN_FLIGHT_RPCS_PER_CLIENT: usize = 32;
const MAX_CONCURRENT_ASYNC_RPCS: usize = 64;
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(50);
const SHUTDOWN_TASK_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);
const CREATE_TAB_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(3);
const CLOSE_TAB_HANDOFF_TIMEOUT: Duration = Duration::from_millis(500);
const MAX_CONCURRENT_STARTUP_GIT_PROBES: usize = 8;
const MAX_WATCH_SIGNALS_PER_TURN: usize = 256;
const MAX_EARLY_EVENTS_PER_WORKSPACE: usize = 128;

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
            startup_reattach_timeout: STARTUP_REATTACH_DEADLINE,
            git_env: GitEnv::default(),
            git_command_timeout: DEFAULT_GIT_COMMAND_TIMEOUT,
            watch_coalescer_config: WatchCoalescerConfig::default(),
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
    attached_tabs: HashSet<TabId>,
}

enum AcceptedPeer {
    Unix(UnixStream),
    Tcp(TcpStream),
}

struct PreparedWorkspaceWatch {
    workspace_id: WorkspaceId,
    canonical_path: CanonicalWorkspacePath,
    targets: WatchTargets,
    watcher: Option<WorkspaceWatcherHandle>,
    git_summary: Option<WorkspaceGitSummary>,
}

struct ActiveWorkspaceWatch {
    canonical_path: CanonicalWorkspacePath,
    watcher: Option<WorkspaceWatcherHandle>,
    coalescer: WorkspaceWatchCoalescer,
    has_external_watches: bool,
    git_refresh_in_flight: bool,
    git_refresh_dirty: bool,
    watch_sync_in_flight: bool,
    watch_sync_dirty: bool,
}

struct WatchSyncCompleted {
    workspace_id: WorkspaceId,
    outcome: ExternalWatchSyncOutcome,
}

struct WorkspaceWatchState {
    watchers: HashMap<WorkspaceId, ActiveWorkspaceWatch>,
    /// Bounded buffer holding early watcher signals delivered between `WorkspaceWatcherHandle::start`
    /// in an in-flight `CreateWorkspace` worker and coordinator installation of that workspace.
    pending_creates: HashMap<WorkspaceId, Vec<RawWatchEvent>>,
    watch_tx: mpsc::Sender<WorkspaceWatchSignal>,
    sync_tasks: JoinSet<WatchSyncCompleted>,
    teardown_tasks: JoinSet<()>,
}

impl WorkspaceWatchState {
    fn new(watch_tx: mpsc::Sender<WorkspaceWatchSignal>) -> Self {
        Self {
            watchers: HashMap::new(),
            pending_creates: HashMap::new(),
            watch_tx,
            sync_tasks: JoinSet::new(),
            teardown_tasks: JoinSet::new(),
        }
    }

    fn register_pending_create(&mut self, workspace_id: WorkspaceId) {
        self.pending_creates.insert(workspace_id, Vec::new());
    }

    fn take_pending_create(&mut self, workspace_id: WorkspaceId) -> Vec<RawWatchEvent> {
        self.pending_creates
            .remove(&workspace_id)
            .unwrap_or_default()
    }

    fn ingest_signal(&mut self, signal: WorkspaceWatchSignal, now: Instant) {
        if let Some(active) = self.watchers.get_mut(&signal.workspace_id) {
            let _ = active.coalescer.ingest(&signal.event, now);
        } else if let Some(buf) = self.pending_creates.get_mut(&signal.workspace_id) {
            if buf.len() < MAX_EARLY_EVENTS_PER_WORKSPACE {
                buf.push(signal.event);
            } else if !matches!(buf.last(), Some(RawWatchEvent::Overflow)) {
                buf.push(RawWatchEvent::Overflow);
            }
        }
    }

    fn insert_prepared(
        &mut self,
        prepared: PreparedWorkspaceWatch,
        coalescer_config: WatchCoalescerConfig,
        early_events: Vec<RawWatchEvent>,
        now: Instant,
    ) {
        let has_external_watches = !compute_external_git_watch_specs(&prepared.targets).is_empty();
        let mut coalescer = WorkspaceWatchCoalescer::new(prepared.targets, coalescer_config);
        for event in &early_events {
            let _ = coalescer.ingest(event, now);
        }
        if prepared
            .watcher
            .as_ref()
            .is_some_and(WorkspaceWatcherHandle::take_overflow)
        {
            let _ = coalescer.ingest(&RawWatchEvent::Overflow, now);
        }
        self.watchers
            .insert(prepared.workspace_id, ActiveWorkspaceWatch {
                canonical_path: prepared.canonical_path,
                watcher: prepared.watcher,
                coalescer,
                has_external_watches,
                git_refresh_in_flight: false,
                git_refresh_dirty: false,
                watch_sync_in_flight: false,
                watch_sync_dirty: false,
            });
    }

    fn schedule_external_watch_sync(&mut self, workspace_id: WorkspaceId) {
        let Some(active) = self.watchers.get_mut(&workspace_id) else {
            return;
        };
        let targets = active.coalescer.targets().clone();
        let desired_non_empty = !compute_external_git_watch_specs(&targets).is_empty();
        if !desired_non_empty && !active.has_external_watches {
            return;
        }
        let Some(handle) = active.watcher.clone() else {
            return;
        };
        if active.watch_sync_in_flight {
            active.watch_sync_dirty = true;
            return;
        }
        active.watch_sync_in_flight = true;
        active.watch_sync_dirty = false;
        self.sync_tasks.spawn_blocking(move || {
            let outcome = handle.sync_external_git_watches(&targets);
            WatchSyncCompleted {
                workspace_id,
                outcome,
            }
        });
    }

    fn discard_watcher(&mut self, watcher: Option<WorkspaceWatcherHandle>) {
        if let Some(handle) = watcher {
            self.teardown_tasks.spawn_blocking(move || handle.close());
        }
    }

    fn remove_and_teardown(&mut self, workspace_id: WorkspaceId) {
        let _ = self.pending_creates.remove(&workspace_id);
        if let Some(mut active) = self.watchers.remove(&workspace_id) {
            self.discard_watcher(active.watcher.take());
        }
    }

    fn teardown_all(&mut self) {
        self.pending_creates.clear();
        let removed: Vec<ActiveWorkspaceWatch> =
            self.watchers.drain().map(|(_, active)| active).collect();
        for mut active in removed {
            self.discard_watcher(active.watcher.take());
        }
    }

    fn earliest_flush_deadline(&self) -> Option<tokio::time::Instant> {
        self.watchers
            .values()
            .filter_map(|active| active.coalescer.next_deadline())
            .min()
            .map(tokio::time::Instant::from_std)
    }

    fn drain_all_overflow_flags(&mut self, now: Instant) {
        for active in self.watchers.values_mut() {
            if active
                .watcher
                .as_ref()
                .is_some_and(WorkspaceWatcherHandle::take_overflow)
            {
                let _ = active.coalescer.ingest(&RawWatchEvent::Overflow, now);
            }
        }
    }
}

struct GitRefreshCompleted {
    workspace_id: WorkspaceId,
    outcome: GitSummaryProbeOutcome,
}

enum AsyncRpcOutcome {
    MatchWorkspacePaths {
        result: Result<WorkspacePathMatches, RpcError>,
    },
    CreateWorkspace {
        workspace_id: WorkspaceId,
        sub_path: HomeSubPath,
        result: Result<Box<PreparedWorkspaceWatch>, RpcError>,
    },
    ListHarnesses {
        harnesses: Vec<HarnessAvailability>,
    },
    ReadWorkspaceTree {
        result: Result<WorkspaceTree, RpcError>,
    },
    ReadFile {
        result: Result<FileReadResult, RpcError>,
    },
    WriteFile {
        result: Result<WriteFileResult, RpcError>,
    },
    ReadGitChanges {
        result: Result<GitChanges, RpcError>,
    },
    ReadGitDiff {
        result: Result<FileDiff, RpcError>,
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
    RingRefillCompleted {
        tab_id: TabId,
        client_id: ClientId,
        attachment_id: AttachmentId,
        result: Result<RetainedScrollback, DaemonError>,
    },
}

struct CreateTabSpawnResult {
    tab_id: TabId,
    holder_socket_path: PathBuf,
    scrollback_dir: PathBuf,
    outcome: Result<(AsyncSpawnedPtyHolder, HolderClient, HolderHello), RpcError>,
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
        let (watch_tx, mut watch_rx) =
            mpsc::channel::<WorkspaceWatchSignal>(WATCH_EVENT_CHANNEL_CAPACITY);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let mut listener_tasks = JoinSet::new();
        let mut client_tasks = JoinSet::new();
        let mut rpc_tasks = JoinSet::new();
        let mut tab_supervisor_tasks = JoinSet::new();
        let mut ring_refill_tasks = JoinSet::new();
        let mut create_tab_tasks: JoinSet<CreateTabSpawnResult> = JoinSet::new();
        let mut close_tab_tasks: JoinSet<TabId> = JoinSet::new();
        let mut git_refresh_tasks: JoinSet<GitRefreshCompleted> = JoinSet::new();

        let mut clients: HashMap<ClientId, ClientEntry> = HashMap::new();
        let mut tabs: HashMap<TabId, TerminalTabPhase> = HashMap::new();
        let mut watch_state = WorkspaceWatchState::new(watch_tx);
        let mut next_client_id: u64 = 1;
        let rpc_permits = Arc::new(Semaphore::new(MAX_CONCURRENT_ASYNC_RPCS));

        tokio::pin!(shutdown);

        // Step 0: Parallel same-boot Terminal tab reattachment (one shared 500-ms deadline),
        // confirmed-dead pruning, same-boot orphan sweep, startup Git summaries, and workspace
        // watcher startup BEFORE accepting client connections so initial `GetSnapshot` reflects
        // exact surviving tabs and live Git metadata deterministically.
        let startup_aborted = tokio::select! {
            biased;
            () = &mut shutdown => true,
            res = self.reattach_and_sweep_at_startup(
                &mut tabs,
                &tab_evt_tx,
                &mut tab_supervisor_tasks,
                &mut watch_state,
            ) => {
                res?;
                false
            }
        };

        if !startup_aborted {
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

            loop {
                let next_timer = earliest_optional_instant(
                    earliest_spill_backoff_deadline(&tabs),
                    watch_state.earliest_flush_deadline(),
                );

                tokio::select! {
                    () = &mut shutdown => {
                        break;
                    }
                    () = sleep_until_optional_instant(next_timer) => {
                        self.pump_due_spill_refills(
                            &mut tabs,
                            &mut clients,
                            &coord_tx,
                            &mut ring_refill_tasks,
                        );
                        self.pump_due_watch_flushes(
                            &mut watch_state,
                            &mut clients,
                            &mut tabs,
                            &mut git_refresh_tasks,
                        );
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
                    Some(join_res) = tab_supervisor_tasks.join_next(), if !tab_supervisor_tasks.is_empty() => {
                        if let Err(err) = join_res {
                            tracing::debug!(%err, "holder supervisor task terminated abnormally");
                        }
                    }
                    Some(join_res) = ring_refill_tasks.join_next(), if !ring_refill_tasks.is_empty() => {
                        if let Err(err) = join_res {
                            tracing::debug!(%err, "RingLog spill refill task terminated abnormally");
                        }
                    }
                    Some(join_res) = watch_state.teardown_tasks.join_next(), if !watch_state.teardown_tasks.is_empty() => {
                        if let Err(err) = join_res {
                            tracing::debug!(%err, "workspace watcher teardown task failed");
                        }
                    }
                    Some(join_res) = watch_state.sync_tasks.join_next(), if !watch_state.sync_tasks.is_empty() => {
                        match join_res {
                            Ok(completed) => {
                                self.handle_watch_sync_completed(
                                    completed,
                                    &mut watch_state,
                                    &mut git_refresh_tasks,
                                );
                            },
                            Err(err) => {
                                tracing::debug!(%err, "workspace external watch sync task failed");
                            },
                        }
                    }
                    Some(join_res) = git_refresh_tasks.join_next(), if !git_refresh_tasks.is_empty() => {
                        match join_res {
                            Ok(completed) => {
                                self.handle_git_refresh_completed(
                                    completed,
                                    &mut watch_state,
                                    &mut clients,
                                    &mut tabs,
                                    &mut git_refresh_tasks,
                                );
                            },
                            Err(err) => {
                                tracing::debug!(%err, "workspace git summary refresh task failed");
                            },
                        }
                    }
                    Some(signal) = watch_rx.recv() => {
                        self.handle_watch_signals(
                            signal,
                            &mut watch_rx,
                            &mut watch_state,
                            &mut clients,
                            &mut tabs,
                            &mut git_refresh_tasks,
                        );
                    }
                    Some(join_res) = create_tab_tasks.join_next(), if !create_tab_tasks.is_empty() => {
                        match join_res {
                            Ok(result) => {
                                self.handle_create_tab_spawned(
                                    result,
                                    &mut tabs,
                                    &mut clients,
                                    &coord_tx,
                                    &tab_evt_tx,
                                    &mut tab_supervisor_tasks,
                                    &mut ring_refill_tasks,
                                    &mut close_tab_tasks,
                                );
                            },
                            Err(err) => {
                                tracing::debug!(%err, "CreateTerminalTab spawn task failed");
                            },
                        }
                    }
                    Some(join_res) = close_tab_tasks.join_next(), if !close_tab_tasks.is_empty() => {
                        match join_res {
                            Ok(tab_id) => {
                                self.handle_close_tab_completed(tab_id, &mut tabs, &mut clients);
                            },
                            Err(err) => {
                                tracing::debug!(%err, "CloseTerminalTab teardown task failed");
                            },
                        }
                    }
                    Some(sup_evt) = tab_evt_rx.recv() => {
                        self.handle_supervisor_event(
                            sup_evt,
                            &mut tabs,
                            &mut clients,
                            &coord_tx,
                            &mut ring_refill_tasks,
                        );
                    }
                    Some(client_evt) = client_evt_rx.recv() => {
                        self.handle_coordinator_event(
                            CoordinatorEvent::Client(client_evt),
                            &mut clients,
                            &mut tabs,
                            &mut watch_state,
                            &mut next_client_id,
                            &coord_tx,
                            &client_evt_tx,
                            &shutdown_rx,
                            &rpc_permits,
                            &mut client_tasks,
                            &mut rpc_tasks,
                            &mut ring_refill_tasks,
                            &mut create_tab_tasks,
                            &mut close_tab_tasks,
                        );
                    }
                    Some(event) = coord_rx.recv() => {
                        self.handle_coordinator_event(
                            event,
                            &mut clients,
                            &mut tabs,
                            &mut watch_state,
                            &mut next_client_id,
                            &coord_tx,
                            &client_evt_tx,
                            &shutdown_rx,
                            &rpc_permits,
                            &mut client_tasks,
                            &mut rpc_tasks,
                            &mut ring_refill_tasks,
                            &mut create_tab_tasks,
                            &mut close_tab_tasks,
                        );
                    }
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
        // 3. Disconnect all active tab supervisors WITHOUT sending `HolderCommand::Shutdown` so
        //    surviving `pty-holder` sessions continue uninterrupted across same-boot restart.
        for phase in tabs.values() {
            if let TerminalTabPhase::Active(tab) = phase {
                tab.disconnect_for_restart();
            }
        }
        // 4. Stop and drop all workspace filesystem watchers and abort cancellable background tasks.
        watch_state.teardown_all();
        git_refresh_tasks.abort_all();
        rpc_tasks.abort_all();
        ring_refill_tasks.abort_all();

        // 5. Drain ALL in-flight `CreateTerminalTab` spawn tasks cleanly and terminate every
        //    unpersisted holder in parallel (never aborting mid-cleanup or dropping `Child`
        //    owners while `pty-holder` / `SIGHUP`-ignoring jobs are still alive).
        let create_drain_grace = self.options.terminal_shutdown_grace;
        let mut unpersisted_cleanup_tasks = JoinSet::new();
        while let Some(res) = create_tab_tasks.join_next().await {
            if let Ok(CreateTabSpawnResult {
                tab_id,
                holder_socket_path,
                scrollback_dir,
                outcome: Ok((spawned, client, hello)),
            }) = res
            {
                unpersisted_cleanup_tasks.spawn(async move {
                    terminate_holder_and_cleanup(
                        tab_id,
                        holder_socket_path,
                        scrollback_dir,
                        Some(spawned.holder_pid),
                        Some(hello.shell_pid),
                        Some(client),
                        Some(spawned.child),
                        create_drain_grace,
                    )
                    .await;
                });
            }
        }
        while let Some(res) = unpersisted_cleanup_tasks.join_next().await {
            if let Err(err) = res {
                tracing::debug!(%err, "unpersisted holder cleanup task failed during shutdown");
            }
        }

        // 6. Drain any in-flight `CloseTerminalTab` teardown tasks so completed closes remove
        //    their SQLite rows cleanly before the next same-boot restart.
        let close_drain_timeout = self.options.terminal_shutdown_grace + Duration::from_secs(2);
        if tokio::time::timeout(close_drain_timeout, async {
            while let Some(res) = close_tab_tasks.join_next().await {
                if let Ok(tab_id) = res
                    && matches!(tabs.get(&tab_id), Some(TerminalTabPhase::Closing(_)))
                {
                    let _ = tabs.remove(&tab_id);
                    if let Err(err) = commit_remove_terminal_tab(
                        &mut self.store,
                        &mut self.sequenced_snapshot,
                        tab_id,
                    ) {
                        tracing::debug!(%tab_id, ?err, "failed to delete closing tab row during shutdown");
                    }
                }
            }
        })
        .await
        .is_err()
        {
            tracing::debug!("timed out draining in-flight CloseTerminalTab tasks during shutdown");
        }
        close_tab_tasks.abort_all();

        // 7. Drain remaining JoinSets within a bounded deadline, aborting stragglers if needed.
        drain_join_set(&mut git_refresh_tasks, SHUTDOWN_TASK_DRAIN_TIMEOUT).await;
        drain_join_set(&mut watch_state.sync_tasks, SHUTDOWN_TASK_DRAIN_TIMEOUT).await;
        drain_join_set(&mut watch_state.teardown_tasks, SHUTDOWN_TASK_DRAIN_TIMEOUT).await;
        drain_join_set(&mut tab_supervisor_tasks, SHUTDOWN_TASK_DRAIN_TIMEOUT).await;
        drain_join_set(&mut rpc_tasks, SHUTDOWN_TASK_DRAIN_TIMEOUT).await;
        drain_join_set(&mut ring_refill_tasks, SHUTDOWN_TASK_DRAIN_TIMEOUT).await;
        drain_join_set(&mut listener_tasks, SHUTDOWN_TASK_DRAIN_TIMEOUT).await;
        drain_join_set(&mut client_tasks, SHUTDOWN_TASK_DRAIN_TIMEOUT).await;

        // Persist the latest in-memory sequence counter (including ephemeral `WorkspaceFilesChanged`
        // and live `git_summary` `WorkspaceUpserted` events) so a same-boot restart stays monotonic.
        if let Err(err) = self.store.record_event_seq(self.sequenced_snapshot.seq()) {
            tracing::debug!(%err, "failed to record final event sequence on shutdown");
        }

        // `self` drops here: `unix_socket_guard` unlinks `atcd.sock` BEFORE `_instance_lock` unlocks `atcd.lock`.
        Ok(())
    }

    async fn reattach_and_sweep_at_startup(
        &mut self,
        tabs: &mut HashMap<TabId, TerminalTabPhase>,
        tab_evt_tx: &mpsc::Sender<HolderSupervisorEvent>,
        tab_supervisor_tasks: &mut JoinSet<()>,
        watch_state: &mut WorkspaceWatchState,
    ) -> Result<(), DaemonError> {
        let persisted_terminal_tabs: Vec<_> = self
            .store
            .list_tabs()?
            .into_iter()
            .filter(|tab| matches!(tab.record.details, TabDetails::Terminal))
            .collect();

        let outcomes = reattach_persisted_tabs_in_parallel(
            &self.paths,
            persisted_terminal_tabs,
            self.options.startup_reattach_timeout,
        )
        .await;

        for outcome in outcomes {
            match outcome {
                StartupReattachOutcome::ConfirmedDead { tab } => {
                    let tab_id = tab.record.tab_id;
                    if let Err(err) = commit_remove_terminal_tab(
                        &mut self.store,
                        &mut self.sequenced_snapshot,
                        tab_id,
                    ) {
                        tracing::warn!(%tab_id, ?err, "failed to prune confirmed-dead terminal tab at startup");
                    }
                    cleanup_tab_artifacts(&self.paths, tab_id);
                },
                StartupReattachOutcome::Connected { tab, client, hello } => {
                    let tab_id = tab.record.tab_id;
                    let mut effective_title = tab.record.title.clone();
                    if let Ok(new_pid) = crate::store::HolderPid::try_new(hello.holder_pid)
                        && tab.holder_pid != Some(new_pid)
                        && let Ok(now) = current_utc_timestamp()
                        && let Err(err) =
                            self.store
                                .update_tab_holder_pid(tab_id, Some(new_pid), &now)
                    {
                        tracing::debug!(%tab_id, %err, "failed to refresh reattached holder_pid");
                    }
                    if !hello.current_title.is_empty() && hello.current_title != effective_title {
                        match commit_update_terminal_tab_title(
                            &mut self.store,
                            &mut self.sequenced_snapshot,
                            tab_id,
                            &hello.current_title,
                        ) {
                            Ok(Some(_)) => {
                                effective_title = hello.current_title.clone();
                            },
                            Ok(None) => {},
                            Err(err) => {
                                tracing::debug!(%tab_id, ?err, "failed to persist reattached title update");
                            },
                        }
                    }

                    let sock_path = self.paths.holder_socket_path(tab_id);
                    let scrollback_dir = self.paths.tab_scrollback_dir(tab_id);
                    let holder_pid = crate::store::HolderPid::try_new(hello.holder_pid)
                        .ok()
                        .or(tab.holder_pid);
                    let sup_tx = spawn_holder_supervisor(
                        tab_id,
                        sock_path.clone(),
                        holder_pid,
                        Some((client, hello.clone())),
                        tab_evt_tx.clone(),
                        tab_supervisor_tasks,
                    );
                    let active = ActiveTerminalTab::new_from_hello(
                        tab_id,
                        tab.record.workspace_id,
                        scrollback_dir,
                        sock_path,
                        effective_title,
                        &hello,
                        None,
                        sup_tx,
                    );
                    tabs.insert(tab_id, TerminalTabPhase::Active(Box::new(active)));
                },
                StartupReattachOutcome::Deferred { tab } => {
                    let tab_id = tab.record.tab_id;
                    let sock_path = self.paths.holder_socket_path(tab_id);
                    let scrollback_dir = self.paths.tab_scrollback_dir(tab_id);
                    let (disk_start, disk_end) =
                        RingLog::inspect_retained_range_from_dir(&scrollback_dir).unwrap_or((0, 0));
                    let sup_tx = spawn_holder_supervisor(
                        tab_id,
                        sock_path.clone(),
                        tab.holder_pid,
                        None,
                        tab_evt_tx.clone(),
                        tab_supervisor_tasks,
                    );
                    let active = ActiveTerminalTab::new_disconnected(
                        tab_id,
                        tab.record.workspace_id,
                        scrollback_dir,
                        sock_path,
                        tab.record.title,
                        tab.holder_pid,
                        disk_start,
                        disk_end,
                        sup_tx,
                    );
                    tabs.insert(tab_id, TerminalTabPhase::Active(Box::new(active)));
                },
            }
        }

        let known_tabs: HashSet<TabId> = self
            .store
            .list_tabs()?
            .into_iter()
            .map(|tab| tab.record.tab_id)
            .collect();
        sweep_same_boot_orphans(
            &self.paths,
            &known_tabs,
            self.options.terminal_shutdown_grace,
        )
        .await;

        self.populate_startup_git_summaries_and_watchers(watch_state)
            .await?;
        Ok(())
    }

    /// Computes initial offline [`WorkspaceGitSummary`] values and arms [`WorkspaceWatcher`]
    /// instances for all persisted workspaces in parallel prior to accepting client connections so
    /// the first `GetSnapshot` includes live Git metadata and filesystem watching is active from
    /// the start without bumping the initial `SeqNo`.
    async fn populate_startup_git_summaries_and_watchers(
        &mut self,
        watch_state: &mut WorkspaceWatchState,
    ) -> Result<(), DaemonError> {
        let workspaces = self.store.list_workspaces()?;
        if workspaces.is_empty() {
            return Ok(());
        }

        let probe_permits = Arc::new(Semaphore::new(MAX_CONCURRENT_STARTUP_GIT_PROBES));
        let git_env = self.options.git_env.clone();
        let git_timeout = self.options.git_command_timeout;
        let mut probe_tasks = JoinSet::new();

        for ws in workspaces {
            let permits = Arc::clone(&probe_permits);
            let env = git_env.clone();
            let watch_tx = watch_state.watch_tx.clone();
            probe_tasks.spawn(async move {
                let ws_id = ws.record.workspace_id;
                let canonical_path = ws.canonical_path;
                let Ok(_permit) = permits.acquire_owned().await else {
                    let targets = watch_targets_from_git_context(&canonical_path, None);
                    return PreparedWorkspaceWatch {
                        workspace_id: ws_id,
                        canonical_path,
                        targets,
                        watcher: None,
                        git_summary: None,
                    };
                };
                prepare_workspace_watch(ws_id, canonical_path, &env, git_timeout, watch_tx).await
            });
        }

        let mut summaries: HashMap<WorkspaceId, Option<WorkspaceGitSummary>> = HashMap::new();
        let coalescer_config = self.options.watch_coalescer_config;
        let now = Instant::now();
        while let Some(res) = probe_tasks.join_next().await {
            match res {
                Ok(prepared) => {
                    summaries.insert(prepared.workspace_id, prepared.git_summary.clone());
                    watch_state.insert_prepared(prepared, coalescer_config, Vec::new(), now);
                },
                Err(err) => {
                    tracing::debug!(%err, "startup git summary and watcher probe task failed");
                },
            }
        }

        let seq = self.sequenced_snapshot.seq();
        let mut updated = self.sequenced_snapshot.snapshot().clone();
        for ws in &mut updated.workspaces {
            if let Some(summary) = summaries.remove(&ws.workspace_id) {
                ws.git_summary = summary;
            }
        }
        self.sequenced_snapshot = SequencedSnapshot::try_new(seq, updated).map_err(|source| {
            DaemonError::InvalidPersistedProtocolValue {
                context: "rebuilding DaemonSnapshot with startup git summaries",
                source,
            }
        })?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_coordinator_event(
        &mut self,
        event: CoordinatorEvent,
        clients: &mut HashMap<ClientId, ClientEntry>,
        tabs: &mut HashMap<TabId, TerminalTabPhase>,
        watch_state: &mut WorkspaceWatchState,
        next_client_id: &mut u64,
        coord_tx: &mpsc::Sender<CoordinatorEvent>,
        client_evt_tx: &mpsc::Sender<ClientConnEvent>,
        shutdown_rx: &watch::Receiver<bool>,
        rpc_permits: &Arc<Semaphore>,
        client_tasks: &mut JoinSet<()>,
        rpc_tasks: &mut JoinSet<()>,
        ring_refill_tasks: &mut JoinSet<()>,
        create_tab_tasks: &mut JoinSet<CreateTabSpawnResult>,
        close_tab_tasks: &mut JoinSet<TabId>,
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
                    attached_tabs: HashSet::new(),
                });
            },
            CoordinatorEvent::Client(client_evt) => match client_evt {
                ClientConnEvent::Frame { client_id, frame } => {
                    self.handle_client_frame(
                        client_id,
                        frame,
                        clients,
                        tabs,
                        watch_state,
                        coord_tx,
                        shutdown_rx,
                        rpc_permits,
                        rpc_tasks,
                        ring_refill_tasks,
                        create_tab_tasks,
                        close_tab_tasks,
                    );
                },
                ClientConnEvent::TerminalInput {
                    client_id,
                    tab_id,
                    data,
                    backpressure_ack,
                } => {
                    let Some(phase) = clients.get(&client_id).map(|e| e.phase) else {
                        drop(backpressure_ack);
                        return;
                    };
                    if matches!(phase, ClientPhase::AwaitingHello) {
                        drop(backpressure_ack);
                        disconnect_client(clients, tabs, client_id);
                        return;
                    }
                    if let Some(TerminalTabPhase::Active(tab)) = tabs.get_mut(&tab_id) {
                        tab.enqueue_input(data, backpressure_ack);
                    } else {
                        drop(backpressure_ack);
                    }
                },
                ClientConnEvent::TerminalWritable { client_id } => {
                    let tab_ids: Vec<TabId> = clients
                        .get(&client_id)
                        .map(|entry| entry.attached_tabs.iter().copied().collect())
                        .unwrap_or_default();
                    for tab_id in tab_ids {
                        if let Some(TerminalTabPhase::Active(tab)) = tabs.get_mut(&tab_id)
                            && !pump_tab_for_client(
                                tab,
                                client_id,
                                clients,
                                coord_tx,
                                ring_refill_tasks,
                            )
                        {
                            disconnect_client(clients, tabs, client_id);
                            break;
                        }
                    }
                },
                ClientConnEvent::ReadEof { client_id } => {
                    if let Some(entry) = clients.get_mut(&client_id) {
                        entry.read_eof = true;
                    }
                    finalize_half_closed_client_if_ready(clients, tabs, client_id);
                },
                ClientConnEvent::ProtocolError { client_id, detail } => {
                    tracing::debug!(client_id = client_id.as_u64(), %detail, "disconnecting client after protocol error");
                    disconnect_client(clients, tabs, client_id);
                },
                ClientConnEvent::WriteFailed { client_id } => {
                    disconnect_client(clients, tabs, client_id);
                },
            },
            CoordinatorEvent::AsyncRpcCompleted {
                client_id,
                request_id,
                outcome,
            } => {
                self.handle_async_rpc_completed(
                    client_id,
                    request_id,
                    outcome,
                    clients,
                    tabs,
                    watch_state,
                );
            },
            CoordinatorEvent::RingRefillCompleted {
                tab_id,
                client_id,
                attachment_id,
                result,
            } => {
                if let Some(TerminalTabPhase::Active(tab)) = tabs.get_mut(&tab_id)
                    && tab.complete_spill_refill(client_id, attachment_id, result, Instant::now())
                    && !pump_tab_for_client(tab, client_id, clients, coord_tx, ring_refill_tasks)
                {
                    disconnect_client(clients, tabs, client_id);
                }
            },
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_client_frame(
        &mut self,
        client_id: ClientId,
        frame: ClientFrame,
        clients: &mut HashMap<ClientId, ClientEntry>,
        tabs: &mut HashMap<TabId, TerminalTabPhase>,
        watch_state: &mut WorkspaceWatchState,
        coord_tx: &mpsc::Sender<CoordinatorEvent>,
        shutdown_rx: &watch::Receiver<bool>,
        rpc_permits: &Arc<Semaphore>,
        rpc_tasks: &mut JoinSet<()>,
        ring_refill_tasks: &mut JoinSet<()>,
        create_tab_tasks: &mut JoinSet<CreateTabSpawnResult>,
        close_tab_tasks: &mut JoinSet<TabId>,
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
                    disconnect_client(clients, tabs, client_id);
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
                        disconnect_client(clients, tabs, client_id);
                    }
                }
            },
            (ClientPhase::AwaitingHello, _) => {
                tracing::debug!(
                    client_id = client_id.as_u64(),
                    "disconnecting client sending non-Hello frame before handshake"
                );
                disconnect_client(clients, tabs, client_id);
            },
            (ClientPhase::Handshaked { .. }, ClientFrame::Control(ClientControl::Hello { .. })) => {
                tracing::debug!(
                    client_id = client_id.as_u64(),
                    "disconnecting client sending duplicate Hello after handshake"
                );
                disconnect_client(clients, tabs, client_id);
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
                    tabs,
                    watch_state,
                    coord_tx,
                    shutdown_rx,
                    rpc_permits,
                    rpc_tasks,
                    ring_refill_tasks,
                    create_tab_tasks,
                    close_tab_tasks,
                );
            },
            (
                ClientPhase::Handshaked { .. },
                ClientFrame::TerminalAck {
                    tab_id,
                    consumed_offset,
                },
            ) => {
                if let Some(TerminalTabPhase::Active(tab)) = tabs.get_mut(&tab_id) {
                    tab.on_client_ack(client_id, consumed_offset);
                    if !pump_tab_for_client(tab, client_id, clients, coord_tx, ring_refill_tasks) {
                        disconnect_client(clients, tabs, client_id);
                    }
                }
            },
            (ClientPhase::Handshaked { .. }, ClientFrame::TerminalInput { .. }) => {
                // `run_client_reader` routes `0x03` frames via `ClientConnEvent::TerminalInput`.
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
        tabs: &mut HashMap<TabId, TerminalTabPhase>,
        watch_state: &mut WorkspaceWatchState,
        coord_tx: &mpsc::Sender<CoordinatorEvent>,
        shutdown_rx: &watch::Receiver<bool>,
        rpc_permits: &Arc<Semaphore>,
        rpc_tasks: &mut JoinSet<()>,
        ring_refill_tasks: &mut JoinSet<()>,
        create_tab_tasks: &mut JoinSet<CreateTabSpawnResult>,
        close_tab_tasks: &mut JoinSet<TabId>,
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
                        disconnect_client(clients, tabs, client_id);
                    }
                }
            },
            RequestDispatch::AsyncMatchWorkspacePaths { sub_prefix } => {
                let open_workspace_paths: HashSet<CanonicalWorkspacePath> = match self
                    .store
                    .list_workspaces()
                {
                    Ok(workspaces) => workspaces.into_iter().map(|ws| ws.canonical_path).collect(),
                    Err(err) => {
                        send_response(
                            clients,
                            tabs,
                            client_id,
                            request_id,
                            Err(map_daemon_error_to_rpc(&err)),
                        );
                        return;
                    },
                };
                let Some(permit) =
                    admit_async_rpc(clients, tabs, client_id, request_id, rpc_permits)
                else {
                    return;
                };

                let home_dir = self.paths.home_dir.clone();
                let tx = coord_tx.clone();
                rpc_tasks.spawn(async move {
                    let _permit = permit;
                    let result = match tokio::task::spawn_blocking(move || {
                        match_workspace_paths(&home_dir, &sub_prefix, &open_workspace_paths)
                    })
                    .await
                    {
                        Ok(res) => res,
                        Err(err) => Err(RpcError::new(
                            RpcErrorCode::IoError,
                            &format!("workspace path matching task failed: {err}"),
                        )),
                    };
                    if let Err(err) = tx
                        .send(CoordinatorEvent::AsyncRpcCompleted {
                            client_id,
                            request_id,
                            outcome: AsyncRpcOutcome::MatchWorkspacePaths { result },
                        })
                        .await
                    {
                        tracing::debug!(
                            client_id = client_id.as_u64(),
                            %err,
                            "coordinator closed before MatchWorkspacePaths completion"
                        );
                    }
                });
            },
            RequestDispatch::CloseWorkspace { workspace_id } => {
                let creating_tabs = tabs
                    .values()
                    .filter(|phase| {
                        matches!(
                            phase,
                            TerminalTabPhase::Creating(creating)
                                if creating.workspace_id == workspace_id
                        )
                    })
                    .count();
                if creating_tabs > 0 {
                    let persisted_tabs = self.store.count_workspace_tabs(workspace_id).unwrap_or(0);
                    let total_open = persisted_tabs.saturating_add(creating_tabs);
                    send_response(
                        clients,
                        tabs,
                        client_id,
                        request_id,
                        Err(RpcError::workspace_has_open_tabs(
                            u32::try_from(total_open).unwrap_or(u32::MAX),
                            &format!(
                                "workspace '{workspace_id}' cannot be closed while {total_open} tab(s) remain open or starting"
                            ),
                        )),
                    );
                    return;
                }

                match commit_close_workspace(
                    &mut self.store,
                    &mut self.sequenced_snapshot,
                    workspace_id,
                ) {
                    Ok((body, (seq, event))) => {
                        watch_state.remove_and_teardown(workspace_id);
                        self.broadcast_event(clients, tabs, seq, event);
                        send_response(clients, tabs, client_id, request_id, Ok(body));
                    },
                    Err(rpc_err) => {
                        send_response(clients, tabs, client_id, request_id, Err(rpc_err));
                    },
                }
            },
            RequestDispatch::AsyncCreateWorkspace { sub_path } => {
                let Some(permit) =
                    admit_async_rpc(clients, tabs, client_id, request_id, rpc_permits)
                else {
                    return;
                };

                let workspace_id = generate_workspace_id();
                watch_state.register_pending_create(workspace_id);

                let home_dir = self.paths.home_dir.clone();
                let git_env = self.options.git_env.clone();
                let git_timeout = self.options.git_command_timeout;
                let watch_tx = watch_state.watch_tx.clone();
                let tx = coord_tx.clone();
                rpc_tasks.spawn(async move {
                    let _permit = permit;
                    let sub_clone = sub_path.clone();
                    let dir_result = match tokio::task::spawn_blocking(move || {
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
                    let result = match dir_result {
                        Ok(canonical_path) => Ok(Box::new(
                            prepare_workspace_watch(
                                workspace_id,
                                canonical_path,
                                &git_env,
                                git_timeout,
                                watch_tx,
                            )
                            .await,
                        )),
                        Err(rpc_err) => Err(rpc_err),
                    };
                    if let Err(err) = tx
                        .send(CoordinatorEvent::AsyncRpcCompleted {
                            client_id,
                            request_id,
                            outcome: AsyncRpcOutcome::CreateWorkspace {
                                workspace_id,
                                sub_path,
                                result,
                            },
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
                let Some(permit) =
                    admit_async_rpc(clients, tabs, client_id, request_id, rpc_permits)
                else {
                    return;
                };
                let Some(mut abort_rx) = clients
                    .get(&client_id)
                    .map(|entry| entry.channel.subscribe_abort())
                else {
                    return;
                };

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
            RequestDispatch::AsyncCreateTerminalTab { workspace_id, size } => {
                let workspace = match self.store.get_workspace(workspace_id) {
                    Ok(Some(ws)) => ws,
                    Ok(None) => {
                        send_response(
                            clients,
                            tabs,
                            client_id,
                            request_id,
                            Err(RpcError::new(
                                RpcErrorCode::NotFound,
                                &format!("workspace '{workspace_id}' not found"),
                            )),
                        );
                        return;
                    },
                    Err(err) => {
                        send_response(
                            clients,
                            tabs,
                            client_id,
                            request_id,
                            Err(map_daemon_error_to_rpc(&err)),
                        );
                        return;
                    },
                };

                let atcd_executable = match &self.options.atcd_executable_override {
                    Some(path) => path.clone(),
                    None => match std::env::current_exe() {
                        Ok(exe) => exe,
                        Err(err) => {
                            send_response(
                                clients,
                                tabs,
                                client_id,
                                request_id,
                                Err(RpcError::new(
                                    RpcErrorCode::IoError,
                                    &format!("failed to locate current atcd executable: {err}"),
                                )),
                            );
                            return;
                        },
                    },
                };

                let Some(permit) =
                    admit_async_rpc(clients, tabs, client_id, request_id, rpc_permits)
                else {
                    return;
                };

                let tab_id = generate_tab_id();
                let holder_socket_path = self.paths.holder_socket_path(tab_id);
                let scrollback_dir = self.paths.tab_scrollback_dir(tab_id);
                let shutdown_grace = self.options.terminal_shutdown_grace;
                let mut spec = PtyHolderLaunchSpec::new_login_shell(
                    tab_id,
                    workspace.canonical_path.as_path().to_path_buf(),
                    holder_socket_path.clone(),
                    scrollback_dir.clone(),
                    size,
                );
                if let Some(shell_override) = &self.options.terminal_shell_override {
                    spec.shell = shell_override.clone();
                }
                spec.max_segment_payload_len = self.options.terminal_max_segment_payload_len;
                spec.shutdown_grace_ms = u64::try_from(shutdown_grace.as_millis()).unwrap_or(2_000);

                tabs.insert(
                    tab_id,
                    TerminalTabPhase::Creating(CreatingTerminalTab {
                        workspace_id,
                        requesting_client_id: client_id,
                        request_id,
                        initial_size: size,
                    }),
                );

                let mut create_shutdown_rx = shutdown_rx.clone();
                let readiness_timeout = self.options.terminal_readiness_timeout;
                create_tab_tasks.spawn(async move {
                    let _permit = permit;
                    let spawn_socket = holder_socket_path.clone();
                    let spawn_scrollback = scrollback_dir.clone();
                    let spawned = match spawn_pty_holder_async(
                        &atcd_executable,
                        &spec,
                        readiness_timeout,
                        &mut create_shutdown_rx,
                    )
                    .await
                    {
                        Ok(spawned) => spawned,
                        Err(spawn_err) => {
                            if spawn_err.spawned_pid.is_some() || spawn_err.child.is_some() {
                                terminate_holder_and_cleanup(
                                    tab_id,
                                    spawn_socket,
                                    spawn_scrollback,
                                    spawn_err.spawned_pid,
                                    None,
                                    None,
                                    spawn_err.child,
                                    shutdown_grace,
                                )
                                .await;
                            }
                            return CreateTabSpawnResult {
                                tab_id,
                                holder_socket_path,
                                scrollback_dir,
                                outcome: Err(map_daemon_error_to_rpc(&spawn_err.error)),
                            };
                        },
                    };

                    if *create_shutdown_rx.borrow() {
                        terminate_holder_and_cleanup(
                            tab_id,
                            spawn_socket,
                            spawn_scrollback,
                            Some(spawned.holder_pid),
                            spawned.shell_pid,
                            None,
                            Some(spawned.child),
                            shutdown_grace,
                        )
                        .await;
                        return CreateTabSpawnResult {
                            tab_id,
                            holder_socket_path,
                            scrollback_dir,
                            outcome: Err(RpcError::new(
                                RpcErrorCode::IoError,
                                "daemon is shutting down",
                            )),
                        };
                    }

                    let handshake_res = tokio::select! {
                        biased;
                        _ = create_shutdown_rx.wait_for(|&stopped| stopped) => {
                            Err(RpcError::new(
                                RpcErrorCode::IoError,
                                "daemon is shutting down",
                            ))
                        }
                        res = tokio::time::timeout(
                            CREATE_TAB_HANDSHAKE_TIMEOUT,
                            HolderClient::connect(&spawn_socket),
                        ) => match res {
                            Ok(Ok(pair)) => Ok(pair),
                            Ok(Err(err)) => Err(map_daemon_error_to_rpc(&err)),
                            Err(_) => Err(RpcError::new(
                                RpcErrorCode::IoError,
                                "timed out completing initial pty-holder handshake",
                            )),
                        }
                    };

                    match handshake_res {
                        Ok((client, hello)) => {
                            if *create_shutdown_rx.borrow() {
                                terminate_holder_and_cleanup(
                                    tab_id,
                                    spawn_socket,
                                    spawn_scrollback,
                                    Some(spawned.holder_pid),
                                    Some(hello.shell_pid),
                                    Some(client),
                                    Some(spawned.child),
                                    shutdown_grace,
                                )
                                .await;
                                return CreateTabSpawnResult {
                                    tab_id,
                                    holder_socket_path,
                                    scrollback_dir,
                                    outcome: Err(RpcError::new(
                                        RpcErrorCode::IoError,
                                        "daemon is shutting down",
                                    )),
                                };
                            }
                            CreateTabSpawnResult {
                                tab_id,
                                holder_socket_path,
                                scrollback_dir,
                                outcome: Ok((spawned, client, hello)),
                            }
                        },
                        Err(rpc_err) => {
                            terminate_holder_and_cleanup(
                                tab_id,
                                spawn_socket,
                                spawn_scrollback,
                                Some(spawned.holder_pid),
                                spawned.shell_pid,
                                None,
                                Some(spawned.child),
                                shutdown_grace,
                            )
                            .await;
                            CreateTabSpawnResult {
                                tab_id,
                                holder_socket_path,
                                scrollback_dir,
                                outcome: Err(rpc_err),
                            }
                        },
                    }
                });
            },
            RequestDispatch::AttachTerminalTab { tab_id } => {
                let attach_cfg = self.options.terminal_attach_config;
                let Some(TerminalTabPhase::Active(tab)) = tabs.get_mut(&tab_id) else {
                    send_response(
                        clients,
                        tabs,
                        client_id,
                        request_id,
                        Err(RpcError::new(
                            RpcErrorCode::NotFound,
                            &format!("terminal tab '{tab_id}' not found"),
                        )),
                    );
                    return;
                };

                let ring_offset = tab.attach_client(client_id, attach_cfg);
                if let Some(entry) = clients.get_mut(&client_id) {
                    entry.attached_tabs.insert(tab_id);
                }

                // Order `0x01` `TerminalAttached` strictly ahead of `0x02` output chunks.
                let resp = ServerControl::Response {
                    id: request_id,
                    result: Ok(ResponseBody::TerminalAttached { ring_offset }),
                };
                let sent_ok = clients
                    .get(&client_id)
                    .is_some_and(|entry| entry.channel.try_send_control(&resp));
                if !sent_ok {
                    disconnect_client(clients, tabs, client_id);
                    return;
                }

                if let Some(TerminalTabPhase::Active(tab)) = tabs.get_mut(&tab_id)
                    && !pump_tab_for_client(tab, client_id, clients, coord_tx, ring_refill_tasks)
                {
                    disconnect_client(clients, tabs, client_id);
                }
            },
            RequestDispatch::DetachTerminalTab { tab_id } => {
                let Some(TerminalTabPhase::Active(tab)) = tabs.get_mut(&tab_id) else {
                    send_response(
                        clients,
                        tabs,
                        client_id,
                        request_id,
                        Err(RpcError::new(
                            RpcErrorCode::NotFound,
                            &format!("terminal tab '{tab_id}' not found"),
                        )),
                    );
                    return;
                };
                tab.detach_client(client_id);
                if let Some(entry) = clients.get_mut(&client_id) {
                    entry.attached_tabs.remove(&tab_id);
                }
                send_response(clients, tabs, client_id, request_id, Ok(ResponseBody::Ack));
            },
            RequestDispatch::ResizeTerminalTab { tab_id, size } => {
                let Some(TerminalTabPhase::Active(tab)) = tabs.get(&tab_id) else {
                    send_response(
                        clients,
                        tabs,
                        client_id,
                        request_id,
                        Err(RpcError::new(
                            RpcErrorCode::NotFound,
                            &format!("terminal tab '{tab_id}' not found"),
                        )),
                    );
                    return;
                };
                tab.send_resize(size);
                send_response(clients, tabs, client_id, request_id, Ok(ResponseBody::Ack));
            },
            RequestDispatch::AsyncCloseTerminalTab { tab_id } => match tabs.get_mut(&tab_id) {
                Some(TerminalTabPhase::Closing(closing)) => {
                    if let Some(entry) = clients.get_mut(&client_id) {
                        if entry.in_flight_rpcs >= MAX_IN_FLIGHT_RPCS_PER_CLIENT {
                            send_response(
                                clients,
                                tabs,
                                client_id,
                                request_id,
                                Err(RpcError::new(
                                    RpcErrorCode::IoError,
                                    "too many concurrent in-flight asynchronous RPC requests",
                                )),
                            );
                            return;
                        }
                        entry.in_flight_rpcs += 1;
                        closing.waiters.push((client_id, request_id));
                    }
                },
                Some(TerminalTabPhase::Active(_)) => {
                    let Some(permit) =
                        admit_async_rpc(clients, tabs, client_id, request_id, rpc_permits)
                    else {
                        return;
                    };
                    let Some(TerminalTabPhase::Active(active)) = tabs.remove(&tab_id) else {
                        return;
                    };
                    for cid in active.attached_client_ids() {
                        if let Some(entry) = clients.get_mut(&cid) {
                            entry.attached_tabs.remove(&tab_id);
                        }
                    }
                    let plan = active.into_close_plan();
                    tabs.insert(
                        tab_id,
                        TerminalTabPhase::Closing(ClosingTerminalTab {
                            workspace_id: plan.workspace_id,
                            waiters: vec![(client_id, request_id)],
                        }),
                    );
                    let shutdown_grace = self.options.terminal_shutdown_grace;
                    close_tab_tasks.spawn(async move {
                        let _permit = permit;
                        let handed_off =
                            tokio::time::timeout(CLOSE_TAB_HANDOFF_TIMEOUT, plan.handoff_rx)
                                .await
                                .ok()
                                .and_then(Result::ok)
                                .flatten();
                        terminate_holder_and_cleanup(
                            plan.tab_id,
                            plan.holder_socket_path,
                            plan.scrollback_dir,
                            plan.holder_pid,
                            plan.shell_pid,
                            handed_off,
                            plan.spawned_child,
                            shutdown_grace,
                        )
                        .await;
                        plan.tab_id
                    });
                },
                Some(TerminalTabPhase::AwaitingDbDelete { .. }) => {
                    match commit_remove_terminal_tab(
                        &mut self.store,
                        &mut self.sequenced_snapshot,
                        tab_id,
                    ) {
                        Ok((_workspace_id, (seq, event))) => {
                            let _ = tabs.remove(&tab_id);
                            self.broadcast_event(clients, tabs, seq, event);
                            send_response(
                                clients,
                                tabs,
                                client_id,
                                request_id,
                                Ok(ResponseBody::Ack),
                            );
                        },
                        Err(rpc_err) => {
                            send_response(clients, tabs, client_id, request_id, Err(rpc_err));
                        },
                    }
                },
                Some(TerminalTabPhase::Creating(_)) | None => {
                    send_response(
                        clients,
                        tabs,
                        client_id,
                        request_id,
                        Err(RpcError::new(
                            RpcErrorCode::NotFound,
                            &format!("terminal tab '{tab_id}' not found"),
                        )),
                    );
                },
            },
            RequestDispatch::AsyncReadWorkspaceTree { workspace_id } => {
                let workspace = match self.store.get_workspace(workspace_id) {
                    Ok(Some(ws)) => ws,
                    Ok(None) => {
                        send_response(
                            clients,
                            tabs,
                            client_id,
                            request_id,
                            Err(RpcError::new(
                                RpcErrorCode::NotFound,
                                &format!("workspace '{workspace_id}' not found"),
                            )),
                        );
                        return;
                    },
                    Err(err) => {
                        send_response(
                            clients,
                            tabs,
                            client_id,
                            request_id,
                            Err(map_daemon_error_to_rpc(&err)),
                        );
                        return;
                    },
                };
                let Some(permit) =
                    admit_async_rpc(clients, tabs, client_id, request_id, rpc_permits)
                else {
                    return;
                };
                let Some(mut abort_rx) = clients
                    .get(&client_id)
                    .map(|entry| entry.channel.subscribe_abort())
                else {
                    return;
                };

                let canonical_path = workspace.canonical_path;
                let git_env = self.options.git_env.clone();
                let git_timeout = self.options.git_command_timeout;
                let tx = coord_tx.clone();
                rpc_tasks.spawn(async move {
                    let _permit = permit;
                    let result = match read_workspace_tree_cancellable(
                        &canonical_path,
                        &git_env,
                        git_timeout,
                        wait_until_aborted(&mut abort_rx),
                    )
                    .await
                    {
                        Ok(Some(tree)) => Ok(tree),
                        Ok(None) => return,
                        Err(err) => Err(err),
                    };
                    if let Err(err) = tx
                        .send(CoordinatorEvent::AsyncRpcCompleted {
                            client_id,
                            request_id,
                            outcome: AsyncRpcOutcome::ReadWorkspaceTree { result },
                        })
                        .await
                    {
                        tracing::debug!(
                            client_id = client_id.as_u64(),
                            %err,
                            "coordinator closed before ReadWorkspaceTree completion"
                        );
                    }
                });
            },
            RequestDispatch::AsyncReadGitChanges { workspace_id } => {
                let workspace = match self.store.get_workspace(workspace_id) {
                    Ok(Some(ws)) => ws,
                    Ok(None) => {
                        send_response(
                            clients,
                            tabs,
                            client_id,
                            request_id,
                            Err(RpcError::new(
                                RpcErrorCode::NotFound,
                                &format!("workspace '{workspace_id}' not found"),
                            )),
                        );
                        return;
                    },
                    Err(err) => {
                        send_response(
                            clients,
                            tabs,
                            client_id,
                            request_id,
                            Err(map_daemon_error_to_rpc(&err)),
                        );
                        return;
                    },
                };
                let Some(permit) =
                    admit_async_rpc(clients, tabs, client_id, request_id, rpc_permits)
                else {
                    return;
                };
                let Some(mut abort_rx) = clients
                    .get(&client_id)
                    .map(|entry| entry.channel.subscribe_abort())
                else {
                    return;
                };

                let canonical_path = workspace.canonical_path;
                let git_env = self.options.git_env.clone();
                let git_timeout = self.options.git_command_timeout;
                let tx = coord_tx.clone();
                rpc_tasks.spawn(async move {
                    let _permit = permit;
                    let result = tokio::select! {
                        biased;
                        () = wait_until_aborted(&mut abort_rx) => return,
                        res = read_git_changes(&canonical_path, &git_env, git_timeout) => res,
                    };
                    if let Err(err) = tx
                        .send(CoordinatorEvent::AsyncRpcCompleted {
                            client_id,
                            request_id,
                            outcome: AsyncRpcOutcome::ReadGitChanges { result },
                        })
                        .await
                    {
                        tracing::debug!(
                            client_id = client_id.as_u64(),
                            %err,
                            "coordinator closed before ReadGitChanges completion"
                        );
                    }
                });
            },
            RequestDispatch::AsyncReadGitDiff {
                workspace_id,
                section,
                rel_path,
            } => {
                let workspace = match self.store.get_workspace(workspace_id) {
                    Ok(Some(ws)) => ws,
                    Ok(None) => {
                        send_response(
                            clients,
                            tabs,
                            client_id,
                            request_id,
                            Err(RpcError::new(
                                RpcErrorCode::NotFound,
                                &format!("workspace '{workspace_id}' not found"),
                            )),
                        );
                        return;
                    },
                    Err(err) => {
                        send_response(
                            clients,
                            tabs,
                            client_id,
                            request_id,
                            Err(map_daemon_error_to_rpc(&err)),
                        );
                        return;
                    },
                };
                let Some(permit) =
                    admit_async_rpc(clients, tabs, client_id, request_id, rpc_permits)
                else {
                    return;
                };
                let Some(mut abort_rx) = clients
                    .get(&client_id)
                    .map(|entry| entry.channel.subscribe_abort())
                else {
                    return;
                };

                let canonical_path = workspace.canonical_path;
                let git_env = self.options.git_env.clone();
                let git_timeout = self.options.git_command_timeout;
                let tx = coord_tx.clone();
                rpc_tasks.spawn(async move {
                    let _permit = permit;
                    let result = match read_git_diff_cancellable(
                        &canonical_path,
                        section,
                        &rel_path,
                        &git_env,
                        git_timeout,
                        wait_until_aborted(&mut abort_rx),
                    )
                    .await
                    {
                        Ok(Some(diff)) => Ok(diff),
                        Ok(None) => return,
                        Err(err) => Err(err),
                    };
                    if let Err(err) = tx
                        .send(CoordinatorEvent::AsyncRpcCompleted {
                            client_id,
                            request_id,
                            outcome: AsyncRpcOutcome::ReadGitDiff { result },
                        })
                        .await
                    {
                        tracing::debug!(
                            client_id = client_id.as_u64(),
                            %err,
                            "coordinator closed before ReadGitDiff completion"
                        );
                    }
                });
            },
            RequestDispatch::AsyncReadFile {
                workspace_id,
                rel_path,
            } => {
                let workspace = match self.store.get_workspace(workspace_id) {
                    Ok(Some(ws)) => ws,
                    Ok(None) => {
                        send_response(
                            clients,
                            tabs,
                            client_id,
                            request_id,
                            Err(RpcError::new(
                                RpcErrorCode::NotFound,
                                &format!("workspace '{workspace_id}' not found"),
                            )),
                        );
                        return;
                    },
                    Err(err) => {
                        send_response(
                            clients,
                            tabs,
                            client_id,
                            request_id,
                            Err(map_daemon_error_to_rpc(&err)),
                        );
                        return;
                    },
                };
                let Some(permit) =
                    admit_async_rpc(clients, tabs, client_id, request_id, rpc_permits)
                else {
                    return;
                };

                let canonical_path = workspace.canonical_path;
                let tx = coord_tx.clone();
                rpc_tasks.spawn(async move {
                    let _permit = permit;
                    let result = match tokio::task::spawn_blocking(move || {
                        read_workspace_file(&canonical_path, &rel_path)
                    })
                    .await
                    {
                        Ok(res) => res,
                        Err(err) => Err(RpcError::new(
                            RpcErrorCode::IoError,
                            &format!("ReadFile task failed: {err}"),
                        )),
                    };
                    if let Err(err) = tx
                        .send(CoordinatorEvent::AsyncRpcCompleted {
                            client_id,
                            request_id,
                            outcome: AsyncRpcOutcome::ReadFile { result },
                        })
                        .await
                    {
                        tracing::debug!(
                            client_id = client_id.as_u64(),
                            %err,
                            "coordinator closed before ReadFile completion"
                        );
                    }
                });
            },
            RequestDispatch::AsyncWriteFile {
                workspace_id,
                rel_path,
                content,
                expected_sha256,
            } => {
                let workspace = match self.store.get_workspace(workspace_id) {
                    Ok(Some(ws)) => ws,
                    Ok(None) => {
                        send_response(
                            clients,
                            tabs,
                            client_id,
                            request_id,
                            Err(RpcError::new(
                                RpcErrorCode::NotFound,
                                &format!("workspace '{workspace_id}' not found"),
                            )),
                        );
                        return;
                    },
                    Err(err) => {
                        send_response(
                            clients,
                            tabs,
                            client_id,
                            request_id,
                            Err(map_daemon_error_to_rpc(&err)),
                        );
                        return;
                    },
                };
                let Some(permit) =
                    admit_async_rpc(clients, tabs, client_id, request_id, rpc_permits)
                else {
                    return;
                };

                let canonical_path = workspace.canonical_path;
                let locks = self.file_write_locks.clone();
                let tx = coord_tx.clone();
                rpc_tasks.spawn(async move {
                    let _permit = permit;
                    let result = match tokio::task::spawn_blocking(move || {
                        write_workspace_file(
                            &canonical_path,
                            &rel_path,
                            &content,
                            expected_sha256,
                            &locks,
                        )
                    })
                    .await
                    {
                        Ok(res) => res,
                        Err(err) => Err(RpcError::new(
                            RpcErrorCode::IoError,
                            &format!("WriteFile task failed: {err}"),
                        )),
                    };
                    if let Err(err) = tx
                        .send(CoordinatorEvent::AsyncRpcCompleted {
                            client_id,
                            request_id,
                            outcome: AsyncRpcOutcome::WriteFile { result },
                        })
                        .await
                    {
                        tracing::debug!(
                            client_id = client_id.as_u64(),
                            %err,
                            "coordinator closed before WriteFile completion"
                        );
                    }
                });
            },
            RequestDispatch::ImmediateError(rpc_err) => {
                send_response(clients, tabs, client_id, request_id, Err(rpc_err));
            },
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_create_tab_spawned(
        &mut self,
        result: CreateTabSpawnResult,
        tabs: &mut HashMap<TabId, TerminalTabPhase>,
        clients: &mut HashMap<ClientId, ClientEntry>,
        coord_tx: &mpsc::Sender<CoordinatorEvent>,
        tab_evt_tx: &mpsc::Sender<HolderSupervisorEvent>,
        tab_supervisor_tasks: &mut JoinSet<()>,
        ring_refill_tasks: &mut JoinSet<()>,
        close_tab_tasks: &mut JoinSet<TabId>,
    ) {
        if !matches!(
            tabs.get(&result.tab_id),
            Some(TerminalTabPhase::Creating(_))
        ) {
            return;
        }
        let Some(TerminalTabPhase::Creating(creating)) = tabs.remove(&result.tab_id) else {
            return;
        };
        let client_id = creating.requesting_client_id;
        let request_id = creating.request_id;
        if let Some(entry) = clients.get_mut(&client_id) {
            entry.in_flight_rpcs = entry.in_flight_rpcs.saturating_sub(1);
        }

        match result.outcome {
            Ok((spawned, client, hello)) => {
                let initial_title = if hello.current_title.is_empty() {
                    DEFAULT_TERMINAL_TAB_TITLE
                } else {
                    hello.current_title.as_str()
                };
                match commit_create_terminal_tab(
                    &mut self.store,
                    &mut self.sequenced_snapshot,
                    result.tab_id,
                    creating.workspace_id,
                    initial_title,
                    Some(spawned.holder_pid),
                ) {
                    Ok((body, (seq, event))) => {
                        let sup_tx = spawn_holder_supervisor(
                            result.tab_id,
                            result.holder_socket_path.clone(),
                            Some(spawned.holder_pid),
                            Some((client, hello.clone())),
                            tab_evt_tx.clone(),
                            tab_supervisor_tasks,
                        );
                        let mut active = ActiveTerminalTab::new_from_hello(
                            result.tab_id,
                            creating.workspace_id,
                            result.scrollback_dir,
                            result.holder_socket_path,
                            initial_title.to_owned(),
                            &hello,
                            Some(spawned.child),
                            sup_tx,
                        );

                        // 1. Broadcast `0x01` `Event::TabUpserted` FIRST.
                        self.broadcast_event(clients, tabs, seq, event);
                        // 2. Send `0x01` `Response(Tab)` to requesting client SECOND.
                        send_response(clients, tabs, client_id, request_id, Ok(body));

                        // 3. Auto-attach requesting client (if still live and not half-closed)
                        //    and pump `0x02` frames THIRD (strictly behind `0x01` frames).
                        let should_attach =
                            clients.get(&client_id).is_some_and(|entry| !entry.read_eof);
                        if should_attach {
                            let _ = active
                                .attach_client(client_id, self.options.terminal_attach_config);
                            if let Some(entry) = clients.get_mut(&client_id) {
                                entry.attached_tabs.insert(result.tab_id);
                            }
                            let keep_client = pump_tab_for_client(
                                &mut active,
                                client_id,
                                clients,
                                coord_tx,
                                ring_refill_tasks,
                            );
                            tabs.insert(result.tab_id, TerminalTabPhase::Active(Box::new(active)));
                            if !keep_client {
                                disconnect_client(clients, tabs, client_id);
                            }
                        } else {
                            tabs.insert(result.tab_id, TerminalTabPhase::Active(Box::new(active)));
                        }
                    },
                    Err(rpc_err) => {
                        let shutdown_grace = self.options.terminal_shutdown_grace;
                        let tab_id = result.tab_id;
                        close_tab_tasks.spawn(async move {
                            terminate_holder_and_cleanup(
                                tab_id,
                                result.holder_socket_path,
                                result.scrollback_dir,
                                Some(spawned.holder_pid),
                                Some(hello.shell_pid),
                                Some(client),
                                Some(spawned.child),
                                shutdown_grace,
                            )
                            .await;
                            tab_id
                        });
                        send_response(clients, tabs, client_id, request_id, Err(rpc_err));
                    },
                }
            },
            Err(rpc_err) => {
                send_response(clients, tabs, client_id, request_id, Err(rpc_err));
            },
        }

        finalize_half_closed_client_if_ready(clients, tabs, client_id);
    }

    fn handle_close_tab_completed(
        &mut self,
        tab_id: TabId,
        tabs: &mut HashMap<TabId, TerminalTabPhase>,
        clients: &mut HashMap<ClientId, ClientEntry>,
    ) {
        if !matches!(tabs.get(&tab_id), Some(TerminalTabPhase::Closing(_))) {
            return;
        }
        let Some(TerminalTabPhase::Closing(closing)) = tabs.remove(&tab_id) else {
            return;
        };
        let commit_res =
            commit_remove_terminal_tab(&mut self.store, &mut self.sequenced_snapshot, tab_id);
        match commit_res {
            Ok((_workspace_id, (seq, event))) => {
                self.broadcast_event(clients, tabs, seq, event);
                for (cid, rid) in closing.waiters {
                    if let Some(entry) = clients.get_mut(&cid) {
                        entry.in_flight_rpcs = entry.in_flight_rpcs.saturating_sub(1);
                    }
                    send_response(clients, tabs, cid, rid, Ok(ResponseBody::Ack));
                    finalize_half_closed_client_if_ready(clients, tabs, cid);
                }
            },
            Err(rpc_err) => {
                // Keep a retryable `AwaitingDbDelete` entry so a subsequent `CloseTerminalTab`
                // retries SQLite deletion directly and unblocks `CloseWorkspace`.
                tabs.insert(tab_id, TerminalTabPhase::AwaitingDbDelete {
                    workspace_id: closing.workspace_id,
                });
                for (cid, rid) in closing.waiters {
                    if let Some(entry) = clients.get_mut(&cid) {
                        entry.in_flight_rpcs = entry.in_flight_rpcs.saturating_sub(1);
                    }
                    send_response(clients, tabs, cid, rid, Err(rpc_err.clone()));
                    finalize_half_closed_client_if_ready(clients, tabs, cid);
                }
            },
        }
    }

    fn handle_supervisor_event(
        &mut self,
        sup_evt: HolderSupervisorEvent,
        tabs: &mut HashMap<TabId, TerminalTabPhase>,
        clients: &mut HashMap<ClientId, ClientEntry>,
        coord_tx: &mpsc::Sender<CoordinatorEvent>,
        ring_refill_tasks: &mut JoinSet<()>,
    ) {
        match sup_evt {
            HolderSupervisorEvent::Reconnected { tab_id, hello } => {
                let Some(TerminalTabPhase::Active(tab)) = tabs.get_mut(&tab_id) else {
                    return;
                };
                let effects = tab.ingest_holder_hello(&hello);
                let attached = tab.attached_client_ids();

                if let Some(new_pid) = effects.holder_pid_changed
                    && let Ok(now) = current_utc_timestamp()
                    && let Err(err) = self
                        .store
                        .update_tab_holder_pid(tab_id, Some(new_pid), &now)
                {
                    tracing::debug!(%tab_id, %err, "failed to persist refreshed holder_pid");
                }

                if let Some(new_title) = effects.title_changed {
                    self.apply_title_change(tab_id, &new_title, tabs, clients);
                }

                for cid in attached {
                    if let Some(TerminalTabPhase::Active(tab)) = tabs.get_mut(&tab_id)
                        && !pump_tab_for_client(tab, cid, clients, coord_tx, ring_refill_tasks)
                    {
                        disconnect_client(clients, tabs, cid);
                    }
                }
            },
            HolderSupervisorEvent::HolderEvent { tab_id, event } => {
                let Some(TerminalTabPhase::Active(tab)) = tabs.get_mut(&tab_id) else {
                    return;
                };
                let effects = tab.ingest_holder_event(event);
                match effects {
                    HolderEventEffects::None => {},
                    HolderEventEffects::OutputAvailable => {
                        let attached = tab.attached_client_ids();
                        for cid in attached {
                            if let Some(TerminalTabPhase::Active(tab)) = tabs.get_mut(&tab_id)
                                && !pump_tab_for_client(
                                    tab,
                                    cid,
                                    clients,
                                    coord_tx,
                                    ring_refill_tasks,
                                )
                            {
                                disconnect_client(clients, tabs, cid);
                            }
                        }
                    },
                    HolderEventEffects::TitleChanged(new_title) => {
                        self.apply_title_change(tab_id, &new_title, tabs, clients);
                    },
                    HolderEventEffects::Hello(hello_effects) => {
                        let attached = tab.attached_client_ids();
                        if let Some(new_pid) = hello_effects.holder_pid_changed
                            && let Ok(now) = current_utc_timestamp()
                            && let Err(err) =
                                self.store
                                    .update_tab_holder_pid(tab_id, Some(new_pid), &now)
                        {
                            tracing::debug!(%tab_id, %err, "failed to persist refreshed holder_pid");
                        }
                        if let Some(new_title) = hello_effects.title_changed {
                            self.apply_title_change(tab_id, &new_title, tabs, clients);
                        }
                        for cid in attached {
                            if let Some(TerminalTabPhase::Active(tab)) = tabs.get_mut(&tab_id)
                                && !pump_tab_for_client(
                                    tab,
                                    cid,
                                    clients,
                                    coord_tx,
                                    ring_refill_tasks,
                                )
                            {
                                disconnect_client(clients, tabs, cid);
                            }
                        }
                    },
                }
            },
            HolderSupervisorEvent::InputDrained {
                tab_id,
                bytes,
                frames,
            } => {
                if let Some(TerminalTabPhase::Active(tab)) = tabs.get_mut(&tab_id) {
                    tab.on_input_drained(bytes, frames);
                }
            },
            HolderSupervisorEvent::Disconnected { tab_id } => {
                tracing::debug!(%tab_id, "pty-holder connection dropped; supervisor retrying with backoff");
            },
            HolderSupervisorEvent::ConfirmedDead { tab_id } => {
                if !matches!(tabs.get(&tab_id), Some(TerminalTabPhase::Active(_))) {
                    return;
                }
                let Some(TerminalTabPhase::Active(mut tab)) = tabs.remove(&tab_id) else {
                    return;
                };
                tab.try_reap_spawned_child();
                for cid in tab.attached_client_ids() {
                    if let Some(entry) = clients.get_mut(&cid) {
                        entry.attached_tabs.remove(&tab_id);
                    }
                }
                cleanup_tab_artifacts(&self.paths, tab_id);
                match commit_remove_terminal_tab(
                    &mut self.store,
                    &mut self.sequenced_snapshot,
                    tab_id,
                ) {
                    Ok((_workspace_id, (seq, event))) => {
                        self.broadcast_event(clients, tabs, seq, event);
                    },
                    Err(err) => {
                        tracing::debug!(%tab_id, ?err, "failed to prune confirmed-dead tab at runtime");
                    },
                }
            },
        }
    }

    fn apply_title_change(
        &mut self,
        tab_id: TabId,
        new_title: &str,
        tabs: &mut HashMap<TabId, TerminalTabPhase>,
        clients: &mut HashMap<ClientId, ClientEntry>,
    ) {
        match commit_update_terminal_tab_title(
            &mut self.store,
            &mut self.sequenced_snapshot,
            tab_id,
            new_title,
        ) {
            Ok(Some((seq, event))) => {
                if let Some(TerminalTabPhase::Active(tab)) = tabs.get_mut(&tab_id) {
                    tab.set_persisted_title(new_title.to_owned());
                }
                self.broadcast_event(clients, tabs, seq, event);
            },
            Ok(None) => {
                if let Some(TerminalTabPhase::Active(tab)) = tabs.get_mut(&tab_id) {
                    tab.set_persisted_title(new_title.to_owned());
                }
            },
            Err(err) => {
                tracing::debug!(%tab_id, ?err, "failed to persist terminal title update");
            },
        }
    }

    fn pump_due_spill_refills(
        &self,
        tabs: &mut HashMap<TabId, TerminalTabPhase>,
        clients: &mut HashMap<ClientId, ClientEntry>,
        coord_tx: &mpsc::Sender<CoordinatorEvent>,
        ring_refill_tasks: &mut JoinSet<()>,
    ) {
        let tab_ids: Vec<TabId> = tabs.keys().copied().collect();
        for tab_id in tab_ids {
            let attached: Vec<ClientId> = match tabs.get(&tab_id) {
                Some(TerminalTabPhase::Active(tab)) => tab.attached_client_ids(),
                _ => continue,
            };
            for cid in attached {
                if let Some(TerminalTabPhase::Active(tab)) = tabs.get_mut(&tab_id)
                    && !pump_tab_for_client(tab, cid, clients, coord_tx, ring_refill_tasks)
                {
                    disconnect_client(clients, tabs, cid);
                }
            }
        }
    }

    fn handle_watch_signals(
        &mut self,
        first_signal: WorkspaceWatchSignal,
        watch_rx: &mut mpsc::Receiver<WorkspaceWatchSignal>,
        watch_state: &mut WorkspaceWatchState,
        clients: &mut HashMap<ClientId, ClientEntry>,
        tabs: &mut HashMap<TabId, TerminalTabPhase>,
        git_refresh_tasks: &mut JoinSet<GitRefreshCompleted>,
    ) {
        let now = Instant::now();
        watch_state.ingest_signal(first_signal, now);

        for _ in 1..MAX_WATCH_SIGNALS_PER_TURN {
            let Ok(sig) = watch_rx.try_recv() else {
                break;
            };
            watch_state.ingest_signal(sig, now);
        }

        // Check every watcher's atomic overflow flag (a flooded sibling workspace can fill the
        // shared channel while another workspace's callback sets its own overflow flag).
        watch_state.drain_all_overflow_flags(now);

        // Flush any batch whose max-latency ceiling has already elapsed even under continuous
        // traffic on `watch_rx`.
        self.pump_due_watch_flushes(watch_state, clients, tabs, git_refresh_tasks);
    }

    fn pump_due_watch_flushes(
        &mut self,
        watch_state: &mut WorkspaceWatchState,
        clients: &mut HashMap<ClientId, ClientEntry>,
        tabs: &mut HashMap<TabId, TerminalTabPhase>,
        git_refresh_tasks: &mut JoinSet<GitRefreshCompleted>,
    ) {
        let now = Instant::now();
        watch_state.drain_all_overflow_flags(now);

        let ws_ids: Vec<WorkspaceId> = watch_state.watchers.keys().copied().collect();
        for workspace_id in ws_ids {
            let Some(active) = watch_state.watchers.get_mut(&workspace_id) else {
                continue;
            };
            let Some(batch) = active.coalescer.flush_if_ready(now) else {
                continue;
            };

            let git_changed = batch.git_changed;
            let event = DaemonEvent::WorkspaceFilesChanged {
                workspace_id,
                changed_paths: batch.changed_paths,
                git_changed,
            };
            self.emit_in_memory_event(clients, tabs, event);

            if git_changed {
                self.schedule_git_summary_refresh(workspace_id, watch_state, git_refresh_tasks);
            }
        }
    }

    fn schedule_git_summary_refresh(
        &self,
        workspace_id: WorkspaceId,
        watch_state: &mut WorkspaceWatchState,
        git_refresh_tasks: &mut JoinSet<GitRefreshCompleted>,
    ) {
        let Some(active) = watch_state.watchers.get_mut(&workspace_id) else {
            return;
        };
        if active.git_refresh_in_flight {
            active.git_refresh_dirty = true;
        } else {
            active.git_refresh_in_flight = true;
            active.git_refresh_dirty = false;
            let canonical_path = active.canonical_path.clone();
            self.spawn_git_summary_refresh(workspace_id, canonical_path, git_refresh_tasks);
        }
    }

    fn spawn_git_summary_refresh(
        &self,
        workspace_id: WorkspaceId,
        canonical_path: CanonicalWorkspacePath,
        git_refresh_tasks: &mut JoinSet<GitRefreshCompleted>,
    ) {
        let git_env = self.options.git_env.clone();
        let git_timeout = self.options.git_command_timeout;
        git_refresh_tasks.spawn(async move {
            let outcome =
                compute_workspace_git_summary_and_context(&canonical_path, &git_env, git_timeout)
                    .await;
            GitRefreshCompleted {
                workspace_id,
                outcome,
            }
        });
    }

    fn handle_watch_sync_completed(
        &self,
        completed: WatchSyncCompleted,
        watch_state: &mut WorkspaceWatchState,
        git_refresh_tasks: &mut JoinSet<GitRefreshCompleted>,
    ) {
        let workspace_id = completed.workspace_id;
        let should_resync = match watch_state.watchers.get_mut(&workspace_id) {
            Some(active) => {
                // Record whether the completed sync actually left external OS watches installed
                // rather than inspecting newer `coalescer.targets()` that may have cleared while
                // this worker was in flight, ensuring queued cleanup syncs unwatch old OS paths.
                active.has_external_watches = completed.outcome.has_active_external_watches;
                active.watch_sync_in_flight = false;
                let dirty = active.watch_sync_dirty;
                active.watch_sync_dirty = false;
                dirty
            },
            None => return,
        };

        if should_resync {
            watch_state.schedule_external_watch_sync(workspace_id);
        }
        // If any external watch (for example a restored `refs/` directory) was newly attached,
        // schedule a follow-up `git_summary` check so ref updates written during restoration are
        // never missed.
        if completed.outcome.restored_watches {
            self.schedule_git_summary_refresh(workspace_id, watch_state, git_refresh_tasks);
        }
    }

    fn handle_git_refresh_completed(
        &mut self,
        completed: GitRefreshCompleted,
        watch_state: &mut WorkspaceWatchState,
        clients: &mut HashMap<ClientId, ClientEntry>,
        tabs: &mut HashMap<TabId, TerminalTabPhase>,
        git_refresh_tasks: &mut JoinSet<GitRefreshCompleted>,
    ) {
        let workspace_id = completed.workspace_id;
        if !watch_state.watchers.contains_key(&workspace_id) {
            // Workspace was closed while the refresh was in flight.
            return;
        }

        match completed.outcome {
            GitSummaryProbeOutcome::ProbeFailed => {
                // Transient `git` failure (for example timeout): preserve the last known
                // `git_summary`, existing watch targets, and working external watches untouched.
                tracing::debug!(
                    %workspace_id,
                    "preserving existing git_summary and external watches after failed Git probe"
                );
            },
            GitSummaryProbeOutcome::NotAGitRepo => {
                if let Some(active) = watch_state.watchers.get_mut(&workspace_id) {
                    let new_targets = watch_targets_from_git_context(&active.canonical_path, None);
                    if new_targets != *active.coalescer.targets() {
                        active.coalescer.set_targets(new_targets);
                    }
                }
                watch_state.schedule_external_watch_sync(workspace_id);
                self.apply_refreshed_git_summary(workspace_id, None, clients, tabs);
            },
            GitSummaryProbeOutcome::GitRepo { context, summary } => {
                if let Some(active) = watch_state.watchers.get_mut(&workspace_id) {
                    let new_targets =
                        watch_targets_from_git_context(&active.canonical_path, Some(&context));
                    if new_targets != *active.coalescer.targets() {
                        active.coalescer.set_targets(new_targets);
                    }
                }
                // Always schedule blocking external watch verification for workspaces with external
                // Git dirs so restored or inode-replaced `refs/` / `info/` directories are
                // re-watched even when `git_dir` path strings themselves did not change.
                watch_state.schedule_external_watch_sync(workspace_id);
                self.apply_refreshed_git_summary(workspace_id, Some(summary), clients, tabs);
            },
        }

        if let Some(active) = watch_state.watchers.get_mut(&workspace_id) {
            if active.git_refresh_dirty {
                active.git_refresh_dirty = false;
                let canonical_path = active.canonical_path.clone();
                self.spawn_git_summary_refresh(workspace_id, canonical_path, git_refresh_tasks);
            } else {
                active.git_refresh_in_flight = false;
            }
        }
    }

    fn apply_refreshed_git_summary(
        &mut self,
        workspace_id: WorkspaceId,
        new_summary: Option<WorkspaceGitSummary>,
        clients: &mut HashMap<ClientId, ClientEntry>,
        tabs: &mut HashMap<TabId, TerminalTabPhase>,
    ) {
        // Preserve `sub_path`, `created_at_utc`, and `updated_at_utc` verbatim; emit
        // `WorkspaceUpserted` strictly when `git_summary` changed.
        let updated_workspace = self
            .sequenced_snapshot
            .snapshot()
            .workspaces
            .iter()
            .find(|ws| ws.workspace_id == workspace_id)
            .and_then(|ws| {
                if ws.git_summary == new_summary {
                    None
                } else {
                    let mut cloned = ws.clone();
                    cloned.git_summary = new_summary;
                    Some(cloned)
                }
            });

        if let Some(workspace) = updated_workspace {
            self.emit_in_memory_event(clients, tabs, DaemonEvent::WorkspaceUpserted { workspace });
        }
    }

    fn emit_in_memory_event(
        &mut self,
        clients: &mut HashMap<ClientId, ClientEntry>,
        tabs: &mut HashMap<TabId, TerminalTabPhase>,
        event: DaemonEvent,
    ) {
        let Some(next_seq) = self.sequenced_snapshot.seq().next() else {
            tracing::warn!("daemon event sequence counter overflowed; skipping ephemeral event");
            return;
        };
        if let Err(err) = self.sequenced_snapshot.apply(next_seq, &event) {
            tracing::debug!(%err, "failed to apply in-memory workspace event to snapshot");
            return;
        }
        self.broadcast_event(clients, tabs, next_seq, event);
    }

    fn handle_async_rpc_completed(
        &mut self,
        client_id: ClientId,
        request_id: RequestId,
        outcome: AsyncRpcOutcome,
        clients: &mut HashMap<ClientId, ClientEntry>,
        tabs: &mut HashMap<TabId, TerminalTabPhase>,
        watch_state: &mut WorkspaceWatchState,
    ) {
        if let Some(entry) = clients.get_mut(&client_id) {
            entry.in_flight_rpcs = entry.in_flight_rpcs.saturating_sub(1);
        }

        match outcome {
            AsyncRpcOutcome::MatchWorkspacePaths { result } => {
                send_response(
                    clients,
                    tabs,
                    client_id,
                    request_id,
                    result.map(ResponseBody::WorkspacePathMatches),
                );
            },
            AsyncRpcOutcome::CreateWorkspace {
                workspace_id,
                sub_path,
                result,
            } => {
                let early_events = watch_state.take_pending_create(workspace_id);
                match result {
                    Ok(mut prepared) => {
                        match commit_create_workspace_with_id(
                            &mut self.store,
                            &mut self.sequenced_snapshot,
                            prepared.workspace_id,
                            &sub_path,
                            &prepared.canonical_path,
                            prepared.git_summary.clone(),
                        ) {
                            Ok((body, (seq, event))) => {
                                watch_state.insert_prepared(
                                    *prepared,
                                    self.options.watch_coalescer_config,
                                    early_events,
                                    Instant::now(),
                                );
                                self.broadcast_event(clients, tabs, seq, event);
                                send_response(clients, tabs, client_id, request_id, Ok(body));
                            },
                            Err(rpc_err) => {
                                watch_state.discard_watcher(prepared.watcher.take());
                                send_response(clients, tabs, client_id, request_id, Err(rpc_err));
                            },
                        }
                    },
                    Err(rpc_err) => {
                        send_response(clients, tabs, client_id, request_id, Err(rpc_err));
                    },
                }
            },
            AsyncRpcOutcome::ListHarnesses { harnesses } => {
                send_response(
                    clients,
                    tabs,
                    client_id,
                    request_id,
                    Ok(ResponseBody::Harnesses { harnesses }),
                );
            },
            AsyncRpcOutcome::ReadWorkspaceTree { result } => {
                send_response(
                    clients,
                    tabs,
                    client_id,
                    request_id,
                    result.map(ResponseBody::WorkspaceTree),
                );
            },
            AsyncRpcOutcome::ReadFile { result } => {
                send_response(
                    clients,
                    tabs,
                    client_id,
                    request_id,
                    result.map(ResponseBody::FileRead),
                );
            },
            AsyncRpcOutcome::WriteFile { result } => {
                send_response(
                    clients,
                    tabs,
                    client_id,
                    request_id,
                    result.map(ResponseBody::FileWritten),
                );
            },
            AsyncRpcOutcome::ReadGitChanges { result } => {
                send_response(
                    clients,
                    tabs,
                    client_id,
                    request_id,
                    result.map(ResponseBody::GitChanges),
                );
            },
            AsyncRpcOutcome::ReadGitDiff { result } => {
                send_response(
                    clients,
                    tabs,
                    client_id,
                    request_id,
                    result.map(ResponseBody::FileDiff),
                );
            },
        }

        finalize_half_closed_client_if_ready(clients, tabs, client_id);
    }

    fn broadcast_event(
        &self,
        clients: &mut HashMap<ClientId, ClientEntry>,
        tabs: &mut HashMap<TabId, TerminalTabPhase>,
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
            disconnect_client(clients, tabs, client_id);
        }
    }
}

fn admit_async_rpc(
    clients: &mut HashMap<ClientId, ClientEntry>,
    tabs: &mut HashMap<TabId, TerminalTabPhase>,
    client_id: ClientId,
    request_id: RequestId,
    rpc_permits: &Arc<Semaphore>,
) -> Option<tokio::sync::OwnedSemaphorePermit> {
    let entry = clients.get_mut(&client_id)?;
    if entry.in_flight_rpcs >= MAX_IN_FLIGHT_RPCS_PER_CLIENT {
        send_response(
            clients,
            tabs,
            client_id,
            request_id,
            Err(RpcError::new(
                RpcErrorCode::IoError,
                "too many concurrent in-flight asynchronous RPC requests",
            )),
        );
        return None;
    }
    let Ok(permit) = Arc::clone(rpc_permits).try_acquire_owned() else {
        send_response(
            clients,
            tabs,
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

fn pump_tab_for_client(
    tab: &mut ActiveTerminalTab,
    client_id: ClientId,
    clients: &HashMap<ClientId, ClientEntry>,
    coord_tx: &mpsc::Sender<CoordinatorEvent>,
    ring_refill_tasks: &mut JoinSet<()>,
) -> bool {
    let Some(entry) = clients.get(&client_id) else {
        return true;
    };

    while tab.has_emittable_output(client_id) {
        match entry.channel.try_reserve_terminal() {
            Ok(permit) => {
                let Some(chunk) = tab.pop_next_output_chunk(client_id) else {
                    break;
                };
                if !permit.send(tab.tab_id(), chunk.stream_offset, &chunk.data) {
                    return false;
                }
            },
            Err(TerminalReserveError::Full) => {
                if entry.channel.arm_terminal_writable_notify() {
                    continue;
                }
                break;
            },
            Err(TerminalReserveError::Closed) => {
                return false;
            },
        }
    }

    if let Some((attachment_id, from_offset, max_bytes)) =
        tab.take_due_spill_refill(client_id, Instant::now())
    {
        let scrollback_dir = tab.scrollback_dir().to_path_buf();
        let tab_id = tab.tab_id();
        let max_end_offset = Some(tab.live_end_offset());
        let tx = coord_tx.clone();
        ring_refill_tasks.spawn(async move {
            let result = match tokio::task::spawn_blocking(move || {
                RingLog::read_range_from_dir(
                    &scrollback_dir,
                    from_offset,
                    max_bytes,
                    max_end_offset,
                )
            })
            .await
            {
                Ok(res) => res,
                Err(err) => Err(DaemonError::Io {
                    context: "joining RingLog spill refill task",
                    source: std::io::Error::other(err.to_string()),
                }),
            };
            if let Err(err) = tx
                .send(CoordinatorEvent::RingRefillCompleted {
                    tab_id,
                    client_id,
                    attachment_id,
                    result,
                })
                .await
            {
                tracing::debug!(
                    %tab_id,
                    client_id = client_id.as_u64(),
                    %err,
                    "coordinator closed before RingRefillCompleted delivery"
                );
            }
        });
    }

    true
}

fn earliest_spill_backoff_deadline(
    tabs: &HashMap<TabId, TerminalTabPhase>,
) -> Option<tokio::time::Instant> {
    tabs.values()
        .filter_map(|phase| match phase {
            TerminalTabPhase::Active(tab) => tab.earliest_backoff_deadline(),
            TerminalTabPhase::Creating(_)
            | TerminalTabPhase::Closing(_)
            | TerminalTabPhase::AwaitingDbDelete { .. } => None,
        })
        .min()
        .map(tokio::time::Instant::from_std)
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
    clients: &mut HashMap<ClientId, ClientEntry>,
    tabs: &mut HashMap<TabId, TerminalTabPhase>,
    client_id: ClientId,
    request_id: RequestId,
    result: Result<ResponseBody, RpcError>,
) {
    let was_ok = result.is_ok();
    let resp = ServerControl::Response {
        id: request_id,
        result,
    };
    let send_res = match clients.get(&client_id) {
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
            let fallback_ok = clients
                .get(&client_id)
                .is_some_and(|entry| entry.channel.try_send_control(&fallback));
            if !fallback_ok {
                disconnect_client(clients, tabs, client_id);
            }
        },
        Err(ControlSendError::Encode(_) | ControlSendError::ChannelFullOrClosed) => {
            disconnect_client(clients, tabs, client_id);
        },
    }
}

fn finalize_half_closed_client_if_ready(
    clients: &mut HashMap<ClientId, ClientEntry>,
    tabs: &mut HashMap<TabId, TerminalTabPhase>,
    client_id: ClientId,
) {
    let should_finalize = clients
        .get(&client_id)
        .is_some_and(|entry| entry.read_eof && entry.in_flight_rpcs == 0);
    if should_finalize && let Some(entry) = clients.remove(&client_id) {
        for tab_id in entry.attached_tabs {
            if let Some(TerminalTabPhase::Active(tab)) = tabs.get_mut(&tab_id) {
                tab.detach_client(client_id);
            }
        }
    }
}

fn disconnect_client(
    clients: &mut HashMap<ClientId, ClientEntry>,
    tabs: &mut HashMap<TabId, TerminalTabPhase>,
    client_id: ClientId,
) {
    if let Some(entry) = clients.remove(&client_id) {
        entry.channel.abort();
        for tab_id in entry.attached_tabs {
            if let Some(TerminalTabPhase::Active(tab)) = tabs.get_mut(&tab_id) {
                tab.detach_client(client_id);
            }
        }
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

/// Arms the workspace's OS watcher **before** computing its initial offline `git_summary`, so no
/// filesystem or Git mutation can slip between the initial summary snapshot and watcher startup.
async fn prepare_workspace_watch(
    workspace_id: WorkspaceId,
    canonical_path: CanonicalWorkspacePath,
    git_env: &GitEnv,
    git_timeout: Duration,
    watch_tx: mpsc::Sender<WorkspaceWatchSignal>,
) -> PreparedWorkspaceWatch {
    let initial_ctx = probe_git_context(&canonical_path, git_env, git_timeout)
        .await
        .ok()
        .flatten();
    let mut targets = watch_targets_from_git_context(&canonical_path, initial_ctx.as_ref());
    let targets_for_watch = targets.clone();
    let watcher = tokio::task::spawn_blocking(move || {
        WorkspaceWatcherHandle::start(workspace_id, &targets_for_watch, watch_tx)
    })
    .await
    .ok();

    let git_summary = match compute_workspace_git_summary_and_context(
        &canonical_path,
        git_env,
        git_timeout,
    )
    .await
    {
        GitSummaryProbeOutcome::GitRepo { context, summary } => {
            let final_targets = watch_targets_from_git_context(&canonical_path, Some(&context));
            if final_targets != targets {
                targets = final_targets.clone();
                if let Some(handle) = watcher.clone()
                    && let Err(err) = tokio::task::spawn_blocking(move || {
                        handle.sync_external_git_watches(&final_targets)
                    })
                    .await
                {
                    tracing::debug!(%err, "failed to sync external git watches during prepare");
                }
            }
            Some(summary)
        },
        GitSummaryProbeOutcome::NotAGitRepo | GitSummaryProbeOutcome::ProbeFailed => None,
    };

    PreparedWorkspaceWatch {
        workspace_id,
        canonical_path,
        targets,
        watcher,
        git_summary,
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

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            config::{HarnessesConfig, ListenConfig},
            watch_coalescer::RawWatchEventKind,
        },
        atc_protocol::{MachineName, RelFilePath},
        std::sync::atomic::{AtomicU64, Ordering},
    };

    static SERVE_UNIT_SEQ: AtomicU64 = AtomicU64::new(0);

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

        let (tx, _rx) = mpsc::channel(16);
        let mut watch_state = WorkspaceWatchState::new(tx);
        let initial_targets = WatchTargets::new(
            canon.as_path().to_path_buf(),
            Some(ext_git_canon.clone()),
            Some(ext_git_canon),
        );
        watch_state.insert_prepared(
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
        let mut clients = HashMap::new();
        let mut tabs = HashMap::new();
        let mut git_refresh_tasks = JoinSet::new();

        // A transient `ProbeFailed` completion MUST keep `git_summary` and external watch targets
        // intact (never clearing `git_summary` or removing external watches).
        server.handle_git_refresh_completed(
            GitRefreshCompleted {
                workspace_id: ws_id,
                outcome: GitSummaryProbeOutcome::ProbeFailed,
            },
            &mut watch_state,
            &mut clients,
            &mut tabs,
            &mut git_refresh_tasks,
        );

        let ws_record = server
            .sequenced_snapshot
            .snapshot()
            .workspaces
            .iter()
            .find(|w| w.workspace_id == ws_id)
            .ok_or("missing workspace record")?;
        assert_eq!(ws_record.git_summary, initial_summary);
        let active = watch_state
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
            &mut watch_state,
            &mut clients,
            &mut tabs,
            &mut git_refresh_tasks,
        );
        let ws_record_after = server
            .sequenced_snapshot
            .snapshot()
            .workspaces
            .iter()
            .find(|w| w.workspace_id == ws_id)
            .ok_or("missing workspace record")?;
        assert_eq!(ws_record_after.git_summary, None);
        let active_after = watch_state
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

        let (tx, _rx) = mpsc::channel(32);
        let initial_targets = WatchTargets::new(
            canon.as_path().to_path_buf(),
            Some(ext_git_canon.clone()),
            Some(ext_git_canon),
        );
        let handle = WorkspaceWatcherHandle::start(ws_id, &initial_targets, tx.clone());
        let mut watch_state = WorkspaceWatchState::new(tx);
        watch_state.insert_prepared(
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
        watch_state.schedule_external_watch_sync(ws_id);
        let first_completed = watch_state
            .sync_tasks
            .join_next()
            .await
            .ok_or("expected initial sync task")??;
        assert!(first_completed.outcome.has_active_external_watches);

        // Before `first_completed` is delivered to the coordinator, the workspace stops being a
        // Git repo (`NotAGitRepo`), clearing `coalescer.targets()` and queuing a dirty resync.
        let mut clients = HashMap::new();
        let mut tabs = HashMap::new();
        let mut git_refresh_tasks = JoinSet::new();
        server.handle_git_refresh_completed(
            GitRefreshCompleted {
                workspace_id: ws_id,
                outcome: GitSummaryProbeOutcome::NotAGitRepo,
            },
            &mut watch_state,
            &mut clients,
            &mut tabs,
            &mut git_refresh_tasks,
        );
        assert!(
            watch_state
                .watchers
                .get(&ws_id)
                .is_some_and(|w| w.watch_sync_in_flight && w.watch_sync_dirty)
        );

        // Deliver the earlier worker completion; it MUST keep `has_external_watches = true` from
        // the worker's outcome and launch the queued cleanup sync to unwatch the old OS paths.
        server.handle_watch_sync_completed(
            first_completed,
            &mut watch_state,
            &mut git_refresh_tasks,
        );
        let cleanup_completed = watch_state
            .sync_tasks
            .join_next()
            .await
            .ok_or("expected queued cleanup sync task to be scheduled")??;
        assert!(!cleanup_completed.outcome.has_active_external_watches);
        assert!(!cleanup_completed.outcome.restored_watches);

        server.handle_watch_sync_completed(
            cleanup_completed,
            &mut watch_state,
            &mut git_refresh_tasks,
        );
        let active = watch_state
            .watchers
            .get(&ws_id)
            .ok_or("missing active watch")?;
        assert!(!active.has_external_watches);
        assert!(!active.watch_sync_in_flight);
        assert!(!active.watch_sync_dirty);
        assert!(watch_state.sync_tasks.is_empty());

        handle.close();
        drop(server);
        fs::remove_dir_all(&root)?;
        Ok(())
    }
}
