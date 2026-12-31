use {
    crate::{
        async_pool::{AsyncWorkerPool, DEFAULT_WORKER_THREADS, MAX_QUEUED_WORKER_TASKS},
        boot_id::{BootId, read_current_boot_id},
        client_conn::{ClientConnection, ClientTransport, HandshakePhase, set_cloexec},
        config::{AtcdConfig, load_atcd_config},
        error::DaemonError,
        harnesses::{DEFAULT_VERSION_PROBE_TIMEOUT, list_harness_availability},
        holder_ipc::NonblockingFramedConn,
        paths::AtcdPaths,
        pty_flow::{
            ClientInputFlow, HolderCommand, HolderEvent, HolderHello, TerminalWindowSize,
            decode_holder_event, encode_holder_command_parts,
        },
        pty_holder::{
            DEFAULT_SHUTDOWN_GRACE_TIMEOUT, HolderConnectAttempt, HolderShellCommand,
            PtyHolderClient, PtyHolderLaunchSpec, SpawnedPtyHolder, spawn_pty_holder,
        },
        ring_log::{MAX_SEGMENT_PAYLOAD_LEN, RingLog},
        store::{
            BootReconciliationReport, BootTransition, HolderPid, StateStore, current_utc_timestamp,
            generate_tab_id, generate_workspace_id,
        },
        terminal_attach::{
            DEFAULT_MAX_SUBSCRIPTION_LIVE_BUFFER_BYTES, DEFAULT_TERMINAL_FLOW_WINDOW_BYTES,
            TerminalSubscription,
        },
        terminal_stream::sanitize_replay_bytes,
        transport::{
            accept_verified_tcp_peer, accept_verified_unix_peer, bind_private_unix_listener,
            bind_validated_tcp_listeners,
        },
        workspace_ops::{ensure_canonical_workspace_dir, map_fs_error},
    },
    atc_protocol::{
        ClientControl, ClientFrame, DaemonEvent, HarnessAvailability, PROTOCOL_VERSION, RequestId,
        RequestOp, ResponseBody, RpcError, RpcErrorCode, SequencedSnapshot, ServerControl,
        TabDetails, TabId, WorkspaceId,
    },
    core::time::Duration,
    nix::{
        errno::Errno,
        poll::{PollFd, PollFlags, PollTimeout, poll},
        sys::signal::{Signal, kill},
        unistd::Pid,
    },
    std::{
        collections::{BTreeMap, BTreeSet, VecDeque},
        fs,
        io::{ErrorKind, Read, Write},
        net::{SocketAddr, TcpListener},
        os::{
            fd::AsFd,
            unix::{
                fs::MetadataExt,
                net::{UnixListener, UnixStream},
            },
        },
        path::{Path, PathBuf},
        process::Child,
        sync::{Arc, Mutex},
        time::Instant,
    },
};

/// Default soft per-tab pending-input watermark (`2` mebibytes) above which the sending client's
/// `POLLIN` reads pause until `pty-holder` consumes buffered bytes.
pub const DEFAULT_TAB_INPUT_SOFT_BACKPRESSURE_BYTES: usize = 2 * 1_048_576;

/// Hard safety ceiling (`64` mebibytes, exceeding `DEFAULT_TAB_INPUT_SOFT_BACKPRESSURE_BYTES + MAX_FRAME_PAYLOAD_LEN`)
/// across all concurrent writers to one paused tab; exceeding this ceiling disconnects the overflowing
/// writer rather than ever truncating a partial input frame.
const HARD_MAX_TAB_PENDING_INPUT_BYTES: usize = 64 * 1_048_576;

const SERVE_POLL_TIMEOUT_MS: u16 = 50;
const MAX_ACCEPTS_PER_LISTENER_TURN: usize = 32;
const MAX_CLIENT_READ_CHUNKS_PER_TURN: usize = 16;
const MAX_CLIENT_FRAMES_PER_TURN: usize = 64;
const MAX_HOLDER_READ_CHUNKS_PER_TURN: usize = 32;
const MAX_HOLDER_OUT_BUF_BYTES: usize = 256 * 1_024;
const PTY_INPUT_FRAME_CHUNK_LEN: usize = 4_096;

const DEFAULT_STARTUP_HOLDER_CONNECT_TIMEOUT: Duration = Duration::from_millis(500);
const HOLDER_SPAWN_CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const HOLDER_RECONNECT_PROBE_TIMEOUT: Duration = Duration::from_millis(200);
const INITIAL_RECONNECT_BACKOFF: Duration = Duration::from_millis(50);
const MAX_RECONNECT_BACKOFF: Duration = Duration::from_secs(1);

type ClientId = u64;

/// Strategy for spawning a detached `pty-holder` subprocess.
#[derive(Clone, Debug)]
pub enum HolderLaunchMode {
    /// Production mode invoking `<atcd_executable> pty-holder --spec-json <JSON>`.
    Executable(PathBuf),
    /// Unit-test mode invoking the Cargo test binary trampoline.
    #[cfg(test)]
    TestTrampoline,
}

/// Runtime options configuring [`DaemonServer`].
#[derive(Clone, Debug)]
pub struct ServeOptions {
    pub paths: AtcdPaths,
    pub config: AtcdConfig,
    pub boot_id: BootId,
    pub holder_launch: HolderLaunchMode,
    pub default_shell: HolderShellCommand,
    pub max_segment_payload_len: usize,
    pub shutdown_grace_ms: u64,
    pub flow_window_bytes: u64,
    pub max_subscription_live_buffer_bytes: usize,
    pub tab_input_soft_backpressure_bytes: usize,
    pub startup_holder_connect_timeout: Duration,
    pub version_probe_timeout: Duration,
    pub worker_threads: usize,
    pub max_queued_worker_tasks: usize,
}

impl ServeOptions {
    pub fn production(
        paths: AtcdPaths,
        config: AtcdConfig,
        boot_id: BootId,
        atcd_executable: PathBuf,
    ) -> Self {
        Self {
            paths,
            config,
            boot_id,
            holder_launch: HolderLaunchMode::Executable(atcd_executable),
            default_shell: HolderShellCommand::LoginShell,
            max_segment_payload_len: MAX_SEGMENT_PAYLOAD_LEN,
            shutdown_grace_ms: u64::try_from(DEFAULT_SHUTDOWN_GRACE_TIMEOUT.as_millis())
                .unwrap_or(2_000),
            flow_window_bytes: DEFAULT_TERMINAL_FLOW_WINDOW_BYTES,
            max_subscription_live_buffer_bytes: DEFAULT_MAX_SUBSCRIPTION_LIVE_BUFFER_BYTES,
            tab_input_soft_backpressure_bytes: DEFAULT_TAB_INPUT_SOFT_BACKPRESSURE_BYTES,
            startup_holder_connect_timeout: DEFAULT_STARTUP_HOLDER_CONNECT_TIMEOUT,
            version_probe_timeout: DEFAULT_VERSION_PROBE_TIMEOUT,
            worker_threads: DEFAULT_WORKER_THREADS,
            max_queued_worker_tasks: MAX_QUEUED_WORKER_TASKS,
        }
    }
}

/// Listener addresses bound by [`DaemonServer::bind_and_initialize`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BoundDaemonEndpoints {
    pub unix_socket_path: Option<PathBuf>,
    pub tcp_local_addrs: Vec<SocketAddr>,
}

/// Thread-safe handle waking [`DaemonServer::run`] to stop the coordinator cleanly without
/// terminating detached `pty-holder` subprocesses.
#[derive(Clone, Debug)]
pub struct DaemonShutdownHandle {
    #[cfg_attr(not(test), allow(dead_code))]
    tx: Arc<Mutex<Option<UnixStream>>>,
}

impl DaemonShutdownHandle {
    /// Signals [`DaemonServer::run`] to exit its event loop immediately.
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn request_shutdown(&self) {
        if let Ok(mut guard) = self.tx.lock()
            && let Some(mut stream) = guard.take()
        {
            let _ = stream.write(&[1_u8]);
            let _ = stream.shutdown(std::net::Shutdown::Write);
        }
    }
}

enum ReconnectProbeOutcome {
    Connected {
        client: Box<PtyHolderClient>,
        hello: HolderHello,
    },
    AwaitingHello(Box<PtyHolderClient>),
    StillAliveRetryLater,
    HolderConfirmedDead,
}

enum CompletedWorkerTask {
    ListHarnesses {
        client_id: ClientId,
        request_id: RequestId,
        harnesses: Vec<HarnessAvailability>,
    },
    CreateTerminalTab {
        client_id: ClientId,
        request_id: RequestId,
        workspace_id: WorkspaceId,
        tab_id: TabId,
        outcome: Result<(SpawnedPtyHolder, PtyHolderClient, HolderHello), DaemonError>,
    },
    CloseTerminalTab {
        client_id: ClientId,
        request_id: RequestId,
        tab_id: TabId,
    },
    HolderReconnect {
        tab_id: TabId,
        outcome: ReconnectProbeOutcome,
    },
}

/// Live coordinator attachment to one running `atcd pty-holder` subprocess.
struct LiveTerminalTab {
    holder_pid: Option<HolderPid>,
    spawned_child: Option<Child>,
    conn: NonblockingFramedConn,
    input_flow: ClientInputFlow,
    pending_input: VecDeque<u8>,
    live_end_offset: u64,
    child_exit_code: Option<i32>,
}

/// Surviving or transiently stalled `pty-holder` whose coordinator socket is awaiting reconnection.
struct ReconnectingTerminalTab {
    holder_pid: Option<HolderPid>,
    spawned_child: Option<Child>,
    awaiting_hello: Option<Box<PtyHolderClient>>,
    pending_input: VecDeque<u8>,
    pending_resize: Option<TerminalWindowSize>,
    retry_delay: Duration,
    next_retry_at: Instant,
    probe_in_flight: bool,
}

impl ReconnectingTerminalTab {
    fn new(
        holder_pid: Option<HolderPid>,
        spawned_child: Option<Child>,
        awaiting_hello: Option<Box<PtyHolderClient>>,
        pending_input: VecDeque<u8>,
        now: Instant,
    ) -> Self {
        Self {
            holder_pid,
            spawned_child,
            awaiting_hello,
            pending_input,
            pending_resize: None,
            retry_delay: INITIAL_RECONNECT_BACKOFF,
            next_retry_at: now,
            probe_in_flight: false,
        }
    }
}

struct HolderPumpEvents {
    outputs: Vec<(u64, Vec<u8>)>,
    titles: Vec<String>,
    budget_exhausted: bool,
    disconnected: bool,
}

impl LiveTerminalTab {
    fn from_connected(
        holder_pid: Option<HolderPid>,
        spawned_child: Option<Child>,
        client: PtyHolderClient,
        hello: &HolderHello,
    ) -> Result<(Self, Vec<String>), DaemonError> {
        let parts = client.into_parts();
        let conn = NonblockingFramedConn::from_parts(
            parts.stream,
            parts.decoder,
            parts.out_buf,
            MAX_HOLDER_OUT_BUF_BYTES,
        )?;
        let mut live_end_offset = hello.ring_end_offset;
        let mut child_exit_code = parts.child_exit_code.or(hello.child_exit_code);
        let mut initial_titles = Vec::new();

        for event in parts.pending_events {
            match event {
                HolderEvent::Output {
                    stream_offset,
                    data,
                } => {
                    let end = stream_offset.saturating_add(data.len() as u64);
                    if end > live_end_offset {
                        live_end_offset = end;
                    }
                },
                HolderEvent::TitleChanged { title } => {
                    initial_titles.push(title);
                },
                HolderEvent::ChildExited { exit_code } => {
                    child_exit_code = Some(exit_code);
                },
                HolderEvent::Hello(next_hello) => {
                    live_end_offset = live_end_offset.max(next_hello.ring_end_offset);
                    if next_hello.child_exit_code.is_some() {
                        child_exit_code = next_hello.child_exit_code;
                    }
                },
                HolderEvent::InputConsumed { .. } | HolderEvent::PtyInputClosed { .. } => {},
            }
        }

        let resolved_pid = HolderPid::try_new(hello.holder_pid).ok().or(holder_pid);
        Ok((
            Self {
                holder_pid: resolved_pid,
                spawned_child,
                conn,
                input_flow: parts.input_flow,
                pending_input: VecDeque::new(),
                live_end_offset,
                child_exit_code,
            },
            initial_titles,
        ))
    }

    fn wants_pollout(&self) -> bool {
        if self.conn.is_write_broken() || self.conn.has_protocol_error() {
            return false;
        }
        if self.conn.has_pending_writes() {
            return true;
        }
        !self.pending_input.is_empty()
            && !self.input_flow.is_closed()
            && self.input_flow.available_window() > 0
    }

    /// Appends the entire `bytes` frame atomically to `pending_input` without truncation.
    ///
    /// Returns `Ok(false)` solely when adding `bytes` would exceed `HARD_MAX_TAB_PENDING_INPUT_BYTES`
    /// (`64` MiB across concurrent writers), allowing the caller to fail closed rather than truncate.
    fn try_enqueue_pty_input(&mut self, bytes: &[u8]) -> bool {
        if bytes.is_empty() || self.input_flow.is_closed() {
            return true;
        }
        if self.pending_input.len().saturating_add(bytes.len()) > HARD_MAX_TAB_PENDING_INPUT_BYTES {
            return false;
        }
        self.pending_input.extend(bytes);
        true
    }

    fn pump_io(&mut self, max_read_chunks: usize) -> HolderPumpEvents {
        let mut outputs = Vec::new();
        let mut titles = Vec::new();
        let mut budget_exhausted = false;

        self.decode_available_events(&mut outputs, &mut titles);

        let mut chunks_read = 0_usize;
        while !self.conn.is_read_closed()
            && !self.conn.has_protocol_error()
            && chunks_read < max_read_chunks
        {
            match self.conn.read_available_chunks(1) {
                Ok(outcome) if outcome.chunks_read == 0 => break,
                Ok(_) => {
                    chunks_read += 1;
                    self.decode_available_events(&mut outputs, &mut titles);
                    if chunks_read == max_read_chunks {
                        budget_exhausted = true;
                    }
                },
                Err(_) => break,
            }
        }

        self.flush_pending_pty_input();

        if let Some(child) = &mut self.spawned_child {
            let _ = child.try_wait();
        }

        let disconnected = self.conn.is_read_closed()
            || self.conn.is_write_broken()
            || self.conn.has_protocol_error();

        HolderPumpEvents {
            outputs,
            titles,
            budget_exhausted,
            disconnected,
        }
    }

    fn decode_available_events(
        &mut self,
        outputs: &mut Vec<(u64, Vec<u8>)>,
        titles: &mut Vec<String>,
    ) {
        while !self.conn.has_protocol_error() {
            match self.conn.next_raw_frame() {
                Ok(Some((tag, payload))) => match decode_holder_event(tag, &payload) {
                    Ok(event) => {
                        self.input_flow.observe_event(&event);
                        if self.input_flow.is_closed() {
                            self.pending_input.clear();
                        }
                        match event {
                            HolderEvent::Output {
                                stream_offset,
                                data,
                            } => {
                                let end = stream_offset.saturating_add(data.len() as u64);
                                if end > self.live_end_offset {
                                    self.live_end_offset = end;
                                }
                                outputs.push((stream_offset, data));
                            },
                            HolderEvent::TitleChanged { title } => {
                                titles.push(title);
                            },
                            HolderEvent::ChildExited { exit_code } => {
                                self.child_exit_code = Some(exit_code);
                                self.pending_input.clear();
                            },
                            HolderEvent::Hello(hello) => {
                                self.live_end_offset =
                                    self.live_end_offset.max(hello.ring_end_offset);
                                if hello.child_exit_code.is_some() {
                                    self.child_exit_code = hello.child_exit_code;
                                }
                            },
                            HolderEvent::InputConsumed { .. }
                            | HolderEvent::PtyInputClosed { .. } => {},
                        }
                    },
                    Err(_) => {
                        self.conn.mark_protocol_error();
                        break;
                    },
                },
                Ok(None) => break,
                Err(_) => break,
            }
        }
    }

    fn flush_pending_pty_input(&mut self) {
        if self.conn.is_write_broken() || self.conn.has_protocol_error() {
            return;
        }
        let _ = self.conn.flush_nonblocking();
        if self.input_flow.is_closed() {
            self.pending_input.clear();
            return;
        }

        // Only enqueue a 4-KiB `Input` frame when `conn.out_buf` is completely empty so `Resize`
        // and `Shutdown` control frames always retain > 250 KiB of immediate headroom.
        while !self.pending_input.is_empty()
            && !self.input_flow.is_closed()
            && !self.conn.is_write_broken()
            && !self.conn.is_read_closed()
            && !self.conn.has_pending_writes()
            && self.input_flow.available_window() > 0
        {
            let grant = match self
                .input_flow
                .reserve_chunk(self.pending_input.len(), PTY_INPUT_FRAME_CHUNK_LEN)
            {
                Ok(0) => break,
                Ok(n) if self.conn.can_enqueue_payload(n) => n,
                Ok(_) => break,
                Err(_) => {
                    self.pending_input.clear();
                    break;
                },
            };

            let mut chunk = Vec::with_capacity(grant);
            let (front, back) = self.pending_input.as_slices();
            if grant <= front.len() {
                chunk.extend_from_slice(&front[..grant]);
            } else {
                chunk.extend_from_slice(front);
                chunk.extend_from_slice(&back[..grant - front.len()]);
            }
            self.pending_input.drain(..grant);

            let (tag, payload) = encode_holder_command_parts(&HolderCommand::Input(chunk));
            match self.conn.enqueue_frame(tag, &payload) {
                Ok(true) => {
                    let _ = self.conn.flush_nonblocking();
                },
                Ok(false) | Err(_) => {
                    self.conn.mark_write_broken();
                    break;
                },
            }
        }
    }

    fn enqueue_resize(&mut self, size: TerminalWindowSize) -> Result<(), DaemonError> {
        let _ = self.conn.flush_nonblocking();
        let (tag, payload) = encode_holder_command_parts(&HolderCommand::Resize(size));
        if !self.conn.enqueue_frame(tag, &payload)? {
            return Err(DaemonError::HolderProtocol {
                context: "queuing HolderCommand::Resize",
                detail: "holder coordinator outbound buffer is saturated".to_owned(),
            });
        }
        let _ = self.conn.flush_nonblocking();
        Ok(())
    }
}

/// Production entrypoint invoked by `atcd` / `atcd serve`.
pub fn run_serve_from_env() -> Result<(), DaemonError> {
    let paths = AtcdPaths::from_env()?;
    let config = load_atcd_config(&paths.config_file)?;
    let boot_id = read_current_boot_id()?;
    let self_exe = std::env::current_exe().map_err(|source| DaemonError::Io {
        context: "resolving current atcd executable path",
        source,
    })?;
    let options = ServeOptions::production(paths, config, boot_id, self_exe);
    let (mut server, _endpoints, _shutdown, _report) = DaemonServer::bind_and_initialize(options)?;
    server.run()
}

/// Headless `atcd serve` multiplexed coordinator daemon.
pub struct DaemonServer {
    options: ServeOptions,
    store: StateStore,
    sequenced_snapshot: SequencedSnapshot,
    unix_listener: Option<UnixListener>,
    bound_unix_socket_identity: Option<(PathBuf, (u64, u64))>,
    tcp_listeners: Vec<TcpListener>,
    shutdown_rx: UnixStream,
    shutdown_triggered: bool,
    worker_pool: AsyncWorkerPool<CompletedWorkerTask>,
    next_client_id: ClientId,
    clients: BTreeMap<ClientId, ClientConnection>,
    terminals: BTreeMap<TabId, LiveTerminalTab>,
    reconnecting_terminals: BTreeMap<TabId, ReconnectingTerminalTab>,
    closing_tabs: BTreeSet<TabId>,
    pending_tab_creations_by_workspace: BTreeMap<WorkspaceId, usize>,
}

impl DaemonServer {
    /// Ensures state directories exist, binds configured Unix and Tailscale/loopback TCP listeners
    /// first (so duplicate daemon starters fail closed before touching `state.db` or holder sockets),
    /// runs boot-identifier reconciliation, and reattaches to surviving same-boot `pty-holder` processes.
    pub fn bind_and_initialize(
        options: ServeOptions,
    ) -> Result<
        (
            Self,
            BoundDaemonEndpoints,
            DaemonShutdownHandle,
            BootReconciliationReport,
        ),
        DaemonError,
    > {
        options.paths.ensure_state_dirs()?;

        let mut unix_listener = None;
        let mut bound_unix_socket_identity = None;
        let mut unix_socket_path = None;
        if options.config.listen.unix_socket {
            let listener = bind_private_unix_listener(&options.paths.unix_socket_path)?;
            set_cloexec(&listener)?;
            listener
                .set_nonblocking(true)
                .map_err(|source| DaemonError::Io {
                    context: "setting O_NONBLOCK on daemon UnixListener",
                    source,
                })?;
            let meta = fs::symlink_metadata(&options.paths.unix_socket_path).map_err(|source| {
                DaemonError::PathIo {
                    context: "reading bound daemon Unix socket metadata",
                    path: options.paths.unix_socket_path.clone(),
                    source,
                }
            })?;
            bound_unix_socket_identity = Some((
                options.paths.unix_socket_path.clone(),
                (meta.dev(), meta.ino()),
            ));
            unix_socket_path = Some(options.paths.unix_socket_path.clone());
            unix_listener = Some(listener);
        }

        let mut tcp_listeners = Vec::new();
        let mut tcp_local_addrs = Vec::new();
        if let Some(target) = &options.config.listen.tcp {
            let bound = match bind_validated_tcp_listeners(target) {
                Ok(listeners) => listeners,
                Err(err) => {
                    cleanup_unix_socket_identity(&bound_unix_socket_identity);
                    return Err(err);
                },
            };
            for listener in bound {
                if let Err(err) = set_cloexec(&listener).and_then(|()| {
                    listener
                        .set_nonblocking(true)
                        .map_err(|source| DaemonError::Io {
                            context: "setting O_NONBLOCK on daemon TcpListener",
                            source,
                        })
                }) {
                    cleanup_unix_socket_identity(&bound_unix_socket_identity);
                    return Err(err);
                }
                if let Ok(local_addr) = listener.local_addr() {
                    tcp_local_addrs.push(local_addr);
                }
                tcp_listeners.push(listener);
            }
        }

        let (shutdown_tx, shutdown_rx) = match UnixStream::pair() {
            Ok(pair) => pair,
            Err(source) => {
                cleanup_unix_socket_identity(&bound_unix_socket_identity);
                return Err(DaemonError::Io {
                    context: "creating daemon shutdown wakeup socketpair",
                    source,
                });
            },
        };
        if let Err(err) = set_cloexec(&shutdown_tx)
            .and_then(|()| set_cloexec(&shutdown_rx))
            .and_then(|()| {
                shutdown_tx
                    .set_nonblocking(true)
                    .and_then(|()| shutdown_rx.set_nonblocking(true))
                    .map_err(|source| DaemonError::Io {
                        context: "setting O_NONBLOCK on daemon shutdown wakeup socketpair",
                        source,
                    })
            })
        {
            cleanup_unix_socket_identity(&bound_unix_socket_identity);
            return Err(err);
        }

        let worker_pool =
            match AsyncWorkerPool::new(options.worker_threads, options.max_queued_worker_tasks) {
                Ok(pool) => pool,
                Err(err) => {
                    cleanup_unix_socket_identity(&bound_unix_socket_identity);
                    return Err(err);
                },
            };

        let (mut store, report) =
            match StateStore::open_and_reconcile(&options.paths, &options.boot_id) {
                Ok(res) => res,
                Err(err) => {
                    cleanup_unix_socket_identity(&bound_unix_socket_identity);
                    return Err(err);
                },
            };

        let mut terminals = BTreeMap::new();
        let mut reconnecting_terminals = BTreeMap::new();
        if report.transition == BootTransition::SameBoot
            && let Err(err) = reattach_or_prune_same_boot_tabs(
                &options.paths,
                options.startup_holder_connect_timeout,
                &mut store,
                &mut terminals,
                &mut reconnecting_terminals,
            )
        {
            cleanup_unix_socket_identity(&bound_unix_socket_identity);
            return Err(err);
        }

        let configured_harnesses = options.config.harnesses.configured_harnesses();
        let sequenced_snapshot = match store.load_sequenced_snapshot(&configured_harnesses) {
            Ok(snap) => snap,
            Err(err) => {
                cleanup_unix_socket_identity(&bound_unix_socket_identity);
                return Err(err);
            },
        };
        let _ = store.record_event_seq(sequenced_snapshot.seq());

        let endpoints = BoundDaemonEndpoints {
            unix_socket_path,
            tcp_local_addrs,
        };
        let shutdown_handle = DaemonShutdownHandle {
            tx: Arc::new(Mutex::new(Some(shutdown_tx))),
        };

        let server = Self {
            options,
            store,
            sequenced_snapshot,
            unix_listener,
            bound_unix_socket_identity,
            tcp_listeners,
            shutdown_rx,
            shutdown_triggered: false,
            worker_pool,
            next_client_id: 1,
            clients: BTreeMap::new(),
            terminals,
            reconnecting_terminals,
            closing_tabs: BTreeSet::new(),
            pending_tab_creations_by_workspace: BTreeMap::new(),
        };

        Ok((server, endpoints, shutdown_handle, report))
    }

    /// Runs the non-blocking `poll(2)` coordinator loop until shutdown is signaled via
    /// [`DaemonShutdownHandle::request_shutdown`].
    pub fn run(&mut self) -> Result<(), DaemonError> {
        let mut immediate_next_poll = !self.reconnecting_terminals.is_empty();

        while !self.shutdown_triggered {
            self.poll_once(immediate_next_poll)?;
            immediate_next_poll = false;

            if self.drain_shutdown_wakeup() {
                break;
            }

            if self.process_completed_worker_tasks()? {
                immediate_next_poll = true;
            }

            self.dispatch_due_holder_reconnects();

            if self.accept_ready_clients() {
                immediate_next_poll = true;
            }

            if self.pump_all_terminal_holders()? {
                immediate_next_poll = true;
            }

            if self.process_all_client_reads()? {
                immediate_next_poll = true;
            }

            if self.pump_all_terminal_inputs_and_client_writes() {
                immediate_next_poll = true;
            }
        }

        self.worker_pool.shutdown_and_join();
        let _ = self.process_completed_worker_tasks()?;
        Ok(())
    }

    fn poll_once(&self, immediate: bool) -> Result<(), DaemonError> {
        let any_buffered_client_frames = self
            .clients
            .values()
            .any(ClientConnection::needs_immediate_decode_poll);

        let timeout = if immediate || any_buffered_client_frames {
            PollTimeout::ZERO
        } else {
            PollTimeout::from(self.compute_poll_timeout_ms())
        };

        let cap = 3
            + self.tcp_listeners.len()
            + self.terminals.len()
            + self.reconnecting_terminals.len()
            + self.clients.len();
        let mut poll_fds = Vec::with_capacity(cap);

        poll_fds.push(PollFd::new(self.shutdown_rx.as_fd(), PollFlags::POLLIN));
        poll_fds.push(PollFd::new(self.worker_pool.wakeup_fd(), PollFlags::POLLIN));

        if let Some(unix_listener) = &self.unix_listener {
            poll_fds.push(PollFd::new(unix_listener.as_fd(), PollFlags::POLLIN));
        }
        for tcp_listener in &self.tcp_listeners {
            poll_fds.push(PollFd::new(tcp_listener.as_fd(), PollFlags::POLLIN));
        }
        for term in self.terminals.values() {
            let mut flags = PollFlags::POLLIN;
            if term.wants_pollout() {
                flags |= PollFlags::POLLOUT;
            }
            poll_fds.push(PollFd::new(term.conn.as_fd(), flags));
        }
        for rec in self.reconnecting_terminals.values() {
            if let Some(pending) = &rec.awaiting_hello {
                poll_fds.push(PollFd::new(pending.as_fd(), PollFlags::POLLIN));
            }
        }
        for client in self.clients.values() {
            let mut flags = PollFlags::empty();
            if client.wants_pollin() {
                flags |= PollFlags::POLLIN;
            }
            if client.wants_pollout() {
                flags |= PollFlags::POLLOUT;
            }
            if !flags.is_empty() {
                poll_fds.push(PollFd::new(client.as_fd(), flags));
            }
        }

        match poll(&mut poll_fds, timeout) {
            Ok(_) | Err(Errno::EINTR) => Ok(()),
            Err(source) => Err(DaemonError::Nix {
                context: "polling atcd serve descriptors",
                source,
            }),
        }
    }

    fn compute_poll_timeout_ms(&self) -> u16 {
        let now = Instant::now();
        let mut min_ms = SERVE_POLL_TIMEOUT_MS;
        for entry in self.reconnecting_terminals.values() {
            if !entry.probe_in_flight && entry.awaiting_hello.is_none() {
                if entry.next_retry_at <= now {
                    return 0;
                }
                let rem = entry.next_retry_at.duration_since(now).as_millis();
                let clamped = u16::try_from(rem.clamp(1, u128::from(SERVE_POLL_TIMEOUT_MS)))
                    .unwrap_or(SERVE_POLL_TIMEOUT_MS);
                min_ms = min_ms.min(clamped);
            }
        }
        min_ms
    }

    fn drain_shutdown_wakeup(&mut self) -> bool {
        let mut buf = [0_u8; 16];
        loop {
            match self.shutdown_rx.read(&mut buf) {
                Ok(0) | Ok(_) => {
                    self.shutdown_triggered = true;
                    return true;
                },
                Err(err) if err.kind() == ErrorKind::WouldBlock => return self.shutdown_triggered,
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(_) => {
                    self.shutdown_triggered = true;
                    return true;
                },
            }
        }
    }

    fn process_completed_worker_tasks(&mut self) -> Result<bool, DaemonError> {
        let completed = self.worker_pool.drain_completed();
        let had_any = !completed.is_empty();

        for task in completed {
            match task {
                CompletedWorkerTask::ListHarnesses {
                    client_id,
                    request_id,
                    harnesses,
                } => {
                    if let Some(client) = self.clients.get_mut(&client_id) {
                        client.decrement_pending_async_requests(Instant::now());
                        client.enqueue_control(&ServerControl::Response {
                            id: request_id,
                            result: Ok(ResponseBody::Harnesses { harnesses }),
                        })?;
                    }
                },

                CompletedWorkerTask::CreateTerminalTab {
                    client_id,
                    request_id,
                    workspace_id,
                    tab_id,
                    outcome,
                } => {
                    if let Some(client) = self.clients.get_mut(&client_id) {
                        client.decrement_pending_async_requests(Instant::now());
                    }
                    self.decrement_pending_tab_creation(workspace_id);
                    self.finish_create_terminal_tab_task(
                        client_id,
                        request_id,
                        workspace_id,
                        tab_id,
                        outcome,
                    )?;
                },

                CompletedWorkerTask::CloseTerminalTab {
                    client_id,
                    request_id,
                    tab_id,
                } => {
                    if let Some(client) = self.clients.get_mut(&client_id) {
                        client.decrement_pending_async_requests(Instant::now());
                    }
                    self.closing_tabs.remove(&tab_id);
                    let result = if self.store.get_tab(tab_id)?.is_some() {
                        match self.store.delete_tab(tab_id).and_then(|()| {
                            self.apply_and_broadcast_event(DaemonEvent::TabRemoved { tab_id })
                        }) {
                            Ok(()) => Ok(ResponseBody::Ack),
                            Err(err) => Err(map_daemon_error_to_rpc(err)),
                        }
                    } else {
                        Ok(ResponseBody::Ack)
                    };

                    if let Some(client) = self.clients.get_mut(&client_id) {
                        client.enqueue_control(&ServerControl::Response {
                            id: request_id,
                            result,
                        })?;
                    }
                },

                CompletedWorkerTask::HolderReconnect { tab_id, outcome } => {
                    self.finish_holder_reconnect_task(tab_id, outcome)?;
                },
            }
        }

        Ok(had_any)
    }

    fn finish_create_terminal_tab_task(
        &mut self,
        client_id: ClientId,
        request_id: RequestId,
        workspace_id: WorkspaceId,
        tab_id: TabId,
        outcome: Result<(SpawnedPtyHolder, PtyHolderClient, HolderHello), DaemonError>,
    ) -> Result<(), DaemonError> {
        let mut attached_tab_id = None;

        let rpc_result: Result<ResponseBody, RpcError> = match outcome {
            Err(err) => Err(map_daemon_error_to_rpc(err)),
            Ok((spawned, holder_client, hello)) => {
                match LiveTerminalTab::from_connected(
                    Some(spawned.holder_pid),
                    Some(spawned.child),
                    holder_client,
                    &hello,
                ) {
                    Err(err) => {
                        self.dispatch_background_holder_abort(
                            tab_id,
                            None,
                            Some(spawned.holder_pid),
                        );
                        Err(map_daemon_error_to_rpc(err))
                    },
                    Ok((live_term, mut initial_titles)) => {
                        let initial_title = initial_titles
                            .pop()
                            .unwrap_or_else(|| hello.current_title.clone());
                        match current_utc_timestamp().and_then(|now| {
                            self.store.insert_terminal_tab(
                                tab_id,
                                workspace_id,
                                &initial_title,
                                live_term.holder_pid,
                                &now,
                            )
                        }) {
                            Err(err) => {
                                let pid = live_term.holder_pid.or(Some(spawned.holder_pid));
                                self.dispatch_background_holder_abort(tab_id, Some(live_term), pid);
                                Err(map_daemon_error_to_rpc(err))
                            },
                            Ok(persisted_tab) => {
                                self.terminals.insert(tab_id, live_term);
                                match self.apply_and_broadcast_event(DaemonEvent::TabUpserted {
                                    tab: persisted_tab.record.clone(),
                                }) {
                                    Ok(()) => {
                                        attached_tab_id = Some(tab_id);
                                        Ok(ResponseBody::Tab(persisted_tab.record))
                                    },
                                    Err(err) => {
                                        let removed = self.terminals.remove(&tab_id);
                                        let _ = self.store.delete_tab(tab_id);
                                        self.dispatch_background_holder_abort(
                                            tab_id,
                                            removed,
                                            Some(spawned.holder_pid),
                                        );
                                        Err(map_daemon_error_to_rpc(err))
                                    },
                                }
                            },
                        }
                    },
                }
            },
        };

        if let Some(client) = self.clients.get_mut(&client_id) {
            client.enqueue_control(&ServerControl::Response {
                id: request_id,
                result: rpc_result,
            })?;
        }
        if let Some(tid) = attached_tab_id {
            let _ = self.attach_client_stream(client_id, tid);
        }
        Ok(())
    }

    fn finish_holder_reconnect_task(
        &mut self,
        tab_id: TabId,
        outcome: ReconnectProbeOutcome,
    ) -> Result<(), DaemonError> {
        if self.closing_tabs.contains(&tab_id) {
            self.reconnecting_terminals.remove(&tab_id);
            return Ok(());
        }

        let Some(mut entry) = self.reconnecting_terminals.remove(&tab_id) else {
            return Ok(());
        };
        entry.probe_in_flight = false;

        if let Some(child) = &mut entry.spawned_child
            && let Ok(Some(_)) = child.try_wait()
        {
            self.prune_confirmed_dead_tab(tab_id)?;
            return Ok(());
        }

        match outcome {
            ReconnectProbeOutcome::Connected { client, hello } if hello.tab_id == tab_id => {
                self.promote_reconnected_holder(tab_id, entry, *client, &hello)?;
            },

            ReconnectProbeOutcome::AwaitingHello(pending_client) => {
                entry.awaiting_hello = Some(pending_client);
                self.reconnecting_terminals.insert(tab_id, entry);
            },

            ReconnectProbeOutcome::Connected { .. }
            | ReconnectProbeOutcome::HolderConfirmedDead => {
                self.prune_confirmed_dead_tab(tab_id)?;
            },

            ReconnectProbeOutcome::StillAliveRetryLater => {
                let next_delay = (entry.retry_delay * 2).min(MAX_RECONNECT_BACKOFF);
                entry.retry_delay = next_delay;
                entry.next_retry_at = Instant::now() + next_delay;
                self.reconnecting_terminals.insert(tab_id, entry);
            },
        }

        Ok(())
    }

    fn promote_reconnected_holder(
        &mut self,
        tab_id: TabId,
        entry: ReconnectingTerminalTab,
        client: PtyHolderClient,
        hello: &HolderHello,
    ) -> Result<(), DaemonError> {
        let (mut live_term, extra_titles) =
            LiveTerminalTab::from_connected(entry.holder_pid, entry.spawned_child, client, hello)?;
        if !live_term.input_flow.is_closed() {
            live_term.pending_input = entry.pending_input;
        }
        if let Some(size) = entry.pending_resize {
            let _ = live_term.enqueue_resize(size);
        }
        live_term.flush_pending_pty_input();

        let new_end = live_term.live_end_offset;
        let input_unblocked = live_term.input_flow.is_closed()
            || live_term.pending_input.len() < self.options.tab_input_soft_backpressure_bytes;
        let updated_pid = live_term.holder_pid;
        self.terminals.insert(tab_id, live_term);

        if let Ok(now) = current_utc_timestamp()
            && let Ok(Some(persisted)) = self.store.get_tab(tab_id)
            && persisted.holder_pid != updated_pid
        {
            let _ = self.store.update_tab_holder_pid(tab_id, updated_pid, &now);
        }

        for client_conn in self.clients.values_mut() {
            client_conn.notify_holder_reconnected(tab_id, new_end);
            if input_unblocked {
                let _ = client_conn.remove_input_backpressure(tab_id);
            }
        }

        self.persist_and_broadcast_terminal_title(tab_id, &hello.current_title)?;
        for title in extra_titles {
            self.persist_and_broadcast_terminal_title(tab_id, &title)?;
        }
        Ok(())
    }

    fn dispatch_due_holder_reconnects(&mut self) {
        let now = Instant::now();
        let due_tabs: Vec<(TabId, Option<HolderPid>)> = self
            .reconnecting_terminals
            .iter_mut()
            .filter_map(|(&tab_id, entry)| {
                if let Some(child) = &mut entry.spawned_child
                    && let Ok(Some(_)) = child.try_wait()
                {
                    return Some((tab_id, entry.holder_pid));
                }
                if !entry.probe_in_flight
                    && entry.awaiting_hello.is_none()
                    && entry.next_retry_at <= now
                {
                    Some((tab_id, entry.holder_pid))
                } else {
                    None
                }
            })
            .collect();

        for (tab_id, holder_pid) in due_tabs {
            // Check fast direct-child exit first before spawning a worker probe.
            let direct_exited = self
                .reconnecting_terminals
                .get_mut(&tab_id)
                .and_then(|e| e.spawned_child.as_mut())
                .is_some_and(|c| matches!(c.try_wait(), Ok(Some(_))));
            if direct_exited {
                self.reconnecting_terminals.remove(&tab_id);
                let _ = self.prune_confirmed_dead_tab(tab_id);
                continue;
            }

            let sock_path = self.options.paths.holder_socket_path(tab_id);
            let submitted = self
                .worker_pool
                .try_submit(move || CompletedWorkerTask::HolderReconnect {
                    tab_id,
                    outcome: probe_holder_reconnect_off_thread(&sock_path, holder_pid),
                })
                .unwrap_or(false);

            if let Some(entry) = self.reconnecting_terminals.get_mut(&tab_id) {
                if submitted {
                    entry.probe_in_flight = true;
                } else {
                    entry.next_retry_at = Instant::now() + INITIAL_RECONNECT_BACKOFF;
                }
            }
        }
    }

    fn dispatch_background_holder_abort(
        &self,
        tab_id: TabId,
        live_term: Option<LiveTerminalTab>,
        persisted_pid: Option<HolderPid>,
    ) {
        let paths = self.options.paths.clone();
        let grace_ms = self.options.shutdown_grace_ms;
        let result = self.worker_pool.try_submit(move || {
            shutdown_and_cleanup_holder_blocking(
                &paths,
                grace_ms,
                tab_id,
                live_term,
                persisted_pid,
            );
            // Return a no-op reconnect event for a non-tracked tab, or close completion handled directly.
            CompletedWorkerTask::HolderReconnect {
                tab_id,
                outcome: ReconnectProbeOutcome::HolderConfirmedDead,
            }
        });
        if !result.unwrap_or(false) {
            // Worker queue saturated fallback: spawn one dedicated cleanup thread so the event loop never stalls.
            let paths_fallback = self.options.paths.clone();
            std::thread::spawn(move || {
                shutdown_and_cleanup_holder_blocking(
                    &paths_fallback,
                    grace_ms,
                    tab_id,
                    None,
                    persisted_pid,
                );
            });
        }
    }

    fn accept_ready_clients(&mut self) -> bool {
        let mut hit_accept_budget = false;

        if let Some(listener) = &self.unix_listener {
            let mut accepted_streams = Vec::new();
            for n in 0..MAX_ACCEPTS_PER_LISTENER_TURN {
                match accept_verified_unix_peer(listener) {
                    Ok(stream) => {
                        accepted_streams.push(stream);
                        if n + 1 == MAX_ACCEPTS_PER_LISTENER_TURN {
                            hit_accept_budget = true;
                        }
                    },
                    Err(DaemonError::Io { source, .. })
                        if source.kind() == ErrorKind::WouldBlock =>
                    {
                        break;
                    },
                    Err(DaemonError::Io { source, .. })
                        if source.kind() == ErrorKind::Interrupted =>
                    {
                        continue;
                    },
                    Err(_) => continue,
                }
            }
            for stream in accepted_streams {
                if let Ok(transport) = ClientTransport::new_unix(stream) {
                    self.register_client(transport);
                }
            }
        }

        let mut accepted_tcp = Vec::new();
        for listener in &self.tcp_listeners {
            for n in 0..MAX_ACCEPTS_PER_LISTENER_TURN {
                match accept_verified_tcp_peer(listener) {
                    Ok((stream, _peer_addr)) => {
                        accepted_tcp.push(stream);
                        if n + 1 == MAX_ACCEPTS_PER_LISTENER_TURN {
                            hit_accept_budget = true;
                        }
                    },
                    Err(DaemonError::Io { source, .. })
                        if source.kind() == ErrorKind::WouldBlock =>
                    {
                        break;
                    },
                    Err(DaemonError::Io { source, .. })
                        if source.kind() == ErrorKind::Interrupted =>
                    {
                        continue;
                    },
                    Err(_) => continue,
                }
            }
        }
        for stream in accepted_tcp {
            if let Ok(transport) = ClientTransport::new_tcp(stream) {
                self.register_client(transport);
            }
        }

        hit_accept_budget
    }

    fn register_client(&mut self, transport: ClientTransport) {
        let id = self.next_client_id;
        self.next_client_id = self.next_client_id.saturating_add(1);
        self.clients.insert(id, ClientConnection::new(transport));
    }

    fn pump_all_terminal_holders(&mut self) -> Result<bool, DaemonError> {
        let tab_ids: Vec<TabId> = self.terminals.keys().copied().collect();
        let mut any_budget_exhausted = false;

        for tab_id in tab_ids {
            self.pump_single_terminal_holder(tab_id, &mut any_budget_exhausted)?;
        }
        self.pump_awaiting_hello_holders(&mut any_budget_exhausted)?;

        Ok(any_budget_exhausted)
    }

    fn pump_awaiting_hello_holders(
        &mut self,
        any_budget_exhausted: &mut bool,
    ) -> Result<(), DaemonError> {
        let waiting_ids: Vec<TabId> = self
            .reconnecting_terminals
            .iter()
            .filter_map(|(&tab_id, entry)| entry.awaiting_hello.as_ref().map(|_| tab_id))
            .collect();

        let mut need_probe = false;
        for tab_id in waiting_ids {
            let direct_exited = self
                .reconnecting_terminals
                .get_mut(&tab_id)
                .and_then(|e| e.spawned_child.as_mut())
                .is_some_and(|c| matches!(c.try_wait(), Ok(Some(_))));
            if direct_exited {
                self.reconnecting_terminals.remove(&tab_id);
                self.prune_confirmed_dead_tab(tab_id)?;
                continue;
            }

            let poll_res = self
                .reconnecting_terminals
                .get_mut(&tab_id)
                .and_then(|e| e.awaiting_hello.as_mut())
                .map(|pending| pending.try_poll_initial_hello_nonblocking());

            match poll_res {
                Some(Ok(Some(hello))) => {
                    let Some(mut entry) = self.reconnecting_terminals.remove(&tab_id) else {
                        continue;
                    };
                    if hello.tab_id == tab_id
                        && let Some(client) = entry.awaiting_hello.take()
                    {
                        self.promote_reconnected_holder(tab_id, entry, *client, &hello)?;
                        self.pump_single_terminal_holder(tab_id, any_budget_exhausted)?;
                    } else {
                        self.prune_confirmed_dead_tab(tab_id)?;
                    }
                },
                Some(Ok(None)) | None => {},
                Some(Err(_)) => {
                    if let Some(entry) = self.reconnecting_terminals.get_mut(&tab_id) {
                        entry.awaiting_hello = None;
                        entry.next_retry_at = Instant::now();
                        need_probe = true;
                    }
                },
            }
        }

        if need_probe {
            self.dispatch_due_holder_reconnects();
        }
        Ok(())
    }

    fn pump_single_terminal_holder(
        &mut self,
        tab_id: TabId,
        any_budget_exhausted: &mut bool,
    ) -> Result<(), DaemonError> {
        let Some((pump, input_unblocked)) = self.terminals.get_mut(&tab_id).map(|term| {
            let events = term.pump_io(MAX_HOLDER_READ_CHUNKS_PER_TURN);
            let unblocked = term.input_flow.is_closed()
                || term.pending_input.len() < self.options.tab_input_soft_backpressure_bytes;
            (events, unblocked)
        }) else {
            return Ok(());
        };

        if pump.budget_exhausted {
            *any_budget_exhausted = true;
        }

        if input_unblocked {
            self.release_client_input_backpressure(tab_id);
        }

        for (stream_offset, data) in pump.outputs {
            for client in self.clients.values_mut() {
                client.push_live_terminal_output(tab_id, stream_offset, &data);
            }
        }

        for title in pump.titles {
            self.persist_and_broadcast_terminal_title(tab_id, &title)?;
        }

        if pump.disconnected {
            self.transition_disconnected_holder(tab_id)?;
        }

        Ok(())
    }

    fn transition_disconnected_holder(&mut self, tab_id: TabId) -> Result<(), DaemonError> {
        let Some(mut removed) = self.terminals.remove(&tab_id) else {
            return Ok(());
        };
        let sock_path = self.options.paths.holder_socket_path(tab_id);
        if is_holder_confirmed_dead_without_connect(
            &sock_path,
            removed.holder_pid,
            removed.spawned_child.as_mut(),
        ) {
            self.prune_confirmed_dead_tab(tab_id)?;
            return Ok(());
        }

        // Holder process is still alive (or uncertain): schedule non-blocking off-thread reconnect
        // retries without touching its socket, scrollback, or SQLite row!
        let reconnecting = ReconnectingTerminalTab::new(
            removed.holder_pid,
            removed.spawned_child,
            None,
            removed.pending_input,
            Instant::now(),
        );
        self.reconnecting_terminals.insert(tab_id, reconnecting);
        self.dispatch_due_holder_reconnects();
        Ok(())
    }

    fn prune_confirmed_dead_tab(&mut self, tab_id: TabId) -> Result<(), DaemonError> {
        if let Some(mut dead) = self.terminals.remove(&tab_id)
            && let Some(mut child) = dead.spawned_child.take()
        {
            let _ = child.try_wait();
        }
        if let Some(mut dead_rec) = self.reconnecting_terminals.remove(&tab_id)
            && let Some(mut child) = dead_rec.spawned_child.take()
        {
            let _ = child.try_wait();
        }
        self.release_client_input_backpressure(tab_id);
        for client in self.clients.values_mut() {
            client.remove_subscription(tab_id);
        }
        remove_holder_artifacts(&self.options.paths, tab_id);

        if self.store.get_tab(tab_id)?.is_some() {
            self.store.delete_tab(tab_id)?;
            self.apply_and_broadcast_event(DaemonEvent::TabRemoved { tab_id })?;
        }
        Ok(())
    }

    fn release_client_input_backpressure(&mut self, tab_id: TabId) {
        for client in self.clients.values_mut() {
            let _ = client.remove_input_backpressure(tab_id);
        }
    }

    fn persist_and_broadcast_terminal_title(
        &mut self,
        tab_id: TabId,
        new_title: &str,
    ) -> Result<(), DaemonError> {
        let already_matches = self
            .sequenced_snapshot
            .snapshot()
            .tabs
            .iter()
            .any(|t| t.tab_id == tab_id && t.title == new_title);
        if already_matches {
            return Ok(());
        }
        let Some(existing) = self.store.get_tab(tab_id)? else {
            return Ok(());
        };
        if !matches!(existing.record.details, TabDetails::Terminal)
            || existing.record.title == new_title
        {
            return Ok(());
        }

        let now = current_utc_timestamp()?;
        let updated = self
            .store
            .update_terminal_tab_title(tab_id, new_title, &now)?;
        self.apply_and_broadcast_event(DaemonEvent::TabUpserted {
            tab: updated.record,
        })
    }

    fn process_all_client_reads(&mut self) -> Result<bool, DaemonError> {
        let client_ids: Vec<ClientId> = self.clients.keys().copied().collect();
        let mut any_budget_exhausted = false;

        for client_id in client_ids {
            let mut rem_chunks = MAX_CLIENT_READ_CHUNKS_PER_TURN;
            let mut frames_decoded = 0_usize;

            while frames_decoded < MAX_CLIENT_FRAMES_PER_TURN {
                let is_paused = self
                    .clients
                    .get(&client_id)
                    .is_none_or(|c| c.is_input_backpressured() || c.has_protocol_error());
                if is_paused {
                    break;
                }

                let next_frame = self
                    .clients
                    .get_mut(&client_id)
                    .and_then(|client| client.poll_next_frame(&mut rem_chunks));
                let Some(frame) = next_frame else {
                    break;
                };

                frames_decoded += 1;
                if !self.handle_client_frame(client_id, frame)? {
                    break;
                }
            }

            let still_unpaused = self.clients.get(&client_id).is_some_and(|c| {
                !c.is_read_closed() && !c.is_input_backpressured() && !c.has_protocol_error()
            });
            if still_unpaused && (rem_chunks == 0 || frames_decoded == MAX_CLIENT_FRAMES_PER_TURN) {
                any_budget_exhausted = true;
            }
        }

        Ok(any_budget_exhausted)
    }

    /// Processes one decoded [`ClientFrame`] from `client_id`.
    ///
    /// Returns `Ok(false)` if `client_id` committed a handshake or protocol violation and was poisoned.
    fn handle_client_frame(
        &mut self,
        client_id: ClientId,
        frame: ClientFrame,
    ) -> Result<bool, DaemonError> {
        let Some(phase) = self
            .clients
            .get(&client_id)
            .map(ClientConnection::handshake_phase)
        else {
            return Ok(false);
        };

        match (phase, frame) {
            (
                HandshakePhase::AwaitingHello,
                ClientFrame::Control(ClientControl::Hello {
                    protocol_version,
                    auth_token: _,
                }),
            ) => {
                if protocol_version != PROTOCOL_VERSION {
                    if let Some(client) = self.clients.get_mut(&client_id) {
                        client.mark_protocol_error();
                    }
                    return Ok(false);
                }
                let hello_reply = ServerControl::Hello {
                    protocol_version: PROTOCOL_VERSION,
                    machine_name: self.options.config.machine_name.clone(),
                    boot_id: self.options.boot_id.as_str().to_owned(),
                };
                if let Some(client) = self.clients.get_mut(&client_id) {
                    client.complete_handshake();
                    client.enqueue_control(&hello_reply)?;
                }
                Ok(true)
            },

            (HandshakePhase::AwaitingHello, _)
            | (HandshakePhase::Ready, ClientFrame::Control(ClientControl::Hello { .. })) => {
                if let Some(client) = self.clients.get_mut(&client_id) {
                    client.mark_protocol_error();
                }
                Ok(false)
            },

            (HandshakePhase::Ready, ClientFrame::Control(ClientControl::Request { id, op })) => {
                self.handle_rpc_request(client_id, id, op)?;
                Ok(true)
            },

            (HandshakePhase::Ready, ClientFrame::TerminalInput { tab_id, data }) => {
                self.handle_terminal_input_frame(client_id, tab_id, &data)
            },

            (
                HandshakePhase::Ready,
                ClientFrame::TerminalAck {
                    tab_id,
                    consumed_offset,
                },
            ) => {
                if let Some(client) = self.clients.get_mut(&client_id) {
                    client.observe_terminal_ack(tab_id, consumed_offset);
                }
                Ok(true)
            },
        }
    }

    fn handle_terminal_input_frame(
        &mut self,
        client_id: ClientId,
        tab_id: TabId,
        data: &[u8],
    ) -> Result<bool, DaemonError> {
        if self.closing_tabs.contains(&tab_id) || data.is_empty() {
            return Ok(true);
        }

        let soft_limit = self.options.tab_input_soft_backpressure_bytes;
        if let Some(term) = self.terminals.get_mut(&tab_id) {
            if !term.try_enqueue_pty_input(data) {
                if let Some(client) = self.clients.get_mut(&client_id) {
                    client.mark_protocol_error();
                }
                return Ok(false);
            }
            term.flush_pending_pty_input();
            if !term.input_flow.is_closed()
                && term.pending_input.len() >= soft_limit
                && let Some(client) = self.clients.get_mut(&client_id)
            {
                client.add_input_backpressure(tab_id);
            }
            return Ok(true);
        }

        if let Some(rec) = self.reconnecting_terminals.get_mut(&tab_id) {
            if rec.pending_input.len().saturating_add(data.len()) > HARD_MAX_TAB_PENDING_INPUT_BYTES
            {
                if let Some(client) = self.clients.get_mut(&client_id) {
                    client.mark_protocol_error();
                }
                return Ok(false);
            }
            rec.pending_input.extend(data);
            if rec.pending_input.len() >= soft_limit
                && let Some(client) = self.clients.get_mut(&client_id)
            {
                client.add_input_backpressure(tab_id);
            }
        }

        Ok(true)
    }

    fn handle_rpc_request(
        &mut self,
        client_id: ClientId,
        request_id: RequestId,
        op: RequestOp,
    ) -> Result<(), DaemonError> {
        let sync_result: Option<Result<ResponseBody, RpcError>> = match op {
            RequestOp::GetSnapshot => Some(Ok(ResponseBody::Snapshot {
                seq: self.sequenced_snapshot.seq(),
                snapshot: self.sequenced_snapshot.snapshot().clone(),
            })),

            RequestOp::CreateWorkspace { sub_path } => Some(self.rpc_create_workspace(&sub_path)),

            RequestOp::CloseWorkspace { workspace_id } => {
                Some(self.rpc_close_workspace(workspace_id))
            },

            RequestOp::ListHarnesses => self.dispatch_list_harnesses(client_id, request_id)?,

            RequestOp::CreateTerminalTab {
                workspace_id,
                cols,
                rows,
                pixel_w,
                pixel_h,
            } => self.dispatch_create_terminal_tab(
                client_id,
                request_id,
                workspace_id,
                TerminalWindowSize {
                    cols,
                    rows,
                    pixel_w,
                    pixel_h,
                },
            )?,

            RequestOp::AttachTerminalTab { tab_id } => {
                Some(self.rpc_attach_terminal_tab(client_id, tab_id))
            },

            RequestOp::DetachTerminalTab { tab_id } => {
                Some(self.rpc_detach_terminal_tab(client_id, tab_id))
            },

            RequestOp::ResizeTerminalTab {
                tab_id,
                cols,
                rows,
                pixel_w,
                pixel_h,
            } => Some(self.rpc_resize_terminal_tab(tab_id, TerminalWindowSize {
                cols,
                rows,
                pixel_w,
                pixel_h,
            })),

            RequestOp::CloseTerminalTab { tab_id } => {
                self.dispatch_close_terminal_tab(client_id, request_id, tab_id)?
            },

            // TODO(Phase 4): implement detached `acp-holder` lifecycle and ACP JSON-RPC operations.
            RequestOp::CreateAgentTab {
                workspace_id,
                harness,
            } => Some(
                if self
                    .options
                    .config
                    .harnesses
                    .executable_for(harness)
                    .is_none()
                {
                    Err(RpcError::new(
                        RpcErrorCode::HarnessNotConfigured,
                        &format!(
                            "harness '{}' is not configured on this daemon",
                            harness.display_name()
                        ),
                    ))
                } else if !self.workspace_exists_in_snapshot(workspace_id) {
                    Err(RpcError::new(
                        RpcErrorCode::NotFound,
                        &format!("workspace '{workspace_id}' does not exist"),
                    ))
                } else {
                    Err(RpcError::new(
                        RpcErrorCode::HarnessSpawnFailed,
                        "ACP agent tabs are not yet implemented (Phase 4)",
                    ))
                },
            ),

            RequestOp::GetAgentTabState { tab_id }
            | RequestOp::SendAgentPrompt { tab_id, .. }
            | RequestOp::CancelAgentTurn { tab_id }
            | RequestOp::CloseAgentTab { tab_id } => Some(Err(RpcError::new(
                RpcErrorCode::NotFound,
                &format!("agent tab '{tab_id}' does not exist"),
            ))),

            // TODO(Phase 3): implement workspace path completion, file tree, file read/write, and Git diff RPCs.
            RequestOp::MatchWorkspacePaths { .. } => Some(Err(RpcError::new(
                RpcErrorCode::IoError,
                "MatchWorkspacePaths is not yet implemented (Phase 3)",
            ))),

            RequestOp::ReadWorkspaceTree { workspace_id }
            | RequestOp::ReadFile { workspace_id, .. }
            | RequestOp::WriteFile { workspace_id, .. }
            | RequestOp::ReadGitChanges { workspace_id }
            | RequestOp::ReadGitDiff { workspace_id, .. } => {
                Some(if !self.workspace_exists_in_snapshot(workspace_id) {
                    Err(RpcError::new(
                        RpcErrorCode::NotFound,
                        &format!("workspace '{workspace_id}' does not exist"),
                    ))
                } else {
                    Err(RpcError::new(
                        RpcErrorCode::IoError,
                        "workspace file and Git operations are not yet implemented (Phase 3)",
                    ))
                })
            },
        };

        if let Some(result) = sync_result
            && let Some(client) = self.clients.get_mut(&client_id)
        {
            client.enqueue_control(&ServerControl::Response {
                id: request_id,
                result,
            })?;
        }

        Ok(())
    }

    fn dispatch_list_harnesses(
        &mut self,
        client_id: ClientId,
        request_id: RequestId,
    ) -> Result<Option<Result<ResponseBody, RpcError>>, DaemonError> {
        let Some(permit) = self.worker_pool.try_reserve()? else {
            return Ok(Some(Err(RpcError::new(
                RpcErrorCode::IoError,
                "daemon background worker queue is saturated",
            ))));
        };

        if let Some(client) = self.clients.get_mut(&client_id) {
            client.increment_pending_async_requests();
        }
        let harnesses_cfg = self.options.config.harnesses.clone();
        let probe_timeout = self.options.version_probe_timeout;
        permit.submit(move || {
            let harnesses = list_harness_availability(&harnesses_cfg, probe_timeout);
            CompletedWorkerTask::ListHarnesses {
                client_id,
                request_id,
                harnesses,
            }
        });
        Ok(None)
    }

    fn dispatch_create_terminal_tab(
        &mut self,
        client_id: ClientId,
        request_id: RequestId,
        workspace_id: WorkspaceId,
        initial_size: TerminalWindowSize,
    ) -> Result<Option<Result<ResponseBody, RpcError>>, DaemonError> {
        let persisted_ws = match self.store.get_workspace(workspace_id) {
            Ok(Some(ws)) => ws,
            Ok(None) => {
                return Ok(Some(Err(RpcError::new(
                    RpcErrorCode::NotFound,
                    &format!("workspace '{workspace_id}' does not exist"),
                ))));
            },
            Err(err) => return Ok(Some(Err(map_daemon_error_to_rpc(err)))),
        };

        let ws_meta = match fs::metadata(persisted_ws.canonical_path.as_path()) {
            Ok(meta) => meta,
            Err(err) if err.kind() == ErrorKind::NotFound => {
                return Ok(Some(Err(RpcError::new(
                    RpcErrorCode::NotFound,
                    &format!(
                        "workspace directory '{}' no longer exists on disk",
                        persisted_ws.record.sub_path.to_tilde_string()
                    ),
                ))));
            },
            Err(err) => {
                return Ok(Some(Err(map_fs_error(
                    err,
                    &persisted_ws.record.sub_path.to_tilde_string(),
                ))));
            },
        };
        if !ws_meta.is_dir() {
            return Ok(Some(Err(RpcError::new(
                RpcErrorCode::NotADirectory,
                &format!(
                    "workspace path '{}' is not a directory",
                    persisted_ws.record.sub_path.to_tilde_string()
                ),
            ))));
        }

        let Some(permit) = self.worker_pool.try_reserve()? else {
            return Ok(Some(Err(RpcError::new(
                RpcErrorCode::IoError,
                "daemon background worker queue is saturated",
            ))));
        };

        let tab_id = generate_tab_id();
        let holder_socket_path = self.options.paths.holder_socket_path(tab_id);
        let scrollback_dir = self.options.paths.tab_scrollback_dir(tab_id);
        let launch_spec = PtyHolderLaunchSpec {
            tab_id,
            workspace_dir: persisted_ws.canonical_path.as_path().to_path_buf(),
            holder_socket_path,
            scrollback_dir,
            initial_size,
            shell: self.options.default_shell.clone(),
            max_segment_payload_len: self.options.max_segment_payload_len,
            shutdown_grace_ms: self.options.shutdown_grace_ms,
        };
        let launch_mode = self.options.holder_launch.clone();
        let paths_for_cleanup = self.options.paths.clone();

        *self
            .pending_tab_creations_by_workspace
            .entry(workspace_id)
            .or_insert(0) += 1;
        if let Some(client) = self.clients.get_mut(&client_id) {
            client.increment_pending_async_requests();
        }

        permit.submit(move || {
            let outcome =
                spawn_and_connect_holder_off_thread(&launch_mode, &paths_for_cleanup, &launch_spec);
            CompletedWorkerTask::CreateTerminalTab {
                client_id,
                request_id,
                workspace_id,
                tab_id,
                outcome,
            }
        });
        Ok(None)
    }

    fn decrement_pending_tab_creation(&mut self, workspace_id: WorkspaceId) {
        if let Some(count) = self
            .pending_tab_creations_by_workspace
            .get_mut(&workspace_id)
        {
            *count = count.saturating_sub(1);
            if *count == 0 {
                self.pending_tab_creations_by_workspace
                    .remove(&workspace_id);
            }
        }
    }

    fn dispatch_close_terminal_tab(
        &mut self,
        client_id: ClientId,
        request_id: RequestId,
        tab_id: TabId,
    ) -> Result<Option<Result<ResponseBody, RpcError>>, DaemonError> {
        if self.closing_tabs.contains(&tab_id) {
            return Ok(Some(Err(RpcError::new(
                RpcErrorCode::NotFound,
                &format!("terminal tab '{tab_id}' is already closing"),
            ))));
        }

        let persisted = match self.store.get_tab(tab_id) {
            Ok(Some(tab)) => tab,
            Ok(None) => {
                return Ok(Some(Err(RpcError::new(
                    RpcErrorCode::NotFound,
                    &format!("terminal tab '{tab_id}' does not exist"),
                ))));
            },
            Err(err) => return Ok(Some(Err(map_daemon_error_to_rpc(err)))),
        };
        if !matches!(persisted.record.details, TabDetails::Terminal) {
            return Ok(Some(Err(RpcError::new(
                RpcErrorCode::NotFound,
                &format!("terminal tab '{tab_id}' does not exist"),
            ))));
        }

        // Reserve worker queue capacity BEFORE detaching subscriptions or removing runtime tab
        // entries so transient worker saturation leaves the running terminal completely intact.
        let Some(permit) = self.worker_pool.try_reserve()? else {
            return Ok(Some(Err(RpcError::new(
                RpcErrorCode::IoError,
                "daemon background worker queue is saturated",
            ))));
        };

        self.release_client_input_backpressure(tab_id);
        for client in self.clients.values_mut() {
            client.remove_subscription(tab_id);
        }

        let mut live_term = self.terminals.remove(&tab_id);
        let reconnecting_term = self.reconnecting_terminals.remove(&tab_id);
        let mut effective_pid = persisted.holder_pid;
        let mut extra_spawned_child = None;
        if let Some(rec) = reconnecting_term {
            drop(rec.awaiting_hello);
            effective_pid = rec.holder_pid.or(effective_pid);
            extra_spawned_child = rec.spawned_child;
        }
        if let Some(live) = &mut live_term
            && live.spawned_child.is_none()
        {
            live.spawned_child = extra_spawned_child.take();
        }

        self.closing_tabs.insert(tab_id);
        if let Some(client) = self.clients.get_mut(&client_id) {
            client.increment_pending_async_requests();
        }
        let paths = self.options.paths.clone();
        let grace_ms = self.options.shutdown_grace_ms;

        permit.submit(move || {
            shutdown_and_cleanup_holder_with_child(
                &paths,
                grace_ms,
                tab_id,
                live_term,
                extra_spawned_child,
                effective_pid,
            );
            CompletedWorkerTask::CloseTerminalTab {
                client_id,
                request_id,
                tab_id,
            }
        });
        Ok(None)
    }

    fn rpc_create_workspace(
        &mut self,
        sub_path: &atc_protocol::HomeSubPath,
    ) -> Result<ResponseBody, RpcError> {
        let canonical_path =
            ensure_canonical_workspace_dir(&self.options.paths.home_dir, sub_path)?;
        let workspace_id = generate_workspace_id();
        let now = current_utc_timestamp()
            .map_err(|err| RpcError::new(RpcErrorCode::IoError, &err.to_string()))?;

        let persisted = self
            .store
            .insert_workspace(workspace_id, &canonical_path, sub_path, &now)
            .map_err(map_daemon_error_to_rpc)?;

        self.apply_and_broadcast_event(DaemonEvent::WorkspaceUpserted {
            workspace: persisted.record.clone(),
        })
        .map_err(map_daemon_error_to_rpc)?;

        Ok(ResponseBody::Workspace(persisted.record))
    }

    fn rpc_close_workspace(&mut self, workspace_id: WorkspaceId) -> Result<ResponseBody, RpcError> {
        let pending_creations = self
            .pending_tab_creations_by_workspace
            .get(&workspace_id)
            .copied()
            .unwrap_or(0);
        if pending_creations > 0 {
            let existing_tabs = self
                .sequenced_snapshot
                .snapshot()
                .tabs
                .iter()
                .filter(|t| t.workspace_id == workspace_id)
                .count();
            let total_open =
                u32::try_from(existing_tabs.saturating_add(pending_creations)).unwrap_or(u32::MAX);
            return Err(RpcError::workspace_has_open_tabs(
                total_open,
                &format!(
                    "cannot close workspace '{workspace_id}' while {total_open} tab(s) are open or starting"
                ),
            ));
        }

        self.store
            .delete_workspace(workspace_id)
            .map_err(map_daemon_error_to_rpc)?;

        self.apply_and_broadcast_event(DaemonEvent::WorkspaceRemoved { workspace_id })
            .map_err(map_daemon_error_to_rpc)?;

        Ok(ResponseBody::Ack)
    }

    fn rpc_attach_terminal_tab(
        &mut self,
        client_id: ClientId,
        tab_id: TabId,
    ) -> Result<ResponseBody, RpcError> {
        let ring_offset = self.attach_client_stream(client_id, tab_id)?;
        Ok(ResponseBody::TerminalAttached { ring_offset })
    }

    fn attach_client_stream(
        &mut self,
        client_id: ClientId,
        tab_id: TabId,
    ) -> Result<u64, RpcError> {
        if !self.is_open_terminal_tab(tab_id) {
            return Err(RpcError::new(
                RpcErrorCode::NotFound,
                &format!("terminal tab '{tab_id}' does not exist"),
            ));
        }

        let scrollback_dir = self.options.paths.tab_scrollback_dir(tab_id);

        if self.terminals.contains_key(&tab_id) {
            let mut ignored_budget = false;
            self.pump_single_terminal_holder(tab_id, &mut ignored_budget)
                .map_err(map_daemon_error_to_rpc)?;
        }

        let (handoff_offset, child_exited, retained) =
            if let Some(term) = self.terminals.get(&tab_id) {
                let cap = term.live_end_offset;
                let exited = term.child_exit_code.is_some();
                let win = RingLog::read_retained_up_to(&scrollback_dir, Some(cap))
                    .map_err(map_daemon_error_to_rpc)?;
                (cap, exited, win)
            } else if self.reconnecting_terminals.contains_key(&tab_id) {
                let win = RingLog::read_retained_up_to(&scrollback_dir, None)
                    .map_err(map_daemon_error_to_rpc)?;
                (win.end_offset, false, win)
            } else {
                return Err(RpcError::new(
                    RpcErrorCode::NotFound,
                    &format!("terminal tab '{tab_id}' closed before attachment"),
                ));
            };

        let sanitized = sanitize_replay_bytes(&retained.bytes, child_exited);
        let subscription = TerminalSubscription::new(
            retained.start_offset,
            sanitized,
            handoff_offset,
            self.options.flow_window_bytes,
            self.options.max_subscription_live_buffer_bytes,
        );

        if let Some(client) = self.clients.get_mut(&client_id) {
            client.insert_subscription(tab_id, subscription);
        }

        Ok(handoff_offset)
    }

    fn rpc_detach_terminal_tab(
        &mut self,
        client_id: ClientId,
        tab_id: TabId,
    ) -> Result<ResponseBody, RpcError> {
        if !self.is_open_terminal_tab(tab_id) {
            return Err(RpcError::new(
                RpcErrorCode::NotFound,
                &format!("terminal tab '{tab_id}' does not exist"),
            ));
        }
        if let Some(client) = self.clients.get_mut(&client_id) {
            client.remove_subscription(tab_id);
        }
        Ok(ResponseBody::Ack)
    }

    fn rpc_resize_terminal_tab(
        &mut self,
        tab_id: TabId,
        size: TerminalWindowSize,
    ) -> Result<ResponseBody, RpcError> {
        if !self.is_open_terminal_tab(tab_id) {
            return Err(RpcError::new(
                RpcErrorCode::NotFound,
                &format!("terminal tab '{tab_id}' does not exist"),
            ));
        }
        if let Some(term) = self.terminals.get_mut(&tab_id) {
            if term.enqueue_resize(size).is_err() {
                self.transition_disconnected_holder(tab_id)
                    .map_err(map_daemon_error_to_rpc)?;
                if let Some(rec) = self.reconnecting_terminals.get_mut(&tab_id) {
                    rec.pending_resize = Some(size);
                } else {
                    return Err(RpcError::new(
                        RpcErrorCode::NotFound,
                        &format!("terminal tab '{tab_id}' is no longer running"),
                    ));
                }
            }
            return Ok(ResponseBody::Ack);
        }
        if let Some(rec) = self.reconnecting_terminals.get_mut(&tab_id) {
            rec.pending_resize = Some(size);
            return Ok(ResponseBody::Ack);
        }
        Err(RpcError::new(
            RpcErrorCode::NotFound,
            &format!("terminal tab '{tab_id}' does not exist"),
        ))
    }

    fn pump_all_terminal_inputs_and_client_writes(&mut self) -> bool {
        let soft_limit = self.options.tab_input_soft_backpressure_bytes;
        let mut newly_unblocked_tabs = Vec::new();
        for (&tab_id, term) in &mut self.terminals {
            term.flush_pending_pty_input();
            if term.input_flow.is_closed() || term.pending_input.len() < soft_limit {
                newly_unblocked_tabs.push(tab_id);
            }
        }
        for tab_id in newly_unblocked_tabs {
            self.release_client_input_backpressure(tab_id);
        }

        let paths = &self.options.paths;
        let terminals = &self.terminals;
        let reconnecting = &self.reconnecting_terminals;
        let mut any_more_ready = false;

        for client in self.clients.values_mut() {
            let more = client.pump_outbound(|tab_id, sub| {
                if let Some(term) = terminals.get(&tab_id) {
                    let cap_end = term.live_end_offset;
                    match RingLog::read_retained_up_to(
                        &paths.tab_scrollback_dir(tab_id),
                        Some(cap_end),
                    ) {
                        Ok(retained) => {
                            sub.refill_from_retained(
                                retained.start_offset,
                                retained.end_offset,
                                &retained.bytes,
                                cap_end,
                            );
                        },
                        Err(DaemonError::ScrollbackReadContention { .. }) => {},
                        Err(_) => {
                            sub.refill_from_retained(cap_end, cap_end, &[], cap_end);
                        },
                    }
                } else if reconnecting.contains_key(&tab_id) {
                    match RingLog::read_retained_up_to(&paths.tab_scrollback_dir(tab_id), None) {
                        Ok(retained) => {
                            sub.refill_from_retained(
                                retained.start_offset,
                                retained.end_offset,
                                &retained.bytes,
                                retained.end_offset,
                            );
                        },
                        Err(DaemonError::ScrollbackReadContention { .. }) => {},
                        Err(_) => {},
                    }
                } else {
                    sub.refill_from_retained(0, 0, &[], 0);
                }
            });
            if more {
                any_more_ready = true;
            }
        }

        let now = Instant::now();
        self.clients.retain(|_, client| !client.should_close(now));
        any_more_ready
    }

    fn apply_and_broadcast_event(&mut self, event: DaemonEvent) -> Result<(), DaemonError> {
        let next_seq = self.sequenced_snapshot.seq().next().ok_or_else(|| {
            DaemonError::CorruptPersistedState {
                context: "advancing daemon event sequence counter",
                detail: "SeqNo::MAX exhausted".to_owned(),
            }
        })?;
        self.store.record_event_seq(next_seq)?;
        self.sequenced_snapshot
            .apply(next_seq, &event)
            .map_err(|source| DaemonError::InvalidPersistedProtocolValue {
                context: "applying DaemonEvent to authoritative SequencedSnapshot",
                source,
            })?;

        let wire_msg = ServerControl::Event {
            seq: next_seq,
            event,
        };
        for client in self.clients.values_mut() {
            if client.is_handshake_ready() {
                client.enqueue_control(&wire_msg)?;
            }
        }
        Ok(())
    }

    fn workspace_exists_in_snapshot(&self, workspace_id: WorkspaceId) -> bool {
        self.sequenced_snapshot
            .snapshot()
            .workspaces
            .iter()
            .any(|ws| ws.workspace_id == workspace_id)
    }

    fn is_open_terminal_tab(&self, tab_id: TabId) -> bool {
        !self.closing_tabs.contains(&tab_id)
            && self
                .sequenced_snapshot
                .snapshot()
                .tabs
                .iter()
                .any(|tab| tab.tab_id == tab_id && matches!(tab.details, TabDetails::Terminal))
    }
}

impl Drop for DaemonServer {
    fn drop(&mut self) {
        cleanup_unix_socket_identity(&self.bound_unix_socket_identity);
    }
}

fn spawn_and_connect_holder_off_thread(
    launch_mode: &HolderLaunchMode,
    paths: &AtcdPaths,
    launch_spec: &PtyHolderLaunchSpec,
) -> Result<(SpawnedPtyHolder, PtyHolderClient, HolderHello), DaemonError> {
    let mut spawned = match launch_mode {
        HolderLaunchMode::Executable(exe) => spawn_pty_holder(exe, launch_spec)?,
        #[cfg(test)]
        HolderLaunchMode::TestTrampoline => {
            crate::pty_holder::spawn_test_pty_holder_for_serve(launch_spec)?
        },
    };

    match PtyHolderClient::connect(
        &launch_spec.holder_socket_path,
        Some(HOLDER_SPAWN_CONNECT_TIMEOUT),
    ) {
        Ok((client, hello)) => Ok((spawned, client, hello)),
        Err(err) => {
            let _ = kill(Pid::from_raw(spawned.holder_pid.as_raw()), Signal::SIGCONT);
            if let Ok((mut c, _)) = PtyHolderClient::connect(
                &launch_spec.holder_socket_path,
                Some(Duration::from_millis(250)),
            ) {
                let _ = c.send_shutdown();
            }
            let _ = spawned.child.kill();
            let _ = spawned.child.wait();
            remove_holder_artifacts(paths, launch_spec.tab_id);
            Err(err)
        },
    }
}

fn probe_holder_reconnect_off_thread(
    holder_sock: &Path,
    holder_pid: Option<HolderPid>,
) -> ReconnectProbeOutcome {
    match PtyHolderClient::connect_or_pending(holder_sock, Some(HOLDER_RECONNECT_PROBE_TIMEOUT)) {
        Ok(HolderConnectAttempt::Ready { client, hello }) => {
            ReconnectProbeOutcome::Connected { client, hello }
        },
        Ok(HolderConnectAttempt::AwaitingHello(pending_client)) => {
            ReconnectProbeOutcome::AwaitingHello(pending_client)
        },
        Err(err) => {
            if is_holder_confirmed_dead_after_error(&err, holder_sock, holder_pid, None) {
                ReconnectProbeOutcome::HolderConfirmedDead
            } else {
                ReconnectProbeOutcome::StillAliveRetryLater
            }
        },
    }
}

fn shutdown_and_cleanup_holder_blocking(
    paths: &AtcdPaths,
    shutdown_grace_ms: u64,
    tab_id: TabId,
    live_term: Option<LiveTerminalTab>,
    persisted_pid: Option<HolderPid>,
) {
    shutdown_and_cleanup_holder_with_child(
        paths,
        shutdown_grace_ms,
        tab_id,
        live_term,
        None,
        persisted_pid,
    );
}

fn shutdown_and_cleanup_holder_with_child(
    paths: &AtcdPaths,
    shutdown_grace_ms: u64,
    tab_id: TabId,
    live_term: Option<LiveTerminalTab>,
    extra_spawned_child: Option<Child>,
    persisted_pid: Option<HolderPid>,
) {
    let deadline =
        Instant::now() + Duration::from_millis(shutdown_grace_ms) + Duration::from_secs(2);
    let holder_sock = paths.holder_socket_path(tab_id);

    let mut spawned_child: Option<Child> = extra_spawned_child;
    let mut effective_pid = persisted_pid;
    if let Some(live) = &live_term {
        effective_pid = live.holder_pid.or(effective_pid);
    }

    // Wake a SIGSTOP-paused holder so it can perform session-wide child process-group teardown cleanly.
    if let Some(hpid) = effective_pid {
        let _ = kill(Pid::from_raw(hpid.as_raw()), Signal::SIGCONT);
    }

    let mut shutdown_sent = false;
    if let Some(mut live) = live_term {
        if let Some(c) = live.spawned_child.take() {
            spawned_child = Some(c);
        }

        let (tag, payload) = encode_holder_command_parts(&HolderCommand::Shutdown);
        if !live.conn.is_write_broken() && live.conn.enqueue_frame(tag, &payload).unwrap_or(false) {
            shutdown_sent = flush_and_wait_holder_eof(&mut live.conn, deadline);
        }
    }

    if !shutdown_sent
        && holder_sock.exists()
        && let Ok((mut fallback_client, _)) =
            PtyHolderClient::connect(&holder_sock, Some(Duration::from_millis(500)))
    {
        let _ = fallback_client.set_io_timeout(Some(Duration::from_secs(3)));
        if fallback_client.send_shutdown().is_ok() {
            while let Ok(Some(_)) = fallback_client.read_next_event() {}
        }
    }

    if let Some(mut child) = spawned_child {
        reap_direct_child_before_deadline(&mut child, deadline);
    } else if let Some(hpid) = effective_pid {
        wait_pid_exit_before_deadline(Pid::from_raw(hpid.as_raw()), deadline);
    }

    remove_holder_artifacts(paths, tab_id);
}

fn flush_and_wait_holder_eof(conn: &mut NonblockingFramedConn, deadline: Instant) -> bool {
    while conn.has_pending_writes() && !conn.is_write_broken() {
        let _ = conn.flush_nonblocking();
        if !conn.has_pending_writes() {
            break;
        }
        if !conn
            .poll_until(PollFlags::POLLOUT | PollFlags::POLLIN, Some(deadline))
            .unwrap_or(false)
        {
            return false;
        }
        let _ = conn.read_available_chunks(4);
    }
    if conn.is_write_broken() {
        return false;
    }
    while !conn.is_read_closed() {
        let _ = conn.read_available_chunks(8);
        if conn.is_read_closed() {
            return true;
        }
        if !conn
            .poll_until(PollFlags::POLLIN, Some(deadline))
            .unwrap_or(false)
        {
            return true;
        }
    }
    true
}

fn reap_direct_child_before_deadline(child: &mut Child, deadline: Instant) {
    loop {
        match child.try_wait() {
            Ok(Some(_)) | Err(_) => return,
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return;
                }
                std::thread::sleep(Duration::from_millis(10));
            },
        }
    }
}

fn wait_pid_exit_before_deadline(pid: Pid, deadline: Instant) {
    while is_non_zombie_pid_alive(pid) {
        if Instant::now() >= deadline {
            let _ = kill(pid, Signal::SIGKILL);
            std::thread::sleep(Duration::from_millis(20));
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn is_non_zombie_pid_alive(pid: Pid) -> bool {
    match kill(pid, None) {
        Ok(()) | Err(Errno::EPERM) => {},
        Err(Errno::ESRCH) | Err(_) => return false,
    }
    #[cfg(target_os = "linux")]
    {
        let stat_path = format!("/proc/{}/stat", pid.as_raw());
        if let Ok(stat_text) = fs::read_to_string(stat_path)
            && let Some(rparen) = stat_text.rfind(')')
            && let Some(state_tok) = stat_text[rparen + 1..].split_whitespace().next()
            && (state_tok == "Z" || state_tok == "X")
        {
            return false;
        }
    }
    true
}

/// Evaluates whether a failed [`PtyHolderClient::connect`] attempt proves the holder has exited.
///
/// - When a holder exits (including via `SIGKILL`, even before its parent reaps its `<defunct>`
///   zombie entry), the kernel closes its `UnixListener` descriptor immediately, causing `connect(2)`
///   to fail with `ErrorKind::ConnectionRefused` (or `ErrorKind::NotFound` once unlinked).
/// - When a holder is still alive (`SIGSTOP`ped, stalled on disk I/O, or saturated on its listen
///   backlog), `connect(2)` either succeeds and `HolderHello` times out (`ErrorKind::TimedOut`) or
///   returns `WouldBlock`, returning `false` here without queueing extra probe connections onto
///   the paused listener's backlog.
fn is_holder_confirmed_dead_after_error(
    connect_err: &DaemonError,
    holder_sock: &Path,
    holder_pid: Option<HolderPid>,
    spawned_child: Option<&mut Child>,
) -> bool {
    if let Some(child) = spawned_child
        && let Ok(Some(_)) = child.try_wait()
    {
        return true;
    }

    if let Some(hp) = holder_pid
        && !is_non_zombie_pid_alive(Pid::from_raw(hp.as_raw()))
    {
        return true;
    }

    if let DaemonError::PathIo { source, .. } = connect_err
        && matches!(
            source.kind(),
            ErrorKind::NotFound | ErrorKind::ConnectionRefused
        )
    {
        return true;
    }

    matches!(
        fs::symlink_metadata(holder_sock),
        Err(err) if err.kind() == ErrorKind::NotFound
    )
}

/// Fast non-connecting check used immediately upon socket EOF before scheduling an off-thread
/// reconnect probe.
fn is_holder_confirmed_dead_without_connect(
    holder_sock: &Path,
    holder_pid: Option<HolderPid>,
    spawned_child: Option<&mut Child>,
) -> bool {
    if let Some(child) = spawned_child
        && let Ok(Some(_)) = child.try_wait()
    {
        return true;
    }
    if let Some(hp) = holder_pid
        && !is_non_zombie_pid_alive(Pid::from_raw(hp.as_raw()))
    {
        return true;
    }
    matches!(
        fs::symlink_metadata(holder_sock),
        Err(err) if err.kind() == ErrorKind::NotFound
    )
}

fn reattach_or_prune_same_boot_tabs(
    paths: &AtcdPaths,
    connect_timeout: Duration,
    store: &mut StateStore,
    terminals: &mut BTreeMap<TabId, LiveTerminalTab>,
    reconnecting_terminals: &mut BTreeMap<TabId, ReconnectingTerminalTab>,
) -> Result<(), DaemonError> {
    let persisted_tabs = store.list_tabs()?;
    for persisted in persisted_tabs {
        let tab_id = persisted.record.tab_id;
        match &persisted.record.details {
            TabDetails::Terminal => {
                let holder_sock = paths.holder_socket_path(tab_id);
                match PtyHolderClient::connect_or_pending(&holder_sock, Some(connect_timeout)) {
                    Ok(HolderConnectAttempt::Ready { client, hello }) if hello.tab_id == tab_id => {
                        let (live_term, extra_titles) = LiveTerminalTab::from_connected(
                            persisted.holder_pid,
                            None,
                            *client,
                            &hello,
                        )?;
                        let latest_title = extra_titles
                            .last()
                            .cloned()
                            .unwrap_or_else(|| hello.current_title.clone());
                        let now = current_utc_timestamp()?;
                        if live_term.holder_pid != persisted.holder_pid {
                            let _ =
                                store.update_tab_holder_pid(tab_id, live_term.holder_pid, &now)?;
                        }
                        if latest_title != persisted.record.title {
                            let _ = store.update_terminal_tab_title(tab_id, &latest_title, &now)?;
                        }
                        terminals.insert(tab_id, live_term);
                    },
                    Ok(HolderConnectAttempt::Ready { .. }) => {
                        // A different tab's holder bound this path; delete only the stale DB row.
                        let _ = store.delete_tab(tab_id);
                    },
                    Ok(HolderConnectAttempt::AwaitingHello(pending_client)) => {
                        reconnecting_terminals.insert(
                            tab_id,
                            ReconnectingTerminalTab::new(
                                persisted.holder_pid,
                                None,
                                Some(pending_client),
                                VecDeque::new(),
                                Instant::now(),
                            ),
                        );
                    },
                    Err(err) => {
                        if is_holder_confirmed_dead_after_error(
                            &err,
                            &holder_sock,
                            persisted.holder_pid,
                            None,
                        ) {
                            remove_holder_artifacts(paths, tab_id);
                            let _ = store.delete_tab(tab_id);
                        } else {
                            // Holder process is still alive (e.g. paused or stalled on disk I/O):
                            // keep its DB row, socket, and RingLog scrollback for background retries!
                            reconnecting_terminals.insert(
                                tab_id,
                                ReconnectingTerminalTab::new(
                                    persisted.holder_pid,
                                    None,
                                    None,
                                    VecDeque::new(),
                                    Instant::now(),
                                ),
                            );
                        }
                    },
                }
            },
            TabDetails::Agent(_) => {
                let holder_sock = paths.holder_socket_path(tab_id);
                if is_holder_confirmed_dead_without_connect(
                    &holder_sock,
                    persisted.holder_pid,
                    None,
                ) {
                    let _ = store.delete_tab(tab_id);
                }
            },
        }
    }
    Ok(())
}

fn remove_holder_artifacts(paths: &AtcdPaths, tab_id: TabId) {
    let sock = paths.holder_socket_path(tab_id);
    if fs::symlink_metadata(&sock).is_ok() {
        let _ = fs::remove_file(&sock);
    }
    let scrollback = paths.tab_scrollback_dir(tab_id);
    if let Ok(meta) = fs::symlink_metadata(&scrollback) {
        if meta.file_type().is_dir() && !meta.file_type().is_symlink() {
            let _ = fs::remove_dir_all(&scrollback);
        } else {
            let _ = fs::remove_file(&scrollback);
        }
    }
}

fn cleanup_unix_socket_identity(bound: &Option<(PathBuf, (u64, u64))>) {
    if let Some((path, expected_dev_ino)) = bound
        && let Ok(meta) = fs::symlink_metadata(path)
        && (meta.dev(), meta.ino()) == *expected_dev_ino
    {
        let _ = fs::remove_file(path);
    }
}

fn map_daemon_error_to_rpc(err: DaemonError) -> RpcError {
    match err {
        DaemonError::WorkspaceAlreadyOpen {
            existing_sub_path, ..
        } => RpcError::new(
            RpcErrorCode::WorkspaceAlreadyOpen,
            &format!(
                "workspace '{}' is already open on this daemon",
                existing_sub_path.to_tilde_string()
            ),
        ),
        DaemonError::WorkspaceNotFound { workspace_id } => RpcError::new(
            RpcErrorCode::NotFound,
            &format!("workspace '{workspace_id}' does not exist"),
        ),
        DaemonError::WorkspaceHasOpenTabs {
            workspace_id,
            open_tabs,
        } => RpcError::workspace_has_open_tabs(
            u32::try_from(open_tabs).unwrap_or(u32::MAX),
            &format!(
                "cannot close workspace '{workspace_id}' while {open_tabs} open tab(s) belong to it"
            ),
        ),
        DaemonError::TabNotFound { tab_id } => RpcError::new(
            RpcErrorCode::NotFound,
            &format!("tab '{tab_id}' does not exist"),
        ),
        DaemonError::PathIo { ref source, .. } | DaemonError::Io { ref source, .. } => {
            match source.kind() {
                ErrorKind::PermissionDenied => {
                    RpcError::new(RpcErrorCode::PermissionDenied, &err.to_string())
                },
                ErrorKind::NotFound => RpcError::new(RpcErrorCode::NotFound, &err.to_string()),
                ErrorKind::NotADirectory => {
                    RpcError::new(RpcErrorCode::NotADirectory, &err.to_string())
                },
                _ => RpcError::new(RpcErrorCode::IoError, &err.to_string()),
            }
        },
        other => RpcError::new(RpcErrorCode::IoError, &other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            config::{HarnessesConfig, ListenConfig, TcpListenTarget},
            store::NewBootReason,
        },
        atc_protocol::{FrameDecoder as WireFrameDecoder, HomeSubPath, MachineName, ServerFrame},
        std::{
            net::{IpAddr, Ipv4Addr, TcpStream},
            os::unix::fs::PermissionsExt,
            thread::JoinHandle,
        },
    };

    const CLIENT_IO_TIMEOUT: Duration = Duration::from_secs(6);

    enum TestWireStream {
        Unix(UnixStream),
        Tcp(TcpStream),
    }

    impl Read for TestWireStream {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            match self {
                Self::Unix(s) => s.read(buf),
                Self::Tcp(s) => s.read(buf),
            }
        }
    }

    impl Write for TestWireStream {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            match self {
                Self::Unix(s) => s.write(buf),
                Self::Tcp(s) => s.write(buf),
            }
        }

        fn flush(&mut self) -> std::io::Result<()> {
            match self {
                Self::Unix(s) => s.flush(),
                Self::Tcp(s) => s.flush(),
            }
        }
    }

    struct BlockingTestClient {
        stream: TestWireStream,
        decoder: WireFrameDecoder,
        next_req_id: u64,
        pub events: Vec<(atc_protocol::SeqNo, DaemonEvent)>,
        pub outputs: BTreeMap<TabId, Vec<u8>>,
        pub last_end_offset: BTreeMap<TabId, u64>,
        pub auto_ack: bool,
    }

    impl BlockingTestClient {
        fn connect_unix(path: &Path) -> Result<Self, Box<dyn core::error::Error>> {
            let stream = UnixStream::connect(path)?;
            stream.set_read_timeout(Some(CLIENT_IO_TIMEOUT))?;
            stream.set_write_timeout(Some(CLIENT_IO_TIMEOUT))?;
            Ok(Self::new(TestWireStream::Unix(stream)))
        }

        fn connect_tcp(addr: SocketAddr) -> Result<Self, Box<dyn core::error::Error>> {
            let stream = TcpStream::connect(addr)?;
            stream.set_nodelay(true)?;
            stream.set_read_timeout(Some(CLIENT_IO_TIMEOUT))?;
            stream.set_write_timeout(Some(CLIENT_IO_TIMEOUT))?;
            Ok(Self::new(TestWireStream::Tcp(stream)))
        }

        fn new(stream: TestWireStream) -> Self {
            Self {
                stream,
                decoder: WireFrameDecoder::new(),
                next_req_id: 1,
                events: Vec::new(),
                outputs: BTreeMap::new(),
                last_end_offset: BTreeMap::new(),
                auto_ack: true,
            }
        }

        fn send_frame(&mut self, frame: &ClientFrame) -> Result<(), Box<dyn core::error::Error>> {
            let wire = frame.encode_to_vec()?;
            self.stream.write_all(&wire)?;
            self.stream.flush()?;
            Ok(())
        }

        fn read_frame(&mut self) -> Result<Option<ServerFrame>, Box<dyn core::error::Error>> {
            loop {
                if let Some(frame) = self.decoder.decode_server_frame()? {
                    return Ok(Some(frame));
                }
                let mut scratch = [0_u8; 16_384];
                match self.stream.read(&mut scratch) {
                    Ok(0) => return Ok(None),
                    Ok(n) => self.decoder.extend_from_slice(&scratch[..n]),
                    Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                    Err(err) => return Err(Box::new(err)),
                }
            }
        }

        fn handshake(&mut self) -> Result<(MachineName, String), Box<dyn core::error::Error>> {
            self.send_frame(&ClientFrame::Control(ClientControl::Hello {
                protocol_version: PROTOCOL_VERSION,
                auth_token: None,
            }))?;
            match self.read_frame()? {
                Some(ServerFrame::Control(ServerControl::Hello {
                    protocol_version,
                    machine_name,
                    boot_id,
                })) => {
                    assert_eq!(protocol_version, PROTOCOL_VERSION);
                    Ok((machine_name, boot_id))
                },
                other => Err(format!("expected ServerControl::Hello, got {other:?}").into()),
            }
        }

        fn request(
            &mut self,
            op: RequestOp,
        ) -> Result<Result<ResponseBody, RpcError>, Box<dyn core::error::Error>> {
            let id = RequestId::new(self.next_req_id);
            self.next_req_id += 1;
            self.send_frame(&ClientFrame::Control(ClientControl::Request { id, op }))?;

            loop {
                let Some(frame) = self.read_frame()? else {
                    return Err("server closed connection while awaiting RPC response".into());
                };
                match frame {
                    ServerFrame::Control(ServerControl::Response {
                        id: resp_id,
                        result,
                    }) if resp_id == id => {
                        return Ok(result);
                    },
                    ServerFrame::Control(ServerControl::Event { seq, event }) => {
                        self.events.push((seq, event));
                    },
                    ServerFrame::TerminalOutput {
                        tab_id,
                        stream_offset,
                        data,
                    } => {
                        self.record_terminal_output(tab_id, stream_offset, &data)?;
                    },
                    other => {
                        return Err(format!("unexpected frame during RPC wait: {other:?}").into());
                    },
                }
            }
        }

        fn pump_until(
            &mut self,
            deadline: Instant,
            mut predicate: impl FnMut(&Self) -> bool,
        ) -> Result<(), Box<dyn core::error::Error>> {
            while !predicate(self) {
                if Instant::now() >= deadline {
                    return Err("timed out waiting for client stream condition".into());
                }
                let Some(frame) = self.read_frame()? else {
                    return Err("server closed connection while pumping frames".into());
                };
                match frame {
                    ServerFrame::Control(ServerControl::Event { seq, event }) => {
                        self.events.push((seq, event));
                    },
                    ServerFrame::TerminalOutput {
                        tab_id,
                        stream_offset,
                        data,
                    } => {
                        self.record_terminal_output(tab_id, stream_offset, &data)?;
                    },
                    other => {
                        return Err(format!("unexpected frame in pump_until: {other:?}").into());
                    },
                }
            }
            Ok(())
        }

        fn record_terminal_output(
            &mut self,
            tab_id: TabId,
            stream_offset: u64,
            data: &[u8],
        ) -> Result<(), Box<dyn core::error::Error>> {
            if let Some(&prev_end) = self.last_end_offset.get(&tab_id) {
                assert_eq!(
                    stream_offset, prev_end,
                    "0x02 stream_offset must be strictly contiguous without gap or overlap"
                );
            }
            let new_end = stream_offset + (data.len() as u64);
            self.last_end_offset.insert(tab_id, new_end);
            self.outputs
                .entry(tab_id)
                .or_default()
                .extend_from_slice(data);
            if self.auto_ack {
                self.send_frame(&ClientFrame::TerminalAck {
                    tab_id,
                    consumed_offset: new_end,
                })?;
            }
            Ok(())
        }

        fn ack_latest(&mut self, tab_id: TabId) -> Result<(), Box<dyn core::error::Error>> {
            if let Some(&end_off) = self.last_end_offset.get(&tab_id) {
                self.send_frame(&ClientFrame::TerminalAck {
                    tab_id,
                    consumed_offset: end_off,
                })?;
            }
            Ok(())
        }

        fn send_input(
            &mut self,
            tab_id: TabId,
            bytes: &[u8],
        ) -> Result<(), Box<dyn core::error::Error>> {
            self.send_frame(&ClientFrame::TerminalInput {
                tab_id,
                data: bytes.to_vec(),
            })
        }
    }

    struct RunningTestDaemon {
        pub endpoints: BoundDaemonEndpoints,
        pub report: BootReconciliationReport,
        shutdown: DaemonShutdownHandle,
        join_handle: Option<JoinHandle<Result<(), DaemonError>>>,
    }

    impl RunningTestDaemon {
        fn start(options: ServeOptions) -> Result<Self, DaemonError> {
            let (mut server, endpoints, shutdown, report) =
                DaemonServer::bind_and_initialize(options)?;
            let join_handle = std::thread::spawn(move || server.run());
            Ok(Self {
                endpoints,
                report,
                shutdown,
                join_handle: Some(join_handle),
            })
        }

        fn stop(mut self) -> Result<(), Box<dyn core::error::Error>> {
            self.shutdown.request_shutdown();
            if let Some(handle) = self.join_handle.take() {
                handle
                    .join()
                    .map_err(|_| "DaemonServer thread panicked")??;
            }
            Ok(())
        }
    }

    impl Drop for RunningTestDaemon {
        fn drop(&mut self) {
            self.shutdown.request_shutdown();
            if let Some(handle) = self.join_handle.take() {
                let _ = handle.join();
            }
        }
    }

    fn reserve_loopback_port() -> Result<u16, std::io::Error> {
        let listener = TcpListener::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))?;
        let port = listener.local_addr()?.port();
        drop(listener);
        Ok(port)
    }

    fn test_serve_options(
        paths: AtcdPaths,
        boot_id: &str,
        tcp_port: Option<u16>,
    ) -> Result<ServeOptions, Box<dyn core::error::Error>> {
        let config = AtcdConfig {
            machine_name: MachineName::try_new("test-host")?,
            listen: ListenConfig {
                unix_socket: true,
                tcp: tcp_port.map(|port| TcpListenTarget::Addresses {
                    addrs: vec![IpAddr::V4(Ipv4Addr::LOCALHOST)],
                    port,
                }),
            },
            harnesses: HarnessesConfig::default(),
        };
        Ok(ServeOptions {
            paths,
            config,
            boot_id: BootId::try_new(boot_id)?,
            holder_launch: HolderLaunchMode::TestTrampoline,
            default_shell: HolderShellCommand::Custom {
                program: PathBuf::from("/bin/sh"),
                args: Vec::new(),
            },
            max_segment_payload_len: 4_096,
            shutdown_grace_ms: 400,
            flow_window_bytes: DEFAULT_TERMINAL_FLOW_WINDOW_BYTES,
            max_subscription_live_buffer_bytes: DEFAULT_MAX_SUBSCRIPTION_LIVE_BUFFER_BYTES,
            tab_input_soft_backpressure_bytes: DEFAULT_TAB_INPUT_SOFT_BACKPRESSURE_BYTES,
            startup_holder_connect_timeout: DEFAULT_STARTUP_HOLDER_CONNECT_TIMEOUT,
            version_probe_timeout: Duration::from_secs(10),
            worker_threads: DEFAULT_WORKER_THREADS,
            max_queued_worker_tasks: MAX_QUEUED_WORKER_TASKS,
        })
    }

    #[cfg(target_os = "linux")]
    fn wait_for_process_stopped(pid: Pid) {
        let stat_path = format!("/proc/{}/stat", pid.as_raw());
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            if let Ok(stat_text) = fs::read_to_string(&stat_path)
                && let Some(rparen) = stat_text.rfind(')')
                && stat_text[rparen + 1..]
                    .split_whitespace()
                    .next()
                    .is_some_and(|s| s == "T" || s == "t")
            {
                return;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    #[cfg(not(target_os = "linux"))]
    fn wait_for_process_stopped(_pid: Pid) {
        std::thread::sleep(Duration::from_millis(15));
    }

    #[test]
    fn handshake_guards_workspace_lifecycle_and_duplicate_starter_isolation()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = PathBuf::from(format!("/tmp/atc-sv1-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let paths = AtcdPaths::from_roots(root.join("h"), root.join("c"), root.join("s"));
        fs::create_dir_all(&paths.home_dir)?;

        let opts = test_serve_options(paths.clone(), "boot-sv1", None)?;
        let daemon = RunningTestDaemon::start(opts.clone())?;
        let sock_path = daemon
            .endpoints
            .unix_socket_path
            .clone()
            .expect("unix_socket_path");

        // 1. Duplicate starter fails with `SocketAlreadyInUse` without stealing sockets or unlinking `atcd.sock`.
        assert!(matches!(
            DaemonServer::bind_and_initialize(opts),
            Err(DaemonError::SocketAlreadyInUse { .. })
        ));

        // 2. Sending `Request` before `Hello` disconnects the violating client immediately.
        let mut bad_pre_hello = BlockingTestClient::connect_unix(&sock_path)?;
        bad_pre_hello.send_frame(&ClientFrame::Control(ClientControl::Request {
            id: RequestId::new(1),
            op: RequestOp::GetSnapshot,
        }))?;
        assert_eq!(bad_pre_hello.read_frame()?, None);

        // 3. Mismatched `protocol_version` disconnects immediately.
        let mut bad_ver = BlockingTestClient::connect_unix(&sock_path)?;
        bad_ver.send_frame(&ClientFrame::Control(ClientControl::Hello {
            protocol_version: 99,
            auth_token: None,
        }))?;
        assert_eq!(bad_ver.read_frame()?, None);

        // 4. Legitimate client handshake, workspace creation, duplicate canonical-path rejection,
        //    and `WorkspaceHasOpenTabs` guard on `CloseWorkspace`.
        let mut client = BlockingTestClient::connect_unix(&sock_path)?;
        let (machine, boot) = client.handshake()?;
        assert_eq!(machine.as_str(), "test-host");
        assert_eq!(boot, "boot-sv1");

        let ResponseBody::Snapshot { seq, snapshot } = client
            .request(RequestOp::GetSnapshot)?
            .expect("GetSnapshot")
        else {
            panic!("expected Snapshot");
        };
        let mut replica = SequencedSnapshot::try_new(seq, snapshot)?;
        assert!(replica.snapshot().workspaces.is_empty());

        let ResponseBody::Workspace(ws) = client
            .request(RequestOp::CreateWorkspace {
                sub_path: HomeSubPath::try_new("projects/alpha")?,
            })?
            .expect("CreateWorkspace")
        else {
            panic!("expected Workspace");
        };

        // Symlink alias `~/alpha-link -> ~/projects/alpha` rejects duplicate canonical path!
        std::os::unix::fs::symlink(
            paths.home_dir.join("projects/alpha"),
            paths.home_dir.join("alpha-link"),
        )?;
        let dup_err = client
            .request(RequestOp::CreateWorkspace {
                sub_path: HomeSubPath::try_new("alpha-link")?,
            })?
            .expect_err("duplicate canonical workspace must fail");
        assert_eq!(dup_err.code, RpcErrorCode::WorkspaceAlreadyOpen);

        // Open a Terminal tab inside `ws` and verify `CloseWorkspace` is blocked with `open_tabs == Some(1)`.
        let ResponseBody::Tab(tab) = client
            .request(RequestOp::CreateTerminalTab {
                workspace_id: ws.workspace_id,
                cols: 80,
                rows: 24,
                pixel_w: 640,
                pixel_h: 384,
            })?
            .expect("CreateTerminalTab")
        else {
            panic!("expected Tab");
        };

        let close_ws_err = client
            .request(RequestOp::CloseWorkspace {
                workspace_id: ws.workspace_id,
            })?
            .expect_err("CloseWorkspace with open tab must fail");
        assert_eq!(close_ws_err.code, RpcErrorCode::WorkspaceHasOpenTabs);
        assert_eq!(close_ws_err.open_tabs, Some(1));

        // Close the Terminal tab, then close the workspace cleanly (`0` workspaces is a valid steady state).
        assert_eq!(
            client
                .request(RequestOp::CloseTerminalTab { tab_id: tab.tab_id })?
                .expect("CloseTerminalTab"),
            ResponseBody::Ack
        );
        assert!(!paths.holder_socket_path(tab.tab_id).exists());
        assert!(!paths.tab_scrollback_dir(tab.tab_id).exists());

        assert_eq!(
            client
                .request(RequestOp::CloseWorkspace {
                    workspace_id: ws.workspace_id,
                })?
                .expect("CloseWorkspace"),
            ResponseBody::Ack
        );

        for (ev_seq, ev) in client.events.drain(..) {
            replica.apply(ev_seq, &ev)?;
        }
        assert!(replica.snapshot().workspaces.is_empty());
        assert!(replica.snapshot().tabs.is_empty());

        daemon.stop()?;
        assert!(!sock_path.exists(), "clean shutdown unlinks atcd.sock");
        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn multi_client_streaming_flow_control_ringlog_spill_osc_titles_resize_and_detach()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = PathBuf::from(format!("/tmp/atc-sv2-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let paths = AtcdPaths::from_roots(root.join("h"), root.join("c"), root.join("s"));
        fs::create_dir_all(&paths.home_dir)?;

        let port = reserve_loopback_port()?;
        let mut opts = test_serve_options(paths.clone(), "boot-sv2", Some(port))?;
        opts.flow_window_bytes = 2_048;
        opts.max_subscription_live_buffer_bytes = 1_024;
        opts.max_segment_payload_len = 4_096;

        let daemon = RunningTestDaemon::start(opts)?;
        let sock_path = daemon
            .endpoints
            .unix_socket_path
            .clone()
            .expect("unix_socket_path");
        let tcp_addr = daemon.endpoints.tcp_local_addrs[0];

        let mut c1 = BlockingTestClient::connect_unix(&sock_path)?;
        c1.handshake()?;
        let ResponseBody::Snapshot {
            seq: s1,
            snapshot: snap1,
        } = c1.request(RequestOp::GetSnapshot)?.expect("c1 snapshot")
        else {
            panic!("expected Snapshot");
        };
        let mut rep1 = SequencedSnapshot::try_new(s1, snap1)?;

        let mut c2 = BlockingTestClient::connect_tcp(tcp_addr)?;
        c2.handshake()?;
        let ResponseBody::Snapshot {
            seq: s2,
            snapshot: snap2,
        } = c2.request(RequestOp::GetSnapshot)?.expect("c2 snapshot")
        else {
            panic!("expected Snapshot");
        };
        let mut rep2 = SequencedSnapshot::try_new(s2, snap2)?;

        let ResponseBody::Workspace(ws) = c1
            .request(RequestOp::CreateWorkspace {
                sub_path: HomeSubPath::try_new("repo")?,
            })?
            .expect("CreateWorkspace")
        else {
            panic!("expected Workspace");
        };

        let ResponseBody::Tab(tab) = c1
            .request(RequestOp::CreateTerminalTab {
                workspace_id: ws.workspace_id,
                cols: 90,
                rows: 30,
                pixel_w: 720,
                pixel_h: 480,
            })?
            .expect("CreateTerminalTab")
        else {
            panic!("expected Tab");
        };
        let tab_id = tab.tab_id;

        c2.auto_ack = false;
        let ResponseBody::TerminalAttached { .. } = c2
            .request(RequestOp::AttachTerminalTab { tab_id })?
            .expect("c2 AttachTerminalTab")
        else {
            panic!("expected TerminalAttached");
        };

        c1.send_input(
            tab_id,
            b"stty -echo\nprintf '\\033]2;build-green\\007'\ni=0; while [ $i -lt 120 ]; do printf 'LINE_%04d_ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789\\n' \"$i\"; i=$((i+1)); done; k=FLOOD; printf '\\n%s_DONE\\n' \"$k\"\n",
        )?;

        let deadline = Instant::now() + Duration::from_secs(6);
        c1.pump_until(deadline, |cl| {
            cl.outputs
                .get(&tab_id)
                .is_some_and(|b| b.windows(10).any(|w| w == b"FLOOD_DONE"))
                && cl.events.iter().any(|(_, ev)| {
                    matches!(ev, DaemonEvent::TabUpserted { tab } if tab.title == "build-green")
                })
        })?;

        let ResponseBody::Snapshot {
            snapshot: paused_snap,
            ..
        } = c2
            .request(RequestOp::GetSnapshot)?
            .expect("c2 GetSnapshot while 0x02 paused")
        else {
            panic!("expected Snapshot");
        };
        assert_eq!(paused_snap.tabs[0].title, "build-green");
        let c2_paused_len = c2.outputs.get(&tab_id).map_or(0, Vec::len);
        assert!(
            c2_paused_len <= 2_048,
            "expected paused client 0x02 bytes ({c2_paused_len}) <= 2,048 flow window"
        );

        c2.auto_ack = true;
        c2.ack_latest(tab_id)?;
        c2.pump_until(deadline, |cl| {
            cl.outputs
                .get(&tab_id)
                .is_some_and(|b| b.windows(10).any(|w| w == b"FLOOD_DONE"))
        })?;

        let c2_out = String::from_utf8_lossy(&c2.outputs[&tab_id]);
        for idx in [0, 1, 59, 60, 118, 119] {
            let expected_line = format!("LINE_{idx:04}_ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789");
            assert!(
                c2_out.contains(&expected_line),
                "missing {expected_line} after RingLog spill recovery"
            );
        }

        assert_eq!(
            c2.request(RequestOp::ResizeTerminalTab {
                tab_id,
                cols: 132,
                rows: 43,
                pixel_w: 1056,
                pixel_h: 688,
            })?
            .expect("ResizeTerminalTab"),
            ResponseBody::Ack
        );
        c1.send_input(
            tab_id,
            b"sz=$(stty size); printf '\\nSZ=%s:END\\n' \"$sz\"\n",
        )?;
        c1.pump_until(deadline, |cl| {
            cl.outputs
                .get(&tab_id)
                .is_some_and(|b| b.windows(13).any(|w| w == b"SZ=43 132:END"))
        })?;

        assert_eq!(
            c2.request(RequestOp::DetachTerminalTab { tab_id })?
                .expect("DetachTerminalTab"),
            ResponseBody::Ack
        );
        let c2_len_after_detach = c2.outputs.get(&tab_id).map_or(0, Vec::len);
        c1.send_input(tab_id, b"k=AFTER_DETACH; printf '\\n%s_OK\\n' \"$k\"\n")?;
        c1.pump_until(deadline, |cl| {
            cl.outputs
                .get(&tab_id)
                .is_some_and(|b| b.windows(15).any(|w| w == b"AFTER_DETACH_OK"))
        })?;
        let _ = c2
            .request(RequestOp::GetSnapshot)?
            .expect("c2 ping after detach");
        assert_eq!(
            c2.outputs.get(&tab_id).map_or(0, Vec::len),
            c2_len_after_detach,
            "detached client must receive zero new 0x02 terminal frames"
        );

        assert_eq!(
            c1.request(RequestOp::CloseTerminalTab { tab_id })?
                .expect("CloseTerminalTab"),
            ResponseBody::Ack
        );
        let _ = c2.request(RequestOp::GetSnapshot)?.expect("c2 final sync");

        for (ev_seq, ev) in c1.events.drain(..) {
            rep1.apply(ev_seq, &ev)?;
        }
        for (ev_seq, ev) in c2.events.drain(..) {
            rep2.apply(ev_seq, &ev)?;
        }
        assert_eq!(rep1, rep2);

        daemon.stop()?;
        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn same_boot_restart_reattaches_surviving_shells_prunes_dead_holders_and_reboot_restores_empty_workspaces()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = PathBuf::from(format!("/tmp/atc-sv3-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let paths = AtcdPaths::from_roots(root.join("h"), root.join("c"), root.join("s"));
        fs::create_dir_all(&paths.home_dir)?;

        let fixed_port = reserve_loopback_port()?;

        // --- Phase A: Initial boot (`boot-a`) ---
        let opts_a1 = test_serve_options(paths.clone(), "boot-a", Some(fixed_port))?;
        let daemon_a1 = RunningTestDaemon::start(opts_a1)?;
        assert_eq!(daemon_a1.report.transition, BootTransition::NewBoot {
            reason: NewBootReason::InitialBootRecord
        });
        let sock_path = daemon_a1
            .endpoints
            .unix_socket_path
            .clone()
            .expect("unix_socket_path");

        let mut c1 = BlockingTestClient::connect_unix(&sock_path)?;
        c1.handshake()?;

        let ResponseBody::Workspace(ws1) = c1
            .request(RequestOp::CreateWorkspace {
                sub_path: HomeSubPath::try_new("ws-one")?,
            })?
            .expect("ws1")
        else {
            panic!("expected Workspace");
        };
        let ResponseBody::Workspace(ws2) = c1
            .request(RequestOp::CreateWorkspace {
                sub_path: HomeSubPath::try_new("ws-two")?,
            })?
            .expect("ws2")
        else {
            panic!("expected Workspace");
        };

        let ResponseBody::Tab(surviving_tab) = c1
            .request(RequestOp::CreateTerminalTab {
                workspace_id: ws1.workspace_id,
                cols: 100,
                rows: 30,
                pixel_w: 800,
                pixel_h: 480,
            })?
            .expect("surviving_tab")
        else {
            panic!("expected Tab");
        };
        let ResponseBody::Tab(doomed_tab) = c1
            .request(RequestOp::CreateTerminalTab {
                workspace_id: ws2.workspace_id,
                cols: 80,
                rows: 24,
                pixel_w: 640,
                pixel_h: 384,
            })?
            .expect("doomed_tab")
        else {
            panic!("expected Tab");
        };

        c1.send_input(
            surviving_tab.tab_id,
            b"stty -echo\nk=PID1; printf '\\n%s=%s:END\\n' \"$k\" \"$$\"\n(while [ ! -f .daemon-stopped ]; do sleep 0.02; done; printf '\\033]2;while-offline\\007\\033[6n\\033[c\\033]10;?\\007\\nOFFLINE_OK_%s:END\\n' \"$$\" && touch .offline-done) &\n",
        )?;

        let deadline = Instant::now() + Duration::from_secs(5);
        c1.pump_until(deadline, |cl| {
            cl.outputs.get(&surviving_tab.tab_id).is_some_and(|b| {
                let s = String::from_utf8_lossy(b);
                extract_marker_value(&s, "PID1=", ":END").is_some()
            })
        })?;
        let pid_before = extract_marker_value(
            &String::from_utf8_lossy(&c1.outputs[&surviving_tab.tab_id]),
            "PID1=",
            ":END",
        )
        .expect("PID1 marker")
        .to_owned();

        let (_, doomed_hello) = PtyHolderClient::connect(
            &paths.holder_socket_path(doomed_tab.tab_id),
            Some(Duration::from_secs(1)),
        )?;
        let doomed_holder_pid = Pid::from_raw(doomed_hello.holder_pid);

        drop(c1);
        daemon_a1.stop()?;

        let _ = kill(doomed_holder_pid, Signal::SIGKILL);
        let _ = nix::sys::wait::waitpid(
            doomed_holder_pid,
            Some(nix::sys::wait::WaitPidFlag::WEXITED),
        );
        fs::write(paths.home_dir.join("ws-one/.daemon-stopped"), b"1")?;
        wait_for_file(
            &paths.home_dir.join("ws-one/.offline-done"),
            Duration::from_secs(4),
        )?;
        std::thread::sleep(Duration::from_millis(60));

        // --- Phase B: Same-boot `atcd serve` restart (`boot-a`) ---
        let opts_a2 = test_serve_options(paths.clone(), "boot-a", Some(fixed_port))?;
        let daemon_a2 = RunningTestDaemon::start(opts_a2)?;
        assert_eq!(daemon_a2.report.transition, BootTransition::SameBoot);
        let tcp_addr = daemon_a2.endpoints.tcp_local_addrs[0];
        assert_eq!(tcp_addr.port(), fixed_port);

        let mut c2 = BlockingTestClient::connect_tcp(tcp_addr)?;
        let (_, boot_after_restart) = c2.handshake()?;
        assert_eq!(boot_after_restart, "boot-a");

        let ResponseBody::Snapshot {
            snapshot: snap_restarted,
            ..
        } = c2
            .request(RequestOp::GetSnapshot)?
            .expect("GetSnapshot after restart")
        else {
            panic!("expected Snapshot");
        };
        assert_eq!(snap_restarted.workspaces.len(), 2);
        assert_eq!(snap_restarted.tabs.len(), 1);
        assert_eq!(snap_restarted.tabs[0].tab_id, surviving_tab.tab_id);
        assert_eq!(snap_restarted.tabs[0].title, "while-offline");

        let ResponseBody::TerminalAttached { ring_offset } = c2
            .request(RequestOp::AttachTerminalTab {
                tab_id: surviving_tab.tab_id,
            })?
            .expect("AttachTerminalTab after restart")
        else {
            panic!("expected TerminalAttached");
        };
        assert!(ring_offset > 0);

        c2.send_input(
            surviving_tab.tab_id,
            b"k=PID2; printf '\\n%s=%s:END\\n' \"$k\" \"$$\"\n",
        )?;
        let deadline2 = Instant::now() + Duration::from_secs(5);
        c2.pump_until(deadline2, |cl| {
            cl.outputs.get(&surviving_tab.tab_id).is_some_and(|b| {
                let s = String::from_utf8_lossy(b);
                extract_marker_value(&s, "PID2=", ":END").is_some()
            })
        })?;

        let replayed_and_live = &c2.outputs[&surviving_tab.tab_id];
        let text = String::from_utf8_lossy(replayed_and_live);
        assert!(
            text.contains(&format!("OFFLINE_OK_{pid_before}:END")),
            "expected scrollback emitted while daemon was offline, got: {text}"
        );
        assert!(!replayed_and_live.windows(4).any(|w| w == b"\x1b[6n"));
        assert!(!replayed_and_live.windows(3).any(|w| w == b"\x1b[c"));
        assert!(!replayed_and_live.windows(7).any(|w| w == b"\x1b]10;?\x07"));

        let pid_after = extract_marker_value(&text, "PID2=", ":END").expect("PID2 marker");
        assert_eq!(
            pid_before, pid_after,
            "active shell process PID must survive same-boot atcd serve restart uninterrupted"
        );

        let (_, surviving_hello) = PtyHolderClient::connect(
            &paths.holder_socket_path(surviving_tab.tab_id),
            Some(Duration::from_secs(1)),
        )?;
        drop(c2);
        daemon_a2.stop()?;

        // --- Phase C: Simulated OS reboot (`boot-b` != `boot-a`) ---
        if let Ok((mut hclient, _)) = PtyHolderClient::connect(
            &paths.holder_socket_path(surviving_tab.tab_id),
            Some(Duration::from_millis(500)),
        ) {
            let _ = hclient.send_shutdown();
        }
        wait_pid_exit_before_deadline(
            Pid::from_raw(surviving_hello.holder_pid),
            Instant::now() + Duration::from_secs(3),
        );
        fs::write(paths.holders_dir.join("stale-prior-boot.sock"), b"stale")?;
        assert!(paths.tab_scrollback_dir(surviving_tab.tab_id).exists());

        let opts_b = test_serve_options(paths.clone(), "boot-b", Some(fixed_port))?;
        let daemon_b = RunningTestDaemon::start(opts_b)?;
        assert_eq!(daemon_b.report.transition, BootTransition::NewBoot {
            reason: NewBootReason::RebootDetected
        });
        assert_eq!(daemon_b.report.restored_workspaces, 2);
        assert_eq!(daemon_b.report.purged_tab_rows, 1);

        let mut c3 = BlockingTestClient::connect_unix(&sock_path)?;
        let (_, boot_b_str) = c3.handshake()?;
        assert_eq!(boot_b_str, "boot-b");

        let ResponseBody::Snapshot {
            seq: seq_b,
            snapshot: snap_b,
        } = c3
            .request(RequestOp::GetSnapshot)?
            .expect("GetSnapshot after reboot")
        else {
            panic!("expected Snapshot");
        };
        assert_eq!(seq_b, atc_protocol::SeqNo::ZERO);
        assert_eq!(snap_b.workspaces.len(), 2);
        assert!(
            snap_b
                .workspaces
                .iter()
                .any(|w| w.workspace_id == ws1.workspace_id
                    && w.created_at_utc == ws1.created_at_utc)
        );
        assert!(
            snap_b
                .workspaces
                .iter()
                .any(|w| w.workspace_id == ws2.workspace_id
                    && w.created_at_utc == ws2.created_at_utc)
        );
        assert!(
            snap_b.tabs.is_empty(),
            "OS reboot must restore persisted workspaces with 0 open tabs"
        );
        assert_eq!(fs::read_dir(&paths.holders_dir)?.count(), 0);
        assert_eq!(fs::read_dir(&paths.scrollback_dir)?.count(), 0);

        drop(c3);
        daemon_b.stop()?;
        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn multi_frame_paste_into_temporarily_paused_shell_applies_backpressure_without_losing_bytes()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = PathBuf::from(format!("/tmp/atc-sv4-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let paths = AtcdPaths::from_roots(root.join("h"), root.join("c"), root.join("s"));
        fs::create_dir_all(&paths.home_dir)?;

        let mut opts = test_serve_options(paths.clone(), "boot-sv4", None)?;
        // Set soft backpressure watermark to 16 KiB so sending ten 8-KiB frames (80 KiB total)
        // crosses the watermark repeatedly while the shell sleeps before reading stdin!
        opts.tab_input_soft_backpressure_bytes = 16 * 1_024;

        let daemon = RunningTestDaemon::start(opts)?;
        let sock_path = daemon
            .endpoints
            .unix_socket_path
            .clone()
            .expect("unix_socket_path");

        let mut client = BlockingTestClient::connect_unix(&sock_path)?;
        client.handshake()?;
        let ResponseBody::Workspace(ws) = client
            .request(RequestOp::CreateWorkspace {
                sub_path: HomeSubPath::try_new("paste-ws")?,
            })?
            .expect("CreateWorkspace")
        else {
            panic!("expected Workspace");
        };
        let ResponseBody::Tab(tab) = client
            .request(RequestOp::CreateTerminalTab {
                workspace_id: ws.workspace_id,
                cols: 80,
                rows: 24,
                pixel_w: 640,
                pixel_h: 384,
            })?
            .expect("CreateTerminalTab")
        else {
            panic!("expected Tab");
        };
        let tab_id = tab.tab_id;

        // Configure raw non-canonical mode (`stty -icanon -echo min 1 time 0`) so XNU `MAX_CANON`
        // never drops long lines, then wait on `.start-read` before consuming exactly 81,920 bytes!
        client.send_input(
            tab_id,
            b"stty -icanon -echo min 1 time 0\nk=READY; printf '\\n%s_RAW:END\\n' \"$k\"\nwhile [ ! -f .start-read ]; do sleep 0.02; done; got=$(head -c 81920 | cksum); k=CK; printf '\\n%s=%s:END\\n' \"$k\" \"$got\"\n",
        )?;
        let deadline = Instant::now() + Duration::from_secs(6);
        client.pump_until(deadline, |cl| {
            cl.outputs
                .get(&tab_id)
                .is_some_and(|b| b.windows(13).any(|w| w == b"READY_RAW:END"))
        })?;

        // Build 10 distinct 8,192-byte frames (81,920 bytes total >> 16 KiB watermark) and
        // send them back-to-back while the shell is not yet reading!
        let mut full_payload = Vec::with_capacity(81_920);
        for frame_idx in 0..10_u8 {
            let chunk = vec![b'A' + frame_idx; 8_192];
            client.send_input(tab_id, &chunk)?;
            full_payload.extend_from_slice(&chunk);
        }
        let expected_crc = posix_cksum_crc32(&full_payload);

        // Release the shell reader and verify all 81,920 bytes arrive intact with exact CRC-32!
        fs::write(paths.home_dir.join("paste-ws/.start-read"), b"1")?;
        client.pump_until(deadline, |cl| {
            cl.outputs.get(&tab_id).is_some_and(|b| {
                let s = String::from_utf8_lossy(b);
                extract_marker_value(&s, "CK=", ":END").is_some()
            })
        })?;

        let out_str = String::from_utf8_lossy(&client.outputs[&tab_id]);
        let ck_val = extract_marker_value(&out_str, "CK=", ":END").expect("CK marker");
        let fields: Vec<&str> = ck_val.split_whitespace().collect();
        assert_eq!(fields.len(), 2, "unexpected cksum output: {ck_val}");
        assert_eq!(fields[0].parse::<u32>()?, expected_crc);
        assert_eq!(fields[1].parse::<usize>()?, full_payload.len());

        let _ = client.request(RequestOp::CloseTerminalTab { tab_id })?;
        daemon.stop()?;
        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn slow_list_harnesses_and_sighup_ignoring_tab_close_never_freeze_other_clients()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = PathBuf::from(format!("/tmp/atc-sv5-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let paths = AtcdPaths::from_roots(root.join("h"), root.join("c"), root.join("s"));
        fs::create_dir_all(&paths.home_dir)?;

        let slow_agy = root.join("slow-agy");
        fs::write(
            &slow_agy,
            "#!/bin/sh\nsleep 0.35\nprintf 'agy 1.0.0-slow\\n'\n",
        )?;
        fs::set_permissions(&slow_agy, fs::Permissions::from_mode(0o755))?;

        let mut opts = test_serve_options(paths.clone(), "boot-sv5", None)?;
        opts.config.harnesses.agy = Some(slow_agy.to_string_lossy().into_owned());
        opts.shutdown_grace_ms = 400;

        let daemon = RunningTestDaemon::start(opts)?;
        let sock_path = daemon
            .endpoints
            .unix_socket_path
            .clone()
            .expect("unix_socket_path");

        let mut setup_client = BlockingTestClient::connect_unix(&sock_path)?;
        setup_client.handshake()?;
        let ResponseBody::Workspace(ws) = setup_client
            .request(RequestOp::CreateWorkspace {
                sub_path: HomeSubPath::try_new("conc-ws")?,
            })?
            .expect("CreateWorkspace")
        else {
            panic!("expected Workspace");
        };
        let ResponseBody::Tab(stubborn_tab) = setup_client
            .request(RequestOp::CreateTerminalTab {
                workspace_id: ws.workspace_id,
                cols: 80,
                rows: 24,
                pixel_w: 640,
                pixel_h: 384,
            })?
            .expect("CreateTerminalTab")
        else {
            panic!("expected Tab");
        };

        // Trap SIGHUP inside `stubborn_tab` so `CloseTerminalTab` takes the full 400-ms grace timeout!
        setup_client.send_input(
            stubborn_tab.tab_id,
            b"stty -echo\ntrap '' HUP\nk=TRAPPED; printf '\\n%s_OK:END\\n' \"$k\"\nsleep 30\n",
        )?;
        setup_client.pump_until(Instant::now() + Duration::from_secs(5), |cl| {
            cl.outputs
                .get(&stubborn_tab.tab_id)
                .is_some_and(|b| b.windows(14).any(|w| w == b"TRAPPED_OK:END"))
        })?;

        let sock_slow_1 = sock_path.clone();
        let slow_harnesses_thread = std::thread::spawn(move || -> Result<(), String> {
            let mut cl =
                BlockingTestClient::connect_unix(&sock_slow_1).map_err(|e| e.to_string())?;
            cl.handshake().map_err(|e| e.to_string())?;
            let res = cl
                .request(RequestOp::ListHarnesses)
                .map_err(|e| e.to_string())?
                .map_err(|e| e.message)?;
            assert!(matches!(res, ResponseBody::Harnesses { .. }));
            Ok(())
        });

        let sock_slow_2 = sock_path.clone();
        let close_tab_id = stubborn_tab.tab_id;
        let slow_close_thread = std::thread::spawn(move || -> Result<(), String> {
            let mut cl =
                BlockingTestClient::connect_unix(&sock_slow_2).map_err(|e| e.to_string())?;
            cl.handshake().map_err(|e| e.to_string())?;
            let res = cl
                .request(RequestOp::CloseTerminalTab {
                    tab_id: close_tab_id,
                })
                .map_err(|e| e.to_string())?
                .map_err(|e| e.message)?;
            assert_eq!(res, ResponseBody::Ack);
            Ok(())
        });

        // Give both slow requests 40 ms to enter their 350..400 ms background waits, then verify
        // a fast sibling client completes `GetSnapshot` in well under 120 ms!
        std::thread::sleep(Duration::from_millis(40));
        let fast_start = Instant::now();
        let _ = setup_client
            .request(RequestOp::GetSnapshot)?
            .expect("fast GetSnapshot during slow concurrent requests");
        let fast_elapsed = fast_start.elapsed();
        assert!(
            fast_elapsed < Duration::from_millis(150),
            "expected fast GetSnapshot (< 150 ms) while slow worker tasks ran, took {fast_elapsed:?}"
        );

        slow_harnesses_thread
            .join()
            .expect("harnesses thread")
            .expect("ListHarnesses ok");
        slow_close_thread
            .join()
            .expect("close thread")
            .expect("CloseTerminalTab ok");

        daemon.stop()?;
        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn paused_live_holder_survives_same_boot_startup_timeout_and_auto_reattaches_upon_sigcont()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = PathBuf::from(format!("/tmp/atc-sv6-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let paths = AtcdPaths::from_roots(root.join("h"), root.join("c"), root.join("s"));
        fs::create_dir_all(&paths.home_dir)?;

        let mut opts1 = test_serve_options(paths.clone(), "boot-sv6", None)?;
        opts1.startup_holder_connect_timeout = Duration::from_millis(80);
        let daemon1 = RunningTestDaemon::start(opts1.clone())?;
        let sock_path = daemon1
            .endpoints
            .unix_socket_path
            .clone()
            .expect("unix_socket_path");

        let mut c1 = BlockingTestClient::connect_unix(&sock_path)?;
        c1.handshake()?;
        let ResponseBody::Workspace(ws) = c1
            .request(RequestOp::CreateWorkspace {
                sub_path: HomeSubPath::try_new("paused-ws")?,
            })?
            .expect("CreateWorkspace")
        else {
            panic!("expected Workspace");
        };
        let ResponseBody::Tab(tab) = c1
            .request(RequestOp::CreateTerminalTab {
                workspace_id: ws.workspace_id,
                cols: 80,
                rows: 24,
                pixel_w: 640,
                pixel_h: 384,
            })?
            .expect("CreateTerminalTab")
        else {
            panic!("expected Tab");
        };
        let tab_id = tab.tab_id;

        c1.send_input(
            tab_id,
            b"stty -echo\nk=BEFORE_STOP; printf '\\n%s_OK:END\\n' \"$k\"\n",
        )?;
        c1.pump_until(Instant::now() + Duration::from_secs(5), |cl| {
            cl.outputs
                .get(&tab_id)
                .is_some_and(|b| b.windows(18).any(|w| w == b"BEFORE_STOP_OK:END"))
        })?;

        let holder_sock = paths.holder_socket_path(tab_id);
        let (_, hello) = PtyHolderClient::connect(&holder_sock, Some(Duration::from_secs(1)))?;
        let holder_pid = Pid::from_raw(hello.holder_pid);

        drop(c1);
        daemon1.stop()?;

        // Freeze `pty-holder` with SIGSTOP so `HolderHello` times out (80 ms) on same-boot restart!
        kill(holder_pid, Signal::SIGSTOP)?;
        wait_for_process_stopped(holder_pid);

        let daemon2 = RunningTestDaemon::start(opts1)?;
        let mut c2 = BlockingTestClient::connect_unix(&sock_path)?;
        c2.handshake()?;

        // The paused live tab MUST NOT be pruned or have its socket/scrollback deleted!
        let ResponseBody::Snapshot { snapshot, .. } = c2
            .request(RequestOp::GetSnapshot)?
            .expect("GetSnapshot while holder SIGSTOPped")
        else {
            panic!("expected Snapshot");
        };
        assert_eq!(
            snapshot.tabs.len(),
            1,
            "live SIGSTOPped holder must be retained across same-boot startup timeout"
        );
        assert!(holder_sock.exists());
        assert!(paths.tab_scrollback_dir(tab_id).exists());

        // Attach while holder is still paused (replaying `BEFORE_STOP_OK:END` from RingLog on disk)
        // and queue a command that executes automatically once `pty-holder` receives SIGCONT!
        let _ = c2
            .request(RequestOp::AttachTerminalTab { tab_id })?
            .expect("AttachTerminalTab while holder paused");
        c2.send_input(tab_id, b"k=AFTER_CONT; printf '\\n%s_OK:END\\n' \"$k\"\n")?;

        kill(holder_pid, Signal::SIGCONT)?;
        c2.pump_until(Instant::now() + Duration::from_secs(5), |cl| {
            cl.outputs.get(&tab_id).is_some_and(|b| {
                b.windows(18).any(|w| w == b"BEFORE_STOP_OK:END")
                    && b.windows(17).any(|w| w == b"AFTER_CONT_OK:END")
            })
        })?;

        let _ = c2.request(RequestOp::CloseTerminalTab { tab_id })?;
        daemon2.stop()?;
        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn failed_close_under_saturated_worker_pool_keeps_terminal_live_and_closable_later()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = PathBuf::from(format!("/tmp/atc-sv7-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let paths = AtcdPaths::from_roots(root.join("h"), root.join("c"), root.join("s"));
        fs::create_dir_all(&paths.home_dir)?;

        let worker_started_file = root.join("worker-started");
        let gate_file = root.join("release-harnesses");
        let gated_agy = root.join("gated-agy");
        fs::write(
            &gated_agy,
            format!(
                "#!/bin/sh\n: > '{}'\nwhile [ ! -f '{}' ]; do sleep 0.02; done\nprintf 'agy 1.2.3\\n'\n",
                worker_started_file.display(),
                gate_file.display()
            ),
        )?;
        fs::set_permissions(&gated_agy, fs::Permissions::from_mode(0o755))?;

        let mut opts = test_serve_options(paths.clone(), "boot-sv7", None)?;
        opts.config.harnesses.agy = Some(gated_agy.to_string_lossy().into_owned());
        opts.config.harnesses.opencode = None;
        // Ensure the active `ListHarnesses` worker holds its slot for the full 10-second gate window
        // rather than expiring after the 500-ms production default on a loaded CI runner.
        opts.version_probe_timeout = Duration::from_secs(10);
        opts.worker_threads = 1;
        opts.max_queued_worker_tasks = 1;

        let daemon = RunningTestDaemon::start(opts)?;
        let sock_path = daemon
            .endpoints
            .unix_socket_path
            .clone()
            .expect("unix_socket_path");

        let mut c_main = BlockingTestClient::connect_unix(&sock_path)?;
        c_main.handshake()?;
        let ResponseBody::Workspace(ws) = c_main
            .request(RequestOp::CreateWorkspace {
                sub_path: HomeSubPath::try_new("sat-ws")?,
            })?
            .expect("CreateWorkspace")
        else {
            panic!("expected Workspace");
        };
        let ResponseBody::Tab(tab) = c_main
            .request(RequestOp::CreateTerminalTab {
                workspace_id: ws.workspace_id,
                cols: 80,
                rows: 24,
                pixel_w: 640,
                pixel_h: 384,
            })?
            .expect("CreateTerminalTab")
        else {
            panic!("expected Tab");
        };
        let tab_id = tab.tab_id;

        // 1. Deterministically occupy the 1 running worker thread and wait until `gated-agy` executes.
        let mut c_running = BlockingTestClient::connect_unix(&sock_path)?;
        c_running.handshake()?;
        c_running.send_frame(&ClientFrame::Control(ClientControl::Request {
            id: RequestId::new(101),
            op: RequestOp::ListHarnesses,
        }))?;
        wait_for_file(&worker_started_file, Duration::from_secs(5))?;

        // 2. Deterministically occupy the 1 queued task slot by pipelining `ListHarnesses` ahead
        //    of a synchronous `GetSnapshot` barrier on the same ordered socket `c_queued`.
        let mut c_queued = BlockingTestClient::connect_unix(&sock_path)?;
        c_queued.handshake()?;
        c_queued.send_frame(&ClientFrame::Control(ClientControl::Request {
            id: RequestId::new(102),
            op: RequestOp::ListHarnesses,
        }))?;
        let _ = c_queued
            .request(RequestOp::GetSnapshot)?
            .expect("GetSnapshot barrier confirming queued ListHarnesses submission");

        // Now `CloseTerminalTab` must be rejected with `IoError` WITHOUT disconnecting `tab_id`!
        let rejected = c_main
            .request(RequestOp::CloseTerminalTab { tab_id })?
            .expect_err("CloseTerminalTab must reject when 1-worker + 1-slot pool is saturated");
        assert_eq!(rejected.code, RpcErrorCode::IoError);

        // Verify `c_main` is STILL subscribed and `tab_id` STILL accepts live shell input & streams output!
        c_main.send_input(
            tab_id,
            b"stty -echo\nk=STILL_CONNECTED; printf '\\n%s_OK:END\\n' \"$k\"\n",
        )?;
        c_main.pump_until(Instant::now() + Duration::from_secs(5), |cl| {
            cl.outputs
                .get(&tab_id)
                .is_some_and(|b| b.windows(22).any(|w| w == b"STILL_CONNECTED_OK:END"))
        })?;

        // Release the two gated `ListHarnesses` calls and await both responses deterministically.
        fs::write(&gate_file, b"go")?;
        for (cl, expected_id) in [(&mut c_running, 101_u64), (&mut c_queued, 102_u64)] {
            loop {
                let frame = cl
                    .read_frame()?
                    .expect("expected ListHarnesses response frame");
                if let ServerFrame::Control(ServerControl::Response { id, result }) = frame
                    && id == RequestId::new(expected_id)
                {
                    assert!(matches!(result, Ok(ResponseBody::Harnesses { .. })));
                    break;
                }
            }
        }

        let closed = c_main
            .request(RequestOp::CloseTerminalTab { tab_id })?
            .expect("CloseTerminalTab after worker queue drains");
        assert_eq!(closed, ResponseBody::Ack);

        daemon.stop()?;
        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn half_closed_client_receives_async_list_harnesses_and_close_tab_responses()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = PathBuf::from(format!("/tmp/atc-sv8-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let paths = AtcdPaths::from_roots(root.join("h"), root.join("c"), root.join("s"));
        fs::create_dir_all(&paths.home_dir)?;

        let slow_agy = root.join("slow-halfclose-agy");
        fs::write(&slow_agy, "#!/bin/sh\nsleep 0.2\nprintf 'agy 9.9.9\\n'\n")?;
        fs::set_permissions(&slow_agy, fs::Permissions::from_mode(0o755))?;

        let mut opts = test_serve_options(paths.clone(), "boot-sv8", None)?;
        opts.config.harnesses.agy = Some(slow_agy.to_string_lossy().into_owned());
        opts.config.harnesses.opencode = None;
        opts.shutdown_grace_ms = 200;

        let daemon = RunningTestDaemon::start(opts)?;
        let sock_path = daemon
            .endpoints
            .unix_socket_path
            .clone()
            .expect("unix_socket_path");

        // 1. Pipeline `[Hello, Request(1, ListHarnesses)]` and immediately half-close our write side!
        let mut raw = UnixStream::connect(&sock_path)?;
        raw.set_read_timeout(Some(CLIENT_IO_TIMEOUT))?;
        raw.set_write_timeout(Some(CLIENT_IO_TIMEOUT))?;

        let mut pipelined = ClientFrame::Control(ClientControl::Hello {
            protocol_version: PROTOCOL_VERSION,
            auth_token: None,
        })
        .encode_to_vec()?;
        pipelined.extend_from_slice(
            &ClientFrame::Control(ClientControl::Request {
                id: RequestId::new(1),
                op: RequestOp::ListHarnesses,
            })
            .encode_to_vec()?,
        );
        raw.write_all(&pipelined)?;
        raw.shutdown(std::net::Shutdown::Write)?;

        let mut reply_bytes = Vec::new();
        raw.read_to_end(&mut reply_bytes)?;

        let mut dec = WireFrameDecoder::new();
        dec.extend_from_slice(&reply_bytes);
        let f1 = dec
            .decode_server_frame()?
            .expect("expected ServerControl::Hello before EOF");
        assert!(matches!(
            f1,
            ServerFrame::Control(ServerControl::Hello { .. })
        ));

        let f2 = dec
            .decode_server_frame()?
            .expect("expected off-thread ListHarnesses Response before half-close EOF");
        match f2 {
            ServerFrame::Control(ServerControl::Response {
                id,
                result: Ok(ResponseBody::Harnesses { harnesses }),
            }) => {
                assert_eq!(id, RequestId::new(1));
                assert_eq!(harnesses.len(), 2);
                assert_eq!(harnesses[0].version.as_deref(), Some("agy 9.9.9"));
                assert!(!harnesses[1].configured);
            },
            other => panic!("expected ListHarnesses response, got {other:?}"),
        }
        assert_eq!(dec.decode_server_frame()?, None);

        // 2. Create a terminal tab, then close it via a separate client that immediately half-closes!
        let mut setup = BlockingTestClient::connect_unix(&sock_path)?;
        setup.handshake()?;
        let ResponseBody::Workspace(ws) = setup
            .request(RequestOp::CreateWorkspace {
                sub_path: HomeSubPath::try_new("hc-ws")?,
            })?
            .expect("CreateWorkspace")
        else {
            panic!("expected Workspace");
        };
        let ResponseBody::Tab(tab) = setup
            .request(RequestOp::CreateTerminalTab {
                workspace_id: ws.workspace_id,
                cols: 80,
                rows: 24,
                pixel_w: 640,
                pixel_h: 384,
            })?
            .expect("CreateTerminalTab")
        else {
            panic!("expected Tab");
        };
        drop(setup);

        let mut raw_close = UnixStream::connect(&sock_path)?;
        raw_close.set_read_timeout(Some(CLIENT_IO_TIMEOUT))?;
        raw_close.set_write_timeout(Some(CLIENT_IO_TIMEOUT))?;

        let mut close_pipe = ClientFrame::Control(ClientControl::Hello {
            protocol_version: PROTOCOL_VERSION,
            auth_token: None,
        })
        .encode_to_vec()?;
        close_pipe.extend_from_slice(
            &ClientFrame::Control(ClientControl::Request {
                id: RequestId::new(2),
                op: RequestOp::CloseTerminalTab { tab_id: tab.tab_id },
            })
            .encode_to_vec()?,
        );
        raw_close.write_all(&close_pipe)?;
        raw_close.shutdown(std::net::Shutdown::Write)?;

        let mut close_reply_bytes = Vec::new();
        raw_close.read_to_end(&mut close_reply_bytes)?;

        let mut close_dec = WireFrameDecoder::new();
        close_dec.extend_from_slice(&close_reply_bytes);
        let mut saw_close_ack = false;
        while let Some(frame) = close_dec.decode_server_frame()? {
            if frame
                == ServerFrame::Control(ServerControl::Response {
                    id: RequestId::new(2),
                    result: Ok(ResponseBody::Ack),
                })
            {
                saw_close_ack = true;
            }
        }
        assert!(
            saw_close_ack,
            "half-closed client must receive off-thread CloseTerminalTab Ack before EOF"
        );

        daemon.stop()?;
        fs::remove_dir_all(&root)?;
        Ok(())
    }

    fn posix_cksum_crc32(data: &[u8]) -> u32 {
        fn byte_crc(val: u8) -> u32 {
            let mut c = u32::from(val) << 24;
            for _ in 0..8 {
                if (c & 0x8000_0000) != 0 {
                    c = (c << 1) ^ 0x04C1_1DB7;
                } else {
                    c <<= 1;
                }
            }
            c
        }

        let mut crc = 0_u32;
        for &b in data {
            let idx = ((crc >> 24) as u8) ^ b;
            crc = (crc << 8) ^ byte_crc(idx);
        }
        let mut n = data.len();
        while n > 0 {
            let b = (n & 0xFF) as u8;
            let idx = ((crc >> 24) as u8) ^ b;
            crc = (crc << 8) ^ byte_crc(idx);
            n >>= 8;
        }
        !crc
    }

    fn extract_marker_value<'a>(text: &'a str, prefix: &str, suffix: &str) -> Option<&'a str> {
        let start = text.find(prefix)? + prefix.len();
        let rest = &text[start..];
        let end = rest.find(suffix)?;
        Some(&rest[..end])
    }

    fn wait_for_file(path: &Path, timeout: Duration) -> Result<(), Box<dyn core::error::Error>> {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if path.exists() {
                return Ok(());
            }
            std::thread::sleep(Duration::from_millis(15));
        }
        Err(format!("timed out waiting for file '{}'", path.display()).into())
    }
}
