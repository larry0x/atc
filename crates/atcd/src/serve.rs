use {
    crate::{
        boot_id::{BootId, read_current_boot_id},
        client_conn::{ClientConnection, ClientTransport, HandshakePhase, set_cloexec},
        config::{AtcdConfig, load_atcd_config},
        error::DaemonError,
        harnesses::list_harness_availability,
        holder_ipc::NonblockingFramedConn,
        paths::AtcdPaths,
        pty_flow::{
            ClientInputFlow, HolderCommand, HolderEvent, HolderHello, TerminalWindowSize,
            decode_holder_event, encode_holder_command_parts,
        },
        pty_holder::{
            DEFAULT_SHUTDOWN_GRACE_TIMEOUT, HolderShellCommand, PtyHolderClient,
            PtyHolderLaunchSpec, SpawnedPtyHolder, spawn_pty_holder,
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
        ClientControl, ClientFrame, DaemonEvent, PROTOCOL_VERSION, RequestId, RequestOp,
        ResponseBody, RpcError, RpcErrorCode, SequencedSnapshot, ServerControl, TabDetails, TabId,
        WorkspaceId,
    },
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

const SERVE_POLL_TIMEOUT_MS: u16 = 50;
const MAX_ACCEPTS_PER_LISTENER_TURN: usize = 32;
const MAX_CLIENT_READ_CHUNKS_PER_TURN: usize = 16;
const MAX_CLIENT_FRAMES_PER_TURN: usize = 64;
const MAX_HOLDER_READ_CHUNKS_PER_TURN: usize = 32;
const MAX_HOLDER_OUT_BUF_BYTES: usize = 256 * 1_024;
const MAX_TAB_PENDING_INPUT_BYTES: usize = 16 * 1_048_576;
const PTY_INPUT_FRAME_CHUNK_LEN: usize = 4_096;
const HOLDER_CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const HOLDER_RECONNECT_TIMEOUT: Duration = Duration::from_millis(250);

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

    fn enqueue_pty_input(&mut self, bytes: &[u8]) {
        if bytes.is_empty() || self.input_flow.is_closed() || self.child_exit_code.is_some() {
            return;
        }
        let avail = MAX_TAB_PENDING_INPUT_BYTES.saturating_sub(self.pending_input.len());
        if avail > 0 {
            self.pending_input.extend(&bytes[..bytes.len().min(avail)]);
        }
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
    next_client_id: ClientId,
    clients: BTreeMap<ClientId, ClientConnection>,
    terminals: BTreeMap<TabId, LiveTerminalTab>,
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

        let (mut store, report) =
            match StateStore::open_and_reconcile(&options.paths, &options.boot_id) {
                Ok(res) => res,
                Err(err) => {
                    cleanup_unix_socket_identity(&bound_unix_socket_identity);
                    return Err(err);
                },
            };

        let mut terminals = BTreeMap::new();
        if report.transition == BootTransition::SameBoot
            && let Err(err) =
                reattach_or_prune_same_boot_tabs(&options.paths, &mut store, &mut terminals)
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
            next_client_id: 1,
            clients: BTreeMap::new(),
            terminals,
        };

        Ok((server, endpoints, shutdown_handle, report))
    }

    /// Runs the non-blocking `poll(2)` coordinator loop until shutdown is signaled via
    /// [`DaemonShutdownHandle::request_shutdown`].
    pub fn run(&mut self) -> Result<(), DaemonError> {
        let mut immediate_next_poll = false;

        while !self.shutdown_triggered {
            self.poll_once(immediate_next_poll)?;
            immediate_next_poll = false;

            if self.drain_shutdown_wakeup() {
                break;
            }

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

        Ok(())
    }

    fn poll_once(&self, immediate: bool) -> Result<(), DaemonError> {
        let cap = 2 + self.tcp_listeners.len() + self.terminals.len() + self.clients.len();
        let mut poll_fds = Vec::with_capacity(cap);

        poll_fds.push(PollFd::new(self.shutdown_rx.as_fd(), PollFlags::POLLIN));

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

        let timeout = if immediate {
            PollTimeout::ZERO
        } else {
            PollTimeout::from(SERVE_POLL_TIMEOUT_MS)
        };
        match poll(&mut poll_fds, timeout) {
            Ok(_) | Err(Errno::EINTR) => Ok(()),
            Err(source) => Err(DaemonError::Nix {
                context: "polling atcd serve descriptors",
                source,
            }),
        }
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
                    // Unauthorized UID or transient accept error: reject that single peer and continue.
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
                    // Non-Tailscale/non-loopback peer IP or transient error: drop single peer and continue.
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

        Ok(any_budget_exhausted)
    }

    fn pump_single_terminal_holder(
        &mut self,
        tab_id: TabId,
        any_budget_exhausted: &mut bool,
    ) -> Result<(), DaemonError> {
        let Some(pump) = self
            .terminals
            .get_mut(&tab_id)
            .map(|term| term.pump_io(MAX_HOLDER_READ_CHUNKS_PER_TURN))
        else {
            return Ok(());
        };

        if pump.budget_exhausted {
            *any_budget_exhausted = true;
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
            self.recover_or_prune_disconnected_holder(tab_id)?;
        }

        Ok(())
    }

    fn recover_or_prune_disconnected_holder(&mut self, tab_id: TabId) -> Result<(), DaemonError> {
        let holder_sock = self.paths().holder_socket_path(tab_id);
        if let Ok((new_client, new_hello)) =
            PtyHolderClient::connect(&holder_sock, Some(HOLDER_RECONNECT_TIMEOUT))
            && new_hello.tab_id == tab_id
        {
            let prev = self.terminals.remove(&tab_id);
            let (holder_pid, spawned_child, prev_pending_input) = match prev {
                Some(old) => (old.holder_pid, old.spawned_child, old.pending_input),
                None => (None, None, VecDeque::new()),
            };
            let (mut replacement, extra_titles) =
                LiveTerminalTab::from_connected(holder_pid, spawned_child, new_client, &new_hello)?;
            if !replacement.input_flow.is_closed() && replacement.child_exit_code.is_none() {
                replacement.pending_input = prev_pending_input;
            }
            let new_end = replacement.live_end_offset;
            self.terminals.insert(tab_id, replacement);

            for client in self.clients.values_mut() {
                client.notify_holder_reconnected(tab_id, new_end);
            }
            self.persist_and_broadcast_terminal_title(tab_id, &new_hello.current_title)?;
            for title in extra_titles {
                self.persist_and_broadcast_terminal_title(tab_id, &title)?;
            }
            return Ok(());
        }

        // Holder process exited externally (such as external SIGKILL): reap, clean disk artifacts,
        // delete SQLite row, detach subscriptions, and broadcast `TabRemoved`.
        if let Some(mut dead) = self.terminals.remove(&tab_id)
            && let Some(mut child) = dead.spawned_child.take()
        {
            let _ = child.try_wait();
        }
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
            let Some(batch) = self.clients.get_mut(&client_id).map(|client| {
                client.read_frames(MAX_CLIENT_READ_CHUNKS_PER_TURN, MAX_CLIENT_FRAMES_PER_TURN)
            }) else {
                continue;
            };
            if batch.budget_exhausted {
                any_budget_exhausted = true;
            }
            for frame in batch.frames {
                if !self.handle_client_frame(client_id, frame)? {
                    break;
                }
            }
        }

        Ok(any_budget_exhausted)
    }

    /// Processes one decoded [`ClientFrame`] from `client_id`.
    ///
    /// Returns `Ok(false)` if `client_id` committed a handshake/protocol violation and was poisoned.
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
                if let Some(term) = self.terminals.get_mut(&tab_id) {
                    term.enqueue_pty_input(&data);
                    term.flush_pending_pty_input();
                }
                Ok(true)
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

    fn handle_rpc_request(
        &mut self,
        client_id: ClientId,
        request_id: RequestId,
        op: RequestOp,
    ) -> Result<(), DaemonError> {
        let mut attach_after_response: Option<TabId> = None;

        let result: Result<ResponseBody, RpcError> = match op {
            RequestOp::GetSnapshot => Ok(ResponseBody::Snapshot {
                seq: self.sequenced_snapshot.seq(),
                snapshot: self.sequenced_snapshot.snapshot().clone(),
            }),

            RequestOp::CreateWorkspace { sub_path } => self.rpc_create_workspace(&sub_path),

            RequestOp::CloseWorkspace { workspace_id } => self.rpc_close_workspace(workspace_id),

            RequestOp::ListHarnesses => Ok(ResponseBody::Harnesses {
                harnesses: list_harness_availability(&self.options.config.harnesses),
            }),

            RequestOp::CreateTerminalTab {
                workspace_id,
                cols,
                rows,
                pixel_w,
                pixel_h,
            } => {
                let size = TerminalWindowSize {
                    cols,
                    rows,
                    pixel_w,
                    pixel_h,
                };
                match self.rpc_create_terminal_tab(workspace_id, size) {
                    Ok(tab) => {
                        attach_after_response = Some(tab.tab_id);
                        Ok(ResponseBody::Tab(tab))
                    },
                    Err(err) => Err(err),
                }
            },

            RequestOp::AttachTerminalTab { tab_id } => {
                self.rpc_attach_terminal_tab(client_id, tab_id)
            },

            RequestOp::DetachTerminalTab { tab_id } => {
                self.rpc_detach_terminal_tab(client_id, tab_id)
            },

            RequestOp::ResizeTerminalTab {
                tab_id,
                cols,
                rows,
                pixel_w,
                pixel_h,
            } => self.rpc_resize_terminal_tab(tab_id, TerminalWindowSize {
                cols,
                rows,
                pixel_w,
                pixel_h,
            }),

            RequestOp::CloseTerminalTab { tab_id } => self.rpc_close_terminal_tab(tab_id),

            // TODO(Phase 4): implement detached `acp-holder` lifecycle and ACP JSON-RPC operations.
            RequestOp::CreateAgentTab {
                workspace_id,
                harness,
            } => {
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
                }
            },

            RequestOp::GetAgentTabState { tab_id }
            | RequestOp::SendAgentPrompt { tab_id, .. }
            | RequestOp::CancelAgentTurn { tab_id }
            | RequestOp::CloseAgentTab { tab_id } => Err(RpcError::new(
                RpcErrorCode::NotFound,
                &format!("agent tab '{tab_id}' does not exist"),
            )),

            // TODO(Phase 3): implement workspace path completion, file tree, file read/write, and Git diff RPCs.
            RequestOp::MatchWorkspacePaths { .. } => Err(RpcError::new(
                RpcErrorCode::IoError,
                "MatchWorkspacePaths is not yet implemented (Phase 3)",
            )),

            RequestOp::ReadWorkspaceTree { workspace_id }
            | RequestOp::ReadFile { workspace_id, .. }
            | RequestOp::WriteFile { workspace_id, .. }
            | RequestOp::ReadGitChanges { workspace_id }
            | RequestOp::ReadGitDiff { workspace_id, .. } => {
                if !self.workspace_exists_in_snapshot(workspace_id) {
                    Err(RpcError::new(
                        RpcErrorCode::NotFound,
                        &format!("workspace '{workspace_id}' does not exist"),
                    ))
                } else {
                    Err(RpcError::new(
                        RpcErrorCode::IoError,
                        "workspace file and Git operations are not yet implemented (Phase 3)",
                    ))
                }
            },
        };

        if let Some(client) = self.clients.get_mut(&client_id) {
            client.enqueue_control(&ServerControl::Response {
                id: request_id,
                result,
            })?;
        }

        // Per Section 5.4.2, `CreateTerminalTab` attaches the requesting client stream after
        // `TabUpserted` and `Response::Tab` have been enqueued onto the control queue.
        if let Some(tab_id) = attach_after_response {
            let _ = self.attach_client_stream(client_id, tab_id);
        }

        Ok(())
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
        self.store
            .delete_workspace(workspace_id)
            .map_err(map_daemon_error_to_rpc)?;

        self.apply_and_broadcast_event(DaemonEvent::WorkspaceRemoved { workspace_id })
            .map_err(map_daemon_error_to_rpc)?;

        Ok(ResponseBody::Ack)
    }

    fn rpc_create_terminal_tab(
        &mut self,
        workspace_id: WorkspaceId,
        initial_size: TerminalWindowSize,
    ) -> Result<atc_protocol::TabRecord, RpcError> {
        let persisted_ws = self
            .store
            .get_workspace(workspace_id)
            .map_err(map_daemon_error_to_rpc)?
            .ok_or_else(|| {
                RpcError::new(
                    RpcErrorCode::NotFound,
                    &format!("workspace '{workspace_id}' does not exist"),
                )
            })?;

        let ws_meta = fs::metadata(persisted_ws.canonical_path.as_path()).map_err(|err| {
            if err.kind() == ErrorKind::NotFound {
                RpcError::new(
                    RpcErrorCode::NotFound,
                    &format!(
                        "workspace directory '{}' no longer exists on disk",
                        persisted_ws.record.sub_path.to_tilde_string()
                    ),
                )
            } else {
                map_fs_error(err, &persisted_ws.record.sub_path.to_tilde_string())
            }
        })?;
        if !ws_meta.is_dir() {
            return Err(RpcError::new(
                RpcErrorCode::NotADirectory,
                &format!(
                    "workspace path '{}' is not a directory",
                    persisted_ws.record.sub_path.to_tilde_string()
                ),
            ));
        }

        let tab_id = generate_tab_id();
        let holder_socket_path = self.options.paths.holder_socket_path(tab_id);
        let scrollback_dir = self.options.paths.tab_scrollback_dir(tab_id);

        let launch_spec = PtyHolderLaunchSpec {
            tab_id,
            workspace_dir: persisted_ws.canonical_path.as_path().to_path_buf(),
            holder_socket_path: holder_socket_path.clone(),
            scrollback_dir,
            initial_size,
            shell: self.options.default_shell.clone(),
            max_segment_payload_len: self.options.max_segment_payload_len,
            shutdown_grace_ms: self.options.shutdown_grace_ms,
        };

        let spawned = self
            .spawn_detached_pty_holder(&launch_spec)
            .map_err(map_daemon_error_to_rpc)?;

        let connect_result =
            PtyHolderClient::connect(&holder_socket_path, Some(HOLDER_CONNECT_TIMEOUT));
        let (holder_client, hello) = match connect_result {
            Ok(pair) => pair,
            Err(err) => {
                self.abort_unpersisted_spawned_holder(tab_id, spawned);
                return Err(map_daemon_error_to_rpc(err));
            },
        };

        let (live_term, mut initial_titles) = match LiveTerminalTab::from_connected(
            Some(spawned.holder_pid),
            Some(spawned.child),
            holder_client,
            &hello,
        ) {
            Ok(res) => res,
            Err(err) => {
                remove_holder_artifacts(&self.options.paths, tab_id);
                return Err(map_daemon_error_to_rpc(err));
            },
        };

        let initial_title = initial_titles
            .pop()
            .unwrap_or_else(|| hello.current_title.clone());
        let now = match current_utc_timestamp() {
            Ok(ts) => ts,
            Err(err) => {
                self.shutdown_and_cleanup_holder(tab_id, Some(live_term), Some(spawned.holder_pid));
                return Err(map_daemon_error_to_rpc(err));
            },
        };

        let persisted_tab = match self.store.insert_terminal_tab(
            tab_id,
            workspace_id,
            &initial_title,
            live_term.holder_pid,
            &now,
        ) {
            Ok(tab) => tab,
            Err(err) => {
                self.shutdown_and_cleanup_holder(tab_id, Some(live_term), Some(spawned.holder_pid));
                return Err(map_daemon_error_to_rpc(err));
            },
        };

        self.terminals.insert(tab_id, live_term);

        if let Err(err) = self.apply_and_broadcast_event(DaemonEvent::TabUpserted {
            tab: persisted_tab.record.clone(),
        }) {
            let removed = self.terminals.remove(&tab_id);
            self.shutdown_and_cleanup_holder(tab_id, removed, Some(spawned.holder_pid));
            let _ = self.store.delete_tab(tab_id);
            return Err(map_daemon_error_to_rpc(err));
        }

        Ok(persisted_tab.record)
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

        // Drain any immediately ready holder events first so `live_end_offset` and `child_exit_code`
        // reflect the latest emitted chunk before snapshotting `RingLog` up to `handoff_offset`.
        let mut ignored_budget = false;
        self.pump_single_terminal_holder(tab_id, &mut ignored_budget)
            .map_err(map_daemon_error_to_rpc)?;

        let Some(term) = self.terminals.get(&tab_id) else {
            return Err(RpcError::new(
                RpcErrorCode::NotFound,
                &format!("terminal tab '{tab_id}' closed before attachment"),
            ));
        };
        let handoff_offset = term.live_end_offset;
        let child_exited = term.child_exit_code.is_some();

        let scrollback_dir = self.options.paths.tab_scrollback_dir(tab_id);
        let retained = RingLog::read_retained_up_to(&scrollback_dir, Some(handoff_offset))
            .map_err(map_daemon_error_to_rpc)?;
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
        if let Some(term) = self.terminals.get_mut(&tab_id)
            && term.enqueue_resize(size).is_err()
        {
            self.recover_or_prune_disconnected_holder(tab_id)
                .map_err(map_daemon_error_to_rpc)?;
            if let Some(reconnected) = self.terminals.get_mut(&tab_id) {
                reconnected
                    .enqueue_resize(size)
                    .map_err(map_daemon_error_to_rpc)?;
            } else {
                return Err(RpcError::new(
                    RpcErrorCode::NotFound,
                    &format!("terminal tab '{tab_id}' is no longer running"),
                ));
            }
        }
        Ok(ResponseBody::Ack)
    }

    fn rpc_close_terminal_tab(&mut self, tab_id: TabId) -> Result<ResponseBody, RpcError> {
        let persisted = self
            .store
            .get_tab(tab_id)
            .map_err(map_daemon_error_to_rpc)?
            .ok_or_else(|| {
                RpcError::new(
                    RpcErrorCode::NotFound,
                    &format!("terminal tab '{tab_id}' does not exist"),
                )
            })?;
        if !matches!(persisted.record.details, TabDetails::Terminal) {
            return Err(RpcError::new(
                RpcErrorCode::NotFound,
                &format!("terminal tab '{tab_id}' does not exist"),
            ));
        }

        for client in self.clients.values_mut() {
            client.remove_subscription(tab_id);
        }
        let live_term = self.terminals.remove(&tab_id);
        self.shutdown_and_cleanup_holder(tab_id, live_term, persisted.holder_pid);

        self.store
            .delete_tab(tab_id)
            .map_err(map_daemon_error_to_rpc)?;
        self.apply_and_broadcast_event(DaemonEvent::TabRemoved { tab_id })
            .map_err(map_daemon_error_to_rpc)?;

        Ok(ResponseBody::Ack)
    }

    fn pump_all_terminal_inputs_and_client_writes(&mut self) -> bool {
        for term in self.terminals.values_mut() {
            term.flush_pending_pty_input();
        }

        let paths = &self.options.paths;
        let terminals = &self.terminals;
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
                        // Transient concurrent segment rotation: retry on the next turn.
                        Err(DaemonError::ScrollbackReadContention { .. }) => {},
                        // Permanent filesystem failure: clear spill state to avoid `POLLOUT` busy-looping.
                        Err(_) => {
                            sub.refill_from_retained(cap_end, cap_end, &[], cap_end);
                        },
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
        self.sequenced_snapshot
            .snapshot()
            .tabs
            .iter()
            .any(|tab| tab.tab_id == tab_id && matches!(tab.details, TabDetails::Terminal))
    }

    fn paths(&self) -> &AtcdPaths {
        &self.options.paths
    }

    fn spawn_detached_pty_holder(
        &self,
        spec: &PtyHolderLaunchSpec,
    ) -> Result<SpawnedPtyHolder, DaemonError> {
        match &self.options.holder_launch {
            HolderLaunchMode::Executable(exe) => spawn_pty_holder(exe, spec),
            #[cfg(test)]
            HolderLaunchMode::TestTrampoline => {
                crate::pty_holder::spawn_test_pty_holder_for_serve(spec)
            },
        }
    }

    fn abort_unpersisted_spawned_holder(&self, tab_id: TabId, mut spawned: SpawnedPtyHolder) {
        let holder_sock = self.options.paths.holder_socket_path(tab_id);
        if let Ok((mut client, _)) =
            PtyHolderClient::connect(&holder_sock, Some(Duration::from_millis(250)))
        {
            let _ = client.send_shutdown();
        }
        let _ = spawned.child.kill();
        let _ = spawned.child.wait();
        remove_holder_artifacts(&self.options.paths, tab_id);
    }

    fn shutdown_and_cleanup_holder(
        &self,
        tab_id: TabId,
        live_term: Option<LiveTerminalTab>,
        persisted_pid: Option<HolderPid>,
    ) {
        let deadline = Instant::now()
            + Duration::from_millis(self.options.shutdown_grace_ms)
            + Duration::from_secs(2);
        let holder_sock = self.options.paths.holder_socket_path(tab_id);

        let mut spawned_child: Option<Child> = None;
        let mut effective_pid = persisted_pid;
        let mut shutdown_sent = false;

        if let Some(mut live) = live_term {
            effective_pid = live.holder_pid.or(effective_pid);
            spawned_child = live.spawned_child.take();

            let (tag, payload) = encode_holder_command_parts(&HolderCommand::Shutdown);
            if !live.conn.is_write_broken()
                && live.conn.enqueue_frame(tag, &payload).unwrap_or(false)
            {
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

        remove_holder_artifacts(&self.options.paths, tab_id);
    }
}

impl Drop for DaemonServer {
    fn drop(&mut self) {
        cleanup_unix_socket_identity(&self.bound_unix_socket_identity);
    }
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
    while is_pid_alive(pid) {
        if Instant::now() >= deadline {
            let _ = kill(pid, Signal::SIGKILL);
            std::thread::sleep(Duration::from_millis(20));
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn is_pid_alive(pid: Pid) -> bool {
    match kill(pid, None) {
        Ok(()) | Err(Errno::EPERM) => true,
        Err(Errno::ESRCH) | Err(_) => false,
    }
}

fn reattach_or_prune_same_boot_tabs(
    paths: &AtcdPaths,
    store: &mut StateStore,
    terminals: &mut BTreeMap<TabId, LiveTerminalTab>,
) -> Result<(), DaemonError> {
    let persisted_tabs = store.list_tabs()?;
    for persisted in persisted_tabs {
        let tab_id = persisted.record.tab_id;
        match &persisted.record.details {
            TabDetails::Terminal => {
                let holder_sock = paths.holder_socket_path(tab_id);
                let connected =
                    connect_surviving_holder_with_retry(&holder_sock, persisted.holder_pid);

                match connected {
                    Some((client, hello)) if hello.tab_id == tab_id => {
                        let (live_term, extra_titles) = LiveTerminalTab::from_connected(
                            persisted.holder_pid,
                            None,
                            client,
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
                    Some(_) | None => {
                        remove_holder_artifacts(paths, tab_id);
                        let _ = store.delete_tab(tab_id);
                    },
                }
            },
            TabDetails::Agent(_) => {
                // Prune any persisted Agent tab whose holder socket and holder PID no longer exist.
                let holder_sock = paths.holder_socket_path(tab_id);
                let pid_alive = persisted
                    .holder_pid
                    .is_some_and(|hp| is_pid_alive(Pid::from_raw(hp.as_raw())));
                if !holder_sock.exists() && !pid_alive {
                    let _ = store.delete_tab(tab_id);
                }
            },
        }
    }
    Ok(())
}

fn connect_surviving_holder_with_retry(
    holder_sock: &Path,
    holder_pid: Option<HolderPid>,
) -> Option<(PtyHolderClient, HolderHello)> {
    if let Ok(pair) = PtyHolderClient::connect(holder_sock, Some(HOLDER_CONNECT_TIMEOUT)) {
        return Some(pair);
    }
    if holder_pid.is_some_and(|hp| is_pid_alive(Pid::from_raw(hp.as_raw()))) {
        std::thread::sleep(Duration::from_millis(25));
        if let Ok(pair) = PtyHolderClient::connect(holder_sock, Some(HOLDER_CONNECT_TIMEOUT)) {
            return Some(pair);
        }
    }
    None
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
            thread::JoinHandle,
        },
    };

    const CLIENT_IO_TIMEOUT: Duration = Duration::from_secs(5);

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
        })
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

        // Apply every broadcast event to `SequencedSnapshot` and verify consecutive sequences!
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
        // Tight 2-KiB `0x04` flow-control window and 1-KiB live buffer cap to exercise
        // backpressure pausing, `0x01` control preemption, and lossless `RingLog` spill refill!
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

        // Disable `auto_ack` on TCP Client 2 before attaching so Client 2 pauses at the 2-KiB window!
        c2.auto_ack = false;
        let ResponseBody::TerminalAttached { .. } = c2
            .request(RequestOp::AttachTerminalTab { tab_id })?
            .expect("c2 AttachTerminalTab")
        else {
            panic!("expected TerminalAttached");
        };

        // Disable echo, emit an OSC 2 window title, and flood > 6 KiB of deterministic lines plus an end marker.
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

        // While Client 2 has sent ZERO `0x04` acks, `0x01` `GetSnapshot` RPC on Client 2 MUST succeed
        // promptly without head-of-line blocking, and buffered `0x02` bytes sent to Client 2 MUST NOT
        // exceed `flow_window_bytes` (`2,048` bytes)!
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

        // Re-enable `auto_ack` on Client 2 and send an explicit ack for the paused window:
        // Client 2 must recover all spilled bytes from `RingLog` losslessly!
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

        // Test `ResizeTerminalTab` (`132x43`) -> `stty size` reports `43 132`.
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

        // Test `DetachTerminalTab` on Client 2: stops `0x02` streaming to Client 2 while Client 1 continues.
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

        // Verify both clients observed strictly consecutive event sequence numbers!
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

        // Record original shell PID inside `surviving_tab` and arm a gate-synchronized command
        // that waits until `.daemon-stopped` appears so output + OSC 2 title + terminal queries
        // (`\x1b[6n`, `\x1b[c`, `\x1b]10;?\x07`) are guaranteed to emit strictly while `atcd serve`
        // is completely offline!
        c1.send_input(
            surviving_tab.tab_id,
            b"stty -echo\nk=PID1; printf '\\n%s=%s:END\\n' \"$k\" \"$$\"\n(while [ ! -f .daemon-stopped ]; do sleep 0.02; done; printf '\\033]2;while-offline\\007\\033[6n\\033[c\\033]10;?\\007\\nOFFLINE_OK_%s:END\\n' \"$$\" && touch .offline-done) &\n",
        )?;

        let deadline = Instant::now() + Duration::from_secs(5);
        c1.pump_until(deadline, |cl| {
            cl.outputs.get(&surviving_tab.tab_id).is_some_and(|b| {
                let s = String::from_utf8_lossy(b);
                s.contains("PID1=") && s.contains(":END")
            })
        })?;
        let pid_before = extract_marker_value(
            &String::from_utf8_lossy(&c1.outputs[&surviving_tab.tab_id]),
            "PID1=",
            ":END",
        )
        .expect("PID1 marker")
        .to_owned();

        // Read `doomed_tab`'s holder PID so we can simulate its holder dying while `atcd serve` is down.
        let (_, doomed_hello) = PtyHolderClient::connect(
            &paths.holder_socket_path(doomed_tab.tab_id),
            Some(Duration::from_secs(1)),
        )?;
        let doomed_holder_pid = Pid::from_raw(doomed_hello.holder_pid);

        drop(c1);
        // Stop `atcd serve`! Detached `pty-holder` processes MUST stay alive!
        daemon_a1.stop()?;

        // Kill `doomed_tab`'s `pty-holder` externally while `atcd serve` is offline, release the
        // `.daemon-stopped` gate for `surviving_tab`, and wait for `.offline-done`!
        let _ = kill(doomed_holder_pid, Signal::SIGKILL);
        fs::write(paths.home_dir.join("ws-one/.daemon-stopped"), b"1")?;
        wait_for_file(
            &paths.home_dir.join("ws-one/.offline-done"),
            Duration::from_secs(4),
        )?;
        std::thread::sleep(Duration::from_millis(60));

        // --- Phase B: Same-boot `atcd serve` restart (`boot-a`) on identical Unix socket AND TCP port! ---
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
        // `doomed_tab` was pruned automatically because its holder died; `surviving_tab` survived
        // and picked up the `"while-offline"` OSC 2 title!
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

        // Send a live command to verify the exact same shell PID survived uninterrupted!
        c2.send_input(
            surviving_tab.tab_id,
            b"k=PID2; printf '\\n%s=%s:END\\n' \"$k\" \"$$\"\n",
        )?;
        let deadline2 = Instant::now() + Duration::from_secs(5);
        c2.pump_until(deadline2, |cl| {
            cl.outputs.get(&surviving_tab.tab_id).is_some_and(|b| {
                let s = String::from_utf8_lossy(b);
                s.contains("PID2=") && s.contains(":END")
            })
        })?;

        let replayed_and_live = &c2.outputs[&surviving_tab.tab_id];
        let text = String::from_utf8_lossy(replayed_and_live);
        assert!(
            text.contains(&format!("OFFLINE_OK_{pid_before}:END")),
            "expected scrollback emitted while daemon was offline, got: {text}"
        );
        // Verify `ReplaySanitizer` stripped `\x1b[6n`, `\x1b[c`, and `\x1b]10;?\x07`!
        assert!(!replayed_and_live.windows(4).any(|w| w == b"\x1b[6n"));
        assert!(!replayed_and_live.windows(3).any(|w| w == b"\x1b[c"));
        assert!(!replayed_and_live.windows(7).any(|w| w == b"\x1b]10;?\x07"));

        let pid_after = extract_marker_value(&text, "PID2=", ":END").expect("PID2 marker");
        assert_eq!(
            pid_before, pid_after,
            "active shell process PID must survive same-boot atcd serve restart uninterrupted"
        );

        // Capture surviving holder PID so we can terminate it when simulating OS reboot below.
        let (_, surviving_hello) = PtyHolderClient::connect(
            &paths.holder_socket_path(surviving_tab.tab_id),
            Some(Duration::from_secs(1)),
        )?;
        drop(c2);
        daemon_a2.stop()?;

        // --- Phase C: Simulated OS reboot (`boot-b` != `boot-a`) ---
        // Terminate prior-boot `pty-holder` (simulating kernel reboot killing all user processes)
        // while leaving `tabs` in `state.db` plus stale files in `holders/` and `scrollback/`.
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
