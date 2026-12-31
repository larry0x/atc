use {
    crate::{
        async_pool::{
            AsyncWorkerPool, DEFAULT_WORKER_THREADS, MAX_QUEUED_WORKER_TASKS, WorkerPermit,
        },
        boot_id::{BootId, read_current_boot_id},
        client_conn::{
            ClientConnection, ClientId, ClientTransport, MAX_CLIENT_FRAMES_PER_TURN,
            MAX_CLIENT_READ_CHUNKS_PER_TURN,
        },
        config::{AtcdConfig, load_atcd_config},
        error::DaemonError,
        harnesses::DEFAULT_VERSION_PROBE_TIMEOUT,
        paths::AtcdPaths,
        pty_flow::{HolderEvent, HolderHello},
        pty_holder::{
            DEFAULT_SHUTDOWN_GRACE_TIMEOUT, HolderConnectAttempt, HolderShellCommand,
            PtyHolderClient,
        },
        ring_log::MAX_SEGMENT_PAYLOAD_LEN,
        store::{BootTransition, HolderPid, StateStore, current_utc_timestamp},
        terminal_tab::{
            ConnectedHolder, HARD_MAX_TAB_PENDING_INPUT_BYTES, HolderFailureDisposition,
            MAX_RECONNECT_DELAY, ManagedTerminalTab, ReconnectState, ReconnectStep,
            SOFT_MAX_TAB_PENDING_INPUT_BYTES, SpawnedTerminalOutcome, TerminalTabPhase,
            classify_holder_failure, cleanup_tab_disk_artifacts, is_holder_pid_confirmed_dead,
            reap_if_exited, reattach_or_prune_same_boot_tabs_parallel,
        },
        transport::{
            accept_verified_tcp_peer, accept_verified_unix_peer, bind_private_unix_listener,
            bind_validated_tcp_listeners,
        },
    },
    atc_protocol::{
        ClientControl, ClientFrame, DaemonEvent, HarnessAvailability, PROTOCOL_VERSION, RequestId,
        RpcError, RpcErrorCode, SeqNo, SequencedSnapshot, ServerControl, TabId, WorkspaceId,
    },
    core::time::Duration,
    nix::{
        errno::Errno,
        fcntl::{FcntlArg, FdFlag, OFlag, fcntl},
        poll::{PollFd, PollFlags, PollTimeout, poll},
    },
    std::{
        collections::BTreeMap,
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
        sync::Arc,
        time::Instant,
    },
};

/// Default shared timeout (`500` milliseconds) for parallel same-boot holder `HolderHello` reattachment.
pub const DEFAULT_STARTUP_HOLDER_CONNECT_TIMEOUT: Duration = Duration::from_millis(500);

const MAX_POLL_TIMEOUT_MS: u128 = 30_000;

/// Runtime configuration for [`DaemonServer`].
#[derive(Clone, Debug)]
pub struct ServeOptions {
    pub paths: AtcdPaths,
    pub config: AtcdConfig,
    pub boot_id: BootId,
    pub atcd_executable: PathBuf,
    pub terminal_shell: HolderShellCommand,
    pub max_segment_payload_len: usize,
    pub shutdown_grace_timeout: Duration,
    pub startup_holder_connect_timeout: Duration,
    pub version_probe_timeout: Duration,
    pub worker_threads: usize,
    pub max_queued_worker_tasks: usize,
}

impl ServeOptions {
    /// Constructs production defaults for explicit `(paths, config, boot_id, atcd_executable)`.
    pub fn new(
        paths: AtcdPaths,
        config: AtcdConfig,
        boot_id: BootId,
        atcd_executable: PathBuf,
    ) -> Self {
        Self {
            paths,
            config,
            boot_id,
            atcd_executable,
            terminal_shell: HolderShellCommand::LoginShell,
            max_segment_payload_len: MAX_SEGMENT_PAYLOAD_LEN,
            shutdown_grace_timeout: DEFAULT_SHUTDOWN_GRACE_TIMEOUT,
            startup_holder_connect_timeout: DEFAULT_STARTUP_HOLDER_CONNECT_TIMEOUT,
            version_probe_timeout: DEFAULT_VERSION_PROBE_TIMEOUT,
            worker_threads: DEFAULT_WORKER_THREADS,
            max_queued_worker_tasks: MAX_QUEUED_WORKER_TASKS,
        }
    }

    /// Resolves `ServeOptions` from the host OS environment (`HOME`, `XDG_*`, `atcd.toml`, boot ID, `current_exe`).
    pub fn from_env() -> Result<Self, DaemonError> {
        let paths = AtcdPaths::from_env()?;
        let config = load_atcd_config(&paths.config_file)?;
        let boot_id = read_current_boot_id()?;
        let atcd_executable = std::env::current_exe().map_err(|source| DaemonError::Io {
            context: "resolving current atcd executable path",
            source,
        })?;
        Ok(Self::new(paths, config, boot_id, atcd_executable))
    }
}

/// Verified listener addresses bound by [`DaemonServer::bind_and_initialize`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BoundDaemonEndpoints {
    pub unix_socket_path: Option<PathBuf>,
    pub tcp_local_addrs: Vec<SocketAddr>,
}

/// Thread-safe wakeup handle that cleanly stops [`DaemonServer::run`] without killing detached holders.
#[derive(Clone, Debug)]
pub struct DaemonShutdownHandle {
    writer: Arc<UnixStream>,
}

impl DaemonShutdownHandle {
    /// Signals [`DaemonServer::run`] to exit immediately on its next `poll(2)` wakeup.
    pub fn request_shutdown(&self) {
        let mut writer = self.writer.as_ref();
        let _ = writer.write(&[1_u8]);
    }
}

/// Completed off-thread task delivered back to the coordinator `poll(2)` thread.
pub(crate) enum CompletedWorkerTask {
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
        outcome: Box<Result<SpawnedTerminalOutcome, DaemonError>>,
    },
    CloseTerminalTab {
        client_id: ClientId,
        request_id: RequestId,
        tab_id: TabId,
    },
}

/// Multiplexed single-threaded `poll(2)` coordinator daemon (`atcd serve`).
pub struct DaemonServer {
    pub(crate) options: ServeOptions,
    unix_listener: Option<(UnixListener, (u64, u64))>,
    tcp_listeners: Vec<TcpListener>,
    shutdown_reader: UnixStream,
    worker_pool: AsyncWorkerPool<CompletedWorkerTask>,
    pub(crate) store: StateStore,
    pub(crate) snapshot: SequencedSnapshot,
    pub(crate) clients: BTreeMap<ClientId, ClientConnection>,
    next_client_id: u64,
    pub(crate) tabs: BTreeMap<TabId, ManagedTerminalTab>,
}

impl DaemonServer {
    /// Binds `atcd.sock` and all configured Tailscale/loopback TCP listeners **prior** to opening
    /// `state.db` or reattaching to surviving `holders/<tab_id>.sock` processes.
    pub fn bind_and_initialize(
        options: ServeOptions,
    ) -> Result<(Self, BoundDaemonEndpoints, DaemonShutdownHandle), DaemonError> {
        options.paths.ensure_state_dirs()?;

        // 1. Bind Unix listener first so duplicate starters fail immediately with `SocketAlreadyInUse`
        //    before opening `state.db` or perturbing live `pty-holder` connections.
        let unix_listener = if options.config.listen.unix_socket {
            let listener = bind_private_unix_listener(&options.paths.unix_socket_path)?;
            set_cloexec_and_nonblocking(&listener)?;
            let meta = fs::symlink_metadata(&options.paths.unix_socket_path).map_err(|source| {
                DaemonError::PathIo {
                    context: "reading bound atcd.sock inode identity",
                    path: options.paths.unix_socket_path.clone(),
                    source,
                }
            })?;
            Some((listener, (meta.dev(), meta.ino())))
        } else {
            None
        };

        let cleanup_unix_on_err = |unix_opt: &Option<(UnixListener, (u64, u64))>| {
            if let Some((_, identity)) = unix_opt {
                unlink_socket_if_same_inode(&options.paths.unix_socket_path, *identity);
            }
        };

        // 2. Bind validated Tailscale / loopback TCP listeners.
        let mut tcp_listeners = Vec::new();
        let mut tcp_local_addrs = Vec::new();
        if let Some(target) = &options.config.listen.tcp {
            let bound = match bind_validated_tcp_listeners(target) {
                Ok(list) => list,
                Err(err) => {
                    cleanup_unix_on_err(&unix_listener);
                    return Err(err);
                },
            };
            for listener in bound {
                if let Err(err) = set_cloexec_and_nonblocking(&listener) {
                    cleanup_unix_on_err(&unix_listener);
                    return Err(err);
                }
                let addr = match listener.local_addr() {
                    Ok(a) => a,
                    Err(source) => {
                        cleanup_unix_on_err(&unix_listener);
                        return Err(DaemonError::Io {
                            context: "querying bound TCP listener local_addr",
                            source,
                        });
                    },
                };
                tcp_local_addrs.push(addr);
                tcp_listeners.push(listener);
            }
        }

        // 3. Create shutdown wakeup socketpair (`FD_CLOEXEC` + `O_NONBLOCK`) and worker pool.
        let (shutdown_reader, shutdown_writer) = match UnixStream::pair() {
            Ok(pair) => pair,
            Err(source) => {
                cleanup_unix_on_err(&unix_listener);
                return Err(DaemonError::Io {
                    context: "creating daemon shutdown UnixStream socketpair",
                    source,
                });
            },
        };
        if let Err(err) = set_cloexec_and_nonblocking(&shutdown_reader)
            .and_then(|()| set_cloexec_and_nonblocking(&shutdown_writer))
        {
            cleanup_unix_on_err(&unix_listener);
            return Err(err);
        }

        let worker_pool =
            match AsyncWorkerPool::new(options.worker_threads, options.max_queued_worker_tasks) {
                Ok(pool) => pool,
                Err(err) => {
                    cleanup_unix_on_err(&unix_listener);
                    return Err(err);
                },
            };

        // 4. Open SQLite `state.db`, execute boot reconciliation, and reattach surviving same-boot
        //    Terminal tabs in parallel within one shared timeout window.
        let (mut store, boot_report) =
            match StateStore::open_and_reconcile(&options.paths, &options.boot_id) {
                Ok(res) => res,
                Err(err) => {
                    cleanup_unix_on_err(&unix_listener);
                    return Err(err);
                },
            };

        let reattach = if boot_report.transition == BootTransition::SameBoot {
            match reattach_or_prune_same_boot_tabs_parallel(
                &options.paths,
                &mut store,
                options.startup_holder_connect_timeout,
            ) {
                Ok(outcome) => outcome,
                Err(err) => {
                    cleanup_unix_on_err(&unix_listener);
                    return Err(err);
                },
            }
        } else {
            crate::terminal_tab::StartupReattachOutcome {
                tabs: BTreeMap::new(),
                initial_events: Vec::new(),
            }
        };

        let configured_harnesses = options.config.harnesses.configured_harnesses();
        let snapshot = match store.load_sequenced_snapshot(&configured_harnesses) {
            Ok(snap) => snap,
            Err(err) => {
                cleanup_unix_on_err(&unix_listener);
                return Err(err);
            },
        };

        let endpoints = BoundDaemonEndpoints {
            unix_socket_path: unix_listener
                .as_ref()
                .map(|_| options.paths.unix_socket_path.clone()),
            tcp_local_addrs,
        };
        let shutdown_handle = DaemonShutdownHandle {
            writer: Arc::new(shutdown_writer),
        };

        let mut server = Self {
            options,
            unix_listener,
            tcp_listeners,
            shutdown_reader,
            worker_pool,
            store,
            snapshot,
            clients: BTreeMap::new(),
            next_client_id: 1,
            tabs: reattach.tabs,
        };

        for (tab_id, events) in reattach.initial_events {
            for event in events {
                server.apply_holder_event(tab_id, event);
            }
        }

        Ok((server, endpoints, shutdown_handle))
    }

    /// Runs the multiplexed `poll(2)` coordinator loop until signalled via [`DaemonShutdownHandle`].
    pub fn run(&mut self) -> Result<(), DaemonError> {
        let mut immediate_next_poll = false;

        loop {
            let now = Instant::now();
            let timeout = self.compute_poll_timeout(immediate_next_poll, now);
            immediate_next_poll = false;

            let mut client_poll_revents: Vec<(ClientId, PollFlags)> = Vec::new();
            let mut awaiting_hello_tabs_ready: Vec<TabId> = Vec::new();
            let shutdown_ready: bool;
            let workers_ready: bool;
            let mut unix_accept_ready = false;
            let mut tcp_accept_ready = false;

            {
                let mut poll_fds: Vec<PollFd<'_>> = Vec::with_capacity(
                    4 + self.tcp_listeners.len() + self.clients.len() + self.tabs.len(),
                );

                poll_fds.push(PollFd::new(self.shutdown_reader.as_fd(), PollFlags::POLLIN));
                poll_fds.push(PollFd::new(self.worker_pool.wakeup_fd(), PollFlags::POLLIN));

                let unix_idx = if let Some((listener, _)) = &self.unix_listener {
                    let idx = poll_fds.len();
                    poll_fds.push(PollFd::new(listener.as_fd(), PollFlags::POLLIN));
                    Some(idx)
                } else {
                    None
                };

                let tcp_start_idx = poll_fds.len();
                for listener in &self.tcp_listeners {
                    poll_fds.push(PollFd::new(listener.as_fd(), PollFlags::POLLIN));
                }
                let tcp_end_idx = poll_fds.len();

                let mut client_indices: Vec<(usize, ClientId)> =
                    Vec::with_capacity(self.clients.len());
                for (&client_id, client) in &self.clients {
                    let mut flags = PollFlags::empty();
                    if client.wants_poll_in() {
                        flags |= PollFlags::POLLIN;
                    }
                    if client.wants_poll_out() {
                        flags |= PollFlags::POLLOUT;
                    }
                    if !flags.is_empty() {
                        client_indices.push((poll_fds.len(), client_id));
                        poll_fds.push(PollFd::new(client.as_fd(), flags));
                    }
                }

                let mut awaiting_indices: Vec<(usize, TabId)> = Vec::new();
                for (&tab_id, tab) in &self.tabs {
                    match &tab.phase {
                        TerminalTabPhase::Connected(holder) => {
                            let mut flags = PollFlags::empty();
                            if !holder.conn.is_read_closed() {
                                flags |= PollFlags::POLLIN;
                            }
                            if holder.conn.has_pending_writes()
                                || (!tab.pending_input.is_empty()
                                    && holder.input_flow.available_window() > 0
                                    && !holder.conn.is_write_broken())
                            {
                                flags |= PollFlags::POLLOUT;
                            }
                            if !flags.is_empty() {
                                poll_fds.push(PollFd::new(holder.conn.as_fd(), flags));
                            }
                        },
                        TerminalTabPhase::Reconnecting(ReconnectState {
                            step: ReconnectStep::AwaitingHello { client },
                            ..
                        }) => {
                            awaiting_indices.push((poll_fds.len(), tab_id));
                            poll_fds.push(PollFd::new(client.as_fd(), PollFlags::POLLIN));
                        },
                        TerminalTabPhase::Creating
                        | TerminalTabPhase::Closing
                        | TerminalTabPhase::Reconnecting(ReconnectState {
                            step: ReconnectStep::Backoff { .. },
                            ..
                        }) => {},
                    }
                }

                match poll(&mut poll_fds, timeout) {
                    Ok(_) => {
                        let rev0 = poll_fds[0].revents().unwrap_or(PollFlags::empty());
                        shutdown_ready = !rev0.is_empty();

                        let rev1 = poll_fds[1].revents().unwrap_or(PollFlags::empty());
                        workers_ready = !rev1.is_empty();

                        if let Some(idx) = unix_idx {
                            unix_accept_ready = !poll_fds[idx]
                                .revents()
                                .unwrap_or(PollFlags::empty())
                                .is_empty();
                        }
                        for pfd in &poll_fds[tcp_start_idx..tcp_end_idx] {
                            if !pfd.revents().unwrap_or(PollFlags::empty()).is_empty() {
                                tcp_accept_ready = true;
                                break;
                            }
                        }
                        for (idx, client_id) in client_indices {
                            let rev = poll_fds[idx].revents().unwrap_or(PollFlags::empty());
                            if !rev.is_empty() {
                                client_poll_revents.push((client_id, rev));
                            }
                        }
                        for (idx, tab_id) in awaiting_indices {
                            let rev = poll_fds[idx].revents().unwrap_or(PollFlags::empty());
                            if !rev.is_empty() {
                                awaiting_hello_tabs_ready.push(tab_id);
                            }
                        }
                    },
                    Err(Errno::EINTR) => continue,
                    Err(source) => {
                        return Err(DaemonError::Nix {
                            context: "polling atcd serve descriptors",
                            source,
                        });
                    },
                }
            }

            if shutdown_ready && self.consume_shutdown_signal() {
                break;
            }

            let turn_now = Instant::now();
            if workers_ready {
                let completed = self.worker_pool.drain_completed();
                for task in completed {
                    self.handle_completed_worker_task(task, turn_now);
                }
            }

            if unix_accept_ready {
                self.accept_unix_clients();
            }
            if tcp_accept_ready {
                self.accept_tcp_clients();
            }

            if self.drive_terminal_tabs(&awaiting_hello_tabs_ready, turn_now) {
                immediate_next_poll = true;
            }

            if self.drive_clients(&client_poll_revents, turn_now) {
                immediate_next_poll = true;
            }

            let sweep_now = Instant::now();
            self.clients
                .retain(|_, client| !client.should_close(sweep_now));
        }

        self.worker_pool.shutdown_and_join();
        Ok(())
    }

    pub(crate) fn reserve_worker_permit_or_rpc_err(
        &self,
    ) -> Result<WorkerPermit<CompletedWorkerTask>, RpcError> {
        match self.worker_pool.try_reserve() {
            Ok(Some(permit)) => Ok(permit),
            Ok(None) => Err(RpcError::new(
                RpcErrorCode::IoError,
                "daemon worker queue is full; retry request",
            )),
            Err(err) => Err(RpcError::new(RpcErrorCode::IoError, &err.to_string())),
        }
    }

    pub(crate) fn submit_client_worker_task<F>(
        &mut self,
        client_id: ClientId,
        permit: WorkerPermit<CompletedWorkerTask>,
        job: F,
    ) where
        F: FnOnce() -> CompletedWorkerTask + Send + 'static,
    {
        if let Some(client) = self.clients.get_mut(&client_id) {
            client.on_async_request_reserved();
        }
        permit.submit(job);
    }

    pub(crate) fn broadcast_and_persist_event(
        &mut self,
        event: DaemonEvent,
    ) -> Result<SeqNo, DaemonError> {
        let next_seq =
            self.snapshot
                .seq()
                .next()
                .ok_or_else(|| DaemonError::CorruptPersistedState {
                    context: "advancing DaemonEvent sequence counter",
                    detail: "SeqNo u64 overflowed".to_owned(),
                })?;
        self.snapshot.apply(next_seq, &event).map_err(|source| {
            DaemonError::InvalidPersistedProtocolValue {
                context: "applying DaemonEvent to authoritative SequencedSnapshot",
                source,
            }
        })?;
        let _ = self.store.record_event_seq(next_seq)?;

        let msg = ServerControl::Event {
            seq: next_seq,
            event,
        };
        for client in self.clients.values_mut() {
            if client.is_subscribed_to_events() {
                client.enqueue_control(msg.clone());
            }
        }
        Ok(next_seq)
    }

    fn compute_poll_timeout(&self, immediate: bool, now: Instant) -> PollTimeout {
        if immediate
            || self
                .clients
                .values()
                .any(|c| c.needs_immediate_decode_poll() || c.can_pump_outbound_now())
        {
            return PollTimeout::ZERO;
        }

        let mut earliest: Option<Instant> = None;
        for client in self.clients.values() {
            if let Some(dl) = client.next_timer_deadline() {
                earliest = Some(earliest.map_or(dl, |curr| curr.min(dl)));
            }
        }
        for tab in self.tabs.values() {
            if let TerminalTabPhase::Reconnecting(ReconnectState {
                step: ReconnectStep::Backoff { next_retry_at, .. },
                ..
            }) = &tab.phase
            {
                earliest = Some(earliest.map_or(*next_retry_at, |curr| curr.min(*next_retry_at)));
            }
        }

        match earliest {
            None => PollTimeout::NONE,
            Some(dl) if now >= dl => PollTimeout::ZERO,
            Some(dl) => {
                let ms = dl
                    .duration_since(now)
                    .as_millis()
                    .clamp(1, MAX_POLL_TIMEOUT_MS) as u16;
                PollTimeout::from(ms)
            },
        }
    }

    fn consume_shutdown_signal(&mut self) -> bool {
        let mut scratch = [0_u8; 64];
        match self.shutdown_reader.read(&mut scratch) {
            Ok(_) => true,
            Err(err) if err.kind() == ErrorKind::WouldBlock => false,
            Err(_) => true,
        }
    }

    fn allocate_client_id(&mut self) -> ClientId {
        let id = ClientId::new(self.next_client_id);
        self.next_client_id = self.next_client_id.saturating_add(1);
        id
    }

    fn accept_unix_clients(&mut self) {
        let Some((listener, _)) = &self.unix_listener else {
            return;
        };
        let mut accepted = Vec::new();
        for _ in 0..32 {
            match accept_verified_unix_peer(listener) {
                Ok(stream) => {
                    if let Ok(transport) = ClientTransport::from_unix(stream) {
                        accepted.push(transport);
                    }
                },
                Err(DaemonError::Io { source, .. }) if source.kind() == ErrorKind::WouldBlock => {
                    break;
                },
                Err(_) => continue,
            }
        }
        for transport in accepted {
            let id = self.allocate_client_id();
            self.clients
                .insert(id, ClientConnection::new(id, transport));
        }
    }

    fn accept_tcp_clients(&mut self) {
        let mut accepted = Vec::new();
        for listener in &self.tcp_listeners {
            for _ in 0..32 {
                match accept_verified_tcp_peer(listener) {
                    Ok((stream, _)) => {
                        if let Ok(transport) = ClientTransport::from_tcp(stream) {
                            accepted.push(transport);
                        }
                    },
                    Err(DaemonError::Io { source, .. })
                        if source.kind() == ErrorKind::WouldBlock =>
                    {
                        break;
                    },
                    Err(_) => continue,
                }
            }
        }
        for transport in accepted {
            let id = self.allocate_client_id();
            self.clients
                .insert(id, ClientConnection::new(id, transport));
        }
    }

    fn drive_terminal_tabs(&mut self, awaiting_ready: &[TabId], now: Instant) -> bool {
        let mut budget_exhausted = false;
        let tab_ids: Vec<TabId> = self.tabs.keys().copied().collect();

        for tab_id in tab_ids {
            enum TabAction {
                None,
                ProcessEvents {
                    events: Vec<HolderEvent>,
                    unblock_writers: bool,
                    disconnected: bool,
                },
                PromoteReconnected {
                    hello: HolderHello,
                    connected: Box<ConnectedHolder>,
                    pending_events: std::collections::VecDeque<HolderEvent>,
                    pending_resize: Option<crate::pty_flow::TerminalWindowSize>,
                },
                PruneDead {
                    unlink_socket: bool,
                },
            }

            let socket_path = self.options.paths.holder_socket_path(tab_id);
            let is_awaiting_ready = awaiting_ready.contains(&tab_id);

            let action = {
                let Some(tab) = self.tabs.get_mut(&tab_id) else {
                    continue;
                };
                match &mut tab.phase {
                    TerminalTabPhase::Creating | TerminalTabPhase::Closing => TabAction::None,

                    TerminalTabPhase::Connected(holder) => {
                        let (events, read_exhausted) = holder.read_and_decode_events();
                        holder.flush_pending_resize();
                        let write_exhausted = holder.flush_pending_input(&mut tab.pending_input);
                        let _ = holder.conn.flush_nonblocking();
                        if read_exhausted || write_exhausted {
                            budget_exhausted = true;
                        }
                        let unblock_writers =
                            tab.pending_input.len() < SOFT_MAX_TAB_PENDING_INPUT_BYTES;
                        let disconnected = !holder.conn.is_healthy();
                        TabAction::ProcessEvents {
                            events,
                            unblock_writers,
                            disconnected,
                        }
                    },

                    TerminalTabPhase::Reconnecting(reconn) => match &mut reconn.step {
                        ReconnectStep::AwaitingHello { client } => {
                            if !is_awaiting_ready {
                                if reap_if_exited(&mut tab.spawned_child)
                                    || tab.holder_pid.is_some_and(is_holder_pid_confirmed_dead)
                                {
                                    TabAction::PruneDead {
                                        unlink_socket: true,
                                    }
                                } else {
                                    TabAction::None
                                }
                            } else {
                                match client.try_poll_initial_hello_nonblocking() {
                                    Ok(Some(hello)) => {
                                        let pending_resize = reconn.pending_resize;
                                        // Extract owned `Box<PtyHolderClient>` cleanly by replacing step temporarily.
                                        let ReconnectStep::AwaitingHello {
                                            client: owned_client,
                                        } = core::mem::replace(
                                            &mut reconn.step,
                                            ReconnectStep::Backoff {
                                                retry_delay: MAX_RECONNECT_DELAY,
                                                next_retry_at: now + MAX_RECONNECT_DELAY,
                                            },
                                        )
                                        else {
                                            unreachable!()
                                        };
                                        match ConnectedHolder::from_ready_client(
                                            *owned_client,
                                            &hello,
                                        ) {
                                            Ok((connected, pending_events)) => {
                                                TabAction::PromoteReconnected {
                                                    hello,
                                                    connected: Box::new(connected),
                                                    pending_events,
                                                    pending_resize,
                                                }
                                            },
                                            Err(err) => match classify_holder_failure(
                                                &err,
                                                tab.holder_pid,
                                                &mut tab.spawned_child,
                                            ) {
                                                HolderFailureDisposition::ConfirmedDead {
                                                    unlink_socket,
                                                } => TabAction::PruneDead { unlink_socket },
                                                HolderFailureDisposition::Retryable => {
                                                    reconn.step = ReconnectStep::Backoff {
                                                        retry_delay:
                                                            crate::terminal_tab::INITIAL_RECONNECT_DELAY,
                                                        next_retry_at: now
                                                            + crate::terminal_tab::INITIAL_RECONNECT_DELAY,
                                                    };
                                                    TabAction::None
                                                },
                                            },
                                        }
                                    },
                                    Ok(None) => {
                                        if reap_if_exited(&mut tab.spawned_child)
                                            || tab
                                                .holder_pid
                                                .is_some_and(is_holder_pid_confirmed_dead)
                                        {
                                            TabAction::PruneDead {
                                                unlink_socket: true,
                                            }
                                        } else {
                                            TabAction::None
                                        }
                                    },
                                    Err(err) => match classify_holder_failure(
                                        &err,
                                        tab.holder_pid,
                                        &mut tab.spawned_child,
                                    ) {
                                        HolderFailureDisposition::ConfirmedDead {
                                            unlink_socket,
                                        } => TabAction::PruneDead { unlink_socket },
                                        HolderFailureDisposition::Retryable => {
                                            reconn.step = ReconnectStep::Backoff {
                                                retry_delay:
                                                    crate::terminal_tab::INITIAL_RECONNECT_DELAY,
                                                next_retry_at: now
                                                    + crate::terminal_tab::INITIAL_RECONNECT_DELAY,
                                            };
                                            TabAction::None
                                        },
                                    },
                                }
                            }
                        },

                        ReconnectStep::Backoff {
                            retry_delay,
                            next_retry_at,
                        } => {
                            if reap_if_exited(&mut tab.spawned_child)
                                || tab.holder_pid.is_some_and(is_holder_pid_confirmed_dead)
                            {
                                TabAction::PruneDead {
                                    unlink_socket: true,
                                }
                            } else if now < *next_retry_at {
                                TabAction::None
                            } else {
                                let current_delay = *retry_delay;
                                let pending_resize = reconn.pending_resize;
                                match PtyHolderClient::connect_nonblocking_immediate(&socket_path) {
                                    Ok(HolderConnectAttempt::Ready { client, hello }) => {
                                        match ConnectedHolder::from_ready_client(*client, &hello) {
                                            Ok((connected, pending_events)) => {
                                                TabAction::PromoteReconnected {
                                                    hello,
                                                    connected: Box::new(connected),
                                                    pending_events,
                                                    pending_resize,
                                                }
                                            },
                                            Err(err) => match classify_holder_failure(
                                                &err,
                                                tab.holder_pid,
                                                &mut tab.spawned_child,
                                            ) {
                                                HolderFailureDisposition::ConfirmedDead {
                                                    unlink_socket,
                                                } => TabAction::PruneDead { unlink_socket },
                                                HolderFailureDisposition::Retryable => {
                                                    let next_delay = (current_delay * 2)
                                                        .min(MAX_RECONNECT_DELAY);
                                                    reconn.step = ReconnectStep::Backoff {
                                                        retry_delay: next_delay,
                                                        next_retry_at: now + next_delay,
                                                    };
                                                    TabAction::None
                                                },
                                            },
                                        }
                                    },
                                    Ok(HolderConnectAttempt::AwaitingHello(client)) => {
                                        reconn.step = ReconnectStep::AwaitingHello { client };
                                        TabAction::None
                                    },
                                    Err(err) => match classify_holder_failure(
                                        &err,
                                        tab.holder_pid,
                                        &mut tab.spawned_child,
                                    ) {
                                        HolderFailureDisposition::ConfirmedDead {
                                            unlink_socket,
                                        } => TabAction::PruneDead { unlink_socket },
                                        HolderFailureDisposition::Retryable => {
                                            let next_delay =
                                                (current_delay * 2).min(MAX_RECONNECT_DELAY);
                                            reconn.step = ReconnectStep::Backoff {
                                                retry_delay: next_delay,
                                                next_retry_at: now + next_delay,
                                            };
                                            TabAction::None
                                        },
                                    },
                                }
                            }
                        },
                    },
                }
            };

            match action {
                TabAction::None => {},
                TabAction::ProcessEvents {
                    events,
                    unblock_writers,
                    disconnected,
                } => {
                    for evt in events {
                        self.apply_holder_event(tab_id, evt);
                    }
                    if unblock_writers {
                        for client in self.clients.values_mut() {
                            client.unblock_input_tab(tab_id);
                        }
                    }
                    if disconnected {
                        self.handle_connected_holder_disconnect(tab_id, now);
                    }
                },
                TabAction::PromoteReconnected {
                    hello,
                    mut connected,
                    pending_events,
                    pending_resize,
                } => {
                    if let Some(size) = pending_resize {
                        let _ = connected.send_resize_nonblocking(size);
                    }
                    let mut unblock_writers = true;
                    if let Some(tab) = self.tabs.get_mut(&tab_id) {
                        if let Ok(pid) = HolderPid::try_new(hello.holder_pid)
                            && tab.holder_pid != Some(pid)
                        {
                            tab.holder_pid = Some(pid);
                            if let Ok(ts) = current_utc_timestamp() {
                                let _ = self.store.update_tab_holder_pid(tab_id, Some(pid), &ts);
                            }
                        }
                        if connected.flush_pending_input(&mut tab.pending_input) {
                            budget_exhausted = true;
                        }
                        unblock_writers =
                            tab.pending_input.len() < SOFT_MAX_TAB_PENDING_INPUT_BYTES;
                        tab.phase = TerminalTabPhase::Connected(connected);
                    }
                    if unblock_writers {
                        for client in self.clients.values_mut() {
                            client.unblock_input_tab(tab_id);
                        }
                    }
                    for client in self.clients.values_mut() {
                        client.notify_terminal_holder_reattached(tab_id, hello.ring_end_offset);
                    }
                    self.sync_terminal_title_if_changed(tab_id, &hello.current_title);
                    for evt in pending_events {
                        self.apply_holder_event(tab_id, evt);
                    }
                },
                TabAction::PruneDead { unlink_socket } => {
                    self.prune_dead_runtime_tab(tab_id, unlink_socket);
                },
            }
        }

        budget_exhausted
    }

    fn handle_connected_holder_disconnect(&mut self, tab_id: TabId, now: Instant) {
        let socket_path = self.options.paths.holder_socket_path(tab_id);
        let Some(tab) = self.tabs.get_mut(&tab_id) else {
            return;
        };
        let carried_resize = match &tab.phase {
            TerminalTabPhase::Connected(h) => h.pending_resize,
            TerminalTabPhase::Reconnecting(r) => r.pending_resize,
            TerminalTabPhase::Creating | TerminalTabPhase::Closing => return,
        };
        if reap_if_exited(&mut tab.spawned_child)
            || tab.holder_pid.is_some_and(is_holder_pid_confirmed_dead)
        {
            self.prune_dead_runtime_tab(tab_id, true);
            return;
        }

        match PtyHolderClient::connect_nonblocking_immediate(&socket_path) {
            Ok(HolderConnectAttempt::Ready { client, hello }) => {
                if let Ok((mut connected, pending_events)) =
                    ConnectedHolder::from_ready_client(*client, &hello)
                {
                    if let Some(size) = carried_resize {
                        let _ = connected.send_resize_nonblocking(size);
                    }
                    let _ = connected.flush_pending_input(&mut tab.pending_input);
                    let unblock = tab.pending_input.len() < SOFT_MAX_TAB_PENDING_INPUT_BYTES;
                    tab.phase = TerminalTabPhase::Connected(Box::new(connected));
                    if unblock {
                        for c in self.clients.values_mut() {
                            c.unblock_input_tab(tab_id);
                        }
                    }
                    for c in self.clients.values_mut() {
                        c.notify_terminal_holder_reattached(tab_id, hello.ring_end_offset);
                    }
                    self.sync_terminal_title_if_changed(tab_id, &hello.current_title);
                    for evt in pending_events {
                        self.apply_holder_event(tab_id, evt);
                    }
                } else {
                    tab.phase = TerminalTabPhase::Reconnecting(ReconnectState::new_backoff(
                        now,
                        carried_resize,
                    ));
                }
            },
            Ok(HolderConnectAttempt::AwaitingHello(client)) => {
                tab.phase = TerminalTabPhase::Reconnecting(ReconnectState::new_awaiting_hello(
                    client,
                    carried_resize,
                ));
            },
            Err(err) => match classify_holder_failure(&err, tab.holder_pid, &mut tab.spawned_child)
            {
                HolderFailureDisposition::ConfirmedDead { unlink_socket } => {
                    self.prune_dead_runtime_tab(tab_id, unlink_socket);
                },
                HolderFailureDisposition::Retryable => {
                    tab.phase = TerminalTabPhase::Reconnecting(ReconnectState::new_backoff(
                        now,
                        carried_resize,
                    ));
                },
            },
        }
    }

    fn prune_dead_runtime_tab(&mut self, tab_id: TabId, unlink_socket: bool) {
        if let Some(mut tab) = self.tabs.remove(&tab_id) {
            let _ = reap_if_exited(&mut tab.spawned_child);
        }
        for client in self.clients.values_mut() {
            let _ = client.detach_terminal(tab_id);
            client.unblock_input_tab(tab_id);
        }
        let _ = self.store.delete_tab(tab_id);
        cleanup_tab_disk_artifacts(
            &self.options.paths.holder_socket_path(tab_id),
            &self.options.paths.tab_scrollback_dir(tab_id),
            unlink_socket,
        );
        let _ = self.broadcast_and_persist_event(DaemonEvent::TabRemoved { tab_id });
    }

    pub(crate) fn apply_holder_event(&mut self, tab_id: TabId, event: HolderEvent) {
        match event {
            HolderEvent::Output {
                stream_offset,
                data,
            } => {
                for client in self.clients.values_mut() {
                    client.push_terminal_live_output(tab_id, stream_offset, &data);
                }
            },
            HolderEvent::TitleChanged { title } => {
                self.sync_terminal_title_if_changed(tab_id, &title);
            },
            HolderEvent::ChildExited { exit_code } => {
                if let Some(tab) = self.tabs.get_mut(&tab_id) {
                    tab.pending_input.clear();
                    if let TerminalTabPhase::Connected(holder) = &mut tab.phase {
                        holder.child_exit_code = Some(exit_code);
                    }
                }
                for client in self.clients.values_mut() {
                    client.unblock_input_tab(tab_id);
                }
            },
            HolderEvent::Hello(_)
            | HolderEvent::InputConsumed { .. }
            | HolderEvent::PtyInputClosed { .. } => {},
        }
    }

    fn sync_terminal_title_if_changed(&mut self, tab_id: TabId, new_title: &str) {
        let already_matches = self
            .snapshot
            .snapshot()
            .tabs
            .iter()
            .find(|t| t.tab_id == tab_id)
            .is_some_and(|t| t.title == new_title);
        if already_matches {
            return;
        }
        let Ok(now) = current_utc_timestamp() else {
            return;
        };
        if let Ok(persisted) = self
            .store
            .update_terminal_tab_title(tab_id, new_title, &now)
        {
            let _ = self.broadcast_and_persist_event(DaemonEvent::TabUpserted {
                tab: persisted.record,
            });
        }
    }

    fn drive_clients(
        &mut self,
        client_poll_revents: &[(ClientId, PollFlags)],
        now: Instant,
    ) -> bool {
        let mut budget_exhausted = false;

        for &(client_id, revents) in client_poll_revents {
            if revents.intersects(PollFlags::POLLIN | PollFlags::POLLHUP | PollFlags::POLLERR)
                && let Some(client) = self.clients.get_mut(&client_id)
            {
                let outcome = client.read_available_chunks(MAX_CLIENT_READ_CHUNKS_PER_TURN, now);
                if outcome.budget_exhausted {
                    budget_exhausted = true;
                }
            }
        }

        let client_ids: Vec<ClientId> = self.clients.keys().copied().collect();
        for client_id in client_ids {
            let mut frames_processed = 0_usize;
            while frames_processed < MAX_CLIENT_FRAMES_PER_TURN {
                let next_frame = match self.clients.get_mut(&client_id) {
                    Some(client) => client.poll_next_frame(),
                    None => break,
                };
                match next_frame {
                    Ok(Some(frame)) => {
                        frames_processed += 1;
                        self.handle_client_frame(client_id, frame);
                        if frames_processed == MAX_CLIENT_FRAMES_PER_TURN {
                            budget_exhausted = true;
                        }
                    },
                    Ok(None) | Err(_) => break,
                }
            }

            if let Some(client) = self.clients.get_mut(&client_id) {
                client.pump_outbound(&self.options.paths);
            }
        }

        budget_exhausted
    }

    fn handle_client_frame(&mut self, client_id: ClientId, frame: ClientFrame) {
        let handshake_done = self
            .clients
            .get(&client_id)
            .is_some_and(ClientConnection::is_handshake_completed);

        match frame {
            ClientFrame::Control(ClientControl::Hello {
                protocol_version,
                auth_token: _,
            }) => {
                let Some(client) = self.clients.get_mut(&client_id) else {
                    return;
                };
                if handshake_done || protocol_version != PROTOCOL_VERSION {
                    client.mark_protocol_error();
                    return;
                }
                client.mark_handshake_completed();
                client.enqueue_control(ServerControl::Hello {
                    protocol_version: PROTOCOL_VERSION,
                    machine_name: self.options.config.machine_name.clone(),
                    boot_id: self.options.boot_id.as_str().to_owned(),
                });
            },

            ClientFrame::Control(ClientControl::Request { id, op }) => {
                if !handshake_done {
                    if let Some(client) = self.clients.get_mut(&client_id) {
                        client.mark_protocol_error();
                    }
                    return;
                }
                self.dispatch_client_request(client_id, id, op);
            },

            ClientFrame::TerminalInput { tab_id, data } => {
                if !handshake_done {
                    if let Some(client) = self.clients.get_mut(&client_id) {
                        client.mark_protocol_error();
                    }
                    return;
                }
                self.handle_client_terminal_input(client_id, tab_id, &data);
            },

            ClientFrame::TerminalAck {
                tab_id,
                consumed_offset,
            } => {
                if !handshake_done {
                    if let Some(client) = self.clients.get_mut(&client_id) {
                        client.mark_protocol_error();
                    }
                    return;
                }
                if let Some(client) = self.clients.get_mut(&client_id) {
                    client.record_terminal_ack(tab_id, consumed_offset);
                }
            },
        }
    }

    fn handle_client_terminal_input(&mut self, client_id: ClientId, tab_id: TabId, data: &[u8]) {
        if data.is_empty() {
            return;
        }
        let Some(tab) = self.tabs.get_mut(&tab_id) else {
            return;
        };
        match &tab.phase {
            TerminalTabPhase::Creating | TerminalTabPhase::Closing => return,
            TerminalTabPhase::Connected(holder) if holder.input_flow.is_closed() => return,
            TerminalTabPhase::Connected(_) | TerminalTabPhase::Reconnecting(_) => {},
        }

        if tab.pending_input.len().saturating_add(data.len()) > HARD_MAX_TAB_PENDING_INPUT_BYTES {
            if let Some(client) = self.clients.get_mut(&client_id) {
                client.mark_protocol_error();
            }
            return;
        }

        tab.pending_input.extend(data);
        if let TerminalTabPhase::Connected(holder) = &mut tab.phase {
            let _ = holder.flush_pending_input(&mut tab.pending_input);
        }

        if tab.pending_input.len() >= SOFT_MAX_TAB_PENDING_INPUT_BYTES
            && let Some(client) = self.clients.get_mut(&client_id)
        {
            client.block_on_input_tab(tab_id);
        }
    }
}

impl Drop for DaemonServer {
    fn drop(&mut self) {
        if let Some((_, identity)) = self.unix_listener.take() {
            unlink_socket_if_same_inode(&self.options.paths.unix_socket_path, identity);
        }
    }
}

/// Production `atcd` / `atcd serve` entrypoint loading options from the OS environment.
pub fn run_serve_from_env() -> Result<(), DaemonError> {
    let options = ServeOptions::from_env()?;
    let (mut server, _endpoints, _shutdown_handle) = DaemonServer::bind_and_initialize(options)?;
    server.run()
}

fn set_cloexec_and_nonblocking<F: AsFd>(fd: F) -> Result<(), DaemonError> {
    let raw_fd_flags = fcntl(&fd, FcntlArg::F_GETFD).map_err(|source| DaemonError::Nix {
        context: "reading listener/socketpair FD flags",
        source,
    })?;
    let next_fd_flags = FdFlag::from_bits_retain(raw_fd_flags) | FdFlag::FD_CLOEXEC;
    fcntl(&fd, FcntlArg::F_SETFD(next_fd_flags)).map_err(|source| DaemonError::Nix {
        context: "setting FD_CLOEXEC on listener/socketpair",
        source,
    })?;

    let raw_fl = fcntl(&fd, FcntlArg::F_GETFL).map_err(|source| DaemonError::Nix {
        context: "reading listener/socketpair status flags",
        source,
    })?;
    let next_fl = OFlag::from_bits_retain(raw_fl) | OFlag::O_NONBLOCK;
    fcntl(&fd, FcntlArg::F_SETFL(next_fl)).map_err(|source| DaemonError::Nix {
        context: "setting O_NONBLOCK on listener/socketpair",
        source,
    })?;
    Ok(())
}

fn unlink_socket_if_same_inode(socket_path: &Path, expected_dev_ino: (u64, u64)) {
    if let Ok(meta) = fs::symlink_metadata(socket_path)
        && (meta.dev(), meta.ino()) == expected_dev_ino
    {
        let _ = fs::remove_file(socket_path);
    }
}
