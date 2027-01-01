use {
    crate::{
        acp::{
            AcpHolderClient, AcpHolderHello, AcpSupervisorEvent, AgentTabPhase,
            AsyncSpawnedAcpHolder,
        },
        client_conn::{ClientChannel, ClientId},
        error::DaemonError,
        git::ops::GitSummaryProbeOutcome,
        store::CanonicalWorkspacePath,
        terminal::{
            client::HolderClient,
            flow::HolderHello,
            holder::AsyncSpawnedPtyHolder,
            ring_log::RetainedScrollback,
            tab::{AttachmentId, HolderSupervisorEvent, TerminalTabPhase},
        },
        workspace::{
            coalescer::{
                RawWatchEvent, WatchCoalescerConfig, WatchTargets, WorkspaceWatchCoalescer,
            },
            watch::{
                ExternalWatchSyncOutcome, WorkspaceWatchSignal, WorkspaceWatcherHandle,
                compute_external_git_watch_specs,
            },
        },
    },
    atc_protocol::{
        FileDiff, FileReadResult, GitChanges, HarnessAvailability, HomeSubPath, RequestId,
        RpcError, TabId, WorkspaceGitSummary, WorkspaceId, WorkspacePathMatches, WorkspaceTree,
        WriteFileResult,
    },
    std::{
        collections::{HashMap, HashSet},
        path::PathBuf,
        sync::Arc,
        time::Instant,
    },
    tokio::{
        net::{TcpStream, UnixStream},
        sync::{Semaphore, mpsc, watch},
        task::JoinSet,
    },
};

pub(super) const MAX_CONCURRENT_ASYNC_RPCS: usize = 64;
pub(super) const MAX_EARLY_EVENTS_PER_WORKSPACE: usize = 128;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ClientPhase {
    AwaitingHello,
    Handshaked { subscribed: bool },
}

pub(super) struct ClientEntry {
    pub(super) phase: ClientPhase,
    pub(super) channel: ClientChannel,
    pub(super) read_eof: bool,
    pub(super) in_flight_rpcs: usize,
    pub(super) attached_tabs: HashSet<TabId>,
}

pub(super) enum AcceptedPeer {
    Unix(UnixStream),
    Tcp(TcpStream),
}

pub(super) struct PreparedWorkspaceWatch {
    pub(super) workspace_id: WorkspaceId,
    pub(super) canonical_path: CanonicalWorkspacePath,
    pub(super) targets: WatchTargets,
    pub(super) watcher: Option<WorkspaceWatcherHandle>,
    pub(super) git_summary: Option<WorkspaceGitSummary>,
}

pub(super) struct ActiveWorkspaceWatch {
    pub(super) canonical_path: CanonicalWorkspacePath,
    pub(super) watcher: Option<WorkspaceWatcherHandle>,
    pub(super) coalescer: WorkspaceWatchCoalescer,
    pub(super) has_external_watches: bool,
    pub(super) git_refresh_in_flight: bool,
    pub(super) git_refresh_dirty: bool,
    pub(super) watch_sync_in_flight: bool,
    pub(super) watch_sync_dirty: bool,
}

pub(super) struct WatchSyncCompleted {
    pub(super) workspace_id: WorkspaceId,
    pub(super) outcome: ExternalWatchSyncOutcome,
}

pub(super) struct WorkspaceWatchState {
    pub(super) watchers: HashMap<WorkspaceId, ActiveWorkspaceWatch>,
    /// Bounded buffer holding early watcher signals delivered between `WorkspaceWatcherHandle::start`
    /// in an in-flight `CreateWorkspace` worker and coordinator installation of that workspace.
    pub(super) pending_creates: HashMap<WorkspaceId, Vec<RawWatchEvent>>,
    pub(super) watch_tx: mpsc::Sender<WorkspaceWatchSignal>,
    pub(super) sync_tasks: JoinSet<WatchSyncCompleted>,
    pub(super) teardown_tasks: JoinSet<()>,
}

impl WorkspaceWatchState {
    pub(super) fn new(watch_tx: mpsc::Sender<WorkspaceWatchSignal>) -> Self {
        Self {
            watchers: HashMap::new(),
            pending_creates: HashMap::new(),
            watch_tx,
            sync_tasks: JoinSet::new(),
            teardown_tasks: JoinSet::new(),
        }
    }

    pub(super) fn register_pending_create(&mut self, workspace_id: WorkspaceId) {
        self.pending_creates.insert(workspace_id, Vec::new());
    }

    pub(super) fn take_pending_create(&mut self, workspace_id: WorkspaceId) -> Vec<RawWatchEvent> {
        self.pending_creates
            .remove(&workspace_id)
            .unwrap_or_default()
    }

    pub(super) fn ingest_signal(&mut self, signal: WorkspaceWatchSignal, now: Instant) {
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

    pub(super) fn insert_prepared(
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

    pub(super) fn schedule_external_watch_sync(&mut self, workspace_id: WorkspaceId) {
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

    pub(super) fn discard_watcher(&mut self, watcher: Option<WorkspaceWatcherHandle>) {
        if let Some(handle) = watcher {
            self.teardown_tasks.spawn_blocking(move || handle.close());
        }
    }

    pub(super) fn remove_and_teardown(&mut self, workspace_id: WorkspaceId) {
        let _ = self.pending_creates.remove(&workspace_id);
        if let Some(mut active) = self.watchers.remove(&workspace_id) {
            self.discard_watcher(active.watcher.take());
        }
    }

    pub(super) fn teardown_all(&mut self) {
        self.pending_creates.clear();
        let removed: Vec<ActiveWorkspaceWatch> =
            self.watchers.drain().map(|(_, active)| active).collect();
        for mut active in removed {
            self.discard_watcher(active.watcher.take());
        }
    }

    pub(super) fn earliest_flush_deadline(&self) -> Option<tokio::time::Instant> {
        self.watchers
            .values()
            .filter_map(|active| active.coalescer.next_deadline())
            .min()
            .map(tokio::time::Instant::from_std)
    }

    pub(super) fn drain_all_overflow_flags(&mut self, now: Instant) {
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

pub(super) struct GitRefreshCompleted {
    pub(super) workspace_id: WorkspaceId,
    pub(super) outcome: GitSummaryProbeOutcome,
}

pub(super) enum AsyncRpcOutcome {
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

pub(super) enum CoordinatorEvent {
    Accepted(AcceptedPeer),
    Client(crate::client_conn::ClientConnEvent),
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

pub(super) struct CreateTabSpawnResult {
    pub(super) tab_id: TabId,
    pub(super) holder_socket_path: PathBuf,
    pub(super) scrollback_dir: PathBuf,
    pub(super) outcome: Result<(AsyncSpawnedPtyHolder, HolderClient, HolderHello), RpcError>,
}

pub(super) struct CreateAgentTabSpawnResult {
    pub(super) tab_id: TabId,
    pub(super) holder_socket_path: PathBuf,
    pub(super) outcome: Result<(AsyncSpawnedAcpHolder, AcpHolderClient, AcpHolderHello), RpcError>,
}

/// Runtime collections and background task sets owned by the `DaemonServer::run_until` actor loop.
pub(super) struct CoordinatorRuntime {
    pub(super) clients: HashMap<ClientId, ClientEntry>,
    pub(super) tabs: HashMap<TabId, TerminalTabPhase>,
    pub(super) agent_tabs: HashMap<TabId, AgentTabPhase>,
    pub(super) watch_state: WorkspaceWatchState,
    pub(super) next_client_id: u64,
    pub(super) coord_tx: mpsc::Sender<CoordinatorEvent>,
    pub(super) client_evt_tx: mpsc::Sender<crate::client_conn::ClientConnEvent>,
    pub(super) tab_evt_tx: mpsc::Sender<HolderSupervisorEvent>,
    pub(super) agent_evt_tx: mpsc::Sender<AcpSupervisorEvent>,
    pub(super) shutdown_rx: watch::Receiver<bool>,
    pub(super) rpc_permits: Arc<Semaphore>,
    pub(super) listener_tasks: JoinSet<()>,
    pub(super) client_tasks: JoinSet<()>,
    pub(super) rpc_tasks: JoinSet<()>,
    pub(super) tab_supervisor_tasks: JoinSet<()>,
    pub(super) agent_supervisor_tasks: JoinSet<()>,
    pub(super) ring_refill_tasks: JoinSet<()>,
    pub(super) create_tab_tasks: JoinSet<CreateTabSpawnResult>,
    pub(super) close_tab_tasks: JoinSet<TabId>,
    pub(super) create_agent_tab_tasks: JoinSet<CreateAgentTabSpawnResult>,
    pub(super) close_agent_tab_tasks: JoinSet<TabId>,
    pub(super) git_refresh_tasks: JoinSet<GitRefreshCompleted>,
}

impl CoordinatorRuntime {
    pub(super) fn new(
        coord_tx: mpsc::Sender<CoordinatorEvent>,
        client_evt_tx: mpsc::Sender<crate::client_conn::ClientConnEvent>,
        tab_evt_tx: mpsc::Sender<HolderSupervisorEvent>,
        agent_evt_tx: mpsc::Sender<AcpSupervisorEvent>,
        watch_tx: mpsc::Sender<WorkspaceWatchSignal>,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Self {
        Self {
            clients: HashMap::new(),
            tabs: HashMap::new(),
            agent_tabs: HashMap::new(),
            watch_state: WorkspaceWatchState::new(watch_tx),
            next_client_id: 1,
            coord_tx,
            client_evt_tx,
            tab_evt_tx,
            agent_evt_tx,
            shutdown_rx,
            rpc_permits: Arc::new(Semaphore::new(MAX_CONCURRENT_ASYNC_RPCS)),
            listener_tasks: JoinSet::new(),
            client_tasks: JoinSet::new(),
            rpc_tasks: JoinSet::new(),
            tab_supervisor_tasks: JoinSet::new(),
            agent_supervisor_tasks: JoinSet::new(),
            ring_refill_tasks: JoinSet::new(),
            create_tab_tasks: JoinSet::new(),
            close_tab_tasks: JoinSet::new(),
            create_agent_tab_tasks: JoinSet::new(),
            close_agent_tab_tasks: JoinSet::new(),
            git_refresh_tasks: JoinSet::new(),
        }
    }
}
