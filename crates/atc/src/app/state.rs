//! Pure, sans-GPUI application state, bridge replica projection, selection reconciliation,
//! overlay stack, and banner management.

use {
    crate::{
        app::modal::{NewTabModalState, NewWorkspaceModalState},
        bridge::{
            BridgeUpdate, BridgeUpdateSeq, BridgeViewSnapshot, MachinePhase, SequencedBridgeUpdate,
        },
        components::{
            banner::{BannerKind, BannerMessage, BannerSlot},
            button::SplitMode,
        },
        config::{MachineConfig, MachineEndpoint},
    },
    atc_protocol::{
        ActivityStatus, AgentListItem, AgentsSortOrder, DaemonEvent, DaemonSnapshot, HomeSubPath,
        MachineName, SeqNo, SpacesSortOrder, TabDetails, TabId, TabRecord, WorkspaceId,
        WorkspaceListItem, apply_sequenced_event, sort_agents, sort_workspaces,
    },
    std::{
        collections::{BTreeMap, BTreeSet},
        time::Instant,
    },
};

/// Client-side composite key uniquely identifying one open workspace on a configured machine.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WorkspaceKey {
    pub machine: MachineName,
    pub workspace_id: WorkspaceId,
}

/// Client-side composite key uniquely identifying one open session tab on a configured machine.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TabKey {
    pub machine: MachineName,
    pub tab_id: TabId,
}

/// Lifecycle phase of one configured machine's UI replica inside [`AppState`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MachineReplicaPhase {
    Connecting,
    Online {
        seq: SeqNo,
        snapshot: DaemonSnapshot,
    },
    Offline {
        reason: String,
    },
}

/// Per-machine replica preserved in configured `[[machines]]` order inside [`AppState`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MachineReplica {
    pub name: MachineName,
    pub endpoint: MachineEndpoint,
    pub phase: MachineReplicaPhase,
}

impl MachineReplica {
    /// Returns `true` strictly when this machine is in [`MachineReplicaPhase::Online`].
    pub const fn is_online(&self) -> bool {
        matches!(self.phase, MachineReplicaPhase::Online { .. })
    }

    /// Returns `true` strictly when this machine is in [`MachineReplicaPhase::Offline`].
    pub const fn is_offline(&self) -> bool {
        matches!(self.phase, MachineReplicaPhase::Offline { .. })
    }

    /// Returns `true` strictly when this machine is in [`MachineReplicaPhase::Connecting`].
    pub const fn is_connecting(&self) -> bool {
        matches!(self.phase, MachineReplicaPhase::Connecting)
    }

    /// Returns the live [`DaemonSnapshot`] when `Online`, or `None` otherwise.
    pub const fn snapshot(&self) -> Option<&DaemonSnapshot> {
        match &self.phase {
            MachineReplicaPhase::Online { snapshot, .. } => Some(snapshot),
            MachineReplicaPhase::Connecting | MachineReplicaPhase::Offline { .. } => None,
        }
    }

    /// Returns the latest applied [`SeqNo`] when `Online`, or `None` otherwise.
    pub const fn seq(&self) -> Option<SeqNo> {
        match &self.phase {
            MachineReplicaPhase::Online { seq, .. } => Some(*seq),
            MachineReplicaPhase::Connecting | MachineReplicaPhase::Offline { .. } => None,
        }
    }
}

/// Topmost modal or context-menu overlay currently displayed over the main window.
#[derive(Clone, Debug, PartialEq)]
pub enum OverlayState {
    WorkspaceContextMenu {
        workspace: WorkspaceKey,
        anchor_x: f32,
        anchor_y: f32,
    },
    NewWorkspace(NewWorkspaceModalState),
    NewTab(NewTabModalState),
}

/// Structured side-effect hints emitted by [`AppState::apply_bridge_update`] and
/// [`AppState::apply_view_snapshot`] so GPUI views know when to resync or tear down tab state.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AppUpdateEffects {
    pub needs_snapshot_resync: bool,
    pub reconnected_machines: Vec<MachineName>,
    pub offline_machines: Vec<MachineName>,
    pub removed_tabs: Vec<TabKey>,
    pub removed_workspaces: Vec<WorkspaceKey>,
}

/// Pure, sans-GPUI root application state holding multi-machine replicas, selection, sorting,
/// split/merged layout mode, active overlay, and single-slot passive banner state.
#[derive(Clone, Debug, PartialEq)]
pub struct AppState {
    machines: Vec<MachineReplica>,
    applied_update_seq: BridgeUpdateSeq,
    pending_resync: bool,
    selected_workspace: Option<WorkspaceKey>,
    active_tab_by_workspace: BTreeMap<WorkspaceKey, TabId>,
    split_mode: SplitMode,
    spaces_sort: SpacesSortOrder,
    agents_sort: AgentsSortOrder,
    overlay: Option<OverlayState>,
    banner: BannerSlot,
}

impl AppState {
    /// Initializes [`AppState`] from configured `[[machines]]` entries, preserving configured
    /// order and deduplicating any duplicate [`MachineName`] by keeping the first entry.
    pub fn from_machines(machines: &[MachineConfig]) -> Self {
        let mut seen = BTreeSet::new();
        let mut replicas = Vec::with_capacity(machines.len());
        for config in machines {
            if seen.insert(config.name.clone()) {
                replicas.push(MachineReplica {
                    name: config.name.clone(),
                    endpoint: config.endpoint.clone(),
                    phase: MachineReplicaPhase::Connecting,
                });
            }
        }
        Self {
            machines: replicas,
            applied_update_seq: BridgeUpdateSeq::ZERO,
            pending_resync: false,
            selected_workspace: None,
            active_tab_by_workspace: BTreeMap::new(),
            split_mode: SplitMode::Split,
            spaces_sort: SpacesSortOrder::Alphabetical,
            agents_sort: AgentsSortOrder::CreationTime,
            overlay: None,
            banner: BannerSlot::new(),
        }
    }

    /// Returns the latest worker-side [`BridgeUpdateSeq`] watermark applied to this state.
    pub const fn applied_update_seq(&self) -> BridgeUpdateSeq {
        self.applied_update_seq
    }

    /// Returns `true` when a snapshot resynchronization was requested (via `Lagged` or reducer
    /// mismatch) and has not yet been satisfied by an up-to-date [`BridgeViewSnapshot`].
    pub const fn has_pending_resync(&self) -> bool {
        self.pending_resync
    }

    /// Returns all configured machine replicas in configured `[[machines]]` order.
    pub fn machines(&self) -> &[MachineReplica] {
        &self.machines
    }

    /// Looks up one configured machine replica by authoritative [`MachineName`].
    pub fn machine(&self, name: &MachineName) -> Option<&MachineReplica> {
        self.machines.iter().find(|replica| replica.name == *name)
    }

    /// Returns the currently selected workspace key, if any.
    pub const fn selected_workspace(&self) -> Option<&WorkspaceKey> {
        self.selected_workspace.as_ref()
    }

    /// Returns the active session [`TabId`] remembered for `workspace`, if any.
    pub fn active_tab_id(&self, workspace: &WorkspaceKey) -> Option<TabId> {
        self.active_tab_by_workspace.get(workspace).copied()
    }

    /// Returns the current manual split/merged tab-strip mode.
    pub const fn split_mode(&self) -> SplitMode {
        self.split_mode
    }

    /// Returns the current client-side `Spaces` sort order.
    pub const fn spaces_sort(&self) -> SpacesSortOrder {
        self.spaces_sort
    }

    /// Returns the current client-side `Agents` sort order.
    pub const fn agents_sort(&self) -> AgentsSortOrder {
        self.agents_sort
    }

    /// Returns the currently open modal or context-menu overlay, if any.
    pub const fn overlay(&self) -> Option<&OverlayState> {
        self.overlay.as_ref()
    }

    /// Returns a mutable reference to the currently open modal or context-menu overlay, if any.
    pub fn overlay_mut(&mut self) -> Option<&mut OverlayState> {
        self.overlay.as_mut()
    }

    /// Returns the currently active passive notification banner, if any.
    pub const fn active_banner(&self) -> Option<&BannerMessage> {
        self.banner.active()
    }

    /// Applies one [`SequencedBridgeUpdate`] notification, discarding any notification whose
    /// watermark `envelope.seq <= self.applied_update_seq`, reconciling selection and active
    /// overlays deterministically, expiring any banner past `now`, and returning
    /// [`AppUpdateEffects`].
    pub fn apply_bridge_update(
        &mut self,
        envelope: &SequencedBridgeUpdate,
        now: Instant,
    ) -> AppUpdateEffects {
        let _ = self.banner.expire(now);
        if envelope.seq <= self.applied_update_seq {
            return AppUpdateEffects::default();
        }
        self.applied_update_seq = envelope.seq;
        let mut effects = AppUpdateEffects::default();

        match &envelope.update {
            BridgeUpdate::BecameOnline {
                machine,
                seq,
                snapshot,
                ..
            }
            | BridgeUpdate::SnapshotResynced {
                machine,
                seq,
                snapshot,
            } => {
                if let Some(replica) = self.machine_mut(machine) {
                    collect_snapshot_removals(
                        machine,
                        replica.snapshot(),
                        Some(snapshot),
                        &mut effects,
                    );
                    replica.phase = MachineReplicaPhase::Online {
                        seq: *seq,
                        snapshot: snapshot.clone(),
                    };
                    effects.reconnected_machines.push(machine.clone());
                }
            },

            BridgeUpdate::DaemonEventApplied {
                machine,
                seq,
                event,
            } => {
                if let Some(replica) = self.machine_mut(machine) {
                    match &mut replica.phase {
                        MachineReplicaPhase::Online {
                            seq: local_seq,
                            snapshot,
                        } => {
                            if apply_sequenced_event(snapshot, local_seq, *seq, event).is_ok() {
                                match event {
                                    DaemonEvent::WorkspaceRemoved { workspace_id } => {
                                        effects.removed_workspaces.push(WorkspaceKey {
                                            machine: machine.clone(),
                                            workspace_id: *workspace_id,
                                        });
                                    },
                                    DaemonEvent::TabRemoved { tab_id } => {
                                        effects.removed_tabs.push(TabKey {
                                            machine: machine.clone(),
                                            tab_id: *tab_id,
                                        });
                                    },
                                    DaemonEvent::WorkspaceUpserted { .. }
                                    | DaemonEvent::TabUpserted { .. }
                                    | DaemonEvent::AgentUpdated { .. }
                                    | DaemonEvent::WorkspaceFilesChanged { .. } => {},
                                }
                            } else {
                                effects.needs_snapshot_resync = true;
                            }
                        },
                        MachineReplicaPhase::Connecting | MachineReplicaPhase::Offline { .. } => {
                            effects.needs_snapshot_resync = true;
                        },
                    }
                }
            },

            BridgeUpdate::WentOffline {
                machine, reason, ..
            } => {
                if let Some(replica) = self.machine_mut(machine) {
                    collect_snapshot_removals(machine, replica.snapshot(), None, &mut effects);
                    replica.phase = MachineReplicaPhase::Offline {
                        reason: reason.clone(),
                    };
                    effects.offline_machines.push(machine.clone());
                }
            },

            BridgeUpdate::ResyncRequested { .. } | BridgeUpdate::UnexpectedRpcResponse { .. } => {},

            BridgeUpdate::Lagged { .. } => {
                effects.needs_snapshot_resync = true;
            },
        }

        if effects.needs_snapshot_resync {
            self.pending_resync = true;
        }
        self.reconcile_selection();
        effects
    }

    /// Replaces machine replicas cleanly from a [`BridgeViewSnapshot`] while preserving configured
    /// machine order, reporting removed tabs and workspaces, and reconciling selection and overlays.
    ///
    /// Discards stale snapshots whose [`BridgeViewSnapshot::update_seq`] is strictly less than
    /// [`Self::applied_update_seq`]. If a recovery resync is still pending
    /// ([`Self::has_pending_resync`]), preserves `pending_resync` and returns
    /// `needs_snapshot_resync = true` so the caller retries fetching a newer snapshot rather than
    /// silently abandoning recovery.
    pub fn apply_view_snapshot(&mut self, view: &BridgeViewSnapshot) -> AppUpdateEffects {
        if view.update_seq() < self.applied_update_seq {
            return AppUpdateEffects {
                needs_snapshot_resync: self.pending_resync,
                ..AppUpdateEffects::default()
            };
        }
        self.applied_update_seq = view.update_seq();
        self.pending_resync = false;
        let mut effects = AppUpdateEffects::default();

        for replica in &mut self.machines {
            let next_phase = match view.machine(&replica.name) {
                Some(machine_view) => match &machine_view.phase {
                    MachinePhase::Connecting { .. } => MachineReplicaPhase::Connecting,
                    MachinePhase::Online { sequenced, .. } => MachineReplicaPhase::Online {
                        seq: sequenced.seq(),
                        snapshot: sequenced.snapshot().clone(),
                    },
                    MachinePhase::Offline { last_error, .. } => MachineReplicaPhase::Offline {
                        reason: last_error.clone().unwrap_or_default(),
                    },
                },
                None => MachineReplicaPhase::Offline {
                    reason: String::new(),
                },
            };

            let next_snapshot = match &next_phase {
                MachineReplicaPhase::Online { snapshot, .. } => Some(snapshot),
                MachineReplicaPhase::Connecting | MachineReplicaPhase::Offline { .. } => None,
            };
            collect_snapshot_removals(
                &replica.name,
                replica.snapshot(),
                next_snapshot,
                &mut effects,
            );
            match &next_phase {
                MachineReplicaPhase::Online { .. } => {
                    if replica.phase != next_phase {
                        effects.reconnected_machines.push(replica.name.clone());
                    }
                },
                MachineReplicaPhase::Connecting | MachineReplicaPhase::Offline { .. } => {
                    if replica.is_online() {
                        effects.offline_machines.push(replica.name.clone());
                    }
                },
            }
            replica.phase = next_phase;
        }

        self.reconcile_selection();
        effects
    }

    /// Selects `key` if that workspace exists on an `Online` machine, ensuring its active tab is
    /// populated if the workspace has open tabs.
    pub fn select_workspace(&mut self, key: WorkspaceKey) -> bool {
        if !self.workspace_exists_online(&key) {
            return false;
        }
        self.selected_workspace = Some(key.clone());
        self.ensure_workspace_active_tab(&key);
        true
    }

    /// Selects both `workspace` and `tab_id` if `tab_id` belongs to `workspace` on an `Online`
    /// machine.
    pub fn select_tab(&mut self, workspace: WorkspaceKey, tab_id: TabId) -> bool {
        let exists = self
            .machine(&workspace.machine)
            .and_then(MachineReplica::snapshot)
            .is_some_and(|snapshot| {
                snapshot
                    .workspaces
                    .iter()
                    .any(|ws| ws.workspace_id == workspace.workspace_id)
                    && snapshot.tabs.iter().any(|tab| {
                        tab.tab_id == tab_id && tab.workspace_id == workspace.workspace_id
                    })
            });
        if !exists {
            return false;
        }
        self.selected_workspace = Some(workspace.clone());
        let _ = self.active_tab_by_workspace.insert(workspace, tab_id);
        true
    }

    /// Looks up the open `Agent` tab `tab_id` on `machine`, selects its parent workspace, and
    /// focuses `tab_id` per Section `5.4.3` of `docs/spec.md`.
    pub fn focus_agent(&mut self, machine: &MachineName, tab_id: TabId) -> bool {
        let workspace_id = self
            .machine(machine)
            .and_then(MachineReplica::snapshot)
            .and_then(|snapshot| {
                snapshot.tabs.iter().find_map(|tab| {
                    (tab.tab_id == tab_id && matches!(tab.details, TabDetails::Agent(_)))
                        .then_some(tab.workspace_id)
                })
            });
        let Some(workspace_id) = workspace_id else {
            return false;
        };
        self.select_tab(
            WorkspaceKey {
                machine: machine.clone(),
                workspace_id,
            },
            tab_id,
        )
    }

    /// Cycles the `Spaces` sidebar sort order (`Alphabetical` <-> `MostRecent`).
    pub fn cycle_spaces_sort(&mut self) {
        self.spaces_sort = self.spaces_sort.cycle();
    }

    /// Cycles the `Agents` sidebar sort order (`CreationTime` <-> `MostRecent`).
    pub fn cycle_agents_sort(&mut self) {
        self.agents_sort = self.agents_sort.cycle();
    }

    /// Toggles between `Split` and `Merged` tab-strip modes.
    pub fn toggle_split_mode(&mut self) {
        self.split_mode = self.split_mode.toggle();
    }

    /// Returns `true` strictly when at least one workspace is open across online machines.
    pub fn is_split_toggle_visible(&self) -> bool {
        self.machines.iter().any(|replica| {
            replica
                .snapshot()
                .is_some_and(|snapshot| !snapshot.workspaces.is_empty())
        })
    }

    /// Opens the `New Workspace` modal preferring the currently selected workspace's host.
    pub fn open_new_workspace_modal(&mut self) {
        let preferred_host = self.selected_workspace.as_ref().map(|ws| &ws.machine);
        let online_hosts = self.online_machines();
        let modal = NewWorkspaceModalState::new(preferred_host, &online_hosts);
        self.overlay = Some(OverlayState::NewWorkspace(modal));
    }

    /// Opens the `New Tab` modal for `workspace` if it exists on an `Online` machine.
    pub fn open_new_tab_modal(&mut self, workspace: WorkspaceKey) -> bool {
        let Some(snapshot) = self
            .machine(&workspace.machine)
            .and_then(MachineReplica::snapshot)
        else {
            return false;
        };
        if !snapshot
            .workspaces
            .iter()
            .any(|ws| ws.workspace_id == workspace.workspace_id)
        {
            return false;
        }
        let modal = NewTabModalState::new(workspace, &snapshot.configured_harnesses);
        self.overlay = Some(OverlayState::NewTab(modal));
        true
    }

    /// Opens the `WorkspaceContextMenu` for `workspace` at `(anchor_x, anchor_y)` if online.
    pub fn open_workspace_context_menu(
        &mut self,
        workspace: WorkspaceKey,
        anchor_x: f32,
        anchor_y: f32,
    ) -> bool {
        if !self.workspace_exists_online(&workspace) {
            return false;
        }
        self.overlay = Some(OverlayState::WorkspaceContextMenu {
            workspace,
            anchor_x,
            anchor_y,
        });
        true
    }

    /// Unconditionally closes any open modal or context-menu overlay.
    pub fn close_overlay(&mut self) {
        self.overlay = None;
    }

    /// Dismisses the topmost UI layer per Section `5.4.4` of `docs/spec.md`: if the `New Workspace`
    /// modal has an open dropdown (`Host` or `Path`), closes solely that dropdown; otherwise closes
    /// the open modal or context menu. Returns `true` if anything was dismissed.
    pub fn dismiss_topmost_overlay(&mut self) -> bool {
        match &mut self.overlay {
            Some(OverlayState::NewWorkspace(modal)) => {
                if modal.dismiss_topmost() {
                    true
                } else {
                    self.overlay = None;
                    true
                }
            },
            Some(_) => {
                self.overlay = None;
                true
            },
            None => false,
        }
    }

    /// Installs a passive notification banner (replacing any active banner) and returns its ID.
    pub fn push_banner(&mut self, kind: BannerKind, text: &str, now: Instant) -> u64 {
        self.banner.push(kind, text, now).id
    }

    /// Unconditionally dismisses any active passive banner.
    pub fn dismiss_banner(&mut self) {
        let _ = self.banner.dismiss();
    }

    /// Dismisses the active passive banner solely if its ID equals `id`.
    pub fn dismiss_banner_if_id(&mut self, id: u64) -> bool {
        self.banner.dismiss_if_id(id)
    }

    /// Clears the active passive banner if `now >= expires_at`.
    pub fn expire_banner(&mut self, now: Instant) -> bool {
        self.banner.expire(now)
    }

    /// Zero-clone borrowed projection of all open workspaces across all `Online` machines sorted
    /// by `self.spaces_sort` via [`atc_protocol::sort_workspaces`].
    pub fn sorted_workspaces(&self) -> Vec<WorkspaceListItem<'_>> {
        let total = self
            .machines
            .iter()
            .filter_map(MachineReplica::snapshot)
            .map(|snapshot| snapshot.workspaces.len())
            .sum();
        let mut items = Vec::with_capacity(total);

        for replica in &self.machines {
            let Some(snapshot) = replica.snapshot() else {
                continue;
            };
            let machine_name = &replica.name;
            for workspace in &snapshot.workspaces {
                items.push(WorkspaceListItem {
                    machine_name,
                    workspace,
                });
            }
        }

        sort_workspaces(self.spaces_sort, &mut items);
        items
    }

    /// Zero-clone borrowed projection of all open `Agent` tabs across all `Online` machines sorted
    /// by `self.agents_sort` via [`atc_protocol::sort_agents`].
    pub fn sorted_agents(&self) -> Vec<AgentListItem<'_>> {
        let mut items = Vec::new();

        for replica in &self.machines {
            let Some(snapshot) = replica.snapshot() else {
                continue;
            };
            let machine_name = &replica.name;
            for tab in &snapshot.tabs {
                if !matches!(tab.details, TabDetails::Agent(_)) {
                    continue;
                }
                if let Some(workspace) = snapshot
                    .workspaces
                    .iter()
                    .find(|ws| ws.workspace_id == tab.workspace_id)
                {
                    items.push(AgentListItem {
                        machine_name,
                        workspace_sub_path: &workspace.sub_path,
                        tab,
                    });
                }
            }
        }

        sort_agents(self.agents_sort, &mut items);
        items
    }

    /// Returns names of all configured machines currently `Offline` or `Connecting` (shown as
    /// offline rows in the sidebar per Section `5.4.1` until `GetSnapshot` succeeds).
    pub fn offline_or_connecting_machines(&self) -> Vec<&MachineName> {
        self.machines
            .iter()
            .filter(|replica| !replica.is_online())
            .map(|replica| &replica.name)
            .collect()
    }

    /// Returns names of all configured machines currently `Online` in configured order.
    pub fn online_machines(&self) -> Vec<&MachineName> {
        self.machines
            .iter()
            .filter(|replica| replica.is_online())
            .map(|replica| &replica.name)
            .collect()
    }

    /// Computes the deterministic rolled-up [`ActivityStatus`] for `key`, or `None` if absent or
    /// its machine is not `Online`.
    pub fn workspace_activity_status(&self, key: &WorkspaceKey) -> Option<ActivityStatus> {
        let snapshot = self.machine(&key.machine)?.snapshot()?;
        if !snapshot
            .workspaces
            .iter()
            .any(|ws| ws.workspace_id == key.workspace_id)
        {
            return None;
        }
        Some(snapshot.workspace_activity_status(key.workspace_id))
    }

    /// Returns all open session tabs (`Terminal` and `Agent`) belonging to `key` on an `Online`
    /// machine.
    pub fn workspace_tabs(&self, key: &WorkspaceKey) -> Vec<&TabRecord> {
        let Some(snapshot) = self
            .machine(&key.machine)
            .and_then(MachineReplica::snapshot)
        else {
            return Vec::new();
        };
        if !snapshot
            .workspaces
            .iter()
            .any(|ws| ws.workspace_id == key.workspace_id)
        {
            return Vec::new();
        }
        snapshot
            .tabs
            .iter()
            .filter(|tab| tab.workspace_id == key.workspace_id)
            .collect()
    }

    /// Returns the count of open session tabs $n_{\text{tabs}}(W)$ belonging to `key`.
    pub fn workspace_open_tab_count(&self, key: &WorkspaceKey) -> u32 {
        u32::try_from(self.workspace_tabs(key).len()).unwrap_or(u32::MAX)
    }

    /// Returns the currently focused session [`TabRecord`] inside the selected workspace, if any.
    pub fn active_tab(&self) -> Option<&TabRecord> {
        let ws_key = self.selected_workspace.as_ref()?;
        let tab_id = self.active_tab_by_workspace.get(ws_key).copied()?;
        let snapshot = self.machine(&ws_key.machine)?.snapshot()?;
        snapshot
            .tabs
            .iter()
            .find(|tab| tab.tab_id == tab_id && tab.workspace_id == ws_key.workspace_id)
    }

    /// Returns the display title of a workspace (`"~"` when empty, otherwise its final segment).
    pub fn workspace_display_title(sub_path: &HomeSubPath) -> &str {
        sub_path.segments().last().unwrap_or("~")
    }

    fn machine_mut(&mut self, name: &MachineName) -> Option<&mut MachineReplica> {
        self.machines
            .iter_mut()
            .find(|replica| replica.name == *name)
    }

    fn workspace_exists_online(&self, key: &WorkspaceKey) -> bool {
        self.machine(&key.machine)
            .and_then(MachineReplica::snapshot)
            .is_some_and(|snapshot| {
                snapshot
                    .workspaces
                    .iter()
                    .any(|ws| ws.workspace_id == key.workspace_id)
            })
    }

    fn ensure_workspace_active_tab(&mut self, key: &WorkspaceKey) {
        let tabs = self.workspace_tabs(key);
        let current_valid = self
            .active_tab_by_workspace
            .get(key)
            .is_some_and(|&active_id| tabs.iter().any(|tab| tab.tab_id == active_id));
        if current_valid {
            return;
        }
        if let Some(first_tab) = tabs.first() {
            let _ = self
                .active_tab_by_workspace
                .insert(key.clone(), first_tab.tab_id);
        } else {
            let _ = self.active_tab_by_workspace.remove(key);
        }
    }

    fn reconcile_selection(&mut self) {
        // 1. Reconcile selected workspace against currently online workspaces.
        let selected_valid = self
            .selected_workspace
            .as_ref()
            .is_some_and(|key| self.workspace_exists_online(key));
        if !selected_valid {
            self.selected_workspace = self.sorted_workspaces().first().map(|item| WorkspaceKey {
                machine: item.machine_name.clone(),
                workspace_id: item.workspace.workspace_id,
            });
        }

        // 2. Prune removed/offline workspace entries and fall back stale active tabs.
        let keys: Vec<WorkspaceKey> = self.active_tab_by_workspace.keys().cloned().collect();
        for key in keys {
            if !self.workspace_exists_online(&key) {
                let _ = self.active_tab_by_workspace.remove(&key);
            } else {
                self.ensure_workspace_active_tab(&key);
            }
        }
        if let Some(selected) = self.selected_workspace.clone() {
            self.ensure_workspace_active_tab(&selected);
        }

        // 3. Reconcile active overlay against current online machines and workspaces.
        let dismiss_overlay = match &self.overlay {
            Some(OverlayState::WorkspaceContextMenu { workspace, .. }) => {
                !self.workspace_exists_online(workspace)
            },
            Some(OverlayState::NewTab(modal)) => !self.workspace_exists_online(modal.workspace()),
            Some(OverlayState::NewWorkspace(_)) | None => false,
        };
        if dismiss_overlay {
            self.overlay = None;
        } else if let Some(OverlayState::NewWorkspace(_)) = &self.overlay {
            let online: Vec<MachineName> = self.online_machines().into_iter().cloned().collect();
            let refs: Vec<&MachineName> = online.iter().collect();
            if let Some(OverlayState::NewWorkspace(modal)) = &mut self.overlay {
                modal.reconcile_online_hosts(&refs);
            }
        } else if let Some(OverlayState::NewTab(modal)) = &self.overlay {
            let harnesses = self
                .machine(&modal.workspace().machine)
                .and_then(MachineReplica::snapshot)
                .map(|snap| snap.configured_harnesses.clone());
            if let (Some(harnesses), Some(OverlayState::NewTab(modal_mut))) =
                (harnesses, &mut self.overlay)
            {
                modal_mut.reconcile_harnesses(&harnesses);
            }
        }
    }
}

fn collect_snapshot_removals(
    machine: &MachineName,
    old_snapshot: Option<&DaemonSnapshot>,
    new_snapshot: Option<&DaemonSnapshot>,
    effects: &mut AppUpdateEffects,
) {
    let Some(old) = old_snapshot else {
        return;
    };

    for ws in &old.workspaces {
        let still_present = new_snapshot.is_some_and(|next| {
            next.workspaces
                .iter()
                .any(|candidate| candidate.workspace_id == ws.workspace_id)
        });
        if !still_present {
            effects.removed_workspaces.push(WorkspaceKey {
                machine: machine.clone(),
                workspace_id: ws.workspace_id,
            });
        }
    }

    for tab in &old.tabs {
        let still_present = new_snapshot.is_some_and(|next| {
            next.tabs
                .iter()
                .any(|candidate| candidate.tab_id == tab.tab_id)
        });
        if !still_present {
            effects.removed_tabs.push(TabKey {
                machine: machine.clone(),
                tab_id: tab.tab_id,
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::bridge::{ClientBridgeState, ServerHelloMeta},
        atc_protocol::{
            AgentTabMeta, AgentUpdate, BootId, ClientControl, ClientFrame, HarnessKind,
            PROTOCOL_VERSION, RequestOp, ResponseBody, ServerControl, ServerFrame, UtcTimestamp,
            WorkspaceRecord,
        },
        core::time::Duration,
        proptest::prelude::*,
    };

    fn machine_cfg(
        name: &str,
        endpoint: &str,
    ) -> Result<MachineConfig, Box<dyn core::error::Error>> {
        Ok(MachineConfig {
            name: MachineName::try_new(name)?,
            endpoint: MachineEndpoint::parse(endpoint)?,
        })
    }

    fn ts(ms: i64) -> Result<UtcTimestamp, atc_protocol::ProtocolError> {
        UtcTimestamp::from_unix_millis(1_798_600_000_000 + ms)
    }

    fn ws(
        id: u8,
        sub_path: &str,
        created_ms: i64,
        updated_ms: i64,
    ) -> Result<WorkspaceRecord, atc_protocol::ProtocolError> {
        Ok(WorkspaceRecord {
            workspace_id: WorkspaceId::from_bytes([id; 16]),
            sub_path: HomeSubPath::try_new(sub_path)?,
            git_summary: None,
            created_at_utc: ts(created_ms)?,
            updated_at_utc: ts(updated_ms)?,
        })
    }

    fn terminal_tab(
        tab_id: u8,
        ws_id: u8,
        created_ms: i64,
    ) -> Result<TabRecord, atc_protocol::ProtocolError> {
        let stamp = ts(created_ms)?;
        Ok(TabRecord {
            tab_id: TabId::from_bytes([tab_id; 16]),
            workspace_id: WorkspaceId::from_bytes([ws_id; 16]),
            title: "Terminal".to_owned(),
            details: TabDetails::Terminal,
            created_at_utc: stamp.clone(),
            updated_at_utc: stamp,
        })
    }

    fn agent_tab(
        tab_id: u8,
        ws_id: u8,
        title: &str,
        status: ActivityStatus,
        prompt_count: u64,
        status_seq: u64,
        created_ms: i64,
        updated_ms: i64,
    ) -> Result<TabRecord, atc_protocol::ProtocolError> {
        Ok(TabRecord {
            tab_id: TabId::from_bytes([tab_id; 16]),
            workspace_id: WorkspaceId::from_bytes([ws_id; 16]),
            title: title.to_owned(),
            details: TabDetails::Agent(AgentTabMeta {
                harness: HarnessKind::Agy,
                acp_session_id: Some(format!("sess-{tab_id}")),
                status,
                prompt_count,
                status_updated_seq: SeqNo::new(status_seq),
                status_updated_at_utc: ts(updated_ms)?,
            }),
            created_at_utc: ts(created_ms)?,
            updated_at_utc: ts(updated_ms)?,
        })
    }

    fn sequenced(update_seq: u64, update: BridgeUpdate) -> SequencedBridgeUpdate {
        SequencedBridgeUpdate {
            seq: BridgeUpdateSeq::new(update_seq),
            update,
        }
    }

    fn online_update(
        update_seq: u64,
        machine: &MachineName,
        seq: u64,
        snapshot: DaemonSnapshot,
    ) -> Result<SequencedBridgeUpdate, atc_protocol::ProtocolError> {
        Ok(sequenced(update_seq, BridgeUpdate::BecameOnline {
            machine: machine.clone(),
            hello: ServerHelloMeta {
                protocol_version: PROTOCOL_VERSION,
                server_machine_name: machine.clone(),
                boot_id: BootId::try_new("boot-1")?,
            },
            seq: SeqNo::new(seq),
            snapshot,
            reboot_detected: false,
        }))
    }

    #[test]
    fn from_machines_deduplicates_preserves_order_and_sets_defaults()
    -> Result<(), Box<dyn core::error::Error>> {
        let state = AppState::from_machines(&[
            machine_cfg("workstation", "unix:///tmp/a.sock")?,
            machine_cfg("host-b", "tcp://100.64.0.2:7640")?,
            machine_cfg("workstation", "unix:///tmp/dup.sock")?,
            machine_cfg("host-a", "tcp://100.64.0.1:7640")?,
        ]);

        let names: Vec<&str> = state.machines().iter().map(|m| m.name.as_str()).collect();
        assert_eq!(names, vec!["workstation", "host-b", "host-a"]);
        assert_eq!(state.split_mode(), SplitMode::Split);
        assert_eq!(state.spaces_sort(), SpacesSortOrder::Alphabetical);
        assert_eq!(state.agents_sort(), AgentsSortOrder::CreationTime);
        assert_eq!(state.selected_workspace(), None);
        assert_eq!(state.active_tab(), None);
        assert!(state.active_banner().is_none());
        assert!(!state.is_split_toggle_visible());
        assert_eq!(state.offline_or_connecting_machines().len(), 3);
        assert!(state.online_machines().is_empty());

        assert_eq!(AppState::workspace_display_title(&HomeSubPath::root()), "~");
        assert_eq!(
            AppState::workspace_display_title(&HomeSubPath::try_new("atc")?),
            "atc"
        );
        assert_eq!(
            AppState::workspace_display_title(&HomeSubPath::try_new("workspace/local/atc")?),
            "atc"
        );
        Ok(())
    }

    #[test]
    fn bridge_updates_reconcile_selection_tabs_overlays_and_effects()
    -> Result<(), Box<dyn core::error::Error>> {
        let host_a = MachineName::try_new("host-a")?;
        let host_b = MachineName::try_new("host-b")?;
        let mut state = AppState::from_machines(&[
            machine_cfg("host-a", "tcp://100.64.0.1:7640")?,
            machine_cfg("host-b", "tcp://100.64.0.2:7640")?,
        ]);
        let t0 = Instant::now();

        let snap_a = DaemonSnapshot {
            configured_harnesses: vec![HarnessKind::Agy],
            workspaces: vec![ws(1, "alpha", 10, 10)?],
            tabs: vec![
                terminal_tab(11, 1, 10)?,
                agent_tab(12, 1, "Fix bug", ActivityStatus::Working, 1, 2, 20, 20)?,
            ],
        };
        let snap_b = DaemonSnapshot {
            configured_harnesses: vec![HarnessKind::Opencode],
            workspaces: vec![ws(2, "beta", 30, 30)?],
            tabs: vec![terminal_tab(21, 2, 30)?],
        };

        let fx_a = state.apply_bridge_update(&online_update(1, &host_a, 2, snap_a)?, t0);
        assert_eq!(fx_a.reconnected_machines, vec![host_a.clone()]);
        assert!(fx_a.offline_machines.is_empty());
        assert!(!fx_a.needs_snapshot_resync);
        assert!(state.is_split_toggle_visible());

        let ws_a = WorkspaceKey {
            machine: host_a.clone(),
            workspace_id: WorkspaceId::from_bytes([1; 16]),
        };
        let ws_b = WorkspaceKey {
            machine: host_b.clone(),
            workspace_id: WorkspaceId::from_bytes([2; 16]),
        };
        assert_eq!(state.selected_workspace(), Some(&ws_a));
        assert_eq!(
            state.active_tab_id(&ws_a),
            Some(TabId::from_bytes([11; 16]))
        );
        assert_eq!(state.workspace_open_tab_count(&ws_a), 2);
        assert_eq!(
            state.workspace_activity_status(&ws_a),
            Some(ActivityStatus::Working)
        );

        // Bring host-b online; selection stays on ws_a.
        let _ = state.apply_bridge_update(&online_update(2, &host_b, 1, snap_b)?, t0);
        assert_eq!(state.selected_workspace(), Some(&ws_a));

        // focus_agent switches to agent tab 12; rejects terminal tab 11.
        assert!(!state.focus_agent(&host_a, TabId::from_bytes([11; 16])));
        assert!(state.focus_agent(&host_a, TabId::from_bytes([12; 16])));
        assert_eq!(
            state.active_tab_id(&ws_a),
            Some(TabId::from_bytes([12; 16]))
        );

        // DaemonEventApplied: AgentUpdated transitions status to Done at seq 3.
        let fx_ev = state.apply_bridge_update(
            &sequenced(3, BridgeUpdate::DaemonEventApplied {
                machine: host_a.clone(),
                seq: SeqNo::new(3),
                event: DaemonEvent::AgentUpdated {
                    tab_id: TabId::from_bytes([12; 16]),
                    updated_at_utc: ts(100)?,
                    update: AgentUpdate::TurnFinished,
                },
            }),
            t0,
        );
        assert!(!fx_ev.needs_snapshot_resync);
        assert_eq!(
            state.workspace_activity_status(&ws_a),
            Some(ActivityStatus::Done)
        );

        // DaemonEventApplied: removing active tab 12 falls back to tab 11 and reports removed_tabs.
        let fx_rm = state.apply_bridge_update(
            &sequenced(4, BridgeUpdate::DaemonEventApplied {
                machine: host_a.clone(),
                seq: SeqNo::new(4),
                event: DaemonEvent::TabRemoved {
                    tab_id: TabId::from_bytes([12; 16]),
                },
            }),
            t0,
        );
        assert_eq!(fx_rm.removed_tabs, vec![TabKey {
            machine: host_a.clone(),
            tab_id: TabId::from_bytes([12; 16]),
        }]);
        assert_eq!(
            state.active_tab_id(&ws_a),
            Some(TabId::from_bytes([11; 16]))
        );

        // Unexpected sequence gap / reducer error requests snapshot resync without corrupting replica.
        let fx_gap = state.apply_bridge_update(
            &sequenced(5, BridgeUpdate::DaemonEventApplied {
                machine: host_a.clone(),
                seq: SeqNo::new(99),
                event: DaemonEvent::TabRemoved {
                    tab_id: TabId::from_bytes([11; 16]),
                },
            }),
            t0,
        );
        assert!(fx_gap.needs_snapshot_resync);
        assert_eq!(state.workspace_open_tab_count(&ws_a), 1);

        // Open WorkspaceContextMenu on ws_a, then take host-a offline -> overlay dismissed, selection
        // falls back to ws_b, removed workspaces/tabs reported, active_tab_by_workspace pruned.
        assert!(state.open_workspace_context_menu(ws_a.clone(), 12.0, 24.0));
        let fx_off = state.apply_bridge_update(
            &sequenced(6, BridgeUpdate::WentOffline {
                machine: host_a.clone(),
                attempt: 1,
                next_retry_at: t0 + Duration::from_millis(500),
                reason: "reset".to_owned(),
            }),
            t0,
        );
        assert_eq!(fx_off.offline_machines, vec![host_a.clone()]);
        assert!(fx_off.reconnected_machines.is_empty());
        assert_eq!(fx_off.removed_workspaces, vec![ws_a.clone()]);
        assert_eq!(fx_off.removed_tabs, vec![TabKey {
            machine: host_a.clone(),
            tab_id: TabId::from_bytes([11; 16]),
        }]);
        assert!(state.overlay().is_none());
        assert_eq!(state.selected_workspace(), Some(&ws_b));
        assert_eq!(state.active_tab_id(&ws_a), None);
        assert_eq!(
            state.active_tab_id(&ws_b),
            Some(TabId::from_bytes([21; 16]))
        );

        // Lagged sets needs_snapshot_resync; ResyncRequested and UnexpectedRpcResponse do not.
        let fx_lag =
            state.apply_bridge_update(&sequenced(7, BridgeUpdate::Lagged { dropped_count: 5 }), t0);
        assert!(fx_lag.needs_snapshot_resync);

        let fx_resync_req = state.apply_bridge_update(
            &sequenced(8, BridgeUpdate::ResyncRequested {
                machine: host_b.clone(),
                expected_seq: Some(SeqNo::new(2)),
                received_seq: SeqNo::new(4),
                reason: "gap".to_owned(),
            }),
            t0,
        );
        assert!(!fx_resync_req.needs_snapshot_resync);

        let fx_unexp = state.apply_bridge_update(
            &sequenced(9, BridgeUpdate::UnexpectedRpcResponse {
                machine: host_b.clone(),
                request_id: atc_protocol::RequestId::new(77),
            }),
            t0,
        );
        assert!(!fx_unexp.needs_snapshot_resync);

        // SnapshotResynced replacing host-b with empty snapshot clears selection and hides split toggle.
        let fx_empty = state.apply_bridge_update(
            &sequenced(10, BridgeUpdate::SnapshotResynced {
                machine: host_b.clone(),
                seq: SeqNo::new(5),
                snapshot: DaemonSnapshot::default(),
            }),
            t0,
        );
        assert_eq!(fx_empty.reconnected_machines, vec![host_b]);
        assert_eq!(fx_empty.removed_workspaces, vec![ws_b]);
        assert_eq!(state.selected_workspace(), None);
        assert!(!state.is_split_toggle_visible());
        Ok(())
    }

    #[test]
    fn dismiss_topmost_overlay_prioritizes_dropdown_before_modal_and_reconciles_hosts()
    -> Result<(), Box<dyn core::error::Error>> {
        let host_a = MachineName::try_new("host-a")?;
        let host_b = MachineName::try_new("host-b")?;
        let mut state = AppState::from_machines(&[
            machine_cfg("host-a", "tcp://100.64.0.1:7640")?,
            machine_cfg("host-b", "tcp://100.64.0.2:7640")?,
        ]);
        let t0 = Instant::now();

        let _ = state.apply_bridge_update(
            &online_update(1, &host_a, 1, DaemonSnapshot::default())?,
            t0,
        );
        let _ = state.apply_bridge_update(
            &online_update(2, &host_b, 1, DaemonSnapshot::default())?,
            t0,
        );

        assert!(!state.dismiss_topmost_overlay());
        state.open_new_workspace_modal();
        if let Some(OverlayState::NewWorkspace(modal)) = state.overlay_mut() {
            assert_eq!(modal.selected_host(), Some(&host_a));
            modal.toggle_host_dropdown();
        }

        // Taking host-a offline reconciles modal selected_host to host-b without closing modal.
        let _ = state.apply_bridge_update(
            &sequenced(3, BridgeUpdate::WentOffline {
                machine: host_a,
                attempt: 1,
                next_retry_at: t0 + Duration::from_millis(500),
                reason: "down".to_owned(),
            }),
            t0,
        );
        let Some(OverlayState::NewWorkspace(modal)) = state.overlay() else {
            return Err("expected NewWorkspace modal to remain open".into());
        };
        assert_eq!(modal.selected_host(), Some(&host_b));

        // First Escape closes Host dropdown; second Escape closes modal; third returns false.
        assert!(state.dismiss_topmost_overlay());
        assert!(matches!(
            state.overlay(),
            Some(OverlayState::NewWorkspace(_))
        ));
        assert!(state.dismiss_topmost_overlay());
        assert!(state.overlay().is_none());
        assert!(!state.dismiss_topmost_overlay());
        Ok(())
    }

    #[test]
    fn apply_view_snapshot_replaces_replicas_and_reports_removals()
    -> Result<(), Box<dyn core::error::Error>> {
        let cfgs = vec![
            machine_cfg("host-a", "tcp://100.64.0.1:7640")?,
            machine_cfg("host-b", "tcp://100.64.0.2:7640")?,
        ];
        let host_a = MachineName::try_new("host-a")?;
        let host_b = MachineName::try_new("host-b")?;
        let t0 = Instant::now();

        let mut app = AppState::from_machines(&cfgs);
        let _ = app.apply_bridge_update(
            &online_update(1, &host_a, 1, DaemonSnapshot {
                configured_harnesses: vec![HarnessKind::Agy, HarnessKind::Opencode],
                workspaces: vec![ws(1, "old-ws", 10, 10)?, ws(2, "kept-ws", 20, 20)?],
                tabs: vec![terminal_tab(10, 1, 10)?, terminal_tab(20, 2, 20)?],
            })?,
            t0,
        );

        let ws1 = WorkspaceKey {
            machine: host_a.clone(),
            workspace_id: WorkspaceId::from_bytes([1; 16]),
        };
        let ws2 = WorkspaceKey {
            machine: host_a.clone(),
            workspace_id: WorkspaceId::from_bytes([2; 16]),
        };
        // Reject selecting a tab belonging to another workspace, and open NewTab on ws1.
        assert!(!app.select_tab(ws2.clone(), TabId::from_bytes([10; 16])));
        assert!(app.open_new_tab_modal(ws1.clone()));

        // Build a pure BridgeViewSnapshot where host-a dropped ws1 (kept ws2) and host-b is Offline.
        let mut bridge = ClientBridgeState::from_machines(&cfgs)?;
        let _ = bridge.on_transport_connected(&host_a)?;
        let hello = bridge.on_server_frame(
            &host_a,
            ServerFrame::Control(ServerControl::Hello {
                protocol_version: PROTOCOL_VERSION,
                machine_name: host_a.clone(),
                boot_id: BootId::try_new("boot-a")?,
            }),
            t0,
        )?;
        let Some(crate::bridge::BridgeAction {
            action:
                crate::bridge::MachineAction::SendFrame(ClientFrame::Control(ClientControl::Request {
                    id: snap_id,
                    op: RequestOp::GetSnapshot,
                })),
            ..
        }) = hello.actions.first()
        else {
            return Err("expected GetSnapshot request".into());
        };
        let _ = bridge.on_server_frame(
            &host_a,
            ServerFrame::Control(ServerControl::Response {
                id: *snap_id,
                result: Ok(ResponseBody::Snapshot {
                    seq: SeqNo::new(2),
                    snapshot: DaemonSnapshot {
                        configured_harnesses: vec![HarnessKind::Agy],
                        workspaces: vec![ws(2, "kept-ws", 20, 20)?],
                        tabs: vec![terminal_tab(20, 2, 20)?],
                    },
                }),
            }),
            t0,
        )?;
        let _ = bridge.on_transport_disconnected(&host_b, "unreachable", t0)?;

        let view = BridgeViewSnapshot::from_state_and_attachments(
            &bridge,
            &BTreeMap::new(),
            BridgeUpdateSeq::new(5),
        );
        let fx = app.apply_view_snapshot(&view);
        assert_eq!(app.applied_update_seq(), BridgeUpdateSeq::new(5));
        assert_eq!(fx.reconnected_machines, vec![host_a.clone()]);
        assert!(fx.offline_machines.is_empty());
        assert_eq!(fx.removed_workspaces, vec![ws1]);
        assert_eq!(fx.removed_tabs, vec![TabKey {
            machine: host_a.clone(),
            tab_id: TabId::from_bytes([10; 16]),
        }]);
        // Re-applying an unchanged snapshot emits zero transitions.
        let fx_noop = app.apply_view_snapshot(&view);
        assert!(fx_noop.reconnected_machines.is_empty());
        assert!(fx_noop.offline_machines.is_empty());
        assert!(fx_noop.removed_workspaces.is_empty());
        assert!(fx_noop.removed_tabs.is_empty());

        // NewTab modal targeting removed ws1 is dismissed; selection falls back to ws2.
        assert!(app.overlay().is_none());
        assert_eq!(app.selected_workspace(), Some(&ws2));
        assert_eq!(app.active_tab_id(&ws2), Some(TabId::from_bytes([20; 16])));
        assert_eq!(
            app.machine(&host_b).map(|m| &m.phase),
            Some(&MachineReplicaPhase::Offline {
                reason: "unreachable".to_owned(),
            })
        );

        // Simultaneously transition host-a Online -> Offline and host-b Offline -> Online.
        let _ = bridge.on_transport_disconnected(&host_a, "lost", t0)?;
        let _ = bridge.poll_retries(t0 + Duration::from_secs(1));
        let _ = bridge.on_transport_connected(&host_b)?;
        let hello_b = bridge.on_server_frame(
            &host_b,
            ServerFrame::Control(ServerControl::Hello {
                protocol_version: PROTOCOL_VERSION,
                machine_name: host_b.clone(),
                boot_id: BootId::try_new("boot-b")?,
            }),
            t0 + Duration::from_secs(1),
        )?;
        let Some(crate::bridge::BridgeAction {
            action:
                crate::bridge::MachineAction::SendFrame(ClientFrame::Control(ClientControl::Request {
                    id: snap_id_b,
                    op: RequestOp::GetSnapshot,
                })),
            ..
        }) = hello_b.actions.first()
        else {
            return Err("expected GetSnapshot request for host-b".into());
        };
        let _ = bridge.on_server_frame(
            &host_b,
            ServerFrame::Control(ServerControl::Response {
                id: *snap_id_b,
                result: Ok(ResponseBody::Snapshot {
                    seq: SeqNo::new(1),
                    snapshot: DaemonSnapshot::default(),
                }),
            }),
            t0 + Duration::from_secs(1),
        )?;
        let view_swapped = BridgeViewSnapshot::from_state_and_attachments(
            &bridge,
            &BTreeMap::new(),
            BridgeUpdateSeq::new(8),
        );
        let fx_swapped = app.apply_view_snapshot(&view_swapped);
        assert_eq!(app.applied_update_seq(), BridgeUpdateSeq::new(8));
        assert_eq!(fx_swapped.offline_machines, vec![host_a.clone()]);
        assert_eq!(fx_swapped.reconnected_machines, vec![host_b]);
        assert_eq!(fx_swapped.removed_workspaces, vec![ws2]);
        assert_eq!(app.selected_workspace(), None);

        // Stale snapshot with update_seq < applied_update_seq is ignored cleanly.
        let fx_stale = app.apply_view_snapshot(&view);
        assert_eq!(fx_stale, AppUpdateEffects::default());
        assert_eq!(app.applied_update_seq(), BridgeUpdateSeq::new(8));
        assert_eq!(app.selected_workspace(), None);

        // Offline/unknown workspace actions return false.
        let offline_ws = WorkspaceKey {
            machine: host_a,
            workspace_id: WorkspaceId::from_bytes([9; 16]),
        };
        assert!(!app.select_workspace(offline_ws.clone()));
        assert!(!app.open_new_tab_modal(offline_ws.clone()));
        assert!(!app.open_workspace_context_menu(offline_ws, 0.0, 0.0));

        // Sort cycling, split toggling, and banner replacement/expiry.
        app.cycle_spaces_sort();
        assert_eq!(app.spaces_sort(), SpacesSortOrder::MostRecent);
        app.cycle_agents_sort();
        assert_eq!(app.agents_sort(), AgentsSortOrder::MostRecent);
        app.toggle_split_mode();
        assert_eq!(app.split_mode(), SplitMode::Merged);

        let id = app.push_banner(BannerKind::Error, "failed", t0);
        assert!(app.active_banner().is_some());
        assert!(!app.expire_banner(t0 + Duration::from_secs(5)));
        assert!(app.expire_banner(t0 + Duration::from_secs(6)));
        assert!(!app.dismiss_banner_if_id(id));

        let _ = app.push_banner(BannerKind::Info, "copied", t0);
        app.dismiss_banner();
        assert!(app.active_banner().is_none());
        Ok(())
    }

    #[test]
    fn queued_updates_covered_by_snapshot_are_discarded_while_newer_updates_apply()
    -> Result<(), Box<dyn core::error::Error>> {
        let cfgs = vec![machine_cfg("host-a", "tcp://100.64.0.1:7640")?];
        let host_a = MachineName::try_new("host-a")?;
        let t0 = Instant::now();

        let mut bridge = ClientBridgeState::from_machines(&cfgs)?;
        let _ = bridge.on_transport_connected(&host_a)?;
        let hello = bridge.on_server_frame(
            &host_a,
            ServerFrame::Control(ServerControl::Hello {
                protocol_version: PROTOCOL_VERSION,
                machine_name: host_a.clone(),
                boot_id: BootId::try_new("boot-a")?,
            }),
            t0,
        )?;
        let Some(crate::bridge::BridgeAction {
            action:
                crate::bridge::MachineAction::SendFrame(ClientFrame::Control(ClientControl::Request {
                    id: snap_id,
                    op: RequestOp::GetSnapshot,
                })),
            ..
        }) = hello.actions.first()
        else {
            return Err("expected GetSnapshot request".into());
        };
        let live_snapshot = DaemonSnapshot {
            configured_harnesses: vec![HarnessKind::Agy],
            workspaces: vec![ws(1, "repo", 10, 10)?],
            tabs: vec![terminal_tab(10, 1, 10)?, terminal_tab(11, 1, 20)?],
        };
        let _ = bridge.on_server_frame(
            &host_a,
            ServerFrame::Control(ServerControl::Response {
                id: *snap_id,
                result: Ok(ResponseBody::Snapshot {
                    seq: SeqNo::new(10),
                    snapshot: live_snapshot,
                }),
            }),
            t0,
        )?;

        let mut app = AppState::from_machines(&cfgs);
        let view = BridgeViewSnapshot::from_state_and_attachments(
            &bridge,
            &BTreeMap::new(),
            BridgeUpdateSeq::new(10),
        );
        let fx_snap = app.apply_view_snapshot(&view);
        assert_eq!(fx_snap.reconnected_machines, vec![host_a.clone()]);
        assert_eq!(app.applied_update_seq(), BridgeUpdateSeq::new(10));

        let ws_key = WorkspaceKey {
            machine: host_a.clone(),
            workspace_id: WorkspaceId::from_bytes([1; 16]),
        };
        assert_eq!(app.workspace_open_tab_count(&ws_key), 2);

        // Older queued updates (WentOffline seq 6, BecameOnline seq 7, DaemonEventApplied seq 8,
        // SnapshotResynced seq 9 without live tab 11, and covered Lagged seq 10) must ALL be
        // discarded with zero effects and zero state mutation.
        let older_updates = vec![
            sequenced(6, BridgeUpdate::WentOffline {
                machine: host_a.clone(),
                attempt: 1,
                next_retry_at: t0 + Duration::from_millis(500),
                reason: "old drop".to_owned(),
            }),
            online_update(7, &host_a, 7, DaemonSnapshot {
                configured_harnesses: Vec::new(),
                workspaces: vec![ws(1, "repo", 10, 10)?],
                tabs: Vec::new(),
            })?,
            sequenced(8, BridgeUpdate::DaemonEventApplied {
                machine: host_a.clone(),
                seq: SeqNo::new(8),
                event: DaemonEvent::TabRemoved {
                    tab_id: TabId::from_bytes([11; 16]),
                },
            }),
            sequenced(9, BridgeUpdate::SnapshotResynced {
                machine: host_a.clone(),
                seq: SeqNo::new(9),
                snapshot: DaemonSnapshot {
                    configured_harnesses: vec![HarnessKind::Agy],
                    workspaces: vec![ws(1, "repo", 10, 10)?],
                    tabs: vec![terminal_tab(10, 1, 10)?],
                },
            }),
            sequenced(10, BridgeUpdate::Lagged { dropped_count: 4 }),
        ];

        for env in &older_updates {
            let fx = app.apply_bridge_update(env, t0);
            assert_eq!(fx, AppUpdateEffects::default());
            assert_eq!(app.applied_update_seq(), BridgeUpdateSeq::new(10));
            assert_eq!(app.workspace_open_tab_count(&ws_key), 2);
        }

        // A post-snapshot update (seq 11) applies cleanly on top of the recovered state.
        let fx_next = app.apply_bridge_update(
            &sequenced(11, BridgeUpdate::DaemonEventApplied {
                machine: host_a,
                seq: SeqNo::new(11),
                event: DaemonEvent::TabUpserted {
                    tab: terminal_tab(12, 1, 30)?,
                },
            }),
            t0,
        );
        assert!(!fx_next.needs_snapshot_resync);
        assert_eq!(app.applied_update_seq(), BridgeUpdateSeq::new(11));
        assert_eq!(app.workspace_open_tab_count(&ws_key), 3);
        Ok(())
    }

    #[test]
    fn stale_recovery_snapshot_preserves_pending_resync_and_signals_retry()
    -> Result<(), Box<dyn core::error::Error>> {
        let cfgs = vec![
            machine_cfg("host-a", "tcp://100.64.0.1:7640")?,
            machine_cfg("host-b", "tcp://100.64.0.2:7640")?,
        ];
        let host_a = MachineName::try_new("host-a")?;
        let host_b = MachineName::try_new("host-b")?;
        let t0 = Instant::now();

        let mut app = AppState::from_machines(&cfgs);
        assert!(!app.has_pending_resync());

        // Both machines start online at watermarks 1 and 2.
        let _ = app.apply_bridge_update(
            &online_update(1, &host_a, 1, DaemonSnapshot {
                configured_harnesses: Vec::new(),
                workspaces: vec![ws(1, "a-1", 10, 10)?],
                tabs: Vec::new(),
            })?,
            t0,
        );
        let _ = app.apply_bridge_update(
            &online_update(2, &host_b, 1, DaemonSnapshot {
                configured_harnesses: Vec::new(),
                workspaces: vec![ws(2, "b-1", 20, 20)?],
                tabs: Vec::new(),
            })?,
            t0,
        );

        // Unsolicited stale snapshot while no resync is pending returns needs_snapshot_resync == false.
        let mut bridge = ClientBridgeState::from_machines(&cfgs)?;
        for (machine, boot, snap) in [
            (&host_a, "boot-a", DaemonSnapshot {
                configured_harnesses: Vec::new(),
                workspaces: vec![ws(1, "a-1", 10, 10)?, ws(3, "a-recovered", 30, 30)?],
                tabs: Vec::new(),
            }),
            (&host_b, "boot-b", DaemonSnapshot {
                configured_harnesses: Vec::new(),
                workspaces: vec![ws(2, "b-1", 20, 20)?],
                tabs: Vec::new(),
            }),
        ] {
            let _ = bridge.on_transport_connected(machine)?;
            let hello = bridge.on_server_frame(
                machine,
                ServerFrame::Control(ServerControl::Hello {
                    protocol_version: PROTOCOL_VERSION,
                    machine_name: machine.clone(),
                    boot_id: BootId::try_new(boot)?,
                }),
                t0,
            )?;
            let Some(crate::bridge::BridgeAction {
                action:
                    crate::bridge::MachineAction::SendFrame(ClientFrame::Control(
                        ClientControl::Request {
                            id: snap_id,
                            op: RequestOp::GetSnapshot,
                        },
                    )),
                ..
            }) = hello.actions.first()
            else {
                return Err("expected GetSnapshot request".into());
            };
            let _ = bridge.on_server_frame(
                machine,
                ServerFrame::Control(ServerControl::Response {
                    id: *snap_id,
                    result: Ok(ResponseBody::Snapshot {
                        seq: SeqNo::new(2),
                        snapshot: snap,
                    }),
                }),
                t0,
            )?;
        }

        let unsolicited_stale = BridgeViewSnapshot::from_state_and_attachments(
            &bridge,
            &BTreeMap::new(),
            BridgeUpdateSeq::new(1),
        );
        let fx_unsolicited = app.apply_view_snapshot(&unsolicited_stale);
        assert!(!fx_unsolicited.needs_snapshot_resync);
        assert!(!app.has_pending_resync());

        // Lagged arrives at watermark 5 -> sets pending_resync = true.
        let fx_lag =
            app.apply_bridge_update(&sequenced(5, BridgeUpdate::Lagged { dropped_count: 3 }), t0);
        assert!(fx_lag.needs_snapshot_resync);
        assert!(app.has_pending_resync());

        // Worker captures recovery snapshot at watermark 10 (including host-a's missing workspace a-recovered).
        let view_at_10 = BridgeViewSnapshot::from_state_and_attachments(
            &bridge,
            &BTreeMap::new(),
            BridgeUpdateSeq::new(10),
        );

        // Before applying view_at_10, caller applies update 11 from host-b (adding b-2).
        let ws_b2 = ws(4, "b-2", 40, 40)?;
        let fx_b = app.apply_bridge_update(
            &sequenced(11, BridgeUpdate::DaemonEventApplied {
                machine: host_b.clone(),
                seq: SeqNo::new(2),
                event: DaemonEvent::WorkspaceUpserted {
                    workspace: ws_b2.clone(),
                },
            }),
            t0,
        );
        assert!(!fx_b.needs_snapshot_resync);
        assert_eq!(app.applied_update_seq(), BridgeUpdateSeq::new(11));
        assert!(app.has_pending_resync());

        // Applying view_at_10 (< 11) rejects the stale snapshot WITHOUT abandoning recovery:
        // returns needs_snapshot_resync == true, keeps pending_resync == true, and keeps host-b's b-2.
        let fx_stale_recovery = app.apply_view_snapshot(&view_at_10);
        assert!(fx_stale_recovery.needs_snapshot_resync);
        assert!(app.has_pending_resync());
        assert_eq!(app.applied_update_seq(), BridgeUpdateSeq::new(11));
        assert!(app.sorted_workspaces().iter().any(|item| {
            item.machine_name == &host_b && item.workspace.workspace_id == ws_b2.workspace_id
        }));

        // Retried snapshot at watermark 11 (including both host-a's a-recovered and host-b's b-2)
        // succeeds, clears pending_resync, and restores host-a cleanly.
        let _ = bridge.on_server_frame(
            &host_b,
            ServerFrame::Control(ServerControl::Event {
                seq: SeqNo::new(3),
                event: DaemonEvent::WorkspaceUpserted {
                    workspace: ws_b2.clone(),
                },
            }),
            t0,
        )?;
        let view_at_11 = BridgeViewSnapshot::from_state_and_attachments(
            &bridge,
            &BTreeMap::new(),
            BridgeUpdateSeq::new(11),
        );
        let fx_recovered = app.apply_view_snapshot(&view_at_11);
        assert!(!fx_recovered.needs_snapshot_resync);
        assert!(!app.has_pending_resync());
        assert_eq!(app.applied_update_seq(), BridgeUpdateSeq::new(11));
        assert!(app.sorted_workspaces().iter().any(|item| {
            item.machine_name == &host_a && item.workspace.sub_path.as_str() == "a-recovered"
        }));
        assert!(app.sorted_workspaces().iter().any(|item| {
            item.machine_name == &host_b && item.workspace.workspace_id == ws_b2.workspace_id
        }));
        Ok(())
    }

    #[derive(Clone, Debug)]
    enum StateStep {
        Online {
            machine_idx: usize,
            ws_ids: Vec<u8>,
            tab_ws: Vec<(u8, u8)>,
        },
        Offline(usize),
        CycleSpacesSort,
        CycleAgentsSort,
        ToggleSplit,
        OpenNewWorkspace,
        DismissOverlay,
    }

    fn state_step_strategy() -> impl Strategy<Value = StateStep> {
        prop_oneof![
            (
                0usize..2,
                prop::collection::btree_set(1u8..=4, 0..=3),
                prop::collection::vec((10u8..=15, 1u8..=4), 0..=4),
            )
                .prop_map(|(machine_idx, ws_set, tabs)| StateStep::Online {
                    machine_idx,
                    ws_ids: ws_set.into_iter().collect(),
                    tab_ws: tabs,
                }),
            (0usize..2).prop_map(StateStep::Offline),
            Just(StateStep::CycleSpacesSort),
            Just(StateStep::CycleAgentsSort),
            Just(StateStep::ToggleSplit),
            Just(StateStep::OpenNewWorkspace),
            Just(StateStep::DismissOverlay),
        ]
    }

    proptest! {
        #[test]
        fn selection_active_tabs_and_overlays_always_satisfy_online_invariants(
            steps in prop::collection::vec(state_step_strategy(), 1..40),
        ) {
            let cfgs = vec![
                MachineConfig {
                    name: MachineName::try_new("host-a").map_err(|e| TestCaseError::fail(e.to_string()))?,
                    endpoint: MachineEndpoint::parse("tcp://100.64.0.1:7640")
                        .map_err(|e| TestCaseError::fail(e.to_string()))?,
                },
                MachineConfig {
                    name: MachineName::try_new("host-b").map_err(|e| TestCaseError::fail(e.to_string()))?,
                    endpoint: MachineEndpoint::parse("tcp://100.64.0.2:7640")
                        .map_err(|e| TestCaseError::fail(e.to_string()))?,
                },
            ];
            let mut app = AppState::from_machines(&cfgs);
            let t0 = Instant::now();
            let mut seq_counter = 1u64;

            for step in steps {
                match step {
                    StateStep::Online { machine_idx, ws_ids, tab_ws } => {
                        let machine = cfgs[machine_idx].name.clone();
                        let mut workspaces = Vec::new();
                        for &id in &ws_ids {
                            workspaces.push(
                                ws(id, &format!("ws-{id}"), i64::from(id) * 10, i64::from(id) * 10)
                                    .map_err(|e| TestCaseError::fail(e.to_string()))?,
                            );
                        }
                        let mut seen_tabs = BTreeSet::new();
                        let mut tabs = Vec::new();
                        for (tab_id, ws_id) in tab_ws {
                            if ws_ids.contains(&ws_id) && seen_tabs.insert(tab_id) {
                                tabs.push(
                                    terminal_tab(tab_id, ws_id, i64::from(tab_id))
                                        .map_err(|e| TestCaseError::fail(e.to_string()))?,
                                );
                            }
                        }
                        let snapshot = DaemonSnapshot {
                            configured_harnesses: vec![HarnessKind::Agy],
                            workspaces,
                            tabs,
                        };
                        let update = online_update(seq_counter, &machine, seq_counter, snapshot)
                            .map_err(|e| TestCaseError::fail(e.to_string()))?;
                        seq_counter += 1;
                        let _ = app.apply_bridge_update(&update, t0);
                    },
                    StateStep::Offline(machine_idx) => {
                        let machine = cfgs[machine_idx].name.clone();
                        let update = sequenced(seq_counter, BridgeUpdate::WentOffline {
                            machine,
                            attempt: 1,
                            next_retry_at: t0 + Duration::from_millis(500),
                            reason: "drop".to_owned(),
                        });
                        seq_counter += 1;
                        let _ = app.apply_bridge_update(&update, t0);
                    },
                    StateStep::CycleSpacesSort => app.cycle_spaces_sort(),
                    StateStep::CycleAgentsSort => app.cycle_agents_sort(),
                    StateStep::ToggleSplit => app.toggle_split_mode(),
                    StateStep::OpenNewWorkspace => app.open_new_workspace_modal(),
                    StateStep::DismissOverlay => { let _ = app.dismiss_topmost_overlay(); },
                }

                // Core invariants:
                let sorted_ws = app.sorted_workspaces();
                prop_assert_eq!(app.is_split_toggle_visible(), !sorted_ws.is_empty());
                if sorted_ws.is_empty() {
                    prop_assert_eq!(app.selected_workspace(), None);
                    prop_assert_eq!(app.active_tab(), None);
                } else {
                    let selected = app
                        .selected_workspace()
                        .ok_or_else(|| TestCaseError::fail("expected selected workspace"))?;
                    let exists = sorted_ws.iter().any(|item| {
                        item.machine_name == &selected.machine
                            && item.workspace.workspace_id == selected.workspace_id
                    });
                    prop_assert!(exists);
                    let tabs = app.workspace_tabs(selected);
                    if tabs.is_empty() {
                        prop_assert_eq!(app.active_tab(), None);
                    } else {
                        let active = app
                            .active_tab()
                            .ok_or_else(|| TestCaseError::fail("expected active tab"))?;
                        prop_assert!(tabs.iter().any(|t| t.tab_id == active.tab_id));
                    }
                }
                if let Some(OverlayState::NewWorkspace(modal)) = app.overlay() {
                    let online = app.online_machines();
                    if online.is_empty() {
                        prop_assert_eq!(modal.selected_host(), None);
                    } else if let Some(host) = modal.selected_host() {
                        prop_assert!(online.contains(&host));
                    } else {
                        return Err(TestCaseError::fail("expected online host selected in modal"));
                    }
                }
            }
        }
    }
}
