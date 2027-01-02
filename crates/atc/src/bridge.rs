//! Pure, sans-I/O multi-machine client replica coordinator and reconnect/backoff state machine.
//!
//! This module coordinates one [`MachineConnection`] per configured `[[machines]]` entry from
//! `config.toml` without performing any socket I/O, spawning asynchronous tasks, or depending on
//! `tokio` or `gpui`. Every time-dependent transition accepts an explicit `now: Instant` so all
//! reconnect, resynchronization, RPC correlation, and terminal flow transitions remain 100%
//! deterministic.

pub mod state;
pub mod worker;

use {
    crate::config::MachineConfig,
    atc_protocol::{
        ActivityStatus, AgentListItem, AgentsSortOrder, MachineName, RequestId, RequestOp,
        SequencedSnapshot, ServerFrame, SpacesSortOrder, TabDetails, TabId, WorkspaceId,
        WorkspaceListItem, sort_agents, sort_workspaces,
    },
    std::{collections::BTreeMap, time::Instant},
};
pub use {
    state::{
        BACKOFF_INITIAL, BACKOFF_MAX, BridgeError, BridgeRpcError, HandshakeStep,
        MAX_TERMINAL_INPUT_DATA_LEN, MachineAction, MachineConnection, MachineEvent, MachinePhase,
        MachineTransition, ServerHelloMeta, TERMINAL_ACK_THRESHOLD_BYTES, TerminalFlowState,
        compute_reconnect_backoff,
    },
    worker::{
        BridgeCallError, BridgeChannels, BridgeHandle, BridgeMachineView, BridgeUpdate,
        BridgeUpdateSeq, BridgeViewSnapshot, BridgeWorker, BridgeWorkerConfig, CreatedTerminalTab,
        SequencedAgentTabState, SequencedBridgeUpdate, TerminalAttachment,
        TerminalAttachmentGeneration, TerminalOutputChunk, spawn_bridge_worker,
    },
};

/// Side-effect command tagged with the target configured [`MachineName`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BridgeAction {
    pub machine: MachineName,
    pub action: MachineAction,
}

/// Domain event tagged with the source configured [`MachineName`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BridgeEvent {
    pub machine: MachineName,
    pub event: MachineEvent,
}

/// Aggregated commands and domain events returned from a [`ClientBridgeState`] transition.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BridgeTransition {
    pub actions: Vec<BridgeAction>,
    pub events: Vec<BridgeEvent>,
}

impl BridgeTransition {
    fn from_machine(machine: &MachineName, transition: MachineTransition) -> Self {
        Self {
            actions: transition
                .actions
                .into_iter()
                .map(|action| BridgeAction {
                    machine: machine.clone(),
                    action,
                })
                .collect(),
            events: transition
                .events
                .into_iter()
                .map(|event| BridgeEvent {
                    machine: machine.clone(),
                    event,
                })
                .collect(),
        }
    }
}

/// Multi-machine sans-I/O client replica coordinator maintaining isolated [`MachineConnection`]
/// state machines in configured `[[machines]]` order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientBridgeState {
    machines: Vec<MachineConnection>,
    index_by_name: BTreeMap<MachineName, usize>,
}

impl ClientBridgeState {
    /// Initializes a coordinator from configured `[[machines]]` entries, preserving configured
    /// order and rejecting duplicate [`MachineName`] labels.
    pub fn from_machines(machines: &[MachineConfig]) -> Result<Self, BridgeError> {
        let mut connections = Vec::with_capacity(machines.len());
        let mut index_by_name = BTreeMap::new();

        for config in machines {
            if index_by_name.contains_key(&config.name) {
                return Err(BridgeError::DuplicateMachineName {
                    name: config.name.clone(),
                });
            }
            let idx = connections.len();
            index_by_name.insert(config.name.clone(), idx);
            connections.push(MachineConnection::new(config));
        }

        Ok(Self {
            machines: connections,
            index_by_name,
        })
    }

    /// Returns all configured machine names in configured `[[machines]]` order.
    pub fn machine_names(
        &self,
    ) -> impl ExactSizeIterator<Item = &MachineName> + DoubleEndedIterator {
        self.machines.iter().map(MachineConnection::name)
    }

    /// Returns all configured [`MachineConnection`] replicas in configured order.
    pub fn machines(&self) -> &[MachineConnection] {
        &self.machines
    }

    /// Looks up one configured [`MachineConnection`] by authoritative configured [`MachineName`].
    pub fn machine(&self, machine: &MachineName) -> Option<&MachineConnection> {
        self.index_by_name
            .get(machine)
            .and_then(|&idx| self.machines.get(idx))
    }

    /// Returns the current [`MachinePhase`] for `machine`, if configured.
    pub fn machine_phase(&self, machine: &MachineName) -> Option<&MachinePhase> {
        self.machine(machine).map(MachineConnection::phase)
    }

    /// Returns the live [`SequencedSnapshot`] for `machine` when `Online`, or `None` otherwise.
    pub fn machine_snapshot(&self, machine: &MachineName) -> Option<&SequencedSnapshot> {
        self.machine(machine)
            .and_then(MachineConnection::sequenced_snapshot)
    }

    /// Returns `true` strictly when `machine` is configured and in [`MachinePhase::Online`].
    pub fn is_machine_online(&self, machine: &MachineName) -> bool {
        self.machine(machine)
            .is_some_and(MachineConnection::is_online)
    }

    /// Returns `true` strictly when creating a new workspace on `machine` is permitted.
    ///
    /// Per Section `5.4.1` of `docs/spec.md`, offline and connecting machines are disabled in the
    /// workspace-creation host selector until `GetSnapshot` succeeds and the machine is `Online`.
    pub fn can_create_workspace(&self, machine: &MachineName) -> bool {
        self.is_machine_online(machine)
    }

    /// Returns configured names of all machines currently in [`MachinePhase::Offline`], in order.
    pub fn offline_machines(&self) -> Vec<&MachineName> {
        self.machines
            .iter()
            .filter(|conn| conn.is_offline())
            .map(MachineConnection::name)
            .collect()
    }

    /// Returns configured names of all machines currently in [`MachinePhase::Online`], in order.
    pub fn online_machines(&self) -> Vec<&MachineName> {
        self.machines
            .iter()
            .filter(|conn| conn.is_online())
            .map(MachineConnection::name)
            .collect()
    }

    /// Emits `Connect` actions for every machine currently awaiting its initial transport dial.
    pub fn initial_connect_actions(&self) -> Vec<BridgeAction> {
        self.machines
            .iter()
            .filter_map(|conn| {
                conn.initial_connect_action().map(|action| BridgeAction {
                    machine: conn.name().clone(),
                    action,
                })
            })
            .collect()
    }

    /// Polls all `Offline` machines at `now`, transitioning every expired entry to `Connecting`
    /// and emitting `Connect` actions in configured order.
    pub fn poll_retries(&mut self, now: Instant) -> Vec<BridgeAction> {
        let mut actions = Vec::new();
        for conn in &mut self.machines {
            if let Some(action) = conn.poll_retry(now) {
                actions.push(BridgeAction {
                    machine: conn.name().clone(),
                    action,
                });
            }
        }
        actions
    }

    /// Returns the earliest `next_retry_at` deadline across all currently `Offline` machines so an
    /// asynchronous worker can sleep accurately without polling.
    pub fn next_retry_deadline(&self) -> Option<Instant> {
        self.machines
            .iter()
            .filter_map(MachineConnection::next_retry_at)
            .min()
    }

    /// Routes a transport-connected notification to `machine`.
    pub fn on_transport_connected(
        &mut self,
        machine: &MachineName,
    ) -> Result<BridgeTransition, BridgeError> {
        let conn = self.machine_mut(machine)?;
        let transition = conn.on_transport_connected()?;
        Ok(BridgeTransition::from_machine(machine, transition))
    }

    /// Routes a decoded [`ServerFrame`] to `machine`.
    pub fn on_server_frame(
        &mut self,
        machine: &MachineName,
        frame: ServerFrame,
        now: Instant,
    ) -> Result<BridgeTransition, BridgeError> {
        let conn = self.machine_mut(machine)?;
        let transition = conn.on_server_frame(frame, now);
        Ok(BridgeTransition::from_machine(machine, transition))
    }

    /// Routes a transport disconnect or dial-failure notification to `machine`.
    pub fn on_transport_disconnected(
        &mut self,
        machine: &MachineName,
        reason: &str,
        now: Instant,
    ) -> Result<BridgeTransition, BridgeError> {
        let conn = self.machine_mut(machine)?;
        let transition = conn.on_transport_disconnected(reason, now);
        Ok(BridgeTransition::from_machine(machine, transition))
    }

    /// Dispatches a caller RPC request to `machine`, returning the correlated [`RequestId`] and
    /// outbound [`BridgeAction`].
    pub fn send_request(
        &mut self,
        machine: &MachineName,
        op: RequestOp,
    ) -> Result<(RequestId, BridgeAction), BridgeError> {
        let conn = self.machine_mut(machine)?;
        let (request_id, action) = conn.send_request(op)?;
        Ok((request_id, BridgeAction {
            machine: machine.clone(),
            action,
        }))
    }

    /// Requests a single-flight `GetSnapshot` resynchronization on `machine`.
    pub fn request_resync(
        &mut self,
        machine: &MachineName,
    ) -> Result<Option<BridgeAction>, BridgeError> {
        let conn = self.machine_mut(machine)?;
        Ok(conn.request_resync()?.map(|action| BridgeAction {
            machine: machine.clone(),
            action,
        }))
    }

    /// Records consumed PTY output bytes for an attached Terminal tab on `machine`, emitting a
    /// `0x04` `TerminalAck` action when thresholded or forced.
    pub fn record_terminal_consumed(
        &mut self,
        machine: &MachineName,
        tab_id: TabId,
        consumed_offset: u64,
        force_ack: bool,
    ) -> Result<Option<BridgeAction>, BridgeError> {
        let conn = self.machine_mut(machine)?;
        Ok(conn
            .record_terminal_consumed(tab_id, consumed_offset, force_ack)?
            .map(|action| BridgeAction {
                machine: machine.clone(),
                action,
            }))
    }

    /// Validates and emits a `0x03` `TerminalInput` action for a Terminal tab on `machine`.
    pub fn send_terminal_input(
        &self,
        machine: &MachineName,
        tab_id: TabId,
        data: &[u8],
    ) -> Result<BridgeAction, BridgeError> {
        let conn = self
            .machine(machine)
            .ok_or_else(|| BridgeError::UnknownMachine {
                machine: machine.clone(),
            })?;
        let action = conn.send_terminal_input(tab_id, data)?;
        Ok(BridgeAction {
            machine: machine.clone(),
            action,
        })
    }

    /// Zero-clone borrowed projection of all open workspaces across all currently `Online`
    /// machines, sorted deterministically by `order` via [`atc_protocol::sort_workspaces`].
    ///
    /// Uses each machine's authoritative configured [`MachineName`] rather than the daemon's
    /// self-reported `ServerControl::Hello.machine_name`.
    pub fn sorted_workspaces(&self, order: SpacesSortOrder) -> Vec<WorkspaceListItem<'_>> {
        let total = self
            .machines
            .iter()
            .filter_map(MachineConnection::sequenced_snapshot)
            .map(|sequenced| sequenced.snapshot().workspaces.len())
            .sum();
        let mut items = Vec::with_capacity(total);

        for conn in &self.machines {
            let Some(sequenced) = conn.sequenced_snapshot() else {
                continue;
            };
            let machine_name = conn.name();
            for workspace in &sequenced.snapshot().workspaces {
                items.push(WorkspaceListItem {
                    machine_name,
                    workspace,
                });
            }
        }

        sort_workspaces(order, &mut items);
        items
    }

    /// Zero-clone borrowed projection of all open `Agent` tabs (excluding `Terminal` tabs) across
    /// all currently `Online` machines, sorted deterministically by `order` via
    /// [`atc_protocol::sort_agents`].
    pub fn sorted_agents(&self, order: AgentsSortOrder) -> Vec<AgentListItem<'_>> {
        let mut items = Vec::new();

        for conn in &self.machines {
            let Some(sequenced) = conn.sequenced_snapshot() else {
                continue;
            };
            let machine_name = conn.name();
            let snapshot = sequenced.snapshot();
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

        sort_agents(order, &mut items);
        items
    }

    /// Computes the deterministic rolled-up [`ActivityStatus`] for `workspace_id` on `machine`.
    ///
    /// Returns `None` when `machine` is unknown, not `Online`, or does not contain `workspace_id`.
    pub fn workspace_activity_status(
        &self,
        machine: &MachineName,
        workspace_id: WorkspaceId,
    ) -> Option<ActivityStatus> {
        let snapshot = self.machine_snapshot(machine)?.snapshot();
        if !snapshot
            .workspaces
            .iter()
            .any(|ws| ws.workspace_id == workspace_id)
        {
            return None;
        }
        Some(snapshot.workspace_activity_status(workspace_id))
    }

    fn machine_mut(
        &mut self,
        machine: &MachineName,
    ) -> Result<&mut MachineConnection, BridgeError> {
        let Some(&idx) = self.index_by_name.get(machine) else {
            return Err(BridgeError::UnknownMachine {
                machine: machine.clone(),
            });
        };
        self.machines
            .get_mut(idx)
            .ok_or_else(|| BridgeError::UnknownMachine {
                machine: machine.clone(),
            })
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::config::MachineEndpoint,
        atc_protocol::{
            AgentTabMeta, AgentUpdate, BootId, ClientControl, ClientFrame, DaemonEvent,
            DaemonSnapshot, HarnessKind, HomeSubPath, PROTOCOL_VERSION, ResponseBody, SeqNo,
            ServerControl, TabRecord, UtcTimestamp, WorkspaceRecord,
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
        id_byte: u8,
        sub_path: &str,
        created_ms: i64,
        updated_ms: i64,
    ) -> Result<WorkspaceRecord, atc_protocol::ProtocolError> {
        Ok(WorkspaceRecord {
            workspace_id: WorkspaceId::from_bytes([id_byte; 16]),
            sub_path: HomeSubPath::try_new(sub_path)?,
            git_summary: None,
            created_at_utc: ts(created_ms)?,
            updated_at_utc: ts(updated_ms)?,
        })
    }

    fn agent_tab(
        tab_byte: u8,
        ws_byte: u8,
        title: &str,
        status: ActivityStatus,
        prompt_count: u64,
        status_seq: u64,
        created_ms: i64,
        updated_ms: i64,
    ) -> Result<TabRecord, atc_protocol::ProtocolError> {
        Ok(TabRecord {
            tab_id: TabId::from_bytes([tab_byte; 16]),
            workspace_id: WorkspaceId::from_bytes([ws_byte; 16]),
            title: title.to_owned(),
            details: TabDetails::Agent(AgentTabMeta {
                harness: HarnessKind::Agy,
                acp_session_id: Some(format!("sess-{tab_byte}")),
                status,
                prompt_count,
                status_updated_seq: SeqNo::new(status_seq),
                status_updated_at_utc: ts(updated_ms)?,
            }),
            created_at_utc: ts(created_ms)?,
            updated_at_utc: ts(updated_ms)?,
        })
    }

    fn terminal_tab(
        tab_byte: u8,
        ws_byte: u8,
        created_ms: i64,
    ) -> Result<TabRecord, atc_protocol::ProtocolError> {
        let stamp = ts(created_ms)?;
        Ok(TabRecord {
            tab_id: TabId::from_bytes([tab_byte; 16]),
            workspace_id: WorkspaceId::from_bytes([ws_byte; 16]),
            title: "Terminal".to_owned(),
            details: TabDetails::Terminal,
            created_at_utc: stamp.clone(),
            updated_at_utc: stamp,
        })
    }

    fn connect_machine_online(
        bridge: &mut ClientBridgeState,
        machine: &MachineName,
        server_reported_name: &str,
        boot_id: &str,
        seq: SeqNo,
        snapshot: DaemonSnapshot,
        now: Instant,
    ) -> Result<BridgeTransition, Box<dyn core::error::Error>> {
        let _ = bridge.on_transport_connected(machine)?;
        let hello = bridge.on_server_frame(
            machine,
            ServerFrame::Control(ServerControl::Hello {
                protocol_version: PROTOCOL_VERSION,
                machine_name: MachineName::try_new(server_reported_name)?,
                boot_id: BootId::try_new(boot_id)?,
            }),
            now,
        )?;
        let Some(BridgeAction {
            action:
                MachineAction::SendFrame(ClientFrame::Control(ClientControl::Request {
                    id: snap_id,
                    op: RequestOp::GetSnapshot,
                })),
            ..
        }) = hello.actions.first()
        else {
            return Err("expected GetSnapshot request".into());
        };
        Ok(bridge.on_server_frame(
            machine,
            ServerFrame::Control(ServerControl::Response {
                id: *snap_id,
                result: Ok(ResponseBody::Snapshot { seq, snapshot }),
            }),
            now,
        )?)
    }

    #[test]
    fn from_machines_preserves_order_and_rejects_duplicates()
    -> Result<(), Box<dyn core::error::Error>> {
        let cfgs = vec![
            machine_cfg("workstation", "unix:///tmp/atcd.sock")?,
            machine_cfg("host-beta", "tcp://100.64.0.2:7640")?,
            machine_cfg("host-alpha", "tcp://100.64.0.1:7640")?,
        ];
        let bridge = ClientBridgeState::from_machines(&cfgs)?;
        let names: Vec<&str> = bridge.machine_names().map(MachineName::as_str).collect();
        assert_eq!(names, vec!["workstation", "host-beta", "host-alpha"]);

        let initial = bridge.initial_connect_actions();
        assert_eq!(initial.len(), 3);
        assert_eq!(initial[0].machine.as_str(), "workstation");
        assert_eq!(initial[1].machine.as_str(), "host-beta");
        assert_eq!(initial[2].machine.as_str(), "host-alpha");

        let dup_cfgs = vec![
            machine_cfg("workstation", "unix:///tmp/a.sock")?,
            machine_cfg("workstation", "unix:///tmp/b.sock")?,
        ];
        assert_eq!(
            ClientBridgeState::from_machines(&dup_cfgs),
            Err(BridgeError::DuplicateMachineName {
                name: MachineName::try_new("workstation")?,
            })
        );
        Ok(())
    }

    #[test]
    fn offline_and_connecting_machines_gate_workspace_creation_and_track_earliest_deadline()
    -> Result<(), Box<dyn core::error::Error>> {
        let cfgs = vec![
            machine_cfg("local", "unix:///tmp/atcd.sock")?,
            machine_cfg("remote-a", "tcp://100.64.0.10:7640")?,
            machine_cfg("remote-b", "tcp://100.64.0.11:7640")?,
        ];
        let mut bridge = ClientBridgeState::from_machines(&cfgs)?;
        let local = MachineName::try_new("local")?;
        let remote_a = MachineName::try_new("remote-a")?;
        let remote_b = MachineName::try_new("remote-b")?;
        let unknown = MachineName::try_new("nonexistent")?;
        let t0 = Instant::now();

        // While Connecting: workspace creation is gated off.
        assert!(!bridge.can_create_workspace(&local));
        assert!(!bridge.can_create_workspace(&remote_a));
        assert!(!bridge.can_create_workspace(&unknown));
        assert_eq!(bridge.next_retry_deadline(), None);

        // Bring `local` Online; fail `remote-a` at t0 (+500 ms) and `remote-b` at t0 + 100 ms (+500 ms).
        let _ = connect_machine_online(
            &mut bridge,
            &local,
            "local-hostname",
            "boot-local",
            SeqNo::new(1),
            DaemonSnapshot::default(),
            t0,
        )?;
        let _ = bridge.on_transport_disconnected(&remote_a, "refused", t0)?;
        let _ = bridge.on_transport_disconnected(
            &remote_b,
            "timeout",
            t0 + Duration::from_millis(100),
        )?;

        assert!(bridge.can_create_workspace(&local));
        assert!(!bridge.can_create_workspace(&remote_a));
        assert!(!bridge.can_create_workspace(&remote_b));
        assert_eq!(bridge.online_machines(), vec![&local]);
        assert_eq!(bridge.offline_machines(), vec![&remote_a, &remote_b]);
        assert_eq!(
            bridge.next_retry_deadline(),
            Some(t0 + Duration::from_millis(500))
        );

        // At t0 + 500 ms, only `remote-a` wakes up; earliest deadline advances to `remote-b`'s.
        let woken = bridge.poll_retries(t0 + Duration::from_millis(500));
        assert_eq!(woken.len(), 1);
        assert_eq!(woken[0].machine, remote_a);
        assert_eq!(
            bridge.next_retry_deadline(),
            Some(t0 + Duration::from_millis(600))
        );

        // At t0 + 600 ms, `remote-b` wakes up; no Offline machines remain.
        let woken2 = bridge.poll_retries(t0 + Duration::from_millis(600));
        assert_eq!(woken2.len(), 1);
        assert_eq!(woken2[0].machine, remote_b);
        assert_eq!(bridge.next_retry_deadline(), None);
        Ok(())
    }

    #[test]
    fn zero_clone_sorted_projections_and_workspace_activity_rollup_across_machines()
    -> Result<(), Box<dyn core::error::Error>> {
        let cfgs = vec![
            machine_cfg("host-b", "tcp://100.64.0.2:7640")?,
            machine_cfg("host-a", "tcp://100.64.0.1:7640")?,
        ];
        let mut bridge = ClientBridgeState::from_machines(&cfgs)?;
        let host_a = MachineName::try_new("host-a")?;
        let host_b = MachineName::try_new("host-b")?;
        let now = Instant::now();

        let snap_b = DaemonSnapshot {
            configured_harnesses: vec![HarnessKind::Agy],
            workspaces: vec![ws(1, "atc-next", 10, 500)?, ws(2, "atc", 20, 200)?],
            tabs: vec![
                terminal_tab(90, 2, 50)?,
                agent_tab(12, 2, "Agent B1", ActivityStatus::Working, 1, 3, 100, 600)?,
            ],
        };
        let snap_a = DaemonSnapshot {
            configured_harnesses: vec![HarnessKind::Opencode],
            workspaces: vec![ws(4, "atc/sub", 30, 900)?, ws(5, "atc", 40, 200)?],
            tabs: vec![
                agent_tab(10, 5, "Agent A1", ActivityStatus::Done, 1, 2, 200, 300)?,
                agent_tab(11, 5, "Agent A2", ActivityStatus::Working, 2, 5, 300, 900)?,
            ],
        };

        // Daemons report different internal hostnames; projections MUST use configured `host-a`/`host-b`.
        let _ = connect_machine_online(
            &mut bridge,
            &host_b,
            "ec2-internal-b",
            "boot-b",
            SeqNo::new(3),
            snap_b,
            now,
        )?;
        let _ = connect_machine_online(
            &mut bridge,
            &host_a,
            "ec2-internal-a",
            "boot-a",
            SeqNo::new(5),
            snap_a,
            now,
        )?;

        let alpha = bridge.sorted_workspaces(SpacesSortOrder::Alphabetical);
        let alpha_pairs: Vec<(&str, &str)> = alpha
            .iter()
            .map(|item| (item.workspace.sub_path.as_str(), item.machine_name.as_str()))
            .collect();
        assert_eq!(alpha_pairs, vec![
            ("atc", "host-a"),
            ("atc", "host-b"),
            ("atc/sub", "host-a"),
            ("atc-next", "host-b"),
        ]);

        let recent_ws = bridge.sorted_workspaces(SpacesSortOrder::MostRecent);
        let recent_ws_ids: Vec<WorkspaceId> = recent_ws
            .iter()
            .map(|item| item.workspace.workspace_id)
            .collect();
        assert_eq!(recent_ws_ids, vec![
            WorkspaceId::from_bytes([4; 16]),
            WorkspaceId::from_bytes([1; 16]),
            WorkspaceId::from_bytes([5; 16]),
            WorkspaceId::from_bytes([2; 16]),
        ]);

        // Agents exclude Terminal tabs and sort deterministically.
        let by_created = bridge.sorted_agents(AgentsSortOrder::CreationTime);
        let created_ids: Vec<TabId> = by_created.iter().map(|a| a.tab.tab_id).collect();
        assert_eq!(created_ids, vec![
            TabId::from_bytes([12; 16]),
            TabId::from_bytes([10; 16]),
            TabId::from_bytes([11; 16]),
        ]);

        let by_recent = bridge.sorted_agents(AgentsSortOrder::MostRecent);
        let recent_agent_ids: Vec<TabId> = by_recent.iter().map(|a| a.tab.tab_id).collect();
        assert_eq!(recent_agent_ids, vec![
            TabId::from_bytes([11; 16]),
            TabId::from_bytes([12; 16]),
            TabId::from_bytes([10; 16]),
        ]);

        // Workspace activity status rollup per machine (and None for absent workspace or offline machine).
        assert_eq!(
            bridge.workspace_activity_status(&host_a, WorkspaceId::from_bytes([5; 16])),
            Some(ActivityStatus::Working)
        );
        assert_eq!(
            bridge.workspace_activity_status(&host_a, WorkspaceId::from_bytes([4; 16])),
            Some(ActivityStatus::Idle)
        );
        assert_eq!(
            bridge.workspace_activity_status(&host_a, WorkspaceId::from_bytes([99; 16])),
            None
        );

        // Live event on `host-a` finishing Agent A2 transitions ws 5 rollup to Done without affecting `host-b`.
        let _ = bridge.on_server_frame(
            &host_a,
            ServerFrame::Control(ServerControl::Event {
                seq: SeqNo::new(6),
                event: DaemonEvent::AgentUpdated {
                    tab_id: TabId::from_bytes([11; 16]),
                    updated_at_utc: ts(1_000)?,
                    update: AgentUpdate::TurnFinished,
                },
            }),
            now,
        )?;
        assert_eq!(
            bridge.workspace_activity_status(&host_a, WorkspaceId::from_bytes([5; 16])),
            Some(ActivityStatus::Done)
        );
        assert_eq!(
            bridge.workspace_activity_status(&host_b, WorkspaceId::from_bytes([2; 16])),
            Some(ActivityStatus::Working)
        );

        // Taking `host-b` Offline immediately excludes its workspaces/agents while `host-a` stays intact.
        let _ = bridge.on_transport_disconnected(&host_b, "drop", now)?;
        assert_eq!(
            bridge.workspace_activity_status(&host_b, WorkspaceId::from_bytes([2; 16])),
            None
        );
        assert_eq!(
            bridge
                .sorted_workspaces(SpacesSortOrder::Alphabetical)
                .len(),
            2
        );
        assert_eq!(bridge.sorted_agents(AgentsSortOrder::CreationTime).len(), 2);
        Ok(())
    }

    #[derive(Clone, Debug)]
    enum MultiMachineStep {
        UpsertWorkspace {
            machine_idx: usize,
            ws_id: u8,
            path_idx: u8,
        },
        UpsertAgentTab {
            machine_idx: usize,
            ws_id: u8,
            tab_id: u8,
            working: bool,
        },
        GapAndResync {
            machine_idx: usize,
            ws_id: u8,
            path_idx: u8,
        },
        DisconnectAndReconnect {
            machine_idx: usize,
            ws_id: u8,
            path_idx: u8,
        },
    }

    fn step_strategy() -> impl Strategy<Value = MultiMachineStep> {
        prop_oneof![
            (0_usize..2, 1_u8..4, 0_u8..3).prop_map(|(m, w, p)| {
                MultiMachineStep::UpsertWorkspace {
                    machine_idx: m,
                    ws_id: w,
                    path_idx: p,
                }
            }),
            (0_usize..2, 1_u8..4, 10_u8..14, any::<bool>()).prop_map(|(m, w, t, working)| {
                MultiMachineStep::UpsertAgentTab {
                    machine_idx: m,
                    ws_id: w,
                    tab_id: t,
                    working,
                }
            }),
            (0_usize..2, 1_u8..4, 0_u8..3).prop_map(|(m, w, p)| {
                MultiMachineStep::GapAndResync {
                    machine_idx: m,
                    ws_id: w,
                    path_idx: p,
                }
            }),
            (0_usize..2, 1_u8..4, 0_u8..3).prop_map(|(m, w, p)| {
                MultiMachineStep::DisconnectAndReconnect {
                    machine_idx: m,
                    ws_id: w,
                    path_idx: p,
                }
            }),
        ]
    }

    proptest! {
        #[test]
        fn interleaved_multi_machine_events_resyncs_and_disconnects_preserve_isolation_and_order(
            steps in prop::collection::vec(step_strategy(), 1..25),
        ) {
            let names = [
                MachineName::try_new("alpha").map_err(|e| TestCaseError::fail(e.to_string()))?,
                MachineName::try_new("beta").map_err(|e| TestCaseError::fail(e.to_string()))?,
            ];
            let cfgs = vec![
                MachineConfig {
                    name: names[0].clone(),
                    endpoint: MachineEndpoint::parse("tcp://100.64.0.1:7640")
                        .map_err(|e| TestCaseError::fail(e.to_string()))?,
                },
                MachineConfig {
                    name: names[1].clone(),
                    endpoint: MachineEndpoint::parse("tcp://100.64.0.2:7640")
                        .map_err(|e| TestCaseError::fail(e.to_string()))?,
                },
            ];
            let mut bridge = ClientBridgeState::from_machines(&cfgs)
                .map_err(|e| TestCaseError::fail(e.to_string()))?;
            let mut now = Instant::now();

            let mut expected_snapshots = [DaemonSnapshot::default(), DaemonSnapshot::default()];
            let mut seqs = [1_u64, 1_u64];

            for i in 0..2 {
                let _ = connect_machine_online(
                    &mut bridge,
                    &names[i],
                    "server-ignored",
                    "boot-1",
                    SeqNo::new(seqs[i]),
                    expected_snapshots[i].clone(),
                    now,
                )
                .map_err(|e| TestCaseError::fail(e.to_string()))?;
            }

            for (step_idx, step) in steps.into_iter().enumerate() {
                let ts_ms = (step_idx as i64 + 1) * 100;
                match step {
                    MultiMachineStep::UpsertWorkspace {
                        machine_idx,
                        ws_id,
                        path_idx,
                    } => {
                        let machine = &names[machine_idx];
                        let other = &names[1 - machine_idx];
                        let other_before = bridge.machine_snapshot(other).cloned();

                        // Pick a unique sub_path keyed by ws_id so valid upserts obey immutability.
                        let existing_ws = expected_snapshots[machine_idx]
                            .workspaces
                            .iter()
                            .find(|w| w.workspace_id == WorkspaceId::from_bytes([ws_id; 16]))
                            .cloned();
                        let record = if let Some(mut existing) = existing_ws {
                            existing.updated_at_utc = ts(ts_ms)
                                .map_err(|e| TestCaseError::fail(e.to_string()))?;
                            existing
                        } else {
                            ws(ws_id, &format!("repo-{ws_id}-v{path_idx}"), ts_ms, ts_ms)
                                .map_err(|e| TestCaseError::fail(e.to_string()))?
                        };

                        seqs[machine_idx] += 1;
                        let seq = SeqNo::new(seqs[machine_idx]);
                        let event = DaemonEvent::WorkspaceUpserted {
                            workspace: record,
                        };
                        atc_protocol::apply_event(
                            &mut expected_snapshots[machine_idx],
                            seq,
                            &event,
                        )
                        .map_err(|e| TestCaseError::fail(e.to_string()))?;

                        let tx = bridge
                            .on_server_frame(
                                machine,
                                ServerFrame::Control(ServerControl::Event { seq, event }),
                                now,
                            )
                            .map_err(|e| TestCaseError::fail(e.to_string()))?;
                        prop_assert_eq!(tx.actions.len(), 0);
                        prop_assert_eq!(bridge.machine_snapshot(other), other_before.as_ref());
                    },
                    MultiMachineStep::UpsertAgentTab {
                        machine_idx,
                        ws_id,
                        tab_id,
                        working,
                    } => {
                        let machine = &names[machine_idx];
                        let other = &names[1 - machine_idx];
                        let other_before = bridge.machine_snapshot(other).cloned();

                        // Only upsert an agent tab if its workspace exists and the tab does not
                        // already exist under a different workspace.
                        let target_ws = WorkspaceId::from_bytes([ws_id; 16]);
                        let target_tab = TabId::from_bytes([tab_id; 16]);
                        let ws_exists = expected_snapshots[machine_idx]
                            .workspaces
                            .iter()
                            .any(|w| w.workspace_id == target_ws);
                        if !ws_exists {
                            continue;
                        }
                        let existing_tab = expected_snapshots[machine_idx]
                            .tabs
                            .iter()
                            .find(|t| t.tab_id == target_tab);
                        if existing_tab.is_some_and(|t| t.workspace_id != target_ws) {
                            continue;
                        }

                        seqs[machine_idx] += 1;
                        let seq = SeqNo::new(seqs[machine_idx]);
                        let created_ms = existing_tab
                            .map(|t| t.created_at_utc.to_unix_millis() - 1_798_600_000_000)
                            .unwrap_or(ts_ms);
                        let status = if working {
                            ActivityStatus::Working
                        } else {
                            ActivityStatus::Done
                        };
                        let tab = agent_tab(
                            tab_id,
                            ws_id,
                            &format!("Agent {tab_id}"),
                            status,
                            1,
                            seq.get(),
                            created_ms,
                            ts_ms,
                        )
                        .map_err(|e| TestCaseError::fail(e.to_string()))?;
                        let event = DaemonEvent::TabUpserted { tab };
                        atc_protocol::apply_event(
                            &mut expected_snapshots[machine_idx],
                            seq,
                            &event,
                        )
                        .map_err(|e| TestCaseError::fail(e.to_string()))?;

                        let tx = bridge
                            .on_server_frame(
                                machine,
                                ServerFrame::Control(ServerControl::Event { seq, event }),
                                now,
                            )
                            .map_err(|e| TestCaseError::fail(e.to_string()))?;
                        prop_assert_eq!(tx.actions.len(), 0);
                        prop_assert_eq!(bridge.machine_snapshot(other), other_before.as_ref());
                    },
                    MultiMachineStep::GapAndResync {
                        machine_idx,
                        ws_id,
                        path_idx,
                    } => {
                        let machine = &names[machine_idx];
                        let other = &names[1 - machine_idx];
                        let other_before = bridge.machine_snapshot(other).cloned();

                        let gap_seq = SeqNo::new(seqs[machine_idx] + 5);
                        let dummy_ws = ws(ws_id, &format!("gap-{ws_id}-{path_idx}"), ts_ms, ts_ms)
                            .map_err(|e| TestCaseError::fail(e.to_string()))?;
                        let gap_tx = bridge
                            .on_server_frame(
                                machine,
                                ServerFrame::Control(ServerControl::Event {
                                    seq: gap_seq,
                                    event: DaemonEvent::WorkspaceUpserted {
                                        workspace: dummy_ws.clone(),
                                    },
                                }),
                                now,
                            )
                            .map_err(|e| TestCaseError::fail(e.to_string()))?;
                        let resync_id = match gap_tx.actions.as_slice() {
                            [
                                BridgeAction {
                                    action:
                                        MachineAction::SendFrame(ClientFrame::Control(
                                            ClientControl::Request {
                                                id,
                                                op: RequestOp::GetSnapshot,
                                            },
                                        )),
                                    ..
                                },
                            ] => *id,
                            other_actions => {
                                return Err(TestCaseError::fail(format!(
                                    "expected single resync GetSnapshot, got {other_actions:?}"
                                )));
                            },
                        };

                        seqs[machine_idx] += 10;
                        expected_snapshots[machine_idx] = DaemonSnapshot {
                            configured_harnesses: vec![HarnessKind::Agy],
                            workspaces: vec![dummy_ws],
                            tabs: Vec::new(),
                        };
                        let _ = bridge
                            .on_server_frame(
                                machine,
                                ServerFrame::Control(ServerControl::Response {
                                    id: resync_id,
                                    result: Ok(ResponseBody::Snapshot {
                                        seq: SeqNo::new(seqs[machine_idx]),
                                        snapshot: expected_snapshots[machine_idx].clone(),
                                    }),
                                }),
                                now,
                            )
                            .map_err(|e| TestCaseError::fail(e.to_string()))?;
                        prop_assert_eq!(bridge.machine_snapshot(other), other_before.as_ref());
                    },
                    MultiMachineStep::DisconnectAndReconnect {
                        machine_idx,
                        ws_id,
                        path_idx,
                    } => {
                        let machine = &names[machine_idx];
                        let other = &names[1 - machine_idx];
                        let other_before = bridge.machine_snapshot(other).cloned();

                        let _ = bridge
                            .on_transport_disconnected(machine, "transient drop", now)
                            .map_err(|e| TestCaseError::fail(e.to_string()))?;
                        prop_assert!(!bridge.can_create_workspace(machine));
                        prop_assert!(bridge.can_create_workspace(other));
                        prop_assert_eq!(bridge.machine_snapshot(other), other_before.as_ref());

                        now += BACKOFF_INITIAL;
                        let woken = bridge.poll_retries(now);
                        prop_assert_eq!(woken.len(), 1);
                        prop_assert_eq!(&woken[0].machine, machine);

                        seqs[machine_idx] += 1;
                        let fresh_ws = ws(ws_id, &format!("reconn-{ws_id}-{path_idx}"), ts_ms, ts_ms)
                            .map_err(|e| TestCaseError::fail(e.to_string()))?;
                        expected_snapshots[machine_idx] = DaemonSnapshot {
                            configured_harnesses: Vec::new(),
                            workspaces: vec![fresh_ws],
                            tabs: Vec::new(),
                        };
                        let _ = connect_machine_online(
                            &mut bridge,
                            machine,
                            "server-ignored",
                            "boot-1",
                            SeqNo::new(seqs[machine_idx]),
                            expected_snapshots[machine_idx].clone(),
                            now,
                        )
                        .map_err(|e| TestCaseError::fail(e.to_string()))?;
                    },
                }

                // After every step, verify exact snapshot isolation and exact sorting equivalence.
                for i in 0..2 {
                    prop_assert_eq!(
                        bridge.machine_snapshot(&names[i]).map(SequencedSnapshot::snapshot),
                        Some(&expected_snapshots[i])
                    );
                }

                let owned_pairs = vec![
                    (names[0].clone(), expected_snapshots[0].clone()),
                    (names[1].clone(), expected_snapshots[1].clone()),
                ];
                for order in [SpacesSortOrder::Alphabetical, SpacesSortOrder::MostRecent] {
                    let expected_sorted = atc_protocol::collect_sorted_workspaces(order, &owned_pairs);
                    let actual_sorted = bridge.sorted_workspaces(order);
                    let expected_keys: Vec<(&MachineName, WorkspaceId)> = expected_sorted
                        .iter()
                        .map(|item| (item.machine_name, item.workspace.workspace_id))
                        .collect();
                    let actual_keys: Vec<(&MachineName, WorkspaceId)> = actual_sorted
                        .iter()
                        .map(|item| (item.machine_name, item.workspace.workspace_id))
                        .collect();
                    prop_assert_eq!(actual_keys, expected_keys);
                }
                for order in [AgentsSortOrder::CreationTime, AgentsSortOrder::MostRecent] {
                    let expected_agents = atc_protocol::collect_sorted_agents(order, &owned_pairs)
                        .map_err(|e| TestCaseError::fail(e.to_string()))?;
                    let actual_agents = bridge.sorted_agents(order);
                    let expected_keys: Vec<(&MachineName, TabId)> = expected_agents
                        .iter()
                        .map(|item| (item.machine_name, item.tab.tab_id))
                        .collect();
                    let actual_keys: Vec<(&MachineName, TabId)> = actual_agents
                        .iter()
                        .map(|item| (item.machine_name, item.tab.tab_id))
                        .collect();
                    prop_assert_eq!(actual_keys, expected_keys);
                }
                for i in 0..2 {
                    for workspace in &expected_snapshots[i].workspaces {
                        prop_assert_eq!(
                            bridge.workspace_activity_status(&names[i], workspace.workspace_id),
                            Some(expected_snapshots[i].workspace_activity_status(workspace.workspace_id))
                        );
                    }
                }
            }
        }
    }
}
