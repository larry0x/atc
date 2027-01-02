//! Single-threaded coordinator actor driving [`ClientBridgeState`] and transport tasks.

use {
    super::{
        BridgeCallError, BridgeUpdate, BridgeUpdateSeq, BridgeViewSnapshot, BridgeWorkerConfig,
        CreatedTerminalTab, SequencedAgentTabState, SequencedBridgeUpdate, TerminalAttachment,
        TerminalAttachmentGeneration, TerminalOutputChunk,
        transport::{
            ActiveTransport, ConnectedStream, TransportEvent, run_dial_task, run_transport_reader,
            run_transport_writer, sleep_until_optional_instant, wait_cancelled,
        },
    },
    crate::{
        bridge::{
            BridgeAction, BridgeEvent, BridgeRpcError, BridgeTransition, ClientBridgeState,
            MachineAction, MachineEvent,
        },
        config::MachineEndpoint,
    },
    atc_protocol::{
        ClientFrame, DaemonEvent, MachineName, RequestId, RequestOp, ResponseBody,
        SequencedSnapshot, TabDetails, TabId, WorkspaceId,
    },
    core::time::Duration,
    std::{
        collections::{BTreeMap, VecDeque},
        time::Instant,
    },
    tokio::{
        sync::{mpsc, oneshot, watch},
        task::JoinSet,
    },
};

const TRANSPORT_EVENT_CHANNEL_CAPACITY: usize = 512;
const SHUTDOWN_TRANSPORT_DRAIN_TIMEOUT: Duration = Duration::from_secs(1);

pub(super) enum WorkerCommand {
    Call {
        machine: MachineName,
        op: RequestOp,
        reply: oneshot::Sender<Result<ResponseBody, BridgeCallError>>,
    },
    RequestResync {
        machine: MachineName,
        reply: oneshot::Sender<Result<bool, BridgeCallError>>,
    },
    SendTerminalInput {
        machine: MachineName,
        tab_id: TabId,
        data: Vec<u8>,
        reply: oneshot::Sender<Result<(), BridgeCallError>>,
    },
    CreateTerminalTab {
        machine: MachineName,
        workspace_id: WorkspaceId,
        cols: u16,
        rows: u16,
        pixel_w: u16,
        pixel_h: u16,
        reply: oneshot::Sender<Result<CreatedTerminalTab, BridgeCallError>>,
    },
    AttachTerminalTab {
        machine: MachineName,
        tab_id: TabId,
        reply: oneshot::Sender<Result<TerminalAttachment, BridgeCallError>>,
    },
    GetAgentTabState {
        machine: MachineName,
        tab_id: TabId,
        reply: oneshot::Sender<Result<SequencedAgentTabState, BridgeCallError>>,
    },
    RecordTerminalConsumed {
        machine: MachineName,
        tab_id: TabId,
        attachment_generation: TerminalAttachmentGeneration,
        consumed_offset: u64,
        force_ack: bool,
        reply: oneshot::Sender<Result<bool, BridgeCallError>>,
    },
    SnapshotView {
        reply: oneshot::Sender<BridgeViewSnapshot>,
    },
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct TerminalBufferUsage {
    frames: usize,
    bytes: usize,
}

enum SendFrameError {
    TerminalInputQueueFull,
    Disconnect(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PendingCallKind {
    Generic,
    CreateTerminalTab,
    AttachTerminalTab { tab_id: TabId },
    DetachTerminalTab { tab_id: TabId },
    CloseTerminalTab { tab_id: TabId },
}

enum PendingCallReply {
    Generic(oneshot::Sender<Result<ResponseBody, BridgeCallError>>),
    CreateTerminal(oneshot::Sender<Result<CreatedTerminalTab, BridgeCallError>>),
    AttachTerminal(oneshot::Sender<Result<TerminalAttachment, BridgeCallError>>),
    GetAgentTabState(oneshot::Sender<Result<SequencedAgentTabState, BridgeCallError>>),
}

impl PendingCallReply {
    fn send_err(self, err: BridgeCallError) {
        match self {
            Self::Generic(tx) => if tx.send(Err(err)).is_err() {},
            Self::CreateTerminal(tx) => if tx.send(Err(err)).is_err() {},
            Self::AttachTerminal(tx) => if tx.send(Err(err)).is_err() {},
            Self::GetAgentTabState(tx) => if tx.send(Err(err)).is_err() {},
        }
    }
}

struct PendingCall {
    kind: PendingCallKind,
    reply: PendingCallReply,
}

const fn classify_call_kind(op: &RequestOp) -> PendingCallKind {
    match op {
        RequestOp::CreateTerminalTab { .. } => PendingCallKind::CreateTerminalTab,
        RequestOp::AttachTerminalTab { tab_id } => {
            PendingCallKind::AttachTerminalTab { tab_id: *tab_id }
        },
        RequestOp::DetachTerminalTab { tab_id } => {
            PendingCallKind::DetachTerminalTab { tab_id: *tab_id }
        },
        RequestOp::CloseTerminalTab { tab_id } => {
            PendingCallKind::CloseTerminalTab { tab_id: *tab_id }
        },
        _ => PendingCallKind::Generic,
    }
}

pub(super) struct WorkerActor {
    state: ClientBridgeState,
    config: BridgeWorkerConfig,
    cmd_rx: mpsc::Receiver<WorkerCommand>,
    shutdown_rx: watch::Receiver<bool>,
    update_tx: mpsc::Sender<SequencedBridgeUpdate>,
    terminal_tx: mpsc::Sender<TerminalOutputChunk>,
    transport_tx: mpsc::Sender<TransportEvent>,
    transport_rx: mpsc::Receiver<TransportEvent>,
    transport_tasks: JoinSet<()>,
    transports: BTreeMap<MachineName, ActiveTransport>,
    in_flight_calls: BTreeMap<(MachineName, RequestId), PendingCall>,
    terminal_attachments: BTreeMap<(MachineName, TabId), TerminalAttachmentGeneration>,
    next_terminal_attachment_gen: u64,
    emitted_update_seq: BridgeUpdateSeq,
    lagged_through_seq: BridgeUpdateSeq,
    dropped_updates: u64,
    pending_terminal: VecDeque<TerminalOutputChunk>,
    pending_terminal_usage: BTreeMap<MachineName, TerminalBufferUsage>,
    next_conn_id: u64,
}

impl WorkerActor {
    pub(super) fn new(
        state: ClientBridgeState,
        config: BridgeWorkerConfig,
        cmd_rx: mpsc::Receiver<WorkerCommand>,
        shutdown_rx: watch::Receiver<bool>,
        update_tx: mpsc::Sender<SequencedBridgeUpdate>,
        terminal_tx: mpsc::Sender<TerminalOutputChunk>,
    ) -> Self {
        let (transport_tx, transport_rx) = mpsc::channel(TRANSPORT_EVENT_CHANNEL_CAPACITY);
        Self {
            state,
            config,
            cmd_rx,
            shutdown_rx,
            update_tx,
            terminal_tx,
            transport_tx,
            transport_rx,
            transport_tasks: JoinSet::new(),
            transports: BTreeMap::new(),
            in_flight_calls: BTreeMap::new(),
            terminal_attachments: BTreeMap::new(),
            next_terminal_attachment_gen: 1,
            emitted_update_seq: BridgeUpdateSeq::ZERO,
            lagged_through_seq: BridgeUpdateSeq::ZERO,
            dropped_updates: 0,
            pending_terminal: VecDeque::new(),
            pending_terminal_usage: BTreeMap::new(),
            next_conn_id: 1,
        }
    }

    pub(super) async fn run(mut self, done_tx: watch::Sender<bool>) {
        let initial_actions = self.state.initial_connect_actions();
        self.execute_actions(initial_actions);

        loop {
            if *self.shutdown_rx.borrow() {
                break;
            }

            let next_timer = self.next_timer_deadline();

            tokio::select! {
                biased;

                () = wait_cancelled(&mut self.shutdown_rx) => {
                    break;
                }
                () = sleep_until_optional_instant(next_timer) => {
                    self.handle_timer_tick(Instant::now());
                }
                permit = self.update_tx.clone().reserve_owned(), if self.dropped_updates > 0 => {
                    self.flush_lagged_update(permit);
                }
                permit = self.terminal_tx.clone().reserve_owned(), if !self.pending_terminal.is_empty() => {
                    self.flush_pending_terminal_chunk(permit);
                }
                Some(join_res) = self.transport_tasks.join_next(), if !self.transport_tasks.is_empty() => {
                    if let Err(err) = join_res
                        && !err.is_cancelled()
                    {
                        tracing::warn!(%err, "bridge transport task panicked");
                    }
                }
                Some(event) = self.transport_rx.recv() => {
                    self.handle_transport_event(event);
                }
                cmd = self.cmd_rx.recv() => {
                    match cmd {
                        Some(command) => self.handle_command(command),
                        None => break,
                    }
                }
            }
        }

        self.shutdown_cleanup().await;
        done_tx.send_replace(true);
    }

    fn next_timer_deadline(&self) -> Option<Instant> {
        let retry_deadline = self.state.next_retry_deadline();
        let handshake_deadline = self
            .transports
            .values()
            .filter_map(ActiveTransport::handshake_deadline)
            .min();

        match (retry_deadline, handshake_deadline) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        }
    }

    fn handle_timer_tick(&mut self, now: Instant) {
        let expired_handshakes: Vec<MachineName> = self
            .transports
            .iter()
            .filter_map(|(machine, active)| {
                active
                    .handshake_deadline()
                    .filter(|&deadline| now >= deadline)
                    .map(|_| machine.clone())
            })
            .collect();

        for machine in expired_handshakes {
            let reason = format!(
                "initial handshake timed out after {} ms",
                self.config.handshake_timeout.as_millis()
            );
            self.teardown_transport(&machine);
            if let Ok(transition) = self.state.on_transport_disconnected(&machine, &reason, now) {
                self.apply_transition(transition);
            }
        }

        let retry_actions = self.state.poll_retries(now);
        self.execute_actions(retry_actions);
    }

    fn handle_transport_event(&mut self, event: TransportEvent) {
        match event {
            TransportEvent::Connected {
                machine,
                conn_id,
                stream,
            } => {
                let matches_dial = matches!(
                    self.transports.get(&machine),
                    Some(ActiveTransport::Dialing { conn_id: active_id, .. }) if *active_id == conn_id
                );
                if !matches_dial {
                    return;
                }

                self.install_connected_stream(&machine, conn_id, stream);
                match self.state.on_transport_connected(&machine) {
                    Ok(transition) => self.apply_transition(transition),
                    Err(err) => {
                        let reason = err.to_string();
                        self.disconnect_after_send_error(&machine, &reason);
                    },
                }
            },
            TransportEvent::Frame {
                machine,
                conn_id,
                frame,
            } => {
                let matches_conn = matches!(
                    self.transports.get(&machine),
                    Some(ActiveTransport::Connected { conn_id: active_id, .. }) if *active_id == conn_id
                );
                if !matches_conn {
                    return;
                }

                match self.state.on_server_frame(&machine, frame, Instant::now()) {
                    Ok(transition) => self.apply_transition(transition),
                    Err(err) => {
                        tracing::warn!(%machine, %err, "received frame for unknown machine");
                    },
                }
            },
            TransportEvent::Disconnected {
                machine,
                conn_id,
                reason,
            } => {
                let matches_conn = self
                    .transports
                    .get(&machine)
                    .is_some_and(|active| active.conn_id() == conn_id);
                if !matches_conn {
                    return;
                }

                self.teardown_transport(&machine);
                match self
                    .state
                    .on_transport_disconnected(&machine, &reason, Instant::now())
                {
                    Ok(transition) => self.apply_transition(transition),
                    Err(err) => {
                        tracing::warn!(%machine, %err, "received disconnect for unknown machine");
                    },
                }
            },
        }
    }

    fn handle_command(&mut self, command: WorkerCommand) {
        match command {
            WorkerCommand::Call { machine, op, reply } => {
                let kind = classify_call_kind(&op);
                match self.state.send_request(&machine, op) {
                    Ok((request_id, action)) => {
                        self.in_flight_calls
                            .insert((machine.clone(), request_id), PendingCall {
                                kind,
                                reply: PendingCallReply::Generic(reply),
                            });
                        if let MachineAction::SendFrame(frame) = action.action
                            && let Err(SendFrameError::Disconnect(reason)) =
                                self.send_client_frame(&machine, frame)
                        {
                            self.disconnect_after_send_error(&machine, &reason);
                        }
                    },
                    Err(err) => if reply.send(Err(BridgeCallError::Bridge(err))).is_err() {},
                }
            },
            WorkerCommand::CreateTerminalTab {
                machine,
                workspace_id,
                cols,
                rows,
                pixel_w,
                pixel_h,
                reply,
            } => {
                match self
                    .state
                    .send_request(&machine, RequestOp::CreateTerminalTab {
                        workspace_id,
                        cols,
                        rows,
                        pixel_w,
                        pixel_h,
                    }) {
                    Ok((request_id, action)) => {
                        self.in_flight_calls
                            .insert((machine.clone(), request_id), PendingCall {
                                kind: PendingCallKind::CreateTerminalTab,
                                reply: PendingCallReply::CreateTerminal(reply),
                            });
                        if let MachineAction::SendFrame(frame) = action.action
                            && let Err(SendFrameError::Disconnect(reason)) =
                                self.send_client_frame(&machine, frame)
                        {
                            self.disconnect_after_send_error(&machine, &reason);
                        }
                    },
                    Err(err) => if reply.send(Err(BridgeCallError::Bridge(err))).is_err() {},
                }
            },
            WorkerCommand::AttachTerminalTab {
                machine,
                tab_id,
                reply,
            } => {
                match self
                    .state
                    .send_request(&machine, RequestOp::AttachTerminalTab { tab_id })
                {
                    Ok((request_id, action)) => {
                        self.in_flight_calls
                            .insert((machine.clone(), request_id), PendingCall {
                                kind: PendingCallKind::AttachTerminalTab { tab_id },
                                reply: PendingCallReply::AttachTerminal(reply),
                            });
                        if let MachineAction::SendFrame(frame) = action.action
                            && let Err(SendFrameError::Disconnect(reason)) =
                                self.send_client_frame(&machine, frame)
                        {
                            self.disconnect_after_send_error(&machine, &reason);
                        }
                    },
                    Err(err) => if reply.send(Err(BridgeCallError::Bridge(err))).is_err() {},
                }
            },
            WorkerCommand::GetAgentTabState {
                machine,
                tab_id,
                reply,
            } => {
                match self
                    .state
                    .send_request(&machine, RequestOp::GetAgentTabState { tab_id })
                {
                    Ok((request_id, action)) => {
                        self.in_flight_calls
                            .insert((machine.clone(), request_id), PendingCall {
                                kind: PendingCallKind::Generic,
                                reply: PendingCallReply::GetAgentTabState(reply),
                            });
                        if let MachineAction::SendFrame(frame) = action.action
                            && let Err(SendFrameError::Disconnect(reason)) =
                                self.send_client_frame(&machine, frame)
                        {
                            self.disconnect_after_send_error(&machine, &reason);
                        }
                    },
                    Err(err) => if reply.send(Err(BridgeCallError::Bridge(err))).is_err() {},
                }
            },
            WorkerCommand::RequestResync { machine, reply } => {
                let outcome = match self.state.request_resync(&machine) {
                    Ok(Some(action)) => match action.action {
                        MachineAction::SendFrame(frame) => {
                            match self.send_client_frame(&machine, frame) {
                                Ok(()) => Ok(true),
                                Err(SendFrameError::Disconnect(reason)) => {
                                    self.disconnect_after_send_error(&machine, &reason);
                                    Err(BridgeCallError::Disconnected { reason })
                                },
                                Err(SendFrameError::TerminalInputQueueFull) => {
                                    Err(BridgeCallError::TerminalInputQueueFull { machine })
                                },
                            }
                        },
                        MachineAction::Connect { .. } | MachineAction::Disconnect => Ok(false),
                    },
                    Ok(None) => Ok(false),
                    Err(err) => Err(BridgeCallError::Bridge(err)),
                };
                if reply.send(outcome).is_err() {}
            },
            WorkerCommand::SendTerminalInput {
                machine,
                tab_id,
                data,
                reply,
            } => {
                let outcome = match self.state.send_terminal_input(&machine, tab_id, &data) {
                    Ok(action) => match action.action {
                        MachineAction::SendFrame(frame) => {
                            match self.send_client_frame(&machine, frame) {
                                Ok(()) => Ok(()),
                                Err(SendFrameError::TerminalInputQueueFull) => {
                                    Err(BridgeCallError::TerminalInputQueueFull { machine })
                                },
                                Err(SendFrameError::Disconnect(reason)) => {
                                    self.disconnect_after_send_error(&machine, &reason);
                                    Err(BridgeCallError::Disconnected { reason })
                                },
                            }
                        },
                        MachineAction::Connect { .. } | MachineAction::Disconnect => Ok(()),
                    },
                    Err(err) => Err(BridgeCallError::Bridge(err)),
                };
                if reply.send(outcome).is_err() {}
            },
            WorkerCommand::RecordTerminalConsumed {
                machine,
                tab_id,
                attachment_generation,
                consumed_offset,
                force_ack,
                reply,
            } => {
                let current = self
                    .terminal_attachments
                    .get(&(machine.clone(), tab_id))
                    .copied();
                if current != Some(attachment_generation) {
                    let _delivered = reply
                        .send(Err(BridgeCallError::StaleTerminalAttachment {
                            machine,
                            tab_id,
                            expected: current,
                            received: attachment_generation,
                        }))
                        .is_ok();
                    return;
                }

                let outcome = match self.state.record_terminal_consumed(
                    &machine,
                    tab_id,
                    consumed_offset,
                    force_ack,
                ) {
                    Ok(Some(action)) => match action.action {
                        MachineAction::SendFrame(frame) => {
                            match self.send_client_frame(&machine, frame) {
                                Ok(()) => Ok(true),
                                Err(SendFrameError::Disconnect(reason)) => {
                                    self.disconnect_after_send_error(&machine, &reason);
                                    Err(BridgeCallError::Disconnected { reason })
                                },
                                Err(SendFrameError::TerminalInputQueueFull) => {
                                    Err(BridgeCallError::TerminalInputQueueFull { machine })
                                },
                            }
                        },
                        MachineAction::Connect { .. } | MachineAction::Disconnect => Ok(false),
                    },
                    Ok(None) => Ok(false),
                    Err(err) => Err(BridgeCallError::Bridge(err)),
                };
                if reply.send(outcome).is_err() {}
            },
            WorkerCommand::SnapshotView { reply } => {
                let snapshot = BridgeViewSnapshot::from_state_and_attachments(
                    &self.state,
                    &self.terminal_attachments,
                    self.emitted_update_seq,
                );
                if reply.send(snapshot).is_err() {}
            },
        }
    }

    fn apply_transition(&mut self, transition: BridgeTransition) {
        let mut deferred_actions = Vec::new();
        for bridge_action in transition.actions {
            match bridge_action.action {
                MachineAction::Disconnect => self.teardown_transport(&bridge_action.machine),
                other => deferred_actions.push(BridgeAction {
                    machine: bridge_action.machine,
                    action: other,
                }),
            }
        }

        for bridge_event in transition.events {
            self.apply_event(bridge_event);
        }

        self.execute_actions(deferred_actions);
    }

    fn apply_event(&mut self, bridge_event: BridgeEvent) {
        let BridgeEvent { machine, event } = bridge_event;
        match event {
            MachineEvent::BecameOnline {
                hello,
                seq,
                reboot_detected,
            } => {
                if let Some(active) = self.transports.get_mut(&machine) {
                    active.clear_handshake_deadline();
                }
                if let Some(sequenced) = self.state.machine_snapshot(&machine) {
                    let snapshot = sequenced.snapshot().clone();
                    self.emit_update(BridgeUpdate::BecameOnline {
                        machine,
                        hello,
                        seq,
                        snapshot,
                        reboot_detected,
                    });
                }
            },
            MachineEvent::SnapshotResynced { seq } => {
                self.prune_machine_terminal_attachments(&machine);
                if let Some(sequenced) = self.state.machine_snapshot(&machine) {
                    let snapshot = sequenced.snapshot().clone();
                    self.emit_update(BridgeUpdate::SnapshotResynced {
                        machine,
                        seq,
                        snapshot,
                    });
                }
            },
            MachineEvent::DaemonEventApplied { seq, event } => {
                match &event {
                    DaemonEvent::TabRemoved { tab_id } => {
                        self.terminal_attachments
                            .remove(&(machine.clone(), *tab_id));
                        self.purge_pending_terminal_for_tab(&machine, *tab_id, None);
                    },
                    DaemonEvent::WorkspaceRemoved { .. } => {
                        self.prune_machine_terminal_attachments(&machine);
                    },
                    _ => {},
                }
                self.emit_update(BridgeUpdate::DaemonEventApplied {
                    machine,
                    seq,
                    event,
                });
            },
            MachineEvent::ResyncRequested {
                expected_seq,
                received_seq,
                reason,
            } => {
                self.emit_update(BridgeUpdate::ResyncRequested {
                    machine,
                    expected_seq,
                    received_seq,
                    reason,
                });
            },
            MachineEvent::WentOffline {
                attempt,
                next_retry_at,
                reason,
            } => {
                self.clear_machine_terminal_attachments(&machine);
                self.emit_update(BridgeUpdate::WentOffline {
                    machine,
                    attempt,
                    next_retry_at,
                    reason,
                });
            },
            MachineEvent::RpcResponse { request_id, result } => {
                if let Some(pending) = self.in_flight_calls.remove(&(machine.clone(), request_id)) {
                    let assigned_generation = match (pending.kind, &result) {
                        (PendingCallKind::CreateTerminalTab, Ok(ResponseBody::Tab(tab)))
                            if matches!(tab.details, TabDetails::Terminal) =>
                        {
                            let generation = self.allocate_terminal_attachment_generation();
                            self.terminal_attachments
                                .insert((machine.clone(), tab.tab_id), generation);
                            self.purge_pending_terminal_for_tab(
                                &machine,
                                tab.tab_id,
                                Some(generation),
                            );
                            Some(generation)
                        },
                        (
                            PendingCallKind::AttachTerminalTab { tab_id },
                            Ok(ResponseBody::TerminalAttached { .. }),
                        ) => {
                            let generation = self.allocate_terminal_attachment_generation();
                            self.terminal_attachments
                                .insert((machine.clone(), tab_id), generation);
                            self.purge_pending_terminal_for_tab(&machine, tab_id, Some(generation));
                            Some(generation)
                        },
                        (
                            PendingCallKind::DetachTerminalTab { tab_id }
                            | PendingCallKind::CloseTerminalTab { tab_id },
                            Ok(_),
                        ) => {
                            self.terminal_attachments.remove(&(machine.clone(), tab_id));
                            self.purge_pending_terminal_for_tab(&machine, tab_id, None);
                            None
                        },
                        _ => None,
                    };

                    match pending.reply {
                        PendingCallReply::Generic(tx) => {
                            let mapped = result.map_err(BridgeCallError::Rpc);
                            if tx.send(mapped).is_err() {}
                        },
                        PendingCallReply::CreateTerminal(tx) => {
                            let mapped = match (result, assigned_generation) {
                                (Ok(ResponseBody::Tab(tab)), Some(generation))
                                    if matches!(tab.details, TabDetails::Terminal) =>
                                {
                                    Ok(CreatedTerminalTab { tab, generation })
                                },
                                (Err(rpc_err), _) => Err(BridgeCallError::Rpc(rpc_err)),
                                _ => Err(BridgeCallError::Disconnected {
                                    reason: "unexpected response body for CreateTerminalTab"
                                        .to_owned(),
                                }),
                            };
                            if tx.send(mapped).is_err() {}
                        },
                        PendingCallReply::AttachTerminal(tx) => {
                            let mapped = match (result, assigned_generation) {
                                (
                                    Ok(ResponseBody::TerminalAttached { ring_offset }),
                                    Some(generation),
                                ) => Ok(TerminalAttachment {
                                    ring_offset,
                                    generation,
                                }),
                                (Err(rpc_err), _) => Err(BridgeCallError::Rpc(rpc_err)),
                                _ => Err(BridgeCallError::Disconnected {
                                    reason: "unexpected response body for AttachTerminalTab"
                                        .to_owned(),
                                }),
                            };
                            if tx.send(mapped).is_err() {}
                        },
                        PendingCallReply::GetAgentTabState(tx) => {
                            let mapped = match result {
                                Ok(ResponseBody::AgentTabState(snapshot)) => {
                                    match self
                                        .state
                                        .machine_snapshot(&machine)
                                        .map(SequencedSnapshot::seq)
                                    {
                                        Some(snapshot_seq) => Ok(SequencedAgentTabState {
                                            snapshot_seq,
                                            snapshot,
                                        }),
                                        None => Err(BridgeCallError::Disconnected {
                                            reason: format!(
                                                "machine '{machine}' has no active online snapshot for GetAgentTabState"
                                            ),
                                        }),
                                    }
                                },
                                Err(rpc_err) => Err(BridgeCallError::Rpc(rpc_err)),
                                Ok(_) => Err(BridgeCallError::Disconnected {
                                    reason: "unexpected response body for GetAgentTabState"
                                        .to_owned(),
                                }),
                            };
                            if tx.send(mapped).is_err() {}
                        },
                    }
                }
            },
            MachineEvent::RpcFailed { request_id, error } => {
                if let Some(pending) = self.in_flight_calls.remove(&(machine, request_id)) {
                    let BridgeRpcError::Disconnected { reason } = error;
                    pending
                        .reply
                        .send_err(BridgeCallError::Disconnected { reason });
                }
            },
            MachineEvent::UnexpectedRpcResponse { request_id } => {
                self.emit_update(BridgeUpdate::UnexpectedRpcResponse {
                    machine,
                    request_id,
                });
            },
            MachineEvent::TerminalOutput {
                tab_id,
                stream_offset,
                data,
                gap_detected,
            } => {
                let Some(&attachment_generation) =
                    self.terminal_attachments.get(&(machine.clone(), tab_id))
                else {
                    return;
                };
                self.emit_terminal_output(TerminalOutputChunk {
                    machine,
                    tab_id,
                    attachment_generation,
                    stream_offset,
                    data,
                    gap_detected,
                });
            },
        }
    }

    fn execute_actions(&mut self, actions: Vec<BridgeAction>) {
        for BridgeAction { machine, action } in actions {
            match action {
                MachineAction::Connect { endpoint } => self.spawn_dial(machine, endpoint),
                MachineAction::SendFrame(frame) => {
                    if let Err(SendFrameError::Disconnect(reason)) =
                        self.send_client_frame(&machine, frame)
                    {
                        self.disconnect_after_send_error(&machine, &reason);
                    }
                },
                MachineAction::Disconnect => self.teardown_transport(&machine),
            }
        }
    }

    fn spawn_dial(&mut self, machine: MachineName, endpoint: MachineEndpoint) {
        self.teardown_transport(&machine);
        let conn_id = self.allocate_conn_id();
        let (cancel_tx, cancel_rx) = watch::channel(false);
        self.transports
            .insert(machine.clone(), ActiveTransport::Dialing {
                conn_id,
                cancel_tx,
            });
        self.transport_tasks.spawn(run_dial_task(
            machine,
            conn_id,
            endpoint,
            self.config.dial_timeout,
            self.transport_tx.clone(),
            cancel_rx,
        ));
    }

    fn install_connected_stream(
        &mut self,
        machine: &MachineName,
        conn_id: u64,
        stream: ConnectedStream,
    ) {
        let (control_tx, control_rx) = mpsc::channel(self.config.control_outbound_capacity);
        let (input_tx, input_rx) = mpsc::channel(self.config.terminal_input_outbound_capacity);
        let (cancel_tx, cancel_rx) = watch::channel(false);

        match stream {
            ConnectedStream::Unix(unix_stream) => {
                let (reader, writer) = unix_stream.into_split();
                self.transport_tasks.spawn(run_transport_reader(
                    machine.clone(),
                    conn_id,
                    reader,
                    self.transport_tx.clone(),
                    cancel_rx.clone(),
                ));
                self.transport_tasks.spawn(run_transport_writer(
                    machine.clone(),
                    conn_id,
                    writer,
                    control_rx,
                    input_rx,
                    self.transport_tx.clone(),
                    cancel_rx,
                ));
            },
            ConnectedStream::Tcp(tcp_stream) => {
                let (reader, writer) = tcp_stream.into_split();
                self.transport_tasks.spawn(run_transport_reader(
                    machine.clone(),
                    conn_id,
                    reader,
                    self.transport_tx.clone(),
                    cancel_rx.clone(),
                ));
                self.transport_tasks.spawn(run_transport_writer(
                    machine.clone(),
                    conn_id,
                    writer,
                    control_rx,
                    input_rx,
                    self.transport_tx.clone(),
                    cancel_rx,
                ));
            },
        }

        let handshake_deadline = Instant::now().checked_add(self.config.handshake_timeout);
        if let Some(prev) = self
            .transports
            .insert(machine.clone(), ActiveTransport::Connected {
                conn_id,
                control_tx,
                input_tx,
                cancel_tx,
                handshake_deadline,
            })
        {
            prev.cancel();
        }
    }

    fn send_client_frame(
        &self,
        machine: &MachineName,
        frame: ClientFrame,
    ) -> Result<(), SendFrameError> {
        let Some(ActiveTransport::Connected {
            control_tx,
            input_tx,
            ..
        }) = self.transports.get(machine)
        else {
            return Err(SendFrameError::Disconnect(
                "machine has no active connected transport".to_owned(),
            ));
        };

        let is_terminal_input = matches!(frame, ClientFrame::TerminalInput { .. });
        let encoded = frame
            .encode_to_vec()
            .map_err(|err| SendFrameError::Disconnect(format!("frame encode error: {err}")))?;

        if is_terminal_input {
            match input_tx.try_send(encoded) {
                Ok(()) => Ok(()),
                Err(mpsc::error::TrySendError::Full(_)) => {
                    Err(SendFrameError::TerminalInputQueueFull)
                },
                Err(mpsc::error::TrySendError::Closed(_)) => Err(SendFrameError::Disconnect(
                    "terminal input writer channel closed".to_owned(),
                )),
            }
        } else {
            match control_tx.try_send(encoded) {
                Ok(()) => Ok(()),
                Err(mpsc::error::TrySendError::Full(_)) => Err(SendFrameError::Disconnect(
                    "control outbound queue saturated".to_owned(),
                )),
                Err(mpsc::error::TrySendError::Closed(_)) => Err(SendFrameError::Disconnect(
                    "control writer channel closed".to_owned(),
                )),
            }
        }
    }

    fn disconnect_after_send_error(&mut self, machine: &MachineName, reason: &str) {
        self.teardown_transport(machine);
        self.clear_machine_terminal_attachments(machine);
        if let Ok(transition) =
            self.state
                .on_transport_disconnected(machine, reason, Instant::now())
        {
            self.apply_transition(transition);
        }
    }

    fn teardown_transport(&mut self, machine: &MachineName) {
        if let Some(active) = self.transports.remove(machine) {
            active.cancel();
        }
    }

    fn allocate_update_seq(&mut self) -> BridgeUpdateSeq {
        self.emitted_update_seq = self
            .emitted_update_seq
            .next()
            .unwrap_or(BridgeUpdateSeq::new(u64::MAX));
        self.emitted_update_seq
    }

    fn emit_update(&mut self, update: BridgeUpdate) {
        if self.dropped_updates > 0 {
            let lagged = SequencedBridgeUpdate {
                seq: self.lagged_through_seq,
                update: BridgeUpdate::Lagged {
                    dropped_count: self.dropped_updates,
                },
            };
            match self.update_tx.try_send(lagged) {
                Ok(()) => {
                    self.dropped_updates = 0;
                    self.notify_on_update();
                },
                Err(mpsc::error::TrySendError::Full(_)) => {
                    self.dropped_updates = self.dropped_updates.saturating_add(1);
                    self.lagged_through_seq = self.allocate_update_seq();
                    return;
                },
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    self.dropped_updates = 0;
                    self.lagged_through_seq = BridgeUpdateSeq::ZERO;
                    let _ = self.allocate_update_seq();
                    return;
                },
            }
        }

        let seq = self.allocate_update_seq();
        match self
            .update_tx
            .try_send(SequencedBridgeUpdate { seq, update })
        {
            Ok(()) => self.notify_on_update(),
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.dropped_updates = 1;
                self.lagged_through_seq = seq;
                tracing::warn!(
                    "bridge update channel is full; dropping state updates until receiver drains"
                );
                self.notify_on_update();
            },
            Err(mpsc::error::TrySendError::Closed(_)) => {},
        }
    }

    fn flush_lagged_update(
        &mut self,
        permit: Result<mpsc::OwnedPermit<SequencedBridgeUpdate>, mpsc::error::SendError<()>>,
    ) {
        match permit {
            Ok(permit) => {
                let dropped_count = core::mem::take(&mut self.dropped_updates);
                if dropped_count > 0 {
                    permit.send(SequencedBridgeUpdate {
                        seq: self.lagged_through_seq,
                        update: BridgeUpdate::Lagged { dropped_count },
                    });
                    self.notify_on_update();
                }
            },
            Err(_) => {
                self.dropped_updates = 0;
                self.lagged_through_seq = BridgeUpdateSeq::ZERO;
            },
        }
    }

    fn emit_terminal_output(&mut self, chunk: TerminalOutputChunk) {
        while !self.pending_terminal.is_empty() {
            match self.terminal_tx.try_reserve() {
                Ok(permit) => {
                    if let Some(front) = self.pending_terminal.pop_front() {
                        decrement_terminal_usage(
                            &mut self.pending_terminal_usage,
                            &front.machine,
                            front.data.len(),
                        );
                        permit.send(front);
                        self.notify_on_terminal_output();
                    }
                },
                Err(mpsc::error::TrySendError::Full(())) => break,
                Err(mpsc::error::TrySendError::Closed(())) => {
                    self.pending_terminal.clear();
                    self.pending_terminal_usage.clear();
                    return;
                },
            }
        }

        if self.pending_terminal.is_empty() {
            match self.terminal_tx.try_send(chunk) {
                Ok(()) => {
                    self.notify_on_terminal_output();
                    return;
                },
                Err(mpsc::error::TrySendError::Closed(_)) => return,
                Err(mpsc::error::TrySendError::Full(returned)) => {
                    self.buffer_pending_terminal(returned);
                    return;
                },
            }
        }

        self.buffer_pending_terminal(chunk);
    }

    fn buffer_pending_terminal(&mut self, chunk: TerminalOutputChunk) {
        let usage = self
            .pending_terminal_usage
            .get(&chunk.machine)
            .copied()
            .unwrap_or_default();

        if !chunk.gap_detected
            && let Some(next_bytes) = usage.bytes.checked_add(chunk.data.len())
            && next_bytes <= self.config.max_pending_terminal_bytes_per_machine
            && let Some(existing) = self.pending_terminal.iter_mut().rev().find(|pending| {
                pending.machine == chunk.machine
                    && pending.tab_id == chunk.tab_id
                    && pending.attachment_generation == chunk.attachment_generation
            })
            && existing
                .stream_offset
                .checked_add(existing.data.len() as u64)
                == Some(chunk.stream_offset)
        {
            existing.data.extend_from_slice(&chunk.data);
            if let Some(entry) = self.pending_terminal_usage.get_mut(&chunk.machine) {
                entry.bytes = next_bytes;
            }
            self.notify_on_terminal_output();
            return;
        }

        let next_frames = usage.frames.saturating_add(1);
        let next_bytes = usage.bytes.saturating_add(chunk.data.len());
        if next_frames > self.config.max_pending_terminal_updates_per_machine
            || next_bytes > self.config.max_pending_terminal_bytes_per_machine
        {
            tracing::warn!(
                machine = %chunk.machine,
                pending_frames = usage.frames,
                pending_bytes = usage.bytes,
                incoming_bytes = chunk.data.len(),
                max_frames = self.config.max_pending_terminal_updates_per_machine,
                max_bytes = self.config.max_pending_terminal_bytes_per_machine,
                "pending terminal output buffer exceeded per-machine limit; disconnecting machine"
            );
            let reason = format!(
                "terminal output buffer exceeded per-machine limit ({next_frames} frames / {next_bytes} bytes)"
            );
            self.disconnect_after_send_error(&chunk.machine, &reason);
            return;
        }

        self.pending_terminal_usage
            .insert(chunk.machine.clone(), TerminalBufferUsage {
                frames: next_frames,
                bytes: next_bytes,
            });
        self.pending_terminal.push_back(chunk);
        self.notify_on_terminal_output();
    }

    fn flush_pending_terminal_chunk(
        &mut self,
        permit: Result<mpsc::OwnedPermit<TerminalOutputChunk>, mpsc::error::SendError<()>>,
    ) {
        match permit {
            Ok(permit) => {
                if let Some(front) = self.pending_terminal.pop_front() {
                    decrement_terminal_usage(
                        &mut self.pending_terminal_usage,
                        &front.machine,
                        front.data.len(),
                    );
                    permit.send(front);
                    self.notify_on_terminal_output();
                }
            },
            Err(_) => {
                self.pending_terminal.clear();
                self.pending_terminal_usage.clear();
            },
        }
    }

    fn notify_on_update(&self) {
        if let Some(callback) = &self.config.on_update {
            callback();
        }
    }

    fn notify_on_terminal_output(&self) {
        if let Some(callback) = &self.config.on_terminal_output {
            callback();
        }
    }

    fn allocate_conn_id(&mut self) -> u64 {
        let id = self.next_conn_id;
        self.next_conn_id = self.next_conn_id.wrapping_add(1);
        if self.next_conn_id == 0 {
            self.next_conn_id = 1;
        }
        id
    }

    fn allocate_terminal_attachment_generation(&mut self) -> TerminalAttachmentGeneration {
        let raw = self.next_terminal_attachment_gen;
        self.next_terminal_attachment_gen = self.next_terminal_attachment_gen.wrapping_add(1);
        if self.next_terminal_attachment_gen == 0 {
            self.next_terminal_attachment_gen = 1;
        }
        TerminalAttachmentGeneration::new(raw)
    }

    fn clear_machine_terminal_attachments(&mut self, machine: &MachineName) {
        self.terminal_attachments.retain(|(m, _), _| m != machine);
        self.purge_pending_terminal_for_machine(machine);
    }

    fn prune_machine_terminal_attachments(&mut self, machine: &MachineName) {
        let Some(sequenced) = self.state.machine_snapshot(machine) else {
            self.clear_machine_terminal_attachments(machine);
            return;
        };
        let snapshot = sequenced.snapshot();
        self.terminal_attachments.retain(|(m, tab_id), _| {
            if m != machine {
                return true;
            }
            snapshot
                .tabs
                .iter()
                .any(|tab| tab.tab_id == *tab_id && matches!(tab.details, TabDetails::Terminal))
        });
        self.purge_unattached_pending_terminal_for_machine(machine);
    }

    fn purge_pending_terminal_for_machine(&mut self, machine: &MachineName) {
        self.pending_terminal
            .retain(|chunk| chunk.machine != *machine);
        self.pending_terminal_usage.remove(machine);
    }

    fn purge_unattached_pending_terminal_for_machine(&mut self, machine: &MachineName) {
        let attachments = &self.terminal_attachments;
        let usage = &mut self.pending_terminal_usage;
        self.pending_terminal.retain(|chunk| {
            let remove = chunk.machine == *machine
                && attachments.get(&(chunk.machine.clone(), chunk.tab_id))
                    != Some(&chunk.attachment_generation);
            if remove {
                decrement_terminal_usage(usage, &chunk.machine, chunk.data.len());
                false
            } else {
                true
            }
        });
    }

    fn purge_pending_terminal_for_tab(
        &mut self,
        machine: &MachineName,
        tab_id: TabId,
        keep_generation: Option<TerminalAttachmentGeneration>,
    ) {
        let mut idx = 0;
        while idx < self.pending_terminal.len() {
            let should_remove = self.pending_terminal.get(idx).is_some_and(|chunk| {
                chunk.machine == *machine
                    && chunk.tab_id == tab_id
                    && keep_generation.is_none_or(|keep| chunk.attachment_generation != keep)
            });
            if should_remove {
                if let Some(removed) = self.pending_terminal.remove(idx) {
                    decrement_terminal_usage(
                        &mut self.pending_terminal_usage,
                        &removed.machine,
                        removed.data.len(),
                    );
                }
            } else {
                idx += 1;
            }
        }
    }

    async fn shutdown_cleanup(&mut self) {
        self.cmd_rx.close();
        while let Ok(command) = self.cmd_rx.try_recv() {
            match command {
                WorkerCommand::Call { reply, .. } => {
                    if reply.send(Err(BridgeCallError::WorkerStopped)).is_err() {}
                },
                WorkerCommand::CreateTerminalTab { reply, .. } => {
                    if reply.send(Err(BridgeCallError::WorkerStopped)).is_err() {}
                },
                WorkerCommand::AttachTerminalTab { reply, .. } => {
                    if reply.send(Err(BridgeCallError::WorkerStopped)).is_err() {}
                },
                WorkerCommand::GetAgentTabState { reply, .. } => {
                    if reply.send(Err(BridgeCallError::WorkerStopped)).is_err() {}
                },
                WorkerCommand::RequestResync { reply, .. }
                | WorkerCommand::RecordTerminalConsumed { reply, .. } => {
                    if reply.send(Err(BridgeCallError::WorkerStopped)).is_err() {}
                },
                WorkerCommand::SendTerminalInput { reply, .. } => {
                    if reply.send(Err(BridgeCallError::WorkerStopped)).is_err() {}
                },
                WorkerCommand::SnapshotView { reply } => {
                    drop(reply);
                },
            }
        }

        for (_, pending) in core::mem::take(&mut self.in_flight_calls) {
            pending.reply.send_err(BridgeCallError::WorkerStopped);
        }

        for (_, transport) in core::mem::take(&mut self.transports) {
            transport.cancel();
        }

        self.terminal_attachments.clear();
        self.pending_terminal.clear();
        self.pending_terminal_usage.clear();
        self.dropped_updates = 0;
        self.lagged_through_seq = BridgeUpdateSeq::ZERO;

        let drain_result = tokio::time::timeout(SHUTDOWN_TRANSPORT_DRAIN_TIMEOUT, async {
            while let Some(res) = self.transport_tasks.join_next().await {
                if let Err(err) = res
                    && !err.is_cancelled()
                {
                    tracing::warn!(%err, "bridge transport task panicked during shutdown");
                }
            }
        })
        .await;

        if drain_result.is_err() {
            self.transport_tasks.abort_all();
            while self.transport_tasks.join_next().await.is_some() {}
        }
    }
}

fn decrement_terminal_usage(
    usage_by_machine: &mut BTreeMap<MachineName, TerminalBufferUsage>,
    machine: &MachineName,
    byte_len: usize,
) {
    if let Some(entry) = usage_by_machine.get_mut(machine) {
        entry.frames = entry.frames.saturating_sub(1);
        entry.bytes = entry.bytes.saturating_sub(byte_len);
        if entry.frames == 0 {
            usage_by_machine.remove(machine);
        }
    }
}
