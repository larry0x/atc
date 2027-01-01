use {
    super::{
        DaemonServer, MAX_IN_FLIGHT_RPCS_PER_CLIENT, admit_async_rpc, disconnect_client,
        finalize_half_closed_client_if_ready, send_response,
        state::{ClientEntry, CoordinatorEvent, CoordinatorRuntime, CreateTabSpawnResult},
    },
    crate::{
        acp::reattach_persisted_agent_tabs_in_parallel,
        client_conn::{ClientId, TerminalReserveError},
        error::DaemonError,
        rpc_dispatch::{
            commit_create_terminal_tab, commit_remove_terminal_tab,
            commit_update_terminal_tab_title, map_daemon_error_to_rpc,
        },
        store::{current_utc_timestamp, generate_tab_id},
        terminal::{
            client::HolderClient,
            flow::TerminalWindowSize,
            holder::{PtyHolderLaunchSpec, spawn_pty_holder_async},
            ring_log::RingLog,
            stream::DEFAULT_TERMINAL_TAB_TITLE,
            tab::{
                ActiveTerminalTab, ClosingTerminalTab, CreatingTerminalTab, HolderEventEffects,
                HolderSupervisorEvent, StartupReattachOutcome, TerminalTabPhase,
                cleanup_tab_artifacts, reattach_persisted_tabs_in_parallel,
                spawn_holder_supervisor, sweep_same_boot_orphans, terminate_holder_and_cleanup,
            },
        },
    },
    atc_protocol::{
        RequestId, ResponseBody, RpcError, RpcErrorCode, ServerControl, TabDetails, TabId,
        WorkspaceId,
    },
    core::time::Duration,
    std::{
        collections::{HashMap, HashSet},
        time::Instant,
    },
    tokio::{sync::mpsc, task::JoinSet},
};

const CREATE_TAB_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(3);
const CLOSE_TAB_HANDOFF_TIMEOUT: Duration = Duration::from_millis(500);

impl DaemonServer {
    pub(super) async fn reattach_and_sweep_at_startup(
        &mut self,
        rt: &mut CoordinatorRuntime,
    ) -> Result<(), DaemonError> {
        let mut persisted_terminal_tabs = Vec::new();
        let mut persisted_agent_tabs = Vec::new();
        for tab in self.store.list_tabs()? {
            match tab.record.details {
                TabDetails::Terminal => persisted_terminal_tabs.push(tab),
                TabDetails::Agent(_) => persisted_agent_tabs.push(tab),
            }
        }

        let (outcomes, agent_outcomes) = tokio::join!(
            reattach_persisted_tabs_in_parallel(
                &self.paths,
                persisted_terminal_tabs,
                self.options.startup_reattach_timeout,
            ),
            reattach_persisted_agent_tabs_in_parallel(
                &self.paths,
                persisted_agent_tabs,
                self.options.startup_reattach_timeout,
            ),
        );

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
                        rt.tab_evt_tx.clone(),
                        &mut rt.tab_supervisor_tasks,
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
                    rt.tabs
                        .insert(tab_id, TerminalTabPhase::Active(Box::new(active)));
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
                        rt.tab_evt_tx.clone(),
                        &mut rt.tab_supervisor_tasks,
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
                    rt.tabs
                        .insert(tab_id, TerminalTabPhase::Active(Box::new(active)));
                },
            }
        }

        self.apply_agent_startup_reattach_outcomes(agent_outcomes, rt);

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
        Ok(())
    }

    pub(super) fn dispatch_create_terminal_tab(
        &mut self,
        client_id: ClientId,
        request_id: RequestId,
        workspace_id: WorkspaceId,
        size: TerminalWindowSize,
        rt: &mut CoordinatorRuntime,
    ) {
        let workspace = match self.store.get_workspace(workspace_id) {
            Ok(Some(ws)) => ws,
            Ok(None) => {
                send_response(
                    rt,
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
                    rt,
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
                        rt,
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

        let Some(permit) = admit_async_rpc(rt, client_id, request_id) else {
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

        rt.tabs.insert(
            tab_id,
            TerminalTabPhase::Creating(CreatingTerminalTab {
                workspace_id,
                requesting_client_id: client_id,
                request_id,
                initial_size: size,
            }),
        );

        let mut create_shutdown_rx = rt.shutdown_rx.clone();
        let readiness_timeout = self.options.terminal_readiness_timeout;
        rt.create_tab_tasks.spawn(async move {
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
    }

    pub(super) fn dispatch_attach_terminal_tab(
        &self,
        client_id: ClientId,
        request_id: RequestId,
        tab_id: TabId,
        rt: &mut CoordinatorRuntime,
    ) {
        let attach_cfg = self.options.terminal_attach_config;
        let Some(TerminalTabPhase::Active(tab)) = rt.tabs.get_mut(&tab_id) else {
            send_response(
                rt,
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
        if let Some(entry) = rt.clients.get_mut(&client_id) {
            entry.attached_tabs.insert(tab_id);
            let _ = entry.channel.begin_terminal_attachment(tab_id);
        }

        // Order `0x01` `TerminalAttached` strictly ahead of `0x02` output chunks.
        let resp = ServerControl::Response {
            id: request_id,
            result: Ok(ResponseBody::TerminalAttached { ring_offset }),
        };
        let sent_ok = rt
            .clients
            .get(&client_id)
            .is_some_and(|entry| entry.channel.try_send_control(&resp));
        if !sent_ok {
            disconnect_client(rt, client_id);
            return;
        }

        if !pump_tab_by_id(rt, tab_id, client_id) {
            disconnect_client(rt, client_id);
        }
    }

    pub(super) fn dispatch_detach_terminal_tab(
        &self,
        client_id: ClientId,
        request_id: RequestId,
        tab_id: TabId,
        rt: &mut CoordinatorRuntime,
    ) {
        let Some(TerminalTabPhase::Active(tab)) = rt.tabs.get_mut(&tab_id) else {
            send_response(
                rt,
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
        if let Some(entry) = rt.clients.get_mut(&client_id) {
            entry.attached_tabs.remove(&tab_id);
            entry.channel.end_terminal_attachment(tab_id);
        }
        send_response(rt, client_id, request_id, Ok(ResponseBody::Ack));
    }

    pub(super) fn dispatch_resize_terminal_tab(
        &self,
        client_id: ClientId,
        request_id: RequestId,
        tab_id: TabId,
        size: TerminalWindowSize,
        rt: &mut CoordinatorRuntime,
    ) {
        let Some(TerminalTabPhase::Active(tab)) = rt.tabs.get(&tab_id) else {
            send_response(
                rt,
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
        send_response(rt, client_id, request_id, Ok(ResponseBody::Ack));
    }

    pub(super) fn dispatch_close_terminal_tab(
        &mut self,
        client_id: ClientId,
        request_id: RequestId,
        tab_id: TabId,
        rt: &mut CoordinatorRuntime,
    ) {
        match rt.tabs.get_mut(&tab_id) {
            Some(TerminalTabPhase::Closing(closing)) => {
                if let Some(entry) = rt.clients.get_mut(&client_id) {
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
                        return;
                    }
                    entry.in_flight_rpcs += 1;
                    closing.waiters.push((client_id, request_id));
                }
            },
            Some(TerminalTabPhase::Active(_)) => {
                let Some(permit) = admit_async_rpc(rt, client_id, request_id) else {
                    return;
                };
                let Some(TerminalTabPhase::Active(active)) = rt.tabs.remove(&tab_id) else {
                    return;
                };
                for cid in active.attached_client_ids() {
                    if let Some(entry) = rt.clients.get_mut(&cid) {
                        entry.attached_tabs.remove(&tab_id);
                        entry.channel.end_terminal_attachment(tab_id);
                    }
                }
                let plan = active.into_close_plan();
                rt.tabs.insert(
                    tab_id,
                    TerminalTabPhase::Closing(ClosingTerminalTab {
                        workspace_id: plan.workspace_id,
                        waiters: vec![(client_id, request_id)],
                    }),
                );
                let shutdown_grace = self.options.terminal_shutdown_grace;
                rt.close_tab_tasks.spawn(async move {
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
                        let _ = rt.tabs.remove(&tab_id);
                        self.broadcast_event(rt, seq, event);
                        send_response(rt, client_id, request_id, Ok(ResponseBody::Ack));
                    },
                    Err(rpc_err) => {
                        send_response(rt, client_id, request_id, Err(rpc_err));
                    },
                }
            },
            Some(TerminalTabPhase::Creating(_)) | None => {
                send_response(
                    rt,
                    client_id,
                    request_id,
                    Err(RpcError::new(
                        RpcErrorCode::NotFound,
                        &format!("terminal tab '{tab_id}' not found"),
                    )),
                );
            },
        }
    }

    pub(super) fn handle_create_tab_spawned(
        &mut self,
        result: CreateTabSpawnResult,
        rt: &mut CoordinatorRuntime,
    ) {
        if !matches!(
            rt.tabs.get(&result.tab_id),
            Some(TerminalTabPhase::Creating(_))
        ) {
            return;
        }
        let Some(TerminalTabPhase::Creating(creating)) = rt.tabs.remove(&result.tab_id) else {
            return;
        };
        let client_id = creating.requesting_client_id;
        let request_id = creating.request_id;
        if let Some(entry) = rt.clients.get_mut(&client_id) {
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
                            rt.tab_evt_tx.clone(),
                            &mut rt.tab_supervisor_tasks,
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
                        self.broadcast_event(rt, seq, event);
                        // 2. Send `0x01` `Response(Tab)` to requesting client SECOND.
                        send_response(rt, client_id, request_id, Ok(body));

                        // 3. Auto-attach requesting client (if still live and not half-closed)
                        //    and pump `0x02` frames THIRD (strictly behind `0x01` frames).
                        let should_attach = rt
                            .clients
                            .get(&client_id)
                            .is_some_and(|entry| !entry.read_eof);
                        if should_attach {
                            let _ = active
                                .attach_client(client_id, self.options.terminal_attach_config);
                            if let Some(entry) = rt.clients.get_mut(&client_id) {
                                entry.attached_tabs.insert(result.tab_id);
                                let _ = entry.channel.begin_terminal_attachment(result.tab_id);
                            }
                            let keep_client = pump_tab_for_client(
                                &mut active,
                                client_id,
                                &rt.clients,
                                &rt.coord_tx,
                                &mut rt.ring_refill_tasks,
                            );
                            rt.tabs
                                .insert(result.tab_id, TerminalTabPhase::Active(Box::new(active)));
                            if !keep_client {
                                disconnect_client(rt, client_id);
                            }
                        } else {
                            rt.tabs
                                .insert(result.tab_id, TerminalTabPhase::Active(Box::new(active)));
                        }
                    },
                    Err(rpc_err) => {
                        let shutdown_grace = self.options.terminal_shutdown_grace;
                        let tab_id = result.tab_id;
                        rt.close_tab_tasks.spawn(async move {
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
                        send_response(rt, client_id, request_id, Err(rpc_err));
                    },
                }
            },
            Err(rpc_err) => {
                send_response(rt, client_id, request_id, Err(rpc_err));
            },
        }

        finalize_half_closed_client_if_ready(rt, client_id);
    }

    pub(super) fn handle_close_tab_completed(
        &mut self,
        tab_id: TabId,
        rt: &mut CoordinatorRuntime,
    ) {
        if !matches!(rt.tabs.get(&tab_id), Some(TerminalTabPhase::Closing(_))) {
            return;
        }
        let Some(TerminalTabPhase::Closing(closing)) = rt.tabs.remove(&tab_id) else {
            return;
        };
        let commit_res =
            commit_remove_terminal_tab(&mut self.store, &mut self.sequenced_snapshot, tab_id);
        match commit_res {
            Ok((_workspace_id, (seq, event))) => {
                self.broadcast_event(rt, seq, event);
                for (cid, rid) in closing.waiters {
                    if let Some(entry) = rt.clients.get_mut(&cid) {
                        entry.in_flight_rpcs = entry.in_flight_rpcs.saturating_sub(1);
                    }
                    send_response(rt, cid, rid, Ok(ResponseBody::Ack));
                    finalize_half_closed_client_if_ready(rt, cid);
                }
            },
            Err(rpc_err) => {
                // Keep a retryable `AwaitingDbDelete` entry so a subsequent `CloseTerminalTab`
                // retries SQLite deletion directly and unblocks `CloseWorkspace`.
                rt.tabs.insert(tab_id, TerminalTabPhase::AwaitingDbDelete {
                    workspace_id: closing.workspace_id,
                });
                for (cid, rid) in closing.waiters {
                    if let Some(entry) = rt.clients.get_mut(&cid) {
                        entry.in_flight_rpcs = entry.in_flight_rpcs.saturating_sub(1);
                    }
                    send_response(rt, cid, rid, Err(rpc_err.clone()));
                    finalize_half_closed_client_if_ready(rt, cid);
                }
            },
        }
    }

    pub(super) fn handle_supervisor_event(
        &mut self,
        sup_evt: HolderSupervisorEvent,
        rt: &mut CoordinatorRuntime,
    ) {
        match sup_evt {
            HolderSupervisorEvent::Reconnected { tab_id, hello } => {
                let Some(TerminalTabPhase::Active(tab)) = rt.tabs.get_mut(&tab_id) else {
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
                    self.apply_title_change(tab_id, &new_title, rt);
                }

                for cid in attached {
                    if !pump_tab_by_id(rt, tab_id, cid) {
                        disconnect_client(rt, cid);
                    }
                }
            },
            HolderSupervisorEvent::HolderEvent { tab_id, event } => {
                let Some(TerminalTabPhase::Active(tab)) = rt.tabs.get_mut(&tab_id) else {
                    return;
                };
                let effects = tab.ingest_holder_event(event);
                match effects {
                    HolderEventEffects::None => {},
                    HolderEventEffects::OutputAvailable => {
                        let attached = tab.attached_client_ids();
                        for cid in attached {
                            if !pump_tab_by_id(rt, tab_id, cid) {
                                disconnect_client(rt, cid);
                            }
                        }
                    },
                    HolderEventEffects::TitleChanged(new_title) => {
                        self.apply_title_change(tab_id, &new_title, rt);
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
                            self.apply_title_change(tab_id, &new_title, rt);
                        }
                        for cid in attached {
                            if !pump_tab_by_id(rt, tab_id, cid) {
                                disconnect_client(rt, cid);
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
                if let Some(TerminalTabPhase::Active(tab)) = rt.tabs.get_mut(&tab_id) {
                    tab.on_input_drained(bytes, frames);
                }
            },
            HolderSupervisorEvent::Disconnected { tab_id } => {
                tracing::debug!(%tab_id, "pty-holder connection dropped; supervisor retrying with backoff");
            },
            HolderSupervisorEvent::ConfirmedDead { tab_id } => {
                if !matches!(rt.tabs.get(&tab_id), Some(TerminalTabPhase::Active(_))) {
                    return;
                }
                let Some(TerminalTabPhase::Active(mut tab)) = rt.tabs.remove(&tab_id) else {
                    return;
                };
                tab.try_reap_spawned_child();
                for cid in tab.attached_client_ids() {
                    if let Some(entry) = rt.clients.get_mut(&cid) {
                        entry.attached_tabs.remove(&tab_id);
                        entry.channel.end_terminal_attachment(tab_id);
                    }
                }
                cleanup_tab_artifacts(&self.paths, tab_id);
                match commit_remove_terminal_tab(
                    &mut self.store,
                    &mut self.sequenced_snapshot,
                    tab_id,
                ) {
                    Ok((_workspace_id, (seq, event))) => {
                        self.broadcast_event(rt, seq, event);
                    },
                    Err(err) => {
                        tracing::debug!(%tab_id, ?err, "failed to prune confirmed-dead tab at runtime");
                    },
                }
            },
        }
    }

    fn apply_title_change(&mut self, tab_id: TabId, new_title: &str, rt: &mut CoordinatorRuntime) {
        match commit_update_terminal_tab_title(
            &mut self.store,
            &mut self.sequenced_snapshot,
            tab_id,
            new_title,
        ) {
            Ok(Some((seq, event))) => {
                if let Some(TerminalTabPhase::Active(tab)) = rt.tabs.get_mut(&tab_id) {
                    tab.set_persisted_title(new_title.to_owned());
                }
                self.broadcast_event(rt, seq, event);
            },
            Ok(None) => {
                if let Some(TerminalTabPhase::Active(tab)) = rt.tabs.get_mut(&tab_id) {
                    tab.set_persisted_title(new_title.to_owned());
                }
            },
            Err(err) => {
                tracing::debug!(%tab_id, ?err, "failed to persist terminal title update");
            },
        }
    }

    pub(super) fn pump_due_spill_refills(&self, rt: &mut CoordinatorRuntime) {
        let tab_ids: Vec<TabId> = rt.tabs.keys().copied().collect();
        for tab_id in tab_ids {
            let attached: Vec<ClientId> = match rt.tabs.get(&tab_id) {
                Some(TerminalTabPhase::Active(tab)) => tab.attached_client_ids(),
                _ => continue,
            };
            for cid in attached {
                if !pump_tab_by_id(rt, tab_id, cid) {
                    disconnect_client(rt, cid);
                }
            }
        }
    }

    pub(super) async fn drain_terminal_tabs_on_shutdown(&mut self, rt: &mut CoordinatorRuntime) {
        // Drain ALL in-flight `CreateTerminalTab` spawn tasks cleanly and terminate every
        // unpersisted holder in parallel (never aborting mid-cleanup or dropping `Child`
        // owners while `pty-holder` / `SIGHUP`-ignoring jobs are still alive).
        let create_drain_grace = self.options.terminal_shutdown_grace;
        let mut unpersisted_cleanup_tasks = JoinSet::new();
        while let Some(res) = rt.create_tab_tasks.join_next().await {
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

        // Drain any in-flight `CloseTerminalTab` teardown tasks so completed closes remove
        // their SQLite rows cleanly before the next same-boot restart.
        let close_drain_timeout = self.options.terminal_shutdown_grace + Duration::from_secs(2);
        if tokio::time::timeout(close_drain_timeout, async {
            while let Some(res) = rt.close_tab_tasks.join_next().await {
                if let Ok(tab_id) = res
                    && matches!(rt.tabs.get(&tab_id), Some(TerminalTabPhase::Closing(_)))
                {
                    let _ = rt.tabs.remove(&tab_id);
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
        rt.close_tab_tasks.abort_all();
    }
}

pub(super) fn pump_tab_by_id(
    rt: &mut CoordinatorRuntime,
    tab_id: TabId,
    client_id: ClientId,
) -> bool {
    let Some(TerminalTabPhase::Active(tab)) = rt.tabs.get_mut(&tab_id) else {
        return true;
    };
    pump_tab_for_client(
        tab,
        client_id,
        &rt.clients,
        &rt.coord_tx,
        &mut rt.ring_refill_tasks,
    )
}

pub(super) fn pump_tab_for_client(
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

pub(super) fn earliest_spill_backoff_deadline(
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
