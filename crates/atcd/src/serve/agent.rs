use {
    super::{
        DaemonServer, MAX_IN_FLIGHT_RPCS_PER_CLIENT, admit_async_rpc,
        finalize_half_closed_client_if_ready, send_response,
        state::{CoordinatorRuntime, CreateAgentTabSpawnResult},
    },
    crate::{
        acp::{
            AcpHolderClient, AcpHolderEvent, AcpHolderLaunchSpec, AcpSupervisorEvent,
            ActiveAgentTab, AgentStartupReattachOutcome, AgentTabPhase, ClosingAgentTab,
            CreatingAgentTab, PendingAgentRequest, cleanup_agent_tab_artifacts,
            spawn_acp_holder_async, spawn_acp_holder_supervisor, terminate_acp_holder_and_cleanup,
        },
        client_conn::ClientId,
        harnesses::resolve_executable_in_path,
        rpc_dispatch::{
            AgentDbSyncPolicy, commit_agent_update, commit_create_agent_tab,
            commit_reconcile_agent_tab, commit_remove_agent_tab, flush_agent_tab_header_to_store,
            map_daemon_error_to_rpc,
        },
        store::{HolderPid, current_utc_timestamp, generate_tab_id},
    },
    atc_protocol::{
        HarnessKind, PromptBlock, RequestId, ResponseBody, RpcError, RpcErrorCode, TabDetails,
        TabId, WorkspaceId,
    },
    core::time::Duration,
    std::{collections::HashMap, path::PathBuf, time::Instant},
    tokio::task::JoinSet,
};

const CREATE_AGENT_TAB_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(3);
const CLOSE_AGENT_TAB_HANDOFF_TIMEOUT: Duration = Duration::from_millis(500);

impl DaemonServer {
    pub(super) fn apply_agent_startup_reattach_outcomes(
        &mut self,
        outcomes: Vec<AgentStartupReattachOutcome>,
        rt: &mut CoordinatorRuntime,
    ) {
        for outcome in outcomes {
            match outcome {
                AgentStartupReattachOutcome::ConfirmedDead { tab } => {
                    let tab_id = tab.record.tab_id;
                    let workspace_id = tab.record.workspace_id;
                    cleanup_agent_tab_artifacts(&self.paths, tab_id);
                    if let Err(err) = commit_remove_agent_tab(
                        &mut self.store,
                        &mut self.sequenced_snapshot,
                        tab_id,
                    ) {
                        tracing::warn!(%tab_id, ?err, "failed to prune confirmed-dead agent tab at startup");
                        rt.agent_tabs
                            .insert(tab_id, AgentTabPhase::AwaitingDbDelete { workspace_id });
                    }
                },
                AgentStartupReattachOutcome::Connected { tab, client, hello } => {
                    let tab_id = tab.record.tab_id;
                    let db_sync_dirty = match commit_reconcile_agent_tab(
                        &mut self.store,
                        &mut self.sequenced_snapshot,
                        tab_id,
                        &hello,
                        AgentDbSyncPolicy::PersistHeaderChanges,
                    ) {
                        Ok(commit) => commit.db_sync_dirty,
                        Err(err) => {
                            tracing::debug!(%tab_id, ?err, "failed to reconcile reattached agent tab at startup");
                            true
                        },
                    };

                    let sock_path = self.paths.holder_socket_path(tab_id);
                    let holder_pid = HolderPid::try_new(hello.holder_pid).ok().or(tab.holder_pid);
                    let sup_tx = spawn_acp_holder_supervisor(
                        tab_id,
                        sock_path.clone(),
                        holder_pid,
                        Some((client, hello.clone())),
                        rt.agent_evt_tx.clone(),
                        &mut rt.agent_supervisor_tasks,
                    );
                    let mut active = ActiveAgentTab::new_from_hello(
                        tab_id,
                        tab.record.workspace_id,
                        sock_path,
                        &hello,
                        None,
                        sup_tx,
                    );
                    if db_sync_dirty {
                        active.record_db_sync_outcome(true, Instant::now());
                    }
                    rt.agent_tabs
                        .insert(tab_id, AgentTabPhase::Active(Box::new(active)));
                },
                AgentStartupReattachOutcome::Deferred { tab } => {
                    let tab_id = tab.record.tab_id;
                    let TabDetails::Agent(meta) = tab.record.details else {
                        continue;
                    };
                    let sock_path = self.paths.holder_socket_path(tab_id);
                    let sup_tx = spawn_acp_holder_supervisor(
                        tab_id,
                        sock_path.clone(),
                        tab.holder_pid,
                        None,
                        rt.agent_evt_tx.clone(),
                        &mut rt.agent_supervisor_tasks,
                    );
                    let active = ActiveAgentTab::new_disconnected(
                        tab_id,
                        tab.record.workspace_id,
                        meta.harness,
                        sock_path,
                        tab.holder_pid,
                        meta.acp_session_id,
                        sup_tx,
                    );
                    rt.agent_tabs
                        .insert(tab_id, AgentTabPhase::Active(Box::new(active)));
                },
            }
        }
    }

    pub(super) fn dispatch_create_agent_tab(
        &mut self,
        client_id: ClientId,
        request_id: RequestId,
        workspace_id: WorkspaceId,
        harness: HarnessKind,
        rt: &mut CoordinatorRuntime,
    ) {
        let Some(configured_exec) = self.config.harnesses.executable_for(harness) else {
            send_response(
                rt,
                client_id,
                request_id,
                Err(RpcError::new(
                    RpcErrorCode::HarnessNotConfigured,
                    &format!(
                        "harness '{}' is not configured under [harnesses] in atcd config.toml",
                        harness.display_name()
                    ),
                )),
            );
            return;
        };
        let configured_exec = configured_exec.to_owned();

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
                            RpcErrorCode::HarnessSpawnFailed,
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
        let workspace_dir = workspace.canonical_path.as_path().to_path_buf();
        let handshake_timeout = self.options.acp_handshake_timeout;
        let readiness_timeout = self.options.acp_readiness_timeout;
        let shutdown_grace = self.options.acp_shutdown_grace;

        let path_env = match &self.options.harness_path_env_override {
            Some(override_val) => override_val.clone(),
            None => std::env::var_os("PATH"),
        };
        let cwd = match &self.options.harness_cwd_override {
            Some(override_cwd) => override_cwd.clone(),
            None => std::env::current_dir().unwrap_or_else(|_| PathBuf::from("/")),
        };

        rt.agent_tabs.insert(
            tab_id,
            AgentTabPhase::Creating(CreatingAgentTab {
                workspace_id,
                harness,
                requesting_client_id: client_id,
                request_id,
            }),
        );

        let mut create_shutdown_rx = rt.shutdown_rx.clone();
        rt.create_agent_tab_tasks.spawn(async move {
            let _permit = permit;
            let configured_for_resolve = configured_exec.clone();
            let resolved_exe = match tokio::task::spawn_blocking(move || {
                resolve_executable_in_path(&configured_for_resolve, path_env.as_deref(), &cwd)
            })
            .await
            {
                Ok(Some(exe)) => exe,
                Ok(None) => {
                    return CreateAgentTabSpawnResult {
                        tab_id,
                        holder_socket_path,
                        outcome: Err(RpcError::new(
                            RpcErrorCode::HarnessSpawnFailed,
                            &format!(
                                "configured executable '{configured_exec}' for harness '{}' was not found or is not executable",
                                harness.display_name()
                            ),
                        )),
                    };
                },
                Err(err) => {
                    return CreateAgentTabSpawnResult {
                        tab_id,
                        holder_socket_path,
                        outcome: Err(RpcError::new(
                            RpcErrorCode::HarnessSpawnFailed,
                            &format!("failed to resolve harness executable: {err}"),
                        )),
                    };
                },
            };

            if *create_shutdown_rx.borrow() {
                return CreateAgentTabSpawnResult {
                    tab_id,
                    holder_socket_path,
                    outcome: Err(RpcError::new(
                        RpcErrorCode::IoError,
                        "daemon is shutting down",
                    )),
                };
            }

            let spec = AcpHolderLaunchSpec {
                tab_id,
                harness,
                workspace_dir,
                holder_socket_path: holder_socket_path.clone(),
                program: resolved_exe,
                args: vec!["acp".to_owned()],
                handshake_timeout_ms: u64::try_from(handshake_timeout.as_millis())
                    .unwrap_or(30_000),
                shutdown_grace_ms: u64::try_from(shutdown_grace.as_millis()).unwrap_or(2_000),
            };

            let spawn_socket = holder_socket_path.clone();
            let spawned = match spawn_acp_holder_async(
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
                        terminate_acp_holder_and_cleanup(
                            tab_id,
                            spawn_socket,
                            spawn_err.spawned_pid,
                            None,
                            false,
                            None,
                            spawn_err.child,
                            shutdown_grace,
                        )
                        .await;
                    }
                    let rpc_err = if *create_shutdown_rx.borrow() {
                        RpcError::new(RpcErrorCode::IoError, "daemon is shutting down")
                    } else {
                        RpcError::new(
                            RpcErrorCode::HarnessSpawnFailed,
                            &spawn_err.error.to_string(),
                        )
                    };
                    return CreateAgentTabSpawnResult {
                        tab_id,
                        holder_socket_path,
                        outcome: Err(rpc_err),
                    };
                },
            };

            if *create_shutdown_rx.borrow() {
                terminate_acp_holder_and_cleanup(
                    tab_id,
                    spawn_socket,
                    Some(spawned.holder_pid),
                    Some(spawned.harness_pid),
                    false,
                    None,
                    Some(spawned.child),
                    shutdown_grace,
                )
                .await;
                return CreateAgentTabSpawnResult {
                    tab_id,
                    holder_socket_path,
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
                    CREATE_AGENT_TAB_HANDSHAKE_TIMEOUT,
                    AcpHolderClient::connect(&spawn_socket),
                ) => match res {
                    Ok(Ok(pair)) => Ok(pair),
                    Ok(Err(err)) => Err(RpcError::new(
                        RpcErrorCode::HarnessSpawnFailed,
                        &format!("initial acp-holder connection failed: {err}"),
                    )),
                    Err(_) => Err(RpcError::new(
                        RpcErrorCode::HarnessSpawnFailed,
                        "timed out completing initial acp-holder handshake",
                    )),
                }
            };

            match handshake_res {
                Ok((client, hello)) => {
                    if *create_shutdown_rx.borrow() {
                        terminate_acp_holder_and_cleanup(
                            tab_id,
                            spawn_socket,
                            Some(spawned.holder_pid),
                            Some(hello.harness_pid),
                            hello.harness_exited,
                            Some(client),
                            Some(spawned.child),
                            shutdown_grace,
                        )
                        .await;
                        return CreateAgentTabSpawnResult {
                            tab_id,
                            holder_socket_path,
                            outcome: Err(RpcError::new(
                                RpcErrorCode::IoError,
                                "daemon is shutting down",
                            )),
                        };
                    }
                    CreateAgentTabSpawnResult {
                        tab_id,
                        holder_socket_path,
                        outcome: Ok((spawned, client, hello)),
                    }
                },
                Err(rpc_err) => {
                    terminate_acp_holder_and_cleanup(
                        tab_id,
                        spawn_socket,
                        Some(spawned.holder_pid),
                        Some(spawned.harness_pid),
                        false,
                        None,
                        Some(spawned.child),
                        shutdown_grace,
                    )
                    .await;
                    CreateAgentTabSpawnResult {
                        tab_id,
                        holder_socket_path,
                        outcome: Err(rpc_err),
                    }
                },
            }
        });
    }

    pub(super) fn dispatch_get_agent_tab_state(
        &self,
        client_id: ClientId,
        request_id: RequestId,
        tab_id: TabId,
        rt: &mut CoordinatorRuntime,
    ) {
        if !check_client_in_flight_capacity(rt, client_id, request_id) {
            return;
        }
        let Some(AgentTabPhase::Active(active)) = rt.agent_tabs.get_mut(&tab_id) else {
            send_response(
                rt,
                client_id,
                request_id,
                Err(RpcError::new(
                    RpcErrorCode::NotFound,
                    &format!("agent tab '{tab_id}' not found"),
                )),
            );
            return;
        };

        match active.enqueue_get_state(client_id, request_id) {
            Ok(_) => {
                if let Some(entry) = rt.clients.get_mut(&client_id) {
                    entry.in_flight_rpcs += 1;
                }
            },
            Err(rpc_err) => {
                send_response(rt, client_id, request_id, Err(rpc_err));
            },
        }
    }

    pub(super) fn dispatch_send_agent_prompt(
        &self,
        client_id: ClientId,
        request_id: RequestId,
        tab_id: TabId,
        blocks: Vec<PromptBlock>,
        rt: &mut CoordinatorRuntime,
    ) {
        if !check_client_in_flight_capacity(rt, client_id, request_id) {
            return;
        }
        let submitted_at_utc = match current_utc_timestamp() {
            Ok(ts) => ts,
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
        let Some(AgentTabPhase::Active(active)) = rt.agent_tabs.get_mut(&tab_id) else {
            send_response(
                rt,
                client_id,
                request_id,
                Err(RpcError::new(
                    RpcErrorCode::NotFound,
                    &format!("agent tab '{tab_id}' not found"),
                )),
            );
            return;
        };

        match active.enqueue_send_prompt(client_id, request_id, blocks, submitted_at_utc) {
            Ok(_) => {
                if let Some(entry) = rt.clients.get_mut(&client_id) {
                    entry.in_flight_rpcs += 1;
                }
            },
            Err(rpc_err) => {
                send_response(rt, client_id, request_id, Err(rpc_err));
            },
        }
    }

    pub(super) fn dispatch_cancel_agent_turn(
        &self,
        client_id: ClientId,
        request_id: RequestId,
        tab_id: TabId,
        rt: &mut CoordinatorRuntime,
    ) {
        if !check_client_in_flight_capacity(rt, client_id, request_id) {
            return;
        }
        let Some(AgentTabPhase::Active(active)) = rt.agent_tabs.get_mut(&tab_id) else {
            send_response(
                rt,
                client_id,
                request_id,
                Err(RpcError::new(
                    RpcErrorCode::NotFound,
                    &format!("agent tab '{tab_id}' not found"),
                )),
            );
            return;
        };

        match active.enqueue_cancel_turn(client_id, request_id) {
            Ok(_) => {
                if let Some(entry) = rt.clients.get_mut(&client_id) {
                    entry.in_flight_rpcs += 1;
                }
            },
            Err(rpc_err) => {
                send_response(rt, client_id, request_id, Err(rpc_err));
            },
        }
    }

    pub(super) fn dispatch_close_agent_tab(
        &mut self,
        client_id: ClientId,
        request_id: RequestId,
        tab_id: TabId,
        rt: &mut CoordinatorRuntime,
    ) {
        match rt.agent_tabs.get_mut(&tab_id) {
            Some(AgentTabPhase::Closing(closing)) => {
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
            Some(AgentTabPhase::Active(_)) => {
                let Some(permit) = admit_async_rpc(rt, client_id, request_id) else {
                    return;
                };
                let Some(AgentTabPhase::Active(active)) = rt.agent_tabs.remove(&tab_id) else {
                    return;
                };
                let (mut plan, drained_pending) = active.into_close_plan();
                fail_pending_agent_requests(rt, drained_pending, "Agent tab is closing");
                rt.agent_tabs.insert(
                    tab_id,
                    AgentTabPhase::Closing(ClosingAgentTab {
                        workspace_id: plan.workspace_id,
                        waiters: vec![(client_id, request_id)],
                    }),
                );
                let shutdown_grace = self.options.acp_shutdown_grace;
                rt.close_agent_tab_tasks.spawn(async move {
                    let _permit = permit;
                    let connected_client = match tokio::time::timeout(
                        CLOSE_AGENT_TAB_HANDOFF_TIMEOUT,
                        &mut plan.handoff_rx,
                    )
                    .await
                    {
                        Ok(Ok(handoff)) => plan.apply_handoff(handoff),
                        _ => None,
                    };
                    terminate_acp_holder_and_cleanup(
                        plan.tab_id,
                        plan.holder_socket_path,
                        plan.holder_pid,
                        plan.harness_pid,
                        plan.harness_exited,
                        connected_client,
                        plan.spawned_child,
                        shutdown_grace,
                    )
                    .await;
                    plan.tab_id
                });
            },
            Some(AgentTabPhase::AwaitingDbDelete { .. }) => {
                match commit_remove_agent_tab(&mut self.store, &mut self.sequenced_snapshot, tab_id)
                {
                    Ok((_workspace_id, (seq, event))) => {
                        let _ = rt.agent_tabs.remove(&tab_id);
                        self.broadcast_event(rt, seq, event);
                        send_response(rt, client_id, request_id, Ok(ResponseBody::Ack));
                    },
                    Err(rpc_err) => {
                        send_response(rt, client_id, request_id, Err(rpc_err));
                    },
                }
            },
            Some(AgentTabPhase::Creating(_)) | None => {
                send_response(
                    rt,
                    client_id,
                    request_id,
                    Err(RpcError::new(
                        RpcErrorCode::NotFound,
                        &format!("agent tab '{tab_id}' not found"),
                    )),
                );
            },
        }
    }

    pub(super) fn handle_create_agent_tab_completed(
        &mut self,
        result: CreateAgentTabSpawnResult,
        rt: &mut CoordinatorRuntime,
    ) {
        if !matches!(
            rt.agent_tabs.get(&result.tab_id),
            Some(AgentTabPhase::Creating(_))
        ) {
            if let Ok((spawned, client, hello)) = result.outcome {
                let shutdown_grace = self.options.acp_shutdown_grace;
                let tab_id = result.tab_id;
                rt.close_agent_tab_tasks.spawn(async move {
                    terminate_acp_holder_and_cleanup(
                        tab_id,
                        result.holder_socket_path,
                        Some(spawned.holder_pid),
                        Some(hello.harness_pid),
                        hello.harness_exited,
                        Some(client),
                        Some(spawned.child),
                        shutdown_grace,
                    )
                    .await;
                    tab_id
                });
            }
            return;
        }
        let Some(AgentTabPhase::Creating(creating)) = rt.agent_tabs.remove(&result.tab_id) else {
            return;
        };
        let client_id = creating.requesting_client_id;
        let request_id = creating.request_id;
        if let Some(entry) = rt.clients.get_mut(&client_id) {
            entry.in_flight_rpcs = entry.in_flight_rpcs.saturating_sub(1);
        }

        match result.outcome {
            Ok((spawned, client, hello)) => {
                let effective_session_id = (!hello.acp_session_id.is_empty())
                    .then_some(hello.acp_session_id.as_str())
                    .or(Some(spawned.acp_session_id.as_str()));
                match commit_create_agent_tab(
                    &mut self.store,
                    &mut self.sequenced_snapshot,
                    result.tab_id,
                    creating.workspace_id,
                    creating.harness,
                    effective_session_id,
                    Some(spawned.holder_pid),
                ) {
                    Ok((body, (seq, event))) => {
                        let sup_tx = spawn_acp_holder_supervisor(
                            result.tab_id,
                            result.holder_socket_path.clone(),
                            Some(spawned.holder_pid),
                            Some((client, hello.clone())),
                            rt.agent_evt_tx.clone(),
                            &mut rt.agent_supervisor_tasks,
                        );
                        let active = ActiveAgentTab::new_from_hello(
                            result.tab_id,
                            creating.workspace_id,
                            result.holder_socket_path,
                            &hello,
                            Some(spawned.child),
                            sup_tx,
                        );
                        rt.agent_tabs
                            .insert(result.tab_id, AgentTabPhase::Active(Box::new(active)));

                        // Broadcast `TabUpserted` FIRST and reply `Response(Tab)` SECOND,
                        // strictly ahead of any subsequent streamed `AgentUpdated` events.
                        self.broadcast_event(rt, seq, event);
                        send_response(rt, client_id, request_id, Ok(body));
                    },
                    Err(rpc_err) => {
                        let shutdown_grace = self.options.acp_shutdown_grace;
                        let tab_id = result.tab_id;
                        rt.close_agent_tab_tasks.spawn(async move {
                            terminate_acp_holder_and_cleanup(
                                tab_id,
                                result.holder_socket_path,
                                Some(spawned.holder_pid),
                                Some(hello.harness_pid),
                                hello.harness_exited,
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

    pub(super) fn handle_close_agent_tab_completed(
        &mut self,
        tab_id: TabId,
        rt: &mut CoordinatorRuntime,
    ) {
        if !matches!(rt.agent_tabs.get(&tab_id), Some(AgentTabPhase::Closing(_))) {
            return;
        }
        let Some(AgentTabPhase::Closing(closing)) = rt.agent_tabs.remove(&tab_id) else {
            return;
        };
        match commit_remove_agent_tab(&mut self.store, &mut self.sequenced_snapshot, tab_id) {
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
                rt.agent_tabs
                    .insert(tab_id, AgentTabPhase::AwaitingDbDelete {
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

    pub(super) fn handle_agent_supervisor_event(
        &mut self,
        sup_evt: AcpSupervisorEvent,
        rt: &mut CoordinatorRuntime,
    ) {
        match sup_evt {
            AcpSupervisorEvent::Reconnected { tab_id, hello } => {
                let Some(AgentTabPhase::Active(active)) = rt.agent_tabs.get_mut(&tab_id) else {
                    return;
                };
                let _effects = active.ingest_reconnected_hello(&hello);
                let now = Instant::now();
                let sync_policy = agent_db_sync_policy(active, now);
                match commit_reconcile_agent_tab(
                    &mut self.store,
                    &mut self.sequenced_snapshot,
                    tab_id,
                    &hello,
                    sync_policy,
                ) {
                    Ok(commit) => {
                        if commit.attempted_sqlite_write {
                            active.record_db_sync_outcome(commit.db_sync_dirty, now);
                        }
                        if let Some((seq, event)) = commit.broadcast {
                            self.broadcast_event(rt, seq, event);
                        }
                    },
                    Err(err) => {
                        tracing::warn!(%tab_id, ?err, "failed to reconcile reconnected Agent tab");
                    },
                }
            },
            AcpSupervisorEvent::HolderEvent { tab_id, event } => {
                let Some(AgentTabPhase::Active(active)) = rt.agent_tabs.get_mut(&tab_id) else {
                    return;
                };
                match event {
                    AcpHolderEvent::AgentUpdated {
                        updated_at_utc,
                        update,
                    } => {
                        let now = Instant::now();
                        let sync_policy = agent_db_sync_policy(active, now);
                        match commit_agent_update(
                            &mut self.store,
                            &mut self.sequenced_snapshot,
                            tab_id,
                            updated_at_utc,
                            update,
                            sync_policy,
                        ) {
                            Ok(commit) => {
                                if commit.attempted_sqlite_write {
                                    active.record_db_sync_outcome(commit.db_sync_dirty, now);
                                }
                                self.broadcast_event(rt, commit.seq, commit.event);
                            },
                            Err(err) => {
                                tracing::warn!(%tab_id, ?err, "failed to commit streamed AgentUpdated event");
                            },
                        }
                    },
                    AcpHolderEvent::CommandResult { request_id, result } => {
                        let now = Instant::now();
                        if active.should_retry_db_sync(now) {
                            let flushed = flush_agent_tab_header_to_store(
                                &mut self.store,
                                &self.sequenced_snapshot,
                                tab_id,
                            );
                            active.record_db_sync_outcome(!flushed, now);
                        }
                        if let Some(pending) = active.take_pending_request(request_id) {
                            let client_id = pending.client_id();
                            let client_request_id = pending.request_id();
                            if let Some(entry) = rt.clients.get_mut(&client_id) {
                                entry.in_flight_rpcs = entry.in_flight_rpcs.saturating_sub(1);
                            }
                            send_response(
                                rt,
                                client_id,
                                client_request_id,
                                result.map(|()| ResponseBody::Ack),
                            );
                            finalize_half_closed_client_if_ready(rt, client_id);
                        }
                    },
                    AcpHolderEvent::StateSnapshot {
                        request_id,
                        snapshot,
                    } => {
                        let now = Instant::now();
                        if active.should_retry_db_sync(now) {
                            let flushed = flush_agent_tab_header_to_store(
                                &mut self.store,
                                &self.sequenced_snapshot,
                                tab_id,
                            );
                            active.record_db_sync_outcome(!flushed, now);
                        }
                        if let Some(pending) = active.take_pending_request(request_id) {
                            let client_id = pending.client_id();
                            let client_request_id = pending.request_id();
                            if let Some(entry) = rt.clients.get_mut(&client_id) {
                                entry.in_flight_rpcs = entry.in_flight_rpcs.saturating_sub(1);
                            }
                            send_response(
                                rt,
                                client_id,
                                client_request_id,
                                Ok(ResponseBody::AgentTabState(snapshot)),
                            );
                            finalize_half_closed_client_if_ready(rt, client_id);
                        }
                    },
                    AcpHolderEvent::HarnessExited { exit_code, signal } => {
                        tracing::debug!(
                            %tab_id,
                            ?exit_code,
                            ?signal,
                            "ACP harness exited while acp-holder remained alive"
                        );
                        active.mark_harness_exited();
                    },
                    AcpHolderEvent::Hello(hello) => {
                        let _effects = active.ingest_reconnected_hello(&hello);
                        let now = Instant::now();
                        let sync_policy = agent_db_sync_policy(active, now);
                        match commit_reconcile_agent_tab(
                            &mut self.store,
                            &mut self.sequenced_snapshot,
                            tab_id,
                            &hello,
                            sync_policy,
                        ) {
                            Ok(commit) => {
                                if commit.attempted_sqlite_write {
                                    active.record_db_sync_outcome(commit.db_sync_dirty, now);
                                }
                                if let Some((seq, event)) = commit.broadcast {
                                    self.broadcast_event(rt, seq, event);
                                }
                            },
                            Err(err) => {
                                tracing::warn!(%tab_id, ?err, "failed to reconcile Agent tab hello");
                            },
                        }
                    },
                }
            },
            AcpSupervisorEvent::CommandFailed {
                tab_id,
                request_id,
                error,
            } => {
                let pending = match rt.agent_tabs.get_mut(&tab_id) {
                    Some(AgentTabPhase::Active(active)) => active.take_pending_request(request_id),
                    _ => None,
                };
                if let Some(pending) = pending {
                    let client_id = pending.client_id();
                    let client_request_id = pending.request_id();
                    if let Some(entry) = rt.clients.get_mut(&client_id) {
                        entry.in_flight_rpcs = entry.in_flight_rpcs.saturating_sub(1);
                    }
                    send_response(rt, client_id, client_request_id, Err(error));
                    finalize_half_closed_client_if_ready(rt, client_id);
                }
            },
            AcpSupervisorEvent::Disconnected { tab_id } => {
                let drained = match rt.agent_tabs.get_mut(&tab_id) {
                    Some(AgentTabPhase::Active(active)) => active.mark_disconnected(),
                    _ => Vec::new(),
                };
                fail_pending_agent_requests(rt, drained, "ACP holder disconnected");
            },
            AcpSupervisorEvent::ConfirmedDead { tab_id } => {
                if !matches!(rt.agent_tabs.get(&tab_id), Some(AgentTabPhase::Active(_))) {
                    return;
                }
                let Some(AgentTabPhase::Active(mut active)) = rt.agent_tabs.remove(&tab_id) else {
                    return;
                };
                let workspace_id = active.workspace_id();
                active.try_reap_spawned_child();
                let drained = active.fail_all_pending_requests();
                fail_pending_agent_requests(rt, drained, "ACP holder exited unexpectedly");
                cleanup_agent_tab_artifacts(&self.paths, tab_id);
                match commit_remove_agent_tab(&mut self.store, &mut self.sequenced_snapshot, tab_id)
                {
                    Ok((_workspace_id, (seq, event))) => {
                        self.broadcast_event(rt, seq, event);
                    },
                    Err(err) => {
                        tracing::debug!(%tab_id, ?err, "failed to prune confirmed-dead agent tab at runtime");
                        rt.agent_tabs
                            .insert(tab_id, AgentTabPhase::AwaitingDbDelete { workspace_id });
                    },
                }
            },
        }
    }

    pub(super) async fn drain_agent_tabs_on_shutdown(&mut self, rt: &mut CoordinatorRuntime) {
        let dirty_tabs: Vec<TabId> = rt
            .agent_tabs
            .iter()
            .filter_map(|(&tab_id, phase)| match phase {
                AgentTabPhase::Active(active) if active.is_db_sync_dirty() => Some(tab_id),
                _ => None,
            })
            .collect();
        let now = Instant::now();
        for tab_id in dirty_tabs {
            if flush_agent_tab_header_to_store(&mut self.store, &self.sequenced_snapshot, tab_id)
                && let Some(AgentTabPhase::Active(active)) = rt.agent_tabs.get_mut(&tab_id)
            {
                active.record_db_sync_outcome(false, now);
            }
        }

        let create_drain_grace = self.options.acp_shutdown_grace;
        let mut unpersisted_cleanup_tasks = JoinSet::new();
        while let Some(res) = rt.create_agent_tab_tasks.join_next().await {
            if let Ok(CreateAgentTabSpawnResult {
                tab_id,
                holder_socket_path,
                outcome: Ok((spawned, client, hello)),
            }) = res
            {
                unpersisted_cleanup_tasks.spawn(async move {
                    terminate_acp_holder_and_cleanup(
                        tab_id,
                        holder_socket_path,
                        Some(spawned.holder_pid),
                        Some(hello.harness_pid),
                        hello.harness_exited,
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
                tracing::debug!(%err, "unpersisted ACP holder cleanup task failed during shutdown");
            }
        }

        let close_drain_timeout = self.options.acp_shutdown_grace + Duration::from_secs(2);
        if tokio::time::timeout(close_drain_timeout, async {
            while let Some(res) = rt.close_agent_tab_tasks.join_next().await {
                if let Ok(tab_id) = res
                    && matches!(rt.agent_tabs.get(&tab_id), Some(AgentTabPhase::Closing(_)))
                {
                    let _ = rt.agent_tabs.remove(&tab_id);
                    if let Err(err) = commit_remove_agent_tab(
                        &mut self.store,
                        &mut self.sequenced_snapshot,
                        tab_id,
                    ) {
                        tracing::debug!(%tab_id, ?err, "failed to delete closing agent tab row during shutdown");
                    }
                }
            }
        })
        .await
        .is_err()
        {
            tracing::debug!("timed out draining in-flight CloseAgentTab tasks during shutdown");
        }
        rt.close_agent_tab_tasks.abort_all();
    }

    pub(super) fn pump_due_agent_db_sync_flushes(&mut self, rt: &mut CoordinatorRuntime) {
        let now = Instant::now();
        let due_tabs: Vec<TabId> = rt
            .agent_tabs
            .iter()
            .filter_map(|(&tab_id, phase)| match phase {
                AgentTabPhase::Active(active) if active.should_retry_db_sync(now) => Some(tab_id),
                _ => None,
            })
            .collect();
        for (idx, tab_id) in due_tabs.iter().copied().enumerate() {
            let flushed =
                flush_agent_tab_header_to_store(&mut self.store, &self.sequenced_snapshot, tab_id);
            let finished_at = Instant::now();
            if let Some(AgentTabPhase::Active(active)) = rt.agent_tabs.get_mut(&tab_id) {
                active.record_db_sync_outcome(!flushed, finished_at);
            }
            if !flushed {
                for &deferred_id in &due_tabs[idx + 1..] {
                    if let Some(AgentTabPhase::Active(active)) = rt.agent_tabs.get_mut(&deferred_id)
                    {
                        active.record_db_sync_outcome(true, finished_at);
                    }
                }
                break;
            }
        }
    }
}

pub(super) fn earliest_agent_db_sync_deadline(
    tabs: &HashMap<TabId, AgentTabPhase>,
) -> Option<tokio::time::Instant> {
    tabs.values()
        .filter_map(|phase| match phase {
            AgentTabPhase::Active(tab) => tab.next_db_sync_retry_at(),
            AgentTabPhase::Creating(_)
            | AgentTabPhase::Closing(_)
            | AgentTabPhase::AwaitingDbDelete { .. } => None,
        })
        .min()
        .map(tokio::time::Instant::from_std)
}

fn agent_db_sync_policy(active: &ActiveAgentTab, now: Instant) -> AgentDbSyncPolicy {
    if !active.is_db_sync_dirty() {
        AgentDbSyncPolicy::PersistHeaderChanges
    } else if active.should_retry_db_sync(now) {
        AgentDbSyncPolicy::RetryDirtyNow
    } else {
        AgentDbSyncPolicy::DeferDuringBackoff
    }
}

fn check_client_in_flight_capacity(
    rt: &mut CoordinatorRuntime,
    client_id: ClientId,
    request_id: RequestId,
) -> bool {
    let Some(entry) = rt.clients.get(&client_id) else {
        return false;
    };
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
        return false;
    }
    true
}

fn fail_pending_agent_requests(
    rt: &mut CoordinatorRuntime,
    pending: Vec<PendingAgentRequest>,
    message: &str,
) {
    for req in pending {
        let client_id = req.client_id();
        let request_id = req.request_id();
        if let Some(entry) = rt.clients.get_mut(&client_id) {
            entry.in_flight_rpcs = entry.in_flight_rpcs.saturating_sub(1);
        }
        send_response(
            rt,
            client_id,
            request_id,
            Err(RpcError::new(RpcErrorCode::IoError, message)),
        );
        finalize_half_closed_client_if_ready(rt, client_id);
    }
}
