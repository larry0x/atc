use {
    super::{
        DaemonServer, admit_async_rpc, finalize_half_closed_client_if_ready, send_response,
        state::{AsyncRpcOutcome, CoordinatorEvent, CoordinatorRuntime},
        watch::prepare_workspace_watch,
    },
    crate::{
        acp::AgentTabPhase,
        client_conn::{ClientId, wait_until_aborted},
        git::ops::{read_git_changes, read_git_diff_cancellable},
        harnesses::{list_harnesses, list_harnesses_with_env},
        rpc_dispatch::{
            commit_close_workspace, commit_create_workspace_with_id, map_daemon_error_to_rpc,
        },
        store::{CanonicalWorkspacePath, PersistedWorkspace, generate_workspace_id},
        terminal::tab::TerminalTabPhase,
        workspace::{
            files::{read_workspace_file, write_workspace_file},
            ops::{match_workspace_paths, resolve_or_create_workspace_dir},
            tree::read_workspace_tree_cancellable,
        },
    },
    atc_protocol::{
        DiffSection, HomeSubPath, RelFilePath, RequestId, ResponseBody, RpcError, RpcErrorCode,
        Sha256Digest, WorkspaceId,
    },
    std::{collections::HashSet, path::PathBuf, time::Instant},
};

impl DaemonServer {
    pub(super) fn dispatch_match_workspace_paths(
        &self,
        client_id: ClientId,
        request_id: RequestId,
        sub_prefix: String,
        rt: &mut CoordinatorRuntime,
    ) {
        let open_workspace_paths: HashSet<CanonicalWorkspacePath> =
            match self.store.list_workspaces() {
                Ok(workspaces) => workspaces.into_iter().map(|ws| ws.canonical_path).collect(),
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
        let Some(permit) = admit_async_rpc(rt, client_id, request_id) else {
            return;
        };

        let home_dir = self.paths.home_dir.clone();
        let tx = rt.coord_tx.clone();
        rt.rpc_tasks.spawn(async move {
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
    }

    pub(super) fn dispatch_close_workspace(
        &mut self,
        client_id: ClientId,
        request_id: RequestId,
        workspace_id: WorkspaceId,
        rt: &mut CoordinatorRuntime,
    ) {
        let creating_terminal_tabs = rt
            .tabs
            .values()
            .filter(|phase| {
                matches!(
                    phase,
                    TerminalTabPhase::Creating(creating)
                        if creating.workspace_id == workspace_id
                )
            })
            .count();
        let creating_agent_tabs = rt
            .agent_tabs
            .values()
            .filter(|phase| {
                matches!(
                    phase,
                    AgentTabPhase::Creating(creating)
                        if creating.workspace_id == workspace_id
                )
            })
            .count();
        let creating_tabs = creating_terminal_tabs.saturating_add(creating_agent_tabs);
        if creating_tabs > 0 {
            let persisted_tabs = self.store.count_workspace_tabs(workspace_id).unwrap_or(0);
            let total_open = persisted_tabs.saturating_add(creating_tabs);
            send_response(
                rt,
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

        match commit_close_workspace(&mut self.store, &mut self.sequenced_snapshot, workspace_id) {
            Ok((body, (seq, event))) => {
                rt.watch_state.remove_and_teardown(workspace_id);
                self.broadcast_event(rt, seq, event);
                send_response(rt, client_id, request_id, Ok(body));
            },
            Err(rpc_err) => {
                send_response(rt, client_id, request_id, Err(rpc_err));
            },
        }
    }

    pub(super) fn dispatch_create_workspace(
        &self,
        client_id: ClientId,
        request_id: RequestId,
        sub_path: HomeSubPath,
        rt: &mut CoordinatorRuntime,
    ) {
        let Some(permit) = admit_async_rpc(rt, client_id, request_id) else {
            return;
        };

        let workspace_id = generate_workspace_id();
        rt.watch_state.register_pending_create(workspace_id);

        let home_dir = self.paths.home_dir.clone();
        let git_env = self.options.git_env.clone();
        let git_timeout = self.options.git_command_timeout;
        let watch_tx = rt.watch_state.watch_tx.clone();
        let tx = rt.coord_tx.clone();
        rt.rpc_tasks.spawn(async move {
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
    }

    pub(super) fn dispatch_list_harnesses(
        &self,
        client_id: ClientId,
        request_id: RequestId,
        rt: &mut CoordinatorRuntime,
    ) {
        let Some(permit) = admit_async_rpc(rt, client_id, request_id) else {
            return;
        };
        let Some(mut abort_rx) = rt
            .clients
            .get(&client_id)
            .map(|entry| entry.channel.subscribe_abort())
        else {
            return;
        };

        let harnesses_cfg = self.config.harnesses.clone();
        let timeout = self.options.harness_probe_timeout;
        let path_override = self.options.harness_path_env_override.clone();
        let cwd_override = self.options.harness_cwd_override.clone();
        let tx = rt.coord_tx.clone();
        rt.rpc_tasks.spawn(async move {
            let _permit = permit;
            let probe_fut = async {
                match (path_override, cwd_override) {
                    (Some(path_env), Some(cwd)) => {
                        list_harnesses_with_env(&harnesses_cfg, path_env.as_deref(), &cwd, timeout)
                            .await
                    },
                    (Some(path_env), None) => {
                        let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("/"));
                        list_harnesses_with_env(&harnesses_cfg, path_env.as_deref(), &cwd, timeout)
                            .await
                    },
                    (None, Some(cwd)) => {
                        let path_env = std::env::var_os("PATH");
                        list_harnesses_with_env(&harnesses_cfg, path_env.as_deref(), &cwd, timeout)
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
    }

    pub(super) fn dispatch_read_workspace_tree(
        &self,
        client_id: ClientId,
        request_id: RequestId,
        workspace_id: WorkspaceId,
        rt: &mut CoordinatorRuntime,
    ) {
        let Some(workspace) =
            self.lookup_workspace_or_reply(workspace_id, client_id, request_id, rt)
        else {
            return;
        };
        let Some(permit) = admit_async_rpc(rt, client_id, request_id) else {
            return;
        };
        let Some(mut abort_rx) = rt
            .clients
            .get(&client_id)
            .map(|entry| entry.channel.subscribe_abort())
        else {
            return;
        };

        let canonical_path = workspace.canonical_path;
        let git_env = self.options.git_env.clone();
        let git_timeout = self.options.git_command_timeout;
        let tx = rt.coord_tx.clone();
        rt.rpc_tasks.spawn(async move {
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
    }

    pub(super) fn dispatch_read_git_changes(
        &self,
        client_id: ClientId,
        request_id: RequestId,
        workspace_id: WorkspaceId,
        rt: &mut CoordinatorRuntime,
    ) {
        let Some(workspace) =
            self.lookup_workspace_or_reply(workspace_id, client_id, request_id, rt)
        else {
            return;
        };
        let Some(permit) = admit_async_rpc(rt, client_id, request_id) else {
            return;
        };
        let Some(mut abort_rx) = rt
            .clients
            .get(&client_id)
            .map(|entry| entry.channel.subscribe_abort())
        else {
            return;
        };

        let canonical_path = workspace.canonical_path;
        let git_env = self.options.git_env.clone();
        let git_timeout = self.options.git_command_timeout;
        let tx = rt.coord_tx.clone();
        rt.rpc_tasks.spawn(async move {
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
    }

    pub(super) fn dispatch_read_git_diff(
        &self,
        client_id: ClientId,
        request_id: RequestId,
        workspace_id: WorkspaceId,
        section: DiffSection,
        rel_path: RelFilePath,
        rt: &mut CoordinatorRuntime,
    ) {
        let Some(workspace) =
            self.lookup_workspace_or_reply(workspace_id, client_id, request_id, rt)
        else {
            return;
        };
        let Some(permit) = admit_async_rpc(rt, client_id, request_id) else {
            return;
        };
        let Some(mut abort_rx) = rt
            .clients
            .get(&client_id)
            .map(|entry| entry.channel.subscribe_abort())
        else {
            return;
        };

        let canonical_path = workspace.canonical_path;
        let git_env = self.options.git_env.clone();
        let git_timeout = self.options.git_command_timeout;
        let tx = rt.coord_tx.clone();
        rt.rpc_tasks.spawn(async move {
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
    }

    pub(super) fn dispatch_read_file(
        &self,
        client_id: ClientId,
        request_id: RequestId,
        workspace_id: WorkspaceId,
        rel_path: RelFilePath,
        rt: &mut CoordinatorRuntime,
    ) {
        let Some(workspace) =
            self.lookup_workspace_or_reply(workspace_id, client_id, request_id, rt)
        else {
            return;
        };
        let Some(permit) = admit_async_rpc(rt, client_id, request_id) else {
            return;
        };

        let canonical_path = workspace.canonical_path;
        let tx = rt.coord_tx.clone();
        rt.rpc_tasks.spawn(async move {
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
    }

    pub(super) fn dispatch_write_file(
        &self,
        client_id: ClientId,
        request_id: RequestId,
        workspace_id: WorkspaceId,
        rel_path: RelFilePath,
        content: String,
        expected_sha256: Sha256Digest,
        rt: &mut CoordinatorRuntime,
    ) {
        let Some(workspace) =
            self.lookup_workspace_or_reply(workspace_id, client_id, request_id, rt)
        else {
            return;
        };
        let Some(permit) = admit_async_rpc(rt, client_id, request_id) else {
            return;
        };

        let canonical_path = workspace.canonical_path;
        let locks = self.file_write_locks.clone();
        let tx = rt.coord_tx.clone();
        rt.rpc_tasks.spawn(async move {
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
    }

    pub(super) fn handle_async_rpc_completed(
        &mut self,
        client_id: ClientId,
        request_id: RequestId,
        outcome: AsyncRpcOutcome,
        rt: &mut CoordinatorRuntime,
    ) {
        if let Some(entry) = rt.clients.get_mut(&client_id) {
            entry.in_flight_rpcs = entry.in_flight_rpcs.saturating_sub(1);
        }

        match outcome {
            AsyncRpcOutcome::MatchWorkspacePaths { result } => {
                send_response(
                    rt,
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
                let early_events = rt.watch_state.take_pending_create(workspace_id);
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
                                rt.watch_state.insert_prepared(
                                    *prepared,
                                    self.options.watch_coalescer_config,
                                    early_events,
                                    Instant::now(),
                                );
                                self.broadcast_event(rt, seq, event);
                                send_response(rt, client_id, request_id, Ok(body));
                            },
                            Err(rpc_err) => {
                                rt.watch_state.discard_watcher(prepared.watcher.take());
                                send_response(rt, client_id, request_id, Err(rpc_err));
                            },
                        }
                    },
                    Err(rpc_err) => {
                        send_response(rt, client_id, request_id, Err(rpc_err));
                    },
                }
            },
            AsyncRpcOutcome::ListHarnesses { harnesses } => {
                send_response(
                    rt,
                    client_id,
                    request_id,
                    Ok(ResponseBody::Harnesses { harnesses }),
                );
            },
            AsyncRpcOutcome::ReadWorkspaceTree { result } => {
                send_response(
                    rt,
                    client_id,
                    request_id,
                    result.map(ResponseBody::WorkspaceTree),
                );
            },
            AsyncRpcOutcome::ReadFile { result } => {
                send_response(
                    rt,
                    client_id,
                    request_id,
                    result.map(ResponseBody::FileRead),
                );
            },
            AsyncRpcOutcome::WriteFile { result } => {
                send_response(
                    rt,
                    client_id,
                    request_id,
                    result.map(ResponseBody::FileWritten),
                );
            },
            AsyncRpcOutcome::ReadGitChanges { result } => {
                send_response(
                    rt,
                    client_id,
                    request_id,
                    result.map(ResponseBody::GitChanges),
                );
            },
            AsyncRpcOutcome::ReadGitDiff { result } => {
                send_response(
                    rt,
                    client_id,
                    request_id,
                    result.map(ResponseBody::FileDiff),
                );
            },
        }

        finalize_half_closed_client_if_ready(rt, client_id);
    }

    fn lookup_workspace_or_reply(
        &self,
        workspace_id: WorkspaceId,
        client_id: ClientId,
        request_id: RequestId,
        rt: &mut CoordinatorRuntime,
    ) -> Option<PersistedWorkspace> {
        match self.store.get_workspace(workspace_id) {
            Ok(Some(ws)) => Some(ws),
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
                None
            },
            Err(err) => {
                send_response(
                    rt,
                    client_id,
                    request_id,
                    Err(map_daemon_error_to_rpc(&err)),
                );
                None
            },
        }
    }
}
