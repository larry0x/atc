use {
    crate::{
        client_conn::ClientId,
        error::DaemonError,
        harnesses,
        pty_flow::TerminalWindowSize,
        pty_holder::{HolderConnectAttempt, PtyHolderLaunchSpec},
        ring_log::RingLog,
        serve::{CompletedWorkerTask, DaemonServer},
        store::{current_utc_timestamp, generate_tab_id, generate_workspace_id},
        terminal_attach::TerminalSubscription,
        terminal_stream::{DEFAULT_TERMINAL_TAB_TITLE, sanitize_replay_bytes},
        terminal_tab::{
            ClosingHolderConnection, ConnectedHolder, ManagedTerminalTab, ReconnectState,
            TerminalTabPhase, spawn_and_connect_terminal_holder,
            terminate_and_cleanup_terminal_holder,
        },
        workspace_ops::ensure_canonical_workspace_dir,
    },
    atc_protocol::{
        DaemonEvent, HomeSubPath, RequestId, RequestOp, ResponseBody, RpcError, RpcErrorCode,
        ServerControl, TabDetails, TabId, WorkspaceId,
    },
    std::{collections::VecDeque, time::Instant},
};

impl DaemonServer {
    /// Dispatches one client RPC [`RequestOp`] (synchronously or by reserving an off-thread worker permit).
    pub(crate) fn dispatch_client_request(
        &mut self,
        client_id: ClientId,
        request_id: RequestId,
        op: RequestOp,
    ) {
        let maybe_sync_result: Option<Result<ResponseBody, RpcError>> = match op {
            RequestOp::GetSnapshot => Some(self.rpc_get_snapshot(client_id)),
            RequestOp::CreateWorkspace { sub_path } => Some(self.rpc_create_workspace(&sub_path)),
            RequestOp::CloseWorkspace { workspace_id } => {
                Some(self.rpc_close_workspace(workspace_id))
            },
            RequestOp::ListHarnesses => self
                .rpc_start_list_harnesses(client_id, request_id)
                .err()
                .map(Err),
            RequestOp::CreateTerminalTab {
                workspace_id,
                cols,
                rows,
                pixel_w,
                pixel_h,
            } => self
                .rpc_start_create_terminal_tab(
                    client_id,
                    request_id,
                    workspace_id,
                    TerminalWindowSize {
                        cols,
                        rows,
                        pixel_w,
                        pixel_h,
                    },
                )
                .err()
                .map(Err),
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
            RequestOp::CloseTerminalTab { tab_id } => self
                .rpc_start_close_terminal_tab(client_id, request_id, tab_id)
                .err()
                .map(Err),

            // Phase 4 ACP Agent operations (deterministic validation + Phase 4 stub error)
            RequestOp::CreateAgentTab {
                workspace_id,
                harness,
            } => Some(Err(self.rpc_stub_create_agent_tab(workspace_id, harness))),
            RequestOp::GetAgentTabState { tab_id }
            | RequestOp::SendAgentPrompt { tab_id, .. }
            | RequestOp::CancelAgentTurn { tab_id }
            | RequestOp::CloseAgentTab { tab_id } => {
                Some(Err(self.rpc_stub_existing_agent_tab(tab_id)))
            },

            // Phase 3 Workspace File & Git operations (deterministic validation + Phase 3 stub error)
            RequestOp::MatchWorkspacePaths { sub_prefix } => {
                Some(Err(match HomeSubPath::normalize_user_prefix(&sub_prefix) {
                    Ok(_) => RpcError::new(
                        RpcErrorCode::IoError,
                        "MatchWorkspacePaths is not yet implemented (Phase 3)",
                    ),
                    Err(err) => RpcError::new(RpcErrorCode::InvalidPath, &err.to_string()),
                }))
            },
            RequestOp::ReadWorkspaceTree { workspace_id }
            | RequestOp::ReadFile { workspace_id, .. }
            | RequestOp::WriteFile { workspace_id, .. }
            | RequestOp::ReadGitChanges { workspace_id }
            | RequestOp::ReadGitDiff { workspace_id, .. } => {
                Some(Err(self.rpc_stub_workspace_file_or_git(workspace_id)))
            },
        };

        if let Some(result) = maybe_sync_result
            && let Some(client) = self.clients.get_mut(&client_id)
        {
            client.enqueue_control(ServerControl::Response {
                id: request_id,
                result,
            });
        }
    }

    /// Processes a completed off-thread [`CompletedWorkerTask`] on the single coordinator thread.
    pub(crate) fn handle_completed_worker_task(&mut self, task: CompletedWorkerTask, now: Instant) {
        match task {
            CompletedWorkerTask::ListHarnesses {
                client_id,
                request_id,
                harnesses,
            } => {
                if let Some(client) = self.clients.get_mut(&client_id) {
                    client.on_async_request_finished(now);
                    client.enqueue_control(ServerControl::Response {
                        id: request_id,
                        result: Ok(ResponseBody::Harnesses { harnesses }),
                    });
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
                    client.on_async_request_finished(now);
                }
                self.finish_create_terminal_tab(
                    client_id,
                    request_id,
                    workspace_id,
                    tab_id,
                    *outcome,
                );
            },

            CompletedWorkerTask::CloseTerminalTab {
                client_id,
                request_id,
                tab_id,
            } => {
                if let Some(client) = self.clients.get_mut(&client_id) {
                    client.on_async_request_finished(now);
                }
                self.tabs.remove(&tab_id);
                let _ = self.store.delete_tab(tab_id);
                let result =
                    match self.broadcast_and_persist_event(DaemonEvent::TabRemoved { tab_id }) {
                        Ok(_) => Ok(ResponseBody::Ack),
                        Err(err) => Err(RpcError::new(RpcErrorCode::IoError, &err.to_string())),
                    };
                if let Some(client) = self.clients.get_mut(&client_id) {
                    client.enqueue_control(ServerControl::Response {
                        id: request_id,
                        result,
                    });
                }
            },
        }
    }

    fn rpc_get_snapshot(&mut self, client_id: ClientId) -> Result<ResponseBody, RpcError> {
        if let Some(client) = self.clients.get_mut(&client_id) {
            client.mark_subscribed_to_events();
        }
        Ok(ResponseBody::Snapshot {
            seq: self.snapshot.seq(),
            snapshot: self.snapshot.snapshot().clone(),
        })
    }

    fn rpc_create_workspace(&mut self, sub_path: &HomeSubPath) -> Result<ResponseBody, RpcError> {
        let canonical_path =
            ensure_canonical_workspace_dir(&self.options.paths.home_dir, sub_path)?;

        if let Some(existing) = self
            .store
            .find_workspace_by_canonical_path(&canonical_path)
            .map_err(|err| RpcError::new(RpcErrorCode::IoError, &err.to_string()))?
        {
            return Err(RpcError::new(
                RpcErrorCode::WorkspaceAlreadyOpen,
                &format!(
                    "workspace '{}' is already open at '{}'",
                    existing.record.workspace_id,
                    existing.record.sub_path.to_tilde_string()
                ),
            ));
        }

        let workspace_id = generate_workspace_id();
        let now = current_utc_timestamp()
            .map_err(|err| RpcError::new(RpcErrorCode::IoError, &err.to_string()))?;
        let persisted = self
            .store
            .insert_workspace(workspace_id, &canonical_path, sub_path, &now)
            .map_err(map_daemon_error_to_rpc)?;

        self.broadcast_and_persist_event(DaemonEvent::WorkspaceUpserted {
            workspace: persisted.record.clone(),
        })
        .map_err(|err| RpcError::new(RpcErrorCode::IoError, &err.to_string()))?;

        Ok(ResponseBody::Workspace(persisted.record))
    }

    fn rpc_close_workspace(&mut self, workspace_id: WorkspaceId) -> Result<ResponseBody, RpcError> {
        if self
            .store
            .get_workspace(workspace_id)
            .map_err(|err| RpcError::new(RpcErrorCode::IoError, &err.to_string()))?
            .is_none()
        {
            return Err(RpcError::new(
                RpcErrorCode::NotFound,
                &format!("workspace '{workspace_id}' does not exist"),
            ));
        }

        let open_tabs = self
            .count_open_or_starting_tabs_in_workspace(workspace_id)
            .map_err(|err| RpcError::new(RpcErrorCode::IoError, &err.to_string()))?;
        if open_tabs > 0 {
            let count_u32 = u32::try_from(open_tabs).unwrap_or(u32::MAX);
            return Err(RpcError::workspace_has_open_tabs(
                count_u32,
                &format!(
                    "cannot close workspace '{workspace_id}' while {open_tabs} open tab(s) belong to it"
                ),
            ));
        }

        self.store
            .delete_workspace(workspace_id)
            .map_err(map_daemon_error_to_rpc)?;

        self.broadcast_and_persist_event(DaemonEvent::WorkspaceRemoved { workspace_id })
            .map_err(|err| RpcError::new(RpcErrorCode::IoError, &err.to_string()))?;

        Ok(ResponseBody::Ack)
    }

    fn count_open_or_starting_tabs_in_workspace(
        &self,
        workspace_id: WorkspaceId,
    ) -> Result<usize, DaemonError> {
        let persisted = self.store.count_workspace_tabs(workspace_id)?;
        let creating = self
            .tabs
            .values()
            .filter(|tab| {
                tab.workspace_id == workspace_id && matches!(tab.phase, TerminalTabPhase::Creating)
            })
            .count();
        Ok(persisted.saturating_add(creating))
    }

    fn rpc_start_list_harnesses(
        &mut self,
        client_id: ClientId,
        request_id: RequestId,
    ) -> Result<(), RpcError> {
        let permit = self.reserve_worker_permit_or_rpc_err()?;
        let harnesses_cfg = self.options.config.harnesses.clone();
        let probe_timeout = self.options.version_probe_timeout;

        self.submit_client_worker_task(client_id, permit, move || {
            let harnesses = harnesses::list_harness_availability(&harnesses_cfg, probe_timeout);
            CompletedWorkerTask::ListHarnesses {
                client_id,
                request_id,
                harnesses,
            }
        });
        Ok(())
    }

    fn rpc_start_create_terminal_tab(
        &mut self,
        client_id: ClientId,
        request_id: RequestId,
        workspace_id: WorkspaceId,
        initial_size: TerminalWindowSize,
    ) -> Result<(), RpcError> {
        let Some(ws) = self
            .store
            .get_workspace(workspace_id)
            .map_err(|err| RpcError::new(RpcErrorCode::IoError, &err.to_string()))?
        else {
            return Err(RpcError::new(
                RpcErrorCode::NotFound,
                &format!("workspace '{workspace_id}' does not exist"),
            ));
        };

        // Reserve worker permit BEFORE inserting `TerminalTabPhase::Creating` into `self.tabs`.
        let permit = self.reserve_worker_permit_or_rpc_err()?;

        let tab_id = generate_tab_id();
        self.tabs.insert(tab_id, ManagedTerminalTab {
            workspace_id,
            holder_pid: None,
            spawned_child: None,
            pending_input: VecDeque::new(),
            phase: TerminalTabPhase::Creating,
        });

        let atcd_exe = self.options.atcd_executable.clone();
        let connect_timeout = self.options.startup_holder_connect_timeout;
        let shutdown_grace_ms =
            u64::try_from(self.options.shutdown_grace_timeout.as_millis()).unwrap_or(2_000);
        let spec = PtyHolderLaunchSpec {
            tab_id,
            workspace_dir: ws.canonical_path.as_path().to_path_buf(),
            holder_socket_path: self.options.paths.holder_socket_path(tab_id),
            scrollback_dir: self.options.paths.tab_scrollback_dir(tab_id),
            initial_size,
            shell: self.options.terminal_shell.clone(),
            max_segment_payload_len: self.options.max_segment_payload_len,
            shutdown_grace_ms,
        };

        self.submit_client_worker_task(client_id, permit, move || {
            let outcome = spawn_and_connect_terminal_holder(&atcd_exe, &spec, connect_timeout);
            CompletedWorkerTask::CreateTerminalTab {
                client_id,
                request_id,
                workspace_id,
                tab_id,
                outcome: Box::new(outcome),
            }
        });
        Ok(())
    }

    fn finish_create_terminal_tab(
        &mut self,
        client_id: ClientId,
        request_id: RequestId,
        workspace_id: WorkspaceId,
        tab_id: TabId,
        outcome: Result<crate::terminal_tab::SpawnedTerminalOutcome, DaemonError>,
    ) {
        let spawned = match outcome {
            Ok(s) => s,
            Err(err) => {
                self.tabs.remove(&tab_id);
                if let Some(client) = self.clients.get_mut(&client_id) {
                    client.enqueue_control(ServerControl::Response {
                        id: request_id,
                        result: Err(RpcError::new(RpcErrorCode::IoError, &err.to_string())),
                    });
                }
                return;
            },
        };

        let (initial_title, phase_and_events, live_cutoff, child_exited) = match spawned
            .connect_attempt
        {
            HolderConnectAttempt::Ready { client, hello } => {
                match ConnectedHolder::from_ready_client(*client, &hello) {
                    Ok((connected, pending_events)) => {
                        let cutoff = Some(connected.live_end_offset);
                        let exited = connected.child_exit_code.is_some();
                        (
                            hello.current_title,
                            (
                                TerminalTabPhase::Connected(Box::new(connected)),
                                pending_events,
                            ),
                            cutoff,
                            exited,
                        )
                    },
                    Err(err) => {
                        self.tabs.remove(&tab_id);
                        terminate_and_cleanup_terminal_holder(
                            tab_id,
                            &self.options.paths.holder_socket_path(tab_id),
                            &self.options.paths.tab_scrollback_dir(tab_id),
                            ClosingHolderConnection::None,
                            Some(spawned.holder_pid),
                            Some(spawned.child),
                            self.options.shutdown_grace_timeout,
                        );
                        if let Some(c) = self.clients.get_mut(&client_id) {
                            c.enqueue_control(ServerControl::Response {
                                id: request_id,
                                result: Err(RpcError::new(RpcErrorCode::IoError, &err.to_string())),
                            });
                        }
                        return;
                    },
                }
            },
            HolderConnectAttempt::AwaitingHello(client) => (
                DEFAULT_TERMINAL_TAB_TITLE.to_owned(),
                (
                    TerminalTabPhase::Reconnecting(ReconnectState::new_awaiting_hello(
                        client, None,
                    )),
                    VecDeque::new(),
                ),
                None,
                false,
            ),
        };

        let finalize_res: Result<_, DaemonError> = (|| {
            let now = current_utc_timestamp()?;
            let persisted = self.store.insert_terminal_tab(
                tab_id,
                workspace_id,
                &initial_title,
                Some(spawned.holder_pid),
                &now,
            )?;
            self.broadcast_and_persist_event(DaemonEvent::TabUpserted {
                tab: persisted.record.clone(),
            })?;
            Ok(persisted)
        })();

        let (phase, initial_events) = phase_and_events;
        let persisted = match finalize_res {
            Ok(p) => p,
            Err(err) => {
                self.tabs.remove(&tab_id);
                let _ = self.store.delete_tab(tab_id);
                let closing_conn = match phase {
                    TerminalTabPhase::Connected(c) => {
                        ClosingHolderConnection::Connected(Box::new(c.conn))
                    },
                    TerminalTabPhase::Reconnecting(r) => match r.step {
                        crate::terminal_tab::ReconnectStep::AwaitingHello { client } => {
                            ClosingHolderConnection::AwaitingHello(client)
                        },
                        crate::terminal_tab::ReconnectStep::Backoff { .. } => {
                            ClosingHolderConnection::None
                        },
                    },
                    TerminalTabPhase::Creating | TerminalTabPhase::Closing => {
                        ClosingHolderConnection::None
                    },
                };
                terminate_and_cleanup_terminal_holder(
                    tab_id,
                    &self.options.paths.holder_socket_path(tab_id),
                    &self.options.paths.tab_scrollback_dir(tab_id),
                    closing_conn,
                    Some(spawned.holder_pid),
                    Some(spawned.child),
                    self.options.shutdown_grace_timeout,
                );
                if let Some(client) = self.clients.get_mut(&client_id) {
                    client.enqueue_control(ServerControl::Response {
                        id: request_id,
                        result: Err(RpcError::new(RpcErrorCode::IoError, &err.to_string())),
                    });
                }
                return;
            },
        };

        self.tabs.insert(tab_id, ManagedTerminalTab {
            workspace_id,
            holder_pid: Some(spawned.holder_pid),
            spawned_child: Some(spawned.child),
            pending_input: VecDeque::new(),
            phase,
        });

        // Order enforced per `docs/spec.md` Section `5.4.2`:
        // 1. `Event::TabUpserted` (already enqueued onto `control_queue` above),
        // 2. `ServerControl::Response(Tab)` onto requesting client's `0x01` `control_queue`,
        // 3. `TerminalSubscription` attached for `0x02` streaming (flushed strictly after `control_queue`).
        if let Some(client) = self.clients.get_mut(&client_id) {
            client.enqueue_control(ServerControl::Response {
                id: request_id,
                result: Ok(ResponseBody::Tab(persisted.record)),
            });
            if !client.is_read_closed()
                && let Ok(retained) = RingLog::read_retained_up_to(
                    &self.options.paths.tab_scrollback_dir(tab_id),
                    live_cutoff,
                )
            {
                let sanitized = sanitize_replay_bytes(&retained.bytes, child_exited);
                let sub = TerminalSubscription::new(
                    retained.start_offset,
                    retained.end_offset,
                    sanitized,
                );
                client.attach_terminal(tab_id, sub);
            }
        }

        for evt in initial_events {
            self.apply_holder_event(tab_id, evt);
        }
    }

    fn rpc_attach_terminal_tab(
        &mut self,
        client_id: ClientId,
        tab_id: TabId,
    ) -> Result<ResponseBody, RpcError> {
        let (live_cutoff, child_exited) = self.require_live_terminal_tab_offsets(tab_id)?;
        let retained = RingLog::read_retained_up_to(
            &self.options.paths.tab_scrollback_dir(tab_id),
            live_cutoff,
        )
        .map_err(|err| RpcError::new(RpcErrorCode::IoError, &err.to_string()))?;

        let ring_offset = retained.start_offset;
        let sanitized = sanitize_replay_bytes(&retained.bytes, child_exited);
        let sub = TerminalSubscription::new(retained.start_offset, retained.end_offset, sanitized);

        if let Some(client) = self.clients.get_mut(&client_id) {
            client.attach_terminal(tab_id, sub);
        }
        Ok(ResponseBody::TerminalAttached { ring_offset })
    }

    fn rpc_detach_terminal_tab(
        &mut self,
        client_id: ClientId,
        tab_id: TabId,
    ) -> Result<ResponseBody, RpcError> {
        let _ = self.require_live_terminal_tab_offsets(tab_id)?;
        if let Some(client) = self.clients.get_mut(&client_id) {
            let _ = client.detach_terminal(tab_id);
        }
        Ok(ResponseBody::Ack)
    }

    fn rpc_resize_terminal_tab(
        &mut self,
        tab_id: TabId,
        size: TerminalWindowSize,
    ) -> Result<ResponseBody, RpcError> {
        let _ = self.require_live_terminal_tab_offsets(tab_id)?;
        if let Some(tab) = self.tabs.get_mut(&tab_id) {
            match &mut tab.phase {
                TerminalTabPhase::Connected(holder) => {
                    if !holder.send_resize_nonblocking(size) {
                        tab.phase = TerminalTabPhase::Reconnecting(ReconnectState::new_backoff(
                            Instant::now(),
                            Some(size),
                        ));
                    }
                },
                TerminalTabPhase::Reconnecting(reconn) => {
                    reconn.pending_resize = Some(size);
                },
                TerminalTabPhase::Creating | TerminalTabPhase::Closing => {
                    return Err(RpcError::new(
                        RpcErrorCode::NotFound,
                        &format!("terminal tab '{tab_id}' does not exist"),
                    ));
                },
            }
        }
        Ok(ResponseBody::Ack)
    }

    fn rpc_start_close_terminal_tab(
        &mut self,
        client_id: ClientId,
        request_id: RequestId,
        tab_id: TabId,
    ) -> Result<(), RpcError> {
        let _ = self.require_live_terminal_tab_offsets(tab_id)?;

        // CRITICAL: Reserve worker capacity BEFORE mutating `tab.phase` or detaching subscriptions!
        let permit = self.reserve_worker_permit_or_rpc_err()?;

        let Some(tab) = self.tabs.get_mut(&tab_id) else {
            return Err(RpcError::new(
                RpcErrorCode::NotFound,
                &format!("terminal tab '{tab_id}' does not exist"),
            ));
        };

        let old_phase = core::mem::replace(&mut tab.phase, TerminalTabPhase::Closing);
        let holder_pid = tab.holder_pid;
        let spawned_child = tab.spawned_child.take();
        tab.pending_input.clear();

        let closing_conn = match old_phase {
            TerminalTabPhase::Connected(holder) => {
                ClosingHolderConnection::Connected(Box::new(holder.conn))
            },
            TerminalTabPhase::Reconnecting(reconn) => match reconn.step {
                crate::terminal_tab::ReconnectStep::AwaitingHello { client } => {
                    ClosingHolderConnection::AwaitingHello(client)
                },
                crate::terminal_tab::ReconnectStep::Backoff { .. } => ClosingHolderConnection::None,
            },
            TerminalTabPhase::Creating | TerminalTabPhase::Closing => ClosingHolderConnection::None,
        };

        for client in self.clients.values_mut() {
            let _ = client.detach_terminal(tab_id);
            client.unblock_input_tab(tab_id);
        }

        let socket_path = self.options.paths.holder_socket_path(tab_id);
        let scrollback_dir = self.options.paths.tab_scrollback_dir(tab_id);
        let grace_timeout = self.options.shutdown_grace_timeout;

        self.submit_client_worker_task(client_id, permit, move || {
            terminate_and_cleanup_terminal_holder(
                tab_id,
                &socket_path,
                &scrollback_dir,
                closing_conn,
                holder_pid,
                spawned_child,
                grace_timeout,
            );
            CompletedWorkerTask::CloseTerminalTab {
                client_id,
                request_id,
                tab_id,
            }
        });
        Ok(())
    }

    fn require_live_terminal_tab_offsets(
        &self,
        tab_id: TabId,
    ) -> Result<(Option<u64>, bool), RpcError> {
        let Some(persisted) = self
            .store
            .get_tab(tab_id)
            .map_err(|err| RpcError::new(RpcErrorCode::IoError, &err.to_string()))?
        else {
            return Err(RpcError::new(
                RpcErrorCode::NotFound,
                &format!("terminal tab '{tab_id}' does not exist"),
            ));
        };
        if !matches!(persisted.record.details, TabDetails::Terminal) {
            return Err(RpcError::new(
                RpcErrorCode::NotFound,
                &format!("tab '{tab_id}' is not a terminal tab"),
            ));
        }
        let Some(tab) = self.tabs.get(&tab_id) else {
            return Err(RpcError::new(
                RpcErrorCode::NotFound,
                &format!("terminal tab '{tab_id}' is not active"),
            ));
        };
        match &tab.phase {
            TerminalTabPhase::Connected(holder) => Ok((
                Some(holder.live_end_offset),
                holder.child_exit_code.is_some(),
            )),
            TerminalTabPhase::Reconnecting(_) => Ok((None, false)),
            TerminalTabPhase::Creating | TerminalTabPhase::Closing => Err(RpcError::new(
                RpcErrorCode::NotFound,
                &format!("terminal tab '{tab_id}' is closing or not ready"),
            )),
        }
    }

    fn rpc_stub_create_agent_tab(
        &self,
        workspace_id: WorkspaceId,
        harness: atc_protocol::HarnessKind,
    ) -> RpcError {
        if self
            .options
            .config
            .harnesses
            .executable_for(harness)
            .is_none()
        {
            return RpcError::new(
                RpcErrorCode::HarnessNotConfigured,
                &format!(
                    "harness '{}' is not configured under [harnesses] in atcd.toml",
                    harness.default_binary_name()
                ),
            );
        }
        match self.store.get_workspace(workspace_id) {
            Ok(Some(_)) => RpcError::new(
                RpcErrorCode::HarnessSpawnFailed,
                "ACP agent tabs (atcd acp-holder) are not yet implemented (Phase 4)",
            ),
            Ok(None) => RpcError::new(
                RpcErrorCode::NotFound,
                &format!("workspace '{workspace_id}' does not exist"),
            ),
            Err(err) => RpcError::new(RpcErrorCode::IoError, &err.to_string()),
        }
    }

    fn rpc_stub_existing_agent_tab(&self, tab_id: TabId) -> RpcError {
        match self.store.get_tab(tab_id) {
            Ok(Some(tab)) if matches!(tab.record.details, TabDetails::Agent(_)) => RpcError::new(
                RpcErrorCode::IoError,
                "ACP agent tab operations are not yet implemented (Phase 4)",
            ),
            Ok(_) => RpcError::new(
                RpcErrorCode::NotFound,
                &format!("agent tab '{tab_id}' does not exist"),
            ),
            Err(err) => RpcError::new(RpcErrorCode::IoError, &err.to_string()),
        }
    }

    fn rpc_stub_workspace_file_or_git(&self, workspace_id: WorkspaceId) -> RpcError {
        match self.store.get_workspace(workspace_id) {
            Ok(Some(_)) => RpcError::new(
                RpcErrorCode::IoError,
                "workspace file and Git operations are not yet implemented (Phase 3)",
            ),
            Ok(None) => RpcError::new(
                RpcErrorCode::NotFound,
                &format!("workspace '{workspace_id}' does not exist"),
            ),
            Err(err) => RpcError::new(RpcErrorCode::IoError, &err.to_string()),
        }
    }
}

fn map_daemon_error_to_rpc(err: DaemonError) -> RpcError {
    match err {
        DaemonError::WorkspaceAlreadyOpen { .. } => {
            RpcError::new(RpcErrorCode::WorkspaceAlreadyOpen, &err.to_string())
        },
        DaemonError::WorkspaceNotFound { .. } | DaemonError::TabNotFound { .. } => {
            RpcError::new(RpcErrorCode::NotFound, &err.to_string())
        },
        DaemonError::WorkspaceHasOpenTabs { open_tabs, .. } => {
            let count = u32::try_from(open_tabs).unwrap_or(u32::MAX);
            RpcError::workspace_has_open_tabs(count, &err.to_string())
        },
        DaemonError::InvalidCanonicalWorkspacePath { .. } => {
            RpcError::new(RpcErrorCode::InvalidPath, &err.to_string())
        },
        other => RpcError::new(RpcErrorCode::IoError, &other.to_string()),
    }
}
