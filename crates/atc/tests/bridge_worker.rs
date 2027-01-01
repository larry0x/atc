use {
    atc::{
        bridge::{
            BridgeCallError, BridgeError, BridgeUpdate, BridgeWorkerConfig,
            TERMINAL_ACK_THRESHOLD_BYTES, spawn_bridge_worker,
        },
        config::{MachineConfig, MachineEndpoint},
    },
    atc_protocol::{
        BootId, ClientControl, ClientFrame, DaemonEvent, DaemonSnapshot, FrameDecoder, HarnessKind,
        HomeSubPath, MachineName, PROTOCOL_VERSION, RelFilePath, RequestOp, ResponseBody,
        RpcErrorCode, SeqNo, ServerControl, ServerFrame, SpacesSortOrder, TabDetails, TabId,
        TabRecord, UtcTimestamp, WorkspaceId, WorkspaceRecord,
    },
    atcd::{
        config::{AtcdConfig, HarnessesConfig, ListenConfig, TcpListenTarget},
        paths::AtcdPaths,
        serve::{DaemonServer, ServeOptions},
        terminal::holder::HolderShellCommand,
    },
    core::time::Duration,
    std::{
        fs,
        net::{IpAddr, Ipv4Addr},
        path::{Path, PathBuf},
        sync::atomic::{AtomicU64, Ordering},
        time::Instant,
    },
    tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
        sync::{mpsc, oneshot},
    },
};

static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

/// Short `/tmp/atc-bw-...` directory guard ensuring macOS's `103`-byte Unix socket `SUN_LEN`
/// ceiling is never exceeded and cleaning up test state even on assertion panic.
struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn new(label: &str) -> Result<Self, Box<dyn core::error::Error>> {
        let id = TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = PathBuf::from(format!("/tmp/atc-bw-{label}-{}-{id}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path)?;
        Ok(Self { path })
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

struct RunningDaemon {
    unix_socket_path: Option<PathBuf>,
    tcp_addr: Option<std::net::SocketAddr>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<Result<(), atcd::error::DaemonError>>,
}

impl RunningDaemon {
    fn spawn(
        paths: AtcdPaths,
        cfg: AtcdConfig,
        opts: ServeOptions,
    ) -> Result<Self, Box<dyn core::error::Error>> {
        let server = DaemonServer::bind(paths, cfg, opts)?;
        let unix_socket_path = server.bound_unix_socket_path().map(Path::to_path_buf);
        let tcp_addr = server.bound_tcp_addrs().first().copied();

        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            server
                .run_until(async move {
                    let _ = shutdown_rx.await;
                })
                .await
        });

        Ok(Self {
            unix_socket_path,
            tcp_addr,
            shutdown_tx: Some(shutdown_tx),
            task,
        })
    }

    async fn shutdown(mut self) -> Result<(), Box<dyn core::error::Error>> {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        self.task.await??;
        Ok(())
    }
}

async fn recv_update_until<F>(
    updates: &mut mpsc::Receiver<BridgeUpdate>,
    timeout: Duration,
    mut predicate: F,
) -> Result<BridgeUpdate, Box<dyn core::error::Error>>
where
    F: FnMut(&BridgeUpdate) -> bool,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let next = tokio::time::timeout_at(deadline, updates.recv())
            .await
            .map_err(|_| "timed out waiting for matching BridgeUpdate")?
            .ok_or("BridgeUpdate channel closed unexpectedly")?;
        if predicate(&next) {
            return Ok(next);
        }
    }
}

fn find_compiled_atcd_binary() -> Option<PathBuf> {
    let exe = std::env::current_exe().ok()?;
    for ancestor in exe.ancestors().skip(1).take(6) {
        let candidate = ancestor.join("atcd");
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

#[tokio::test]
async fn multi_machine_concurrent_unix_and_tcp_handshake_and_rpcs()
-> Result<(), Box<dyn core::error::Error>> {
    let root = TempDirGuard::new("multi")?;
    let home_a = root.path().join("ha");
    let home_b = root.path().join("hb");
    fs::create_dir_all(&home_a)?;
    fs::create_dir_all(&home_b)?;

    let daemon_a = RunningDaemon::spawn(
        AtcdPaths::from_roots(home_a, root.path().join("ca"), root.path().join("sa")),
        AtcdConfig {
            machine_name: MachineName::try_new("daemon-a-internal")?,
            listen: ListenConfig {
                unix_socket: true,
                tcp: None,
            },
            harnesses: HarnessesConfig {
                agy: Some("agy".to_owned()),
                opencode: None,
            },
        },
        ServeOptions {
            boot_id_override: Some(BootId::try_new("boot-daemon-a")?),
            ..ServeOptions::default()
        },
    )?;

    let daemon_b = RunningDaemon::spawn(
        AtcdPaths::from_roots(home_b, root.path().join("cb"), root.path().join("sb")),
        AtcdConfig {
            machine_name: MachineName::try_new("daemon-b-internal")?,
            listen: ListenConfig {
                unix_socket: false,
                tcp: Some(TcpListenTarget::Addresses {
                    addrs: vec![IpAddr::V4(Ipv4Addr::LOCALHOST)],
                    port: 0,
                }),
            },
            harnesses: HarnessesConfig {
                agy: None,
                opencode: Some("opencode".to_owned()),
            },
        },
        ServeOptions {
            boot_id_override: Some(BootId::try_new("boot-daemon-b")?),
            ..ServeOptions::default()
        },
    )?;

    let unix_sock = daemon_a
        .unix_socket_path
        .as_ref()
        .ok_or("daemon A missing unix socket")?;
    let tcp_addr = daemon_b.tcp_addr.ok_or("daemon B missing tcp address")?;

    let local_name = MachineName::try_new("local-unix")?;
    let remote_name = MachineName::try_new("remote-tcp")?;

    let machines = vec![
        MachineConfig {
            name: local_name.clone(),
            endpoint: MachineEndpoint::parse(&format!("unix://{}", unix_sock.display()))?,
        },
        MachineConfig {
            name: remote_name.clone(),
            endpoint: MachineEndpoint::parse(&format!("tcp://{tcp_addr}"))?,
        },
    ];

    let (handle, mut updates) = spawn_bridge_worker(&machines, BridgeWorkerConfig::default())?;

    // Wait for both machines to complete Hello + GetSnapshot concurrently.
    let mut online_a = false;
    let mut online_b = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !(online_a && online_b) {
        let update = tokio::time::timeout_at(deadline, updates.recv())
            .await?
            .ok_or("update channel closed before both daemons became online")?;
        if let BridgeUpdate::BecameOnline {
            machine,
            hello,
            seq,
            snapshot,
            reboot_detected,
        } = update
        {
            assert!(!reboot_detected);
            assert_eq!(seq, SeqNo::ZERO);
            if machine == local_name {
                assert_eq!(hello.server_machine_name.as_str(), "daemon-a-internal");
                assert_eq!(hello.boot_id.as_str(), "boot-daemon-a");
                assert_eq!(snapshot.configured_harnesses, vec![HarnessKind::Agy]);
                online_a = true;
            } else if machine == remote_name {
                assert_eq!(hello.server_machine_name.as_str(), "daemon-b-internal");
                assert_eq!(hello.boot_id.as_str(), "boot-daemon-b");
                assert_eq!(snapshot.configured_harnesses, vec![HarnessKind::Opencode]);
                online_b = true;
            } else {
                return Err(format!("unexpected machine online: {machine}").into());
            }
        }
    }

    // Issue concurrent CreateWorkspace RPCs across Unix and TCP daemons.
    let (res_a, res_b) = tokio::join!(
        handle.call(&local_name, RequestOp::CreateWorkspace {
            sub_path: HomeSubPath::try_new("zeta-project")?,
        }),
        handle.call(&remote_name, RequestOp::CreateWorkspace {
            sub_path: HomeSubPath::try_new("alpha-project")?,
        }),
    );

    let ws_a = match res_a? {
        ResponseBody::Workspace(ws) => ws,
        other => return Err(format!("expected Workspace from A, got {other:?}").into()),
    };
    let ws_b = match res_b? {
        ResponseBody::Workspace(ws) => ws,
        other => return Err(format!("expected Workspace from B, got {other:?}").into()),
    };

    // Wait for both `WorkspaceUpserted` events to land in the bridge state.
    let mut saw_a_evt = false;
    let mut saw_b_evt = false;
    let evt_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while !(saw_a_evt && saw_b_evt) {
        let update = tokio::time::timeout_at(evt_deadline, updates.recv())
            .await?
            .ok_or("update channel closed awaiting WorkspaceUpserted")?;
        if let BridgeUpdate::DaemonEventApplied {
            machine,
            seq,
            event: DaemonEvent::WorkspaceUpserted { workspace },
        } = update
        {
            assert_eq!(seq, SeqNo::new(1));
            if machine == local_name && workspace.workspace_id == ws_a.workspace_id {
                saw_a_evt = true;
            } else if machine == remote_name && workspace.workspace_id == ws_b.workspace_id {
                saw_b_evt = true;
            }
        }
    }

    // Verify client-authoritative machine labels and sorted multi-machine projections.
    let view = handle.snapshot_view().await?;
    assert!(view.is_machine_online(&local_name));
    assert!(view.is_machine_online(&remote_name));
    let alpha = view.sorted_workspaces(SpacesSortOrder::Alphabetical);
    let pairs: Vec<(&str, &str)> = alpha
        .iter()
        .map(|item| (item.workspace.sub_path.as_str(), item.machine_name.as_str()))
        .collect();
    assert_eq!(pairs, vec![
        ("alpha-project", "remote-tcp"),
        ("zeta-project", "local-unix"),
    ]);

    // Verify structured RpcError propagation and reserved GetSnapshot guard.
    let dup_err = handle
        .call(&local_name, RequestOp::CreateWorkspace {
            sub_path: HomeSubPath::try_new("zeta-project")?,
        })
        .await
        .unwrap_err();
    assert!(matches!(
        dup_err,
        BridgeCallError::Rpc(ref rpc) if rpc.code == RpcErrorCode::WorkspaceAlreadyOpen
    ));

    let reserved_err = handle
        .call(&local_name, RequestOp::GetSnapshot)
        .await
        .unwrap_err();
    assert_eq!(
        reserved_err,
        BridgeCallError::Bridge(BridgeError::ReservedInternalOperation)
    );

    // Verify fire-and-correlate `send_request` delivers `BridgeUpdate::RpcResponse`.
    let req_id = handle
        .send_request(&remote_name, RequestOp::ListHarnesses)
        .await?;
    let rpc_update = recv_update_until(&mut updates, Duration::from_secs(3), |u| {
        matches!(
            u,
            BridgeUpdate::RpcResponse {
                machine,
                request_id,
                result: Ok(ResponseBody::Harnesses { .. }),
            } if machine == &remote_name && *request_id == req_id
        )
    })
    .await?;
    assert!(matches!(rpc_update, BridgeUpdate::RpcResponse { .. }));

    handle.shutdown().await;
    daemon_a.shutdown().await?;
    daemon_b.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn live_daemon_event_streaming_and_workspace_watcher_updates()
-> Result<(), Box<dyn core::error::Error>> {
    let root = TempDirGuard::new("events")?;
    let home = root.path().join("h");
    fs::create_dir_all(&home)?;

    let compiled_atcd = find_compiled_atcd_binary();
    let opts = ServeOptions {
        boot_id_override: Some(BootId::try_new("boot-live-events")?),
        atcd_executable_override: compiled_atcd.clone(),
        terminal_shell_override: Some(HolderShellCommand::Custom {
            program: PathBuf::from("/bin/sh"),
            args: Vec::new(),
            attach_ctty: true,
        }),
        ..ServeOptions::default()
    };

    let daemon = RunningDaemon::spawn(
        AtcdPaths::from_roots(home.clone(), root.path().join("c"), root.path().join("s")),
        AtcdConfig {
            machine_name: MachineName::try_new("live-events-box")?,
            listen: ListenConfig {
                unix_socket: true,
                tcp: None,
            },
            harnesses: HarnessesConfig::default(),
        },
        opts,
    )?;

    let sock = daemon
        .unix_socket_path
        .as_ref()
        .ok_or("daemon missing unix socket")?;
    let machine = MachineName::try_new("dev-box")?;
    let machines = vec![MachineConfig {
        name: machine.clone(),
        endpoint: MachineEndpoint::parse(&format!("unix://{}", sock.display()))?,
    }];

    let (handle, mut updates) = spawn_bridge_worker(&machines, BridgeWorkerConfig::default())?;
    let _ = recv_update_until(
        &mut updates,
        Duration::from_secs(5),
        |u| matches!(u, BridgeUpdate::BecameOnline { machine: m, .. } if m == &machine),
    )
    .await?;

    // 1. CreateWorkspace -> WorkspaceUpserted at seq = 1.
    let ws = match handle
        .call(&machine, RequestOp::CreateWorkspace {
            sub_path: HomeSubPath::try_new("watched-ws")?,
        })
        .await?
    {
        ResponseBody::Workspace(ws) => ws,
        other => return Err(format!("expected Workspace, got {other:?}").into()),
    };

    let _ = recv_update_until(&mut updates, Duration::from_secs(3), |u| {
        matches!(
            u,
            BridgeUpdate::DaemonEventApplied {
                machine: m,
                seq,
                event: DaemonEvent::WorkspaceUpserted { workspace },
            } if m == &machine && *seq == SeqNo::new(1) && workspace.workspace_id == ws.workspace_id
        )
    })
    .await?;

    // 2. Mutate a file inside the open workspace -> real `notify` watcher emits WorkspaceFilesChanged.
    let target_file = home.join("watched-ws").join("hello.txt");
    fs::write(&target_file, b"initial contents\n")?;
    let expected_rel = RelFilePath::try_new("hello.txt")?;

    let watch_evt = recv_update_until(&mut updates, Duration::from_secs(5), |u| {
        matches!(
            u,
            BridgeUpdate::DaemonEventApplied {
                machine: m,
                event: DaemonEvent::WorkspaceFilesChanged {
                    workspace_id,
                    changed_paths,
                    git_changed: false,
                },
                ..
            } if m == &machine
                && *workspace_id == ws.workspace_id
                && changed_paths.contains(&expected_rel)
        )
    })
    .await?;
    assert!(matches!(watch_evt, BridgeUpdate::DaemonEventApplied { .. }));

    // 3. Bonus: when the compiled `atcd` binary is present in the target directory, also verify
    //    live `DaemonServer` Terminal tab creation, `0x03` input, `0x02` output, and close!
    if compiled_atcd.is_some() {
        let tab = match handle
            .call(&machine, RequestOp::CreateTerminalTab {
                workspace_id: ws.workspace_id,
                cols: 80,
                rows: 24,
                pixel_w: 800,
                pixel_h: 600,
            })
            .await?
        {
            ResponseBody::Tab(tab) => tab,
            other => return Err(format!("expected Tab, got {other:?}").into()),
        };

        let _ = recv_update_until(&mut updates, Duration::from_secs(5), |u| {
            matches!(
                u,
                BridgeUpdate::DaemonEventApplied {
                    machine: m,
                    event: DaemonEvent::TabUpserted { tab: t },
                    ..
                } if m == &machine && t.tab_id == tab.tab_id
            )
        })
        .await?;

        // Use `printf` formatting so observing `ATC_LIVE_TERM_OK` proves actual shell execution
        // rather than PTY line-discipline echo of the input command text.
        handle
            .send_terminal_input(
                &machine,
                tab.tab_id,
                b"printf 'ATC_LIVE_%s_OK\\n' TERM\n".to_vec(),
            )
            .await?;

        let mut captured = Vec::new();
        let term_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let update = tokio::time::timeout_at(term_deadline, updates.recv())
                .await?
                .ok_or("update channel closed awaiting live terminal output")?;
            if let BridgeUpdate::TerminalOutput {
                machine: m,
                tab_id,
                data,
                ..
            } = update
                && m == machine
                && tab_id == tab.tab_id
            {
                captured.extend_from_slice(&data);
                if String::from_utf8_lossy(&captured).contains("ATC_LIVE_TERM_OK") {
                    break;
                }
            }
        }

        let _ = handle
            .call(&machine, RequestOp::CloseTerminalTab { tab_id: tab.tab_id })
            .await?;
        let _ = recv_update_until(&mut updates, Duration::from_secs(5), |u| {
            matches!(
                u,
                BridgeUpdate::DaemonEventApplied {
                    machine: m,
                    event: DaemonEvent::TabRemoved { tab_id },
                    ..
                } if m == &machine && *tab_id == tab.tab_id
            )
        })
        .await?;
    }

    // 4. CloseWorkspace -> WorkspaceRemoved.
    let ack = handle
        .call(&machine, RequestOp::CloseWorkspace {
            workspace_id: ws.workspace_id,
        })
        .await?;
    assert_eq!(ack, ResponseBody::Ack);

    let _ = recv_update_until(&mut updates, Duration::from_secs(3), |u| {
        matches!(
            u,
            BridgeUpdate::DaemonEventApplied {
                machine: m,
                event: DaemonEvent::WorkspaceRemoved { workspace_id },
                ..
            } if m == &machine && *workspace_id == ws.workspace_id
        )
    })
    .await?;

    let view = handle.snapshot_view().await?;
    assert!(
        view.machine_snapshot(&machine)
            .ok_or("machine should be online")?
            .snapshot()
            .workspaces
            .is_empty()
    );

    handle.shutdown().await;
    daemon.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn tcp_peer_terminal_frames_tab_events_and_sequence_gap_resync()
-> Result<(), Box<dyn core::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;

    let ts = UtcTimestamp::from_unix_millis(1_798_600_000_000)?;
    let ws1 = WorkspaceRecord {
        workspace_id: WorkspaceId::from_bytes([0x11; 16]),
        sub_path: HomeSubPath::try_new("repo-one")?,
        git_summary: None,
        created_at_utc: ts.clone(),
        updated_at_utc: ts.clone(),
    };
    let ws2 = WorkspaceRecord {
        workspace_id: WorkspaceId::from_bytes([0x22; 16]),
        sub_path: HomeSubPath::try_new("repo-two")?,
        git_summary: None,
        created_at_utc: ts.clone(),
        updated_at_utc: ts.clone(),
    };
    let tab1 = TabRecord {
        tab_id: TabId::from_bytes([0xaa; 16]),
        workspace_id: ws1.workspace_id,
        title: "Terminal".to_owned(),
        details: TabDetails::Terminal,
        created_at_utc: ts.clone(),
        updated_at_utc: ts,
    };

    let (input_seen_tx, input_seen_rx) = oneshot::channel::<(TabId, Vec<u8>)>();
    let (ack_seen_tx, ack_seen_rx) = oneshot::channel::<(TabId, u64)>();

    let ws1_srv = ws1.clone();
    let ws2_srv = ws2.clone();
    let tab1_srv = tab1.clone();

    let peer_task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await?;
        let mut decoder = FrameDecoder::new();
        let mut scratch = [0_u8; 16_384];
        let mut snapshot_requests = 0_u32;
        let mut input_tx = Some(input_seen_tx);
        let mut ack_tx = Some(ack_seen_tx);

        loop {
            let n = stream.read(&mut scratch).await?;
            if n == 0 {
                break;
            }
            decoder.extend_from_slice(&scratch[..n]);
            while let Some(frame) = decoder.decode_client_frame()? {
                match frame {
                    ClientFrame::Control(ClientControl::Hello { .. }) => {
                        let wire = ServerFrame::Control(ServerControl::Hello {
                            protocol_version: PROTOCOL_VERSION,
                            machine_name: MachineName::try_new("mock-tcp-daemon")?,
                            boot_id: BootId::try_new("boot-tcp-peer")?,
                        })
                        .encode_to_vec()?;
                        stream.write_all(&wire).await?;
                    },
                    ClientFrame::Control(ClientControl::Request {
                        id,
                        op: RequestOp::GetSnapshot,
                    }) => {
                        snapshot_requests += 1;
                        if snapshot_requests == 1 {
                            let initial_snap = DaemonSnapshot {
                                configured_harnesses: Vec::new(),
                                workspaces: vec![ws1_srv.clone()],
                                tabs: Vec::new(),
                            };
                            let wire = ServerFrame::Control(ServerControl::Response {
                                id,
                                result: Ok(ResponseBody::Snapshot {
                                    seq: SeqNo::new(1),
                                    snapshot: initial_snap,
                                }),
                            })
                            .encode_to_vec()?;
                            stream.write_all(&wire).await?;

                            // Stream consecutive TabUpserted at seq = 2 immediately after snapshot.
                            let evt_wire = ServerFrame::Control(ServerControl::Event {
                                seq: SeqNo::new(2),
                                event: DaemonEvent::TabUpserted {
                                    tab: tab1_srv.clone(),
                                },
                            })
                            .encode_to_vec()?;
                            stream.write_all(&evt_wire).await?;
                        } else {
                            // Resync snapshot at seq = 10 containing both W1 and W2 (T1 closed).
                            let resync_snap = DaemonSnapshot {
                                configured_harnesses: Vec::new(),
                                workspaces: vec![ws1_srv.clone(), ws2_srv.clone()],
                                tabs: Vec::new(),
                            };
                            let wire = ServerFrame::Control(ServerControl::Response {
                                id,
                                result: Ok(ResponseBody::Snapshot {
                                    seq: SeqNo::new(10),
                                    snapshot: resync_snap,
                                }),
                            })
                            .encode_to_vec()?;
                            stream.write_all(&wire).await?;
                        }
                    },
                    ClientFrame::Control(ClientControl::Request {
                        id,
                        op: RequestOp::AttachTerminalTab { tab_id },
                    }) => {
                        let resp_wire = ServerFrame::Control(ServerControl::Response {
                            id,
                            result: Ok(ResponseBody::TerminalAttached { ring_offset: 0 }),
                        })
                        .encode_to_vec()?;
                        stream.write_all(&resp_wire).await?;

                        // Emit two 0x02 chunks totaling 72 KiB (> 64 KiB ack threshold).
                        let chunk1 = vec![b'A'; 32 * 1_024];
                        let chunk2 = vec![b'B'; 40 * 1_024];
                        let out1 = ServerFrame::TerminalOutput {
                            tab_id,
                            stream_offset: 0,
                            data: chunk1,
                        }
                        .encode_to_vec()?;
                        let out2 = ServerFrame::TerminalOutput {
                            tab_id,
                            stream_offset: 32 * 1_024,
                            data: chunk2,
                        }
                        .encode_to_vec()?;
                        stream.write_all(&out1).await?;
                        stream.write_all(&out2).await?;
                    },
                    ClientFrame::TerminalInput { tab_id, data } => {
                        if let Some(tx) = input_tx.take() {
                            let _ = tx.send((tab_id, data));
                        }
                    },
                    ClientFrame::TerminalAck {
                        tab_id,
                        consumed_offset,
                    } => {
                        if let Some(tx) = ack_tx.take() {
                            let _ = tx.send((tab_id, consumed_offset));
                        }
                        // Emit consecutive TabRemoved at seq = 3, then inject a sequence gap at seq = 10!
                        let rm_wire = ServerFrame::Control(ServerControl::Event {
                            seq: SeqNo::new(3),
                            event: DaemonEvent::TabRemoved {
                                tab_id: tab1_srv.tab_id,
                            },
                        })
                        .encode_to_vec()?;
                        let gap_wire = ServerFrame::Control(ServerControl::Event {
                            seq: SeqNo::new(10),
                            event: DaemonEvent::WorkspaceUpserted {
                                workspace: ws2_srv.clone(),
                            },
                        })
                        .encode_to_vec()?;
                        stream.write_all(&rm_wire).await?;
                        stream.write_all(&gap_wire).await?;
                    },
                    ClientFrame::Control(ClientControl::Request { .. }) => {},
                }
            }
        }
        Ok::<(), Box<dyn core::error::Error + Send + Sync>>(())
    });

    let machine = MachineName::try_new("tcp-peer")?;
    let machines = vec![MachineConfig {
        name: machine.clone(),
        endpoint: MachineEndpoint::parse(&format!("tcp://{addr}"))?,
    }];
    let (handle, mut updates) = spawn_bridge_worker(&machines, BridgeWorkerConfig::default())?;

    // 1. Online at seq = 1, followed by consecutive TabUpserted at seq = 2.
    let _ = recv_update_until(&mut updates, Duration::from_secs(3), |u| {
        matches!(
            u,
            BridgeUpdate::BecameOnline { machine: m, seq, .. }
                if m == &machine && *seq == SeqNo::new(1)
        )
    })
    .await?;

    let _ = recv_update_until(&mut updates, Duration::from_secs(3), |u| {
        matches!(
            u,
            BridgeUpdate::DaemonEventApplied {
                machine: m,
                seq,
                event: DaemonEvent::TabUpserted { tab },
            } if m == &machine && *seq == SeqNo::new(2) && tab.tab_id == tab1.tab_id
        )
    })
    .await?;

    // 2. AttachTerminalTab -> receive both 0x02 TerminalOutput chunks (72 KiB total).
    let attached = handle
        .call(&machine, RequestOp::AttachTerminalTab {
            tab_id: tab1.tab_id,
        })
        .await?;
    assert_eq!(attached, ResponseBody::TerminalAttached { ring_offset: 0 });

    let mut received_bytes = 0_usize;
    while received_bytes < 72 * 1_024 {
        let update = recv_update_until(
            &mut updates,
            Duration::from_secs(3),
            |u| matches!(u, BridgeUpdate::TerminalOutput { machine: m, .. } if m == &machine),
        )
        .await?;
        if let BridgeUpdate::TerminalOutput {
            tab_id,
            stream_offset,
            data,
            gap_detected,
            ..
        } = update
        {
            assert_eq!(tab_id, tab1.tab_id);
            assert_eq!(stream_offset, received_bytes as u64);
            assert!(!gap_detected);
            received_bytes += data.len();
        }
    }

    // 3. Send 0x03 TerminalInput and verify peer receives it verbatim.
    handle
        .send_terminal_input(&machine, tab1.tab_id, b"pwd\n".to_vec())
        .await?;
    let (seen_tab, seen_input) =
        tokio::time::timeout(Duration::from_secs(3), input_seen_rx).await??;
    assert_eq!(seen_tab, tab1.tab_id);
    assert_eq!(seen_input, b"pwd\n");

    // 4. Below-threshold consumption emits no 0x04; crossing 64 KiB emits 0x04 TerminalAck.
    let acked_early = handle
        .record_terminal_consumed(
            &machine,
            tab1.tab_id,
            TERMINAL_ACK_THRESHOLD_BYTES - 1,
            false,
        )
        .await?;
    assert!(!acked_early);

    let acked_threshold = handle
        .record_terminal_consumed(&machine, tab1.tab_id, 72 * 1_024, false)
        .await?;
    assert!(acked_threshold);

    let (ack_tab, ack_offset) = tokio::time::timeout(Duration::from_secs(3), ack_seen_rx).await??;
    assert_eq!(ack_tab, tab1.tab_id);
    assert_eq!(ack_offset, 72 * 1_024);

    // 5. Verify TabRemoved at seq = 3, then sequence-gap ResyncRequested -> SnapshotResynced at seq = 10.
    let _ = recv_update_until(&mut updates, Duration::from_secs(3), |u| {
        matches!(
            u,
            BridgeUpdate::DaemonEventApplied {
                machine: m,
                seq,
                event: DaemonEvent::TabRemoved { tab_id },
            } if m == &machine && *seq == SeqNo::new(3) && *tab_id == tab1.tab_id
        )
    })
    .await?;

    let _ = recv_update_until(&mut updates, Duration::from_secs(3), |u| {
        matches!(
            u,
            BridgeUpdate::ResyncRequested {
                machine: m,
                expected_seq: Some(exp),
                received_seq,
                ..
            } if m == &machine && *exp == SeqNo::new(4) && *received_seq == SeqNo::new(10)
        )
    })
    .await?;

    let resynced = recv_update_until(&mut updates, Duration::from_secs(3), |u| {
        matches!(
            u,
            BridgeUpdate::SnapshotResynced { machine: m, seq, .. }
                if m == &machine && *seq == SeqNo::new(10)
        )
    })
    .await?;
    if let BridgeUpdate::SnapshotResynced { snapshot, .. } = resynced {
        assert_eq!(snapshot.workspaces.len(), 2);
        assert!(snapshot.tabs.is_empty());
    }

    let view = handle.snapshot_view().await?;
    let snap = view
        .machine_snapshot(&machine)
        .ok_or("machine must stay online after resync")?;
    assert_eq!(snap.seq(), SeqNo::new(10));
    assert_eq!(snap.snapshot().workspaces.len(), 2);

    handle.shutdown().await;
    peer_task
        .await?
        .map_err(|err| format!("mock TCP peer error: {err}"))?;
    Ok(())
}

#[tokio::test]
async fn exponential_backoff_reconnect_after_live_daemon_restart()
-> Result<(), Box<dyn core::error::Error>> {
    let root = TempDirGuard::new("restart")?;
    let home = root.path().join("h");
    fs::create_dir_all(&home)?;
    let paths = AtcdPaths::from_roots(home, root.path().join("c"), root.path().join("s"));
    let cfg = AtcdConfig {
        machine_name: MachineName::try_new("restart-host")?,
        listen: ListenConfig {
            unix_socket: true,
            tcp: None,
        },
        harnesses: HarnessesConfig::default(),
    };

    let daemon1 = RunningDaemon::spawn(paths.clone(), cfg.clone(), ServeOptions {
        boot_id_override: Some(BootId::try_new("boot-gen-1")?),
        ..ServeOptions::default()
    })?;
    let sock_path = daemon1
        .unix_socket_path
        .clone()
        .ok_or("daemon1 missing unix socket")?;

    let machine = MachineName::try_new("restartable")?;
    let machines = vec![MachineConfig {
        name: machine.clone(),
        endpoint: MachineEndpoint::parse(&format!("unix://{}", sock_path.display()))?,
    }];
    let (handle, mut updates) = spawn_bridge_worker(&machines, BridgeWorkerConfig::default())?;

    let _ = recv_update_until(&mut updates, Duration::from_secs(5), |u| {
        matches!(
            u,
            BridgeUpdate::BecameOnline {
                machine: m,
                reboot_detected: false,
                ..
            } if m == &machine
        )
    })
    .await?;

    // Create workspace W1 before daemon shuts down.
    let ws1 = match handle
        .call(&machine, RequestOp::CreateWorkspace {
            sub_path: HomeSubPath::try_new("persisted-ws")?,
        })
        .await?
    {
        ResponseBody::Workspace(ws) => ws,
        other => return Err(format!("expected Workspace, got {other:?}").into()),
    };

    // Shut down daemon 1 cleanly -> expect WentOffline { attempt: 1 }.
    // Record `shutdown_started` before awaiting shutdown so timing holds even if EOF arrives
    // slightly before `daemon1.shutdown()` returns on a loaded runner.
    let shutdown_started = Instant::now();
    daemon1.shutdown().await?;
    let offline1 = recv_update_until(&mut updates, Duration::from_secs(3), |u| {
        matches!(
            u,
            BridgeUpdate::WentOffline { machine: m, attempt: 1, .. } if m == &machine
        )
    })
    .await?;
    let retry1 = match offline1 {
        BridgeUpdate::WentOffline { next_retry_at, .. } => next_retry_at,
        _ => unreachable!(),
    };

    // Keep daemon stopped past attempt 1's 500 ms backoff -> expect attempt: 2 with ~1000 ms backoff.
    let offline2 = recv_update_until(&mut updates, Duration::from_secs(3), |u| {
        matches!(
            u,
            BridgeUpdate::WentOffline { machine: m, attempt: 2, .. } if m == &machine
        )
    })
    .await?;
    let retry2 = match offline2 {
        BridgeUpdate::WentOffline { next_retry_at, .. } => next_retry_at,
        _ => unreachable!(),
    };
    assert!(
        retry2 > retry1 + Duration::from_millis(800),
        "expected exponential backoff growth between attempt 1 and attempt 2"
    );
    assert!(
        shutdown_started.elapsed() >= Duration::from_millis(400),
        "attempt 2 must wait for attempt 1's 500 ms backoff instead of busy-spinning"
    );

    // Restart daemon on the SAME Unix socket & state dir with a new BootId.
    let daemon2 = RunningDaemon::spawn(paths, cfg, ServeOptions {
        boot_id_override: Some(BootId::try_new("boot-gen-2")?),
        ..ServeOptions::default()
    })?;

    // Worker should reconnect automatically after attempt 2's 1 s backoff, detect reboot,
    // and restore workspace W1 in the live snapshot.
    let reconnected = recv_update_until(&mut updates, Duration::from_secs(5), |u| {
        matches!(
            u,
            BridgeUpdate::BecameOnline { machine: m, .. } if m == &machine
        )
    })
    .await?;
    match reconnected {
        BridgeUpdate::BecameOnline {
            hello,
            snapshot,
            reboot_detected,
            ..
        } => {
            assert!(
                reboot_detected,
                "new BootId must set reboot_detected = true"
            );
            assert_eq!(hello.boot_id.as_str(), "boot-gen-2");
            assert_eq!(snapshot.workspaces.len(), 1);
            assert_eq!(snapshot.workspaces[0].workspace_id, ws1.workspace_id);
            assert_eq!(snapshot.workspaces[0].sub_path.as_str(), "persisted-ws");
        },
        _ => unreachable!(),
    }

    let view = handle.snapshot_view().await?;
    assert!(view.is_machine_online(&machine));
    assert_eq!(
        view.machine_snapshot(&machine)
            .ok_or("online machine must have snapshot")?
            .snapshot()
            .workspaces
            .len(),
        1
    );

    handle.shutdown().await;
    daemon2.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn offline_endpoint_resilience_and_prompt_clean_shutdown()
-> Result<(), Box<dyn core::error::Error>> {
    let root = TempDirGuard::new("offline")?;
    let home = root.path().join("h");
    fs::create_dir_all(&home)?;

    let daemon = RunningDaemon::spawn(
        AtcdPaths::from_roots(home, root.path().join("c"), root.path().join("s")),
        AtcdConfig {
            machine_name: MachineName::try_new("healthy-daemon")?,
            listen: ListenConfig {
                unix_socket: true,
                tcp: None,
            },
            harnesses: HarnessesConfig::default(),
        },
        ServeOptions {
            boot_id_override: Some(BootId::try_new("boot-healthy")?),
            ..ServeOptions::default()
        },
    )?;
    let online_sock = daemon
        .unix_socket_path
        .as_ref()
        .ok_or("daemon missing unix socket")?;

    // Reserve and immediately release an ephemeral loopback TCP port so connection fails fast.
    let closed_listener = TcpListener::bind("127.0.0.1:0").await?;
    let closed_port_addr = closed_listener.local_addr()?;
    drop(closed_listener);

    let missing_sock = root.path().join("does-not-exist.sock");
    let machine_a = MachineName::try_new("online-a")?;
    let machine_b = MachineName::try_new("missing-unix-b")?;
    let machine_c = MachineName::try_new("closed-tcp-c")?;

    let machines = vec![
        MachineConfig {
            name: machine_a.clone(),
            endpoint: MachineEndpoint::parse(&format!("unix://{}", online_sock.display()))?,
        },
        MachineConfig {
            name: machine_b.clone(),
            endpoint: MachineEndpoint::parse(&format!("unix://{}", missing_sock.display()))?,
        },
        MachineConfig {
            name: machine_c.clone(),
            endpoint: MachineEndpoint::parse(&format!("tcp://{closed_port_addr}"))?,
        },
    ];

    let (handle, mut updates) = spawn_bridge_worker(&machines, BridgeWorkerConfig {
        dial_timeout: Duration::from_secs(2),
        ..BridgeWorkerConfig::default()
    })?;

    let mut a_online = false;
    let mut b_offline = false;
    let mut c_offline = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !(a_online && b_offline && c_offline) {
        let update = tokio::time::timeout_at(deadline, updates.recv())
            .await?
            .ok_or("update channel closed unexpectedly")?;
        match update {
            BridgeUpdate::BecameOnline { machine, .. } if machine == machine_a => {
                a_online = true;
            },
            BridgeUpdate::WentOffline {
                machine,
                attempt: 1,
                ..
            } if machine == machine_b => {
                b_offline = true;
            },
            BridgeUpdate::WentOffline {
                machine,
                attempt: 1,
                ..
            } if machine == machine_c => {
                c_offline = true;
            },
            _ => {},
        }
    }

    // Verify workspace-creation gating across online and offline machines.
    let view = handle.snapshot_view().await?;
    assert!(view.can_create_workspace(&machine_a));
    assert!(!view.can_create_workspace(&machine_b));
    assert!(!view.can_create_workspace(&machine_c));

    // Machine A serves RPCs cleanly while B and C remain offline.
    let ws = match handle
        .call(&machine_a, RequestOp::CreateWorkspace {
            sub_path: HomeSubPath::try_new("resilient-ws")?,
        })
        .await?
    {
        ResponseBody::Workspace(ws) => ws,
        other => return Err(format!("expected Workspace, got {other:?}").into()),
    };
    assert_eq!(ws.sub_path.as_str(), "resilient-ws");

    let harnesses = handle.call(&machine_a, RequestOp::ListHarnesses).await?;
    assert!(matches!(harnesses, ResponseBody::Harnesses { .. }));

    // Calling offline Machine B fails immediately with MachineNotOnline.
    let offline_err = handle
        .call(&machine_b, RequestOp::ListHarnesses)
        .await
        .unwrap_err();
    assert_eq!(
        offline_err,
        BridgeCallError::Bridge(BridgeError::MachineNotOnline {
            machine: machine_b.clone(),
        })
    );

    // Shutdown must complete promptly (< 2s) with zero hung tasks or panics.
    let shutdown_started = Instant::now();
    tokio::time::timeout(Duration::from_secs(2), handle.shutdown()).await?;
    assert!(
        shutdown_started.elapsed() < Duration::from_secs(2),
        "shutdown took too long: {:?}",
        shutdown_started.elapsed()
    );

    daemon.shutdown().await?;
    Ok(())
}
