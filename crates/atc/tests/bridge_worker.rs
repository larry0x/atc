use {
    atc::{
        bridge::{
            BridgeCallError, BridgeError, BridgeUpdate, BridgeWorkerConfig,
            TERMINAL_ACK_THRESHOLD_BYTES, spawn_bridge_worker,
        },
        config::{MachineConfig, MachineEndpoint},
    },
    atc_protocol::{
        BootId, ClientControl, ClientFrame, DaemonEvent, DaemonSnapshot, FrameDecoder, HomeSubPath,
        MachineName, PROTOCOL_VERSION, RelFilePath, RequestOp, ResponseBody, RpcErrorCode, SeqNo,
        ServerControl, ServerFrame, SpacesSortOrder, TabDetails, TabId, TabRecord, UtcTimestamp,
        WorkspaceId, WorkspaceRecord,
    },
    atcd::{
        config::{AtcdConfig, HarnessesConfig, ListenConfig, TcpListenTarget},
        paths::AtcdPaths,
        serve::{DaemonServer, ServeOptions},
        store::{HolderPid, StateStore},
        terminal::{
            holder::{DEFAULT_SHUTDOWN_GRACE_TIMEOUT, HolderShellCommand},
            tab::terminate_holder_and_cleanup,
        },
    },
    core::time::Duration,
    std::{
        collections::BTreeSet,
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
        task::JoinHandle,
    },
};

const TEST_TIMEOUT: Duration = Duration::from_secs(10);

static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

/// RAII short temporary root under `/tmp/atc-bw-...` so macOS's `103`-byte Unix socket
/// `sun_path` ceiling is never exceeded for `atcd.sock` or `holders/<tab_id>.sock`.
struct TempRoot {
    path: PathBuf,
}

impl TempRoot {
    fn new(tag: &str) -> Result<Self, Box<dyn core::error::Error>> {
        let id = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = PathBuf::from(format!("/tmp/atc-bw-{tag}-{}-{id}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path)?;
        Ok(Self { path })
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempRoot {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

/// Locates an already-compiled `atcd` binary without invoking nested `cargo build`.
fn find_compiled_atcd_binary() -> Option<PathBuf> {
    if let Some(env_path) = option_env!("CARGO_BIN_EXE_atcd") {
        let path = PathBuf::from(env_path);
        if path.is_file() {
            return Some(path);
        }
    }

    let exe = std::env::current_exe().ok()?;
    exe.ancestors()
        .skip(1)
        .take(6)
        .map(|dir| dir.join("atcd"))
        .find(|candidate| candidate.is_file())
}

/// RAII guard that terminates and cleans up any live `atcd pty-holder` tabs if a test returns
/// early or panics before `CloseTerminalTab` succeeds (because daemon shutdown preserves holders).
struct TerminalHolderGuard {
    paths: AtcdPaths,
    tracked: Vec<(TabId, Option<HolderPid>)>,
}

impl TerminalHolderGuard {
    fn new(paths: AtcdPaths) -> Self {
        Self {
            paths,
            tracked: Vec::new(),
        }
    }

    fn track(&mut self, tab_id: TabId) {
        let holder_pid = StateStore::open(&self.paths.state_db_path)
            .ok()
            .and_then(|store| store.get_tab(tab_id).ok().flatten())
            .and_then(|tab| tab.holder_pid);
        self.tracked.push((tab_id, holder_pid));
    }

    fn disarm(&mut self, tab_id: TabId) {
        self.tracked.retain(|(id, _)| *id != tab_id);
    }
}

impl Drop for TerminalHolderGuard {
    fn drop(&mut self) {
        if self.tracked.is_empty() {
            return;
        }
        let paths = self.paths.clone();
        let tracked = core::mem::take(&mut self.tracked);
        let cleanup_thread = std::thread::spawn(move || {
            let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                return;
            };
            rt.block_on(async move {
                for (tab_id, cached_pid) in tracked {
                    let holder_pid = cached_pid.or_else(|| {
                        StateStore::open(&paths.state_db_path)
                            .ok()
                            .and_then(|store| store.get_tab(tab_id).ok().flatten())
                            .and_then(|tab| tab.holder_pid)
                    });
                    terminate_holder_and_cleanup(
                        tab_id,
                        paths.holder_socket_path(tab_id),
                        paths.tab_scrollback_dir(tab_id),
                        holder_pid,
                        None,
                        None,
                        None,
                        DEFAULT_SHUTDOWN_GRACE_TIMEOUT,
                    )
                    .await;
                }
            });
        });
        let _ = cleanup_thread.join();
    }
}

struct LiveDaemon {
    unix_socket: Option<PathBuf>,
    tcp_addr: Option<std::net::SocketAddr>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<Result<(), atcd::error::DaemonError>>>,
}

impl LiveDaemon {
    fn start(
        paths: AtcdPaths,
        config: AtcdConfig,
        options: ServeOptions,
    ) -> Result<Self, Box<dyn core::error::Error>> {
        let server = DaemonServer::bind(paths, config, options)?;
        let unix_socket = server.bound_unix_socket_path().map(Path::to_path_buf);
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
            unix_socket,
            tcp_addr,
            shutdown_tx: Some(shutdown_tx),
            task: Some(task),
        })
    }

    async fn shutdown(mut self) -> Result<(), Box<dyn core::error::Error>> {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.task.take() {
            tokio::time::timeout(TEST_TIMEOUT, task).await???;
        }
        Ok(())
    }
}

impl Drop for LiveDaemon {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

fn build_paths(root: &Path, sub: &str) -> Result<AtcdPaths, Box<dyn core::error::Error>> {
    let base = root.join(sub);
    let home = base.join("h");
    let cfg = base.join("c");
    let state = base.join("s");
    fs::create_dir_all(&home)?;
    Ok(AtcdPaths::from_roots(home, cfg, state))
}

fn unix_machine(name: &str, sock: &Path) -> Result<MachineConfig, Box<dyn core::error::Error>> {
    let utf8 = sock.to_str().ok_or("non-utf8 socket path")?;
    Ok(MachineConfig {
        name: MachineName::try_new(name)?,
        endpoint: MachineEndpoint::parse(&format!("unix://{utf8}"))?,
    })
}

fn tcp_machine(
    name: &str,
    addr: std::net::SocketAddr,
) -> Result<MachineConfig, Box<dyn core::error::Error>> {
    Ok(MachineConfig {
        name: MachineName::try_new(name)?,
        endpoint: MachineEndpoint::parse(&format!("tcp://{addr}"))?,
    })
}

async fn recv_next_client_frame(
    stream: &mut tokio::net::TcpStream,
    decoder: &mut FrameDecoder,
    scratch: &mut [u8],
) -> Result<ClientFrame, String> {
    loop {
        if let Some(frame) = decoder.decode_client_frame().map_err(|e| e.to_string())? {
            return Ok(frame);
        }
        let n = stream.read(scratch).await.map_err(|e| e.to_string())?;
        if n == 0 {
            return Err("client closed prematurely".to_owned());
        }
        decoder.extend_from_slice(&scratch[..n]);
    }
}

async fn wait_for_update<F>(
    rx: &mut mpsc::Receiver<BridgeUpdate>,
    mut predicate: F,
) -> Result<BridgeUpdate, Box<dyn core::error::Error>>
where
    F: FnMut(&BridgeUpdate) -> bool,
{
    let deadline = tokio::time::Instant::now() + TEST_TIMEOUT;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err("timed out waiting for matching BridgeUpdate".into());
        }
        let update = tokio::time::timeout(remaining, rx.recv())
            .await?
            .ok_or("updates channel closed before matching BridgeUpdate")?;
        if predicate(&update) {
            return Ok(update);
        }
    }
}

#[tokio::test]
async fn multi_machine_concurrent_unix_and_tcp_handshake_and_rpcs()
-> Result<(), Box<dyn core::error::Error>> {
    let root = TempRoot::new("mm")?;

    let paths_unix = build_paths(root.path(), "u")?;
    let daemon_unix = LiveDaemon::start(
        paths_unix,
        AtcdConfig {
            machine_name: MachineName::try_new("daemon-internal-alpha")?,
            listen: ListenConfig {
                unix_socket: true,
                tcp: None,
            },
            harnesses: HarnessesConfig::default(),
        },
        ServeOptions {
            boot_id_override: Some(BootId::try_new("boot-unix-1")?),
            ..ServeOptions::default()
        },
    )?;

    let paths_tcp = build_paths(root.path(), "t")?;
    let daemon_tcp = LiveDaemon::start(
        paths_tcp,
        AtcdConfig {
            machine_name: MachineName::try_new("daemon-internal-beta")?,
            listen: ListenConfig {
                unix_socket: false,
                tcp: Some(TcpListenTarget::Addresses {
                    addrs: vec![IpAddr::V4(Ipv4Addr::LOCALHOST)],
                    port: 0,
                }),
            },
            harnesses: HarnessesConfig::default(),
        },
        ServeOptions {
            boot_id_override: Some(BootId::try_new("boot-tcp-1")?),
            ..ServeOptions::default()
        },
    )?;

    let client_alpha = MachineName::try_new("client-alpha")?;
    let client_beta = MachineName::try_new("client-beta")?;
    let machines = vec![
        unix_machine(
            "client-alpha",
            daemon_unix
                .unix_socket
                .as_deref()
                .ok_or("missing unix socket")?,
        )?,
        tcp_machine(
            "client-beta",
            daemon_tcp.tcp_addr.ok_or("missing tcp addr")?,
        )?,
    ];

    let (handle, mut channels) = spawn_bridge_worker(&machines, BridgeWorkerConfig::default())?;

    let mut online = BTreeSet::new();
    while online.len() < 2 {
        let update = wait_for_update(&mut channels.updates, |u| {
            matches!(u, BridgeUpdate::BecameOnline { .. })
        })
        .await?;
        if let BridgeUpdate::BecameOnline { machine, hello, .. } = update {
            if machine == client_alpha {
                assert_eq!(hello.server_machine_name.as_str(), "daemon-internal-alpha");
            } else {
                assert_eq!(hello.server_machine_name.as_str(), "daemon-internal-beta");
            }
            online.insert(machine);
        }
    }

    // Issue concurrent CreateWorkspace RPCs across both Unix and TCP daemons.
    let (res_a1, res_b1, res_a2, res_b2) = tokio::join!(
        handle.call(&client_alpha, RequestOp::CreateWorkspace {
            sub_path: HomeSubPath::try_new("shared")?,
        }),
        handle.call(&client_beta, RequestOp::CreateWorkspace {
            sub_path: HomeSubPath::try_new("shared")?,
        }),
        handle.call(&client_alpha, RequestOp::CreateWorkspace {
            sub_path: HomeSubPath::try_new("alpha-only")?,
        }),
        handle.call(&client_beta, RequestOp::CreateWorkspace {
            sub_path: HomeSubPath::try_new("beta-only")?,
        }),
    );
    assert!(matches!(res_a1?, ResponseBody::Workspace(_)));
    assert!(matches!(res_b1?, ResponseBody::Workspace(_)));
    assert!(matches!(res_a2?, ResponseBody::Workspace(_)));
    assert!(matches!(res_b2?, ResponseBody::Workspace(_)));

    // Wait until all 4 WorkspaceUpserted events are applied to the replicas.
    let mut upserted = 0_usize;
    while upserted < 4 {
        let _ = wait_for_update(&mut channels.updates, |u| {
            matches!(u, BridgeUpdate::DaemonEventApplied {
                event: DaemonEvent::WorkspaceUpserted { .. },
                ..
            })
        })
        .await?;
        upserted += 1;
    }

    let view = handle.snapshot_view().await?;
    let sorted = view.sorted_workspaces(SpacesSortOrder::Alphabetical);
    let pairs: Vec<(&str, &str)> = sorted
        .iter()
        .map(|item| (item.workspace.sub_path.as_str(), item.machine_name.as_str()))
        .collect();
    assert_eq!(pairs, vec![
        ("alpha-only", "client-alpha"),
        ("beta-only", "client-beta"),
        ("shared", "client-alpha"),
        ("shared", "client-beta"),
    ]);

    // Structured RpcError propagation (duplicate open workspace).
    let dup_err = handle
        .call(&client_alpha, RequestOp::CreateWorkspace {
            sub_path: HomeSubPath::try_new("shared")?,
        })
        .await;
    match dup_err {
        Err(BridgeCallError::Rpc(rpc_err)) => {
            assert_eq!(rpc_err.code, RpcErrorCode::WorkspaceAlreadyOpen);
        },
        other => {
            return Err(format!("expected WorkspaceAlreadyOpen RpcError, got {other:?}").into());
        },
    }

    // Reserved GetSnapshot caller rejection.
    let reserved_err = handle.call(&client_beta, RequestOp::GetSnapshot).await;
    assert_eq!(
        reserved_err,
        Err(BridgeCallError::Bridge(
            BridgeError::ReservedInternalOperation
        ))
    );

    handle.shutdown().await;
    daemon_unix.shutdown().await?;
    daemon_tcp.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn live_daemon_event_streaming_and_workspace_watcher_updates()
-> Result<(), Box<dyn core::error::Error>> {
    let root = TempRoot::new("live")?;
    let paths = build_paths(root.path(), "d")?;
    let home_dir = paths.home_dir.clone();
    let compiled_atcd = find_compiled_atcd_binary();
    // Declared after `root` and before `daemon` so drop order is `daemon` -> `holder_guard` -> `root`.
    let mut holder_guard = TerminalHolderGuard::new(paths.clone());

    let daemon = LiveDaemon::start(
        paths,
        AtcdConfig {
            machine_name: MachineName::try_new("live-box")?,
            listen: ListenConfig {
                unix_socket: true,
                tcp: None,
            },
            harnesses: HarnessesConfig::default(),
        },
        ServeOptions {
            boot_id_override: Some(BootId::try_new("boot-live-1")?),
            atcd_executable_override: compiled_atcd.clone(),
            terminal_shell_override: Some(HolderShellCommand::Custom {
                program: PathBuf::from("/bin/sh"),
                args: Vec::new(),
                attach_ctty: true,
            }),
            ..ServeOptions::default()
        },
    )?;

    let machine = MachineName::try_new("local")?;
    let (handle, mut channels) = spawn_bridge_worker(
        &[unix_machine(
            "local",
            daemon.unix_socket.as_deref().ok_or("missing unix sock")?,
        )?],
        BridgeWorkerConfig::default(),
    )?;

    let _ = wait_for_update(&mut channels.updates, |u| {
        matches!(u, BridgeUpdate::BecameOnline { .. })
    })
    .await?;

    // 1. CreateWorkspace -> WorkspaceUpserted.
    let ResponseBody::Workspace(ws) = handle
        .call(&machine, RequestOp::CreateWorkspace {
            sub_path: HomeSubPath::try_new("demo")?,
        })
        .await?
    else {
        return Err("expected Workspace response".into());
    };
    let _ = wait_for_update(&mut channels.updates, |u| {
        matches!(
            u,
            BridgeUpdate::DaemonEventApplied {
                event: DaemonEvent::WorkspaceUpserted { workspace },
                ..
            } if workspace.workspace_id == ws.workspace_id
        )
    })
    .await?;

    // 2. Real `notify` filesystem watcher -> WorkspaceFilesChanged.
    let watched_file = home_dir.join("demo").join("hello.txt");
    fs::write(&watched_file, "live watcher check\n")?;
    let expected_rel = RelFilePath::try_new("hello.txt")?;
    let _ = wait_for_update(&mut channels.updates, |u| {
        matches!(
            u,
            BridgeUpdate::DaemonEventApplied {
                event: DaemonEvent::WorkspaceFilesChanged {
                    workspace_id,
                    changed_paths,
                    ..
                },
                ..
            } if *workspace_id == ws.workspace_id && changed_paths.contains(&expected_rel)
        )
    })
    .await?;

    // 3. Live compiled-`atcd` PTY CreateTerminalTab + shell command execution + CloseTerminalTab
    //    (runs whenever the workspace `atcd` binary is present, including `cargo test` / `just ci`).
    if compiled_atcd.is_some() {
        let ResponseBody::Tab(tab) = handle
            .call(&machine, RequestOp::CreateTerminalTab {
                workspace_id: ws.workspace_id,
                cols: 80,
                rows: 24,
                pixel_w: 0,
                pixel_h: 0,
            })
            .await?
        else {
            return Err("expected Tab response".into());
        };
        holder_guard.track(tab.tab_id);
        let attachment_gen = handle
            .snapshot_view()
            .await?
            .terminal_attachment_generation(&machine, tab.tab_id)
            .ok_or("expected terminal attachment generation after CreateTerminalTab")?;
        let _ = wait_for_update(&mut channels.updates, |u| {
            matches!(
                u,
                BridgeUpdate::DaemonEventApplied {
                    event: DaemonEvent::TabUpserted { tab: rec },
                    ..
                } if rec.tab_id == tab.tab_id
            )
        })
        .await?;

        handle
            .send_terminal_input(
                &machine,
                tab.tab_id,
                b"printf 'ATC_LIVE_%s_OK\\n' TERM\n".to_vec(),
            )
            .await?;

        let mut pty_output = Vec::new();
        let pty_deadline = tokio::time::Instant::now() + TEST_TIMEOUT;
        let marker = b"ATC_LIVE_TERM_OK";
        while !pty_output.windows(marker.len()).any(|win| win == marker) {
            let remaining = pty_deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(format!(
                    "timed out waiting for live PTY output marker; captured: {:?}",
                    String::from_utf8_lossy(&pty_output)
                )
                .into());
            }
            let chunk = tokio::time::timeout(remaining, channels.terminal_output.recv())
                .await?
                .ok_or("terminal_output closed unexpectedly")?;
            if chunk.tab_id == tab.tab_id {
                assert_eq!(chunk.attachment_generation, attachment_gen);
                pty_output.extend_from_slice(&chunk.data);
            }
        }

        assert!(
            handle
                .record_terminal_consumed(
                    &machine,
                    tab.tab_id,
                    attachment_gen,
                    pty_output.len() as u64,
                    true,
                )
                .await?
        );

        let close_tab_resp = handle
            .call(&machine, RequestOp::CloseTerminalTab { tab_id: tab.tab_id })
            .await?;
        assert_eq!(close_tab_resp, ResponseBody::Ack);
        holder_guard.disarm(tab.tab_id);
        let _ = wait_for_update(&mut channels.updates, |u| {
            matches!(
                u,
                BridgeUpdate::DaemonEventApplied {
                    event: DaemonEvent::TabRemoved { tab_id },
                    ..
                } if *tab_id == tab.tab_id
            )
        })
        .await?;
    }

    // 4. CloseWorkspace -> WorkspaceRemoved.
    let close_ws_resp = handle
        .call(&machine, RequestOp::CloseWorkspace {
            workspace_id: ws.workspace_id,
        })
        .await?;
    assert_eq!(close_ws_resp, ResponseBody::Ack);
    let _ = wait_for_update(&mut channels.updates, |u| {
        matches!(
            u,
            BridgeUpdate::DaemonEventApplied {
                event: DaemonEvent::WorkspaceRemoved { workspace_id },
                ..
            } if *workspace_id == ws.workspace_id
        )
    })
    .await?;

    handle.shutdown().await;
    daemon.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn tcp_peer_terminal_frames_tab_events_and_sequence_gap_resync()
-> Result<(), Box<dyn core::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;

    let ws_id = WorkspaceId::from_bytes([0x10; 16]);
    let ws2_id = WorkspaceId::from_bytes([0x20; 16]);
    let tab_id = TabId::from_bytes([0x30; 16]);
    let stamp = UtcTimestamp::from_unix_millis(1_798_600_000_000)?;
    let ws1 = WorkspaceRecord {
        workspace_id: ws_id,
        sub_path: HomeSubPath::try_new("repo-one")?,
        git_summary: None,
        created_at_utc: stamp.clone(),
        updated_at_utc: stamp.clone(),
    };
    let ws2 = WorkspaceRecord {
        workspace_id: ws2_id,
        sub_path: HomeSubPath::try_new("repo-two")?,
        git_summary: None,
        created_at_utc: stamp.clone(),
        updated_at_utc: stamp.clone(),
    };
    let tab_record = TabRecord {
        tab_id,
        workspace_id: ws_id,
        title: "shell".to_owned(),
        details: TabDetails::Terminal,
        created_at_utc: stamp.clone(),
        updated_at_utc: stamp,
    };

    let (input_seen_tx, input_seen_rx) = oneshot::channel();
    let (ack_seen_tx, ack_seen_rx) = oneshot::channel();
    let (trigger_close_and_gap_tx, trigger_close_and_gap_rx) = oneshot::channel::<()>();

    let ws1_peer = ws1.clone();
    let ws2_peer = ws2.clone();
    let tab_peer = tab_record.clone();
    let peer_task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.map_err(|e| e.to_string())?;
        stream.set_nodelay(true).map_err(|e| e.to_string())?;
        let mut decoder = FrameDecoder::new();
        let mut scratch = vec![0_u8; 16_384];

        // Hello + initial GetSnapshot (seq 1).
        let _ = recv_next_client_frame(&mut stream, &mut decoder, &mut scratch).await?;
        let hello = ServerFrame::Control(ServerControl::Hello {
            protocol_version: PROTOCOL_VERSION,
            machine_name: MachineName::try_new("tcp-peer").map_err(|e| e.to_string())?,
            boot_id: BootId::try_new("boot-tcp-peer").map_err(|e| e.to_string())?,
        })
        .encode_to_vec()
        .map_err(|e| e.to_string())?;
        stream.write_all(&hello).await.map_err(|e| e.to_string())?;

        let ClientFrame::Control(ClientControl::Request {
            id: snap1_id,
            op: RequestOp::GetSnapshot,
        }) = recv_next_client_frame(&mut stream, &mut decoder, &mut scratch).await?
        else {
            return Err("expected initial GetSnapshot".to_owned());
        };
        let initial_snap = DaemonSnapshot {
            configured_harnesses: Vec::new(),
            workspaces: vec![ws1_peer.clone()],
            tabs: Vec::new(),
        };
        let snap_resp = ServerFrame::Control(ServerControl::Response {
            id: snap1_id,
            result: Ok(ResponseBody::Snapshot {
                seq: SeqNo::new(1),
                snapshot: initial_snap,
            }),
        })
        .encode_to_vec()
        .map_err(|e| e.to_string())?;
        stream
            .write_all(&snap_resp)
            .await
            .map_err(|e| e.to_string())?;

        // Seq 2: TabUpserted.
        let tab_evt = ServerFrame::Control(ServerControl::Event {
            seq: SeqNo::new(2),
            event: DaemonEvent::TabUpserted {
                tab: tab_peer.clone(),
            },
        })
        .encode_to_vec()
        .map_err(|e| e.to_string())?;
        stream
            .write_all(&tab_evt)
            .await
            .map_err(|e| e.to_string())?;

        // Handle AttachTerminalTab and send 64 KiB of 0x02 terminal output in two 32-KiB chunks.
        let ClientFrame::Control(ClientControl::Request {
            id: attach_id,
            op: RequestOp::AttachTerminalTab { tab_id: req_tab },
        }) = recv_next_client_frame(&mut stream, &mut decoder, &mut scratch).await?
        else {
            return Err("expected AttachTerminalTab".to_owned());
        };
        if req_tab != tab_id {
            return Err("unexpected attach tab_id".to_owned());
        }
        let attach_resp = ServerFrame::Control(ServerControl::Response {
            id: attach_id,
            result: Ok(ResponseBody::TerminalAttached { ring_offset: 0 }),
        })
        .encode_to_vec()
        .map_err(|e| e.to_string())?;
        stream
            .write_all(&attach_resp)
            .await
            .map_err(|e| e.to_string())?;

        let half = (TERMINAL_ACK_THRESHOLD_BYTES / 2) as usize;
        for part in 0_u64..2 {
            let chunk = ServerFrame::TerminalOutput {
                tab_id,
                stream_offset: part * (half as u64),
                data: vec![
                    if part == 0 {
                        b'A'
                    } else {
                        b'B'
                    };
                    half
                ],
            }
            .encode_to_vec()
            .map_err(|e| e.to_string())?;
            stream.write_all(&chunk).await.map_err(|e| e.to_string())?;
        }

        // Expect 0x03 TerminalInput and thresholded 0x04 TerminalAck (in either order).
        let mut input_tx = Some(input_seen_tx);
        let mut ack_tx = Some(ack_seen_tx);
        while input_tx.is_some() || ack_tx.is_some() {
            match recv_next_client_frame(&mut stream, &mut decoder, &mut scratch).await? {
                ClientFrame::TerminalInput { tab_id: tid, data } => {
                    if let Some(tx) = input_tx.take() {
                        let _ = tx.send((tid, data));
                    }
                },
                ClientFrame::TerminalAck {
                    tab_id: tid,
                    consumed_offset,
                } => {
                    if let Some(tx) = ack_tx.take() {
                        let _ = tx.send((tid, consumed_offset));
                    }
                },
                other => return Err(format!("unexpected client frame: {other:?}")),
            }
        }

        let _ = trigger_close_and_gap_rx.await;

        // Seq 3: TabRemoved, followed by Seq 5 (skipping Seq 4) to trigger resync!
        let removed_evt = ServerFrame::Control(ServerControl::Event {
            seq: SeqNo::new(3),
            event: DaemonEvent::TabRemoved { tab_id },
        })
        .encode_to_vec()
        .map_err(|e| e.to_string())?;
        stream
            .write_all(&removed_evt)
            .await
            .map_err(|e| e.to_string())?;

        let gap_evt = ServerFrame::Control(ServerControl::Event {
            seq: SeqNo::new(5),
            event: DaemonEvent::WorkspaceUpserted {
                workspace: ws2_peer.clone(),
            },
        })
        .encode_to_vec()
        .map_err(|e| e.to_string())?;
        stream
            .write_all(&gap_evt)
            .await
            .map_err(|e| e.to_string())?;

        // Expect automatic resync GetSnapshot request and respond with seq 5 snapshot.
        let ClientFrame::Control(ClientControl::Request {
            id: resync_id,
            op: RequestOp::GetSnapshot,
        }) = recv_next_client_frame(&mut stream, &mut decoder, &mut scratch).await?
        else {
            return Err("expected resync GetSnapshot".to_owned());
        };
        let resync_snap = DaemonSnapshot {
            configured_harnesses: Vec::new(),
            workspaces: vec![ws1_peer, ws2_peer],
            tabs: Vec::new(),
        };
        let resync_resp = ServerFrame::Control(ServerControl::Response {
            id: resync_id,
            result: Ok(ResponseBody::Snapshot {
                seq: SeqNo::new(5),
                snapshot: resync_snap,
            }),
        })
        .encode_to_vec()
        .map_err(|e| e.to_string())?;
        stream
            .write_all(&resync_resp)
            .await
            .map_err(|e| e.to_string())?;

        // Hold stream open until client closes during shutdown.
        let _ = stream.read(&mut scratch).await;
        Ok::<(), String>(())
    });

    let machine = MachineName::try_new("tcp-host")?;
    let (handle, mut channels) = spawn_bridge_worker(
        &[tcp_machine("tcp-host", addr)?],
        BridgeWorkerConfig::default(),
    )?;

    let _ = wait_for_update(&mut channels.updates, |u| {
        matches!(u, BridgeUpdate::BecameOnline { .. })
    })
    .await?;
    let _ = wait_for_update(&mut channels.updates, |u| {
        matches!(
            u,
            BridgeUpdate::DaemonEventApplied {
                seq,
                event: DaemonEvent::TabUpserted { tab: rec },
                ..
            } if *seq == SeqNo::new(2) && rec.tab_id == tab_id
        )
    })
    .await?;

    let attachment = handle.attach_terminal_tab(&machine, tab_id).await?;
    assert_eq!(attachment.ring_offset, 0);

    let mut received = Vec::new();
    while (received.len() as u64) < TERMINAL_ACK_THRESHOLD_BYTES {
        let chunk = tokio::time::timeout(TEST_TIMEOUT, channels.terminal_output.recv())
            .await?
            .ok_or("terminal_output closed")?;
        assert_eq!(chunk.machine, machine);
        assert_eq!(chunk.tab_id, tab_id);
        assert_eq!(chunk.attachment_generation, attachment.generation);
        assert!(!chunk.gap_detected);
        assert_eq!(chunk.stream_offset, received.len() as u64);
        received.extend_from_slice(&chunk.data);
    }
    assert_eq!(received.len() as u64, TERMINAL_ACK_THRESHOLD_BYTES);

    // Send 0x03 input and verify thresholded 0x04 ack (< 64 KiB suppressed, >= 64 KiB emitted).
    handle
        .send_terminal_input(&machine, tab_id, b"echo hi\n".to_vec())
        .await?;
    assert!(
        !handle
            .record_terminal_consumed(
                &machine,
                tab_id,
                attachment.generation,
                TERMINAL_ACK_THRESHOLD_BYTES - 1,
                false,
            )
            .await?
    );
    assert!(
        handle
            .record_terminal_consumed(
                &machine,
                tab_id,
                attachment.generation,
                TERMINAL_ACK_THRESHOLD_BYTES,
                false,
            )
            .await?
    );

    assert_eq!(
        tokio::time::timeout(TEST_TIMEOUT, input_seen_rx).await??,
        (tab_id, b"echo hi\n".to_vec())
    );
    assert_eq!(
        tokio::time::timeout(TEST_TIMEOUT, ack_seen_rx).await??,
        (tab_id, TERMINAL_ACK_THRESHOLD_BYTES)
    );

    let _ = trigger_close_and_gap_tx.send(());

    let _ = wait_for_update(&mut channels.updates, |u| {
        matches!(
            u,
            BridgeUpdate::DaemonEventApplied {
                seq,
                event: DaemonEvent::TabRemoved { tab_id: tid },
                ..
            } if *seq == SeqNo::new(3) && *tid == tab_id
        )
    })
    .await?;

    let resync_req = wait_for_update(&mut channels.updates, |u| {
        matches!(u, BridgeUpdate::ResyncRequested { .. })
    })
    .await?;
    assert!(matches!(
        resync_req,
        BridgeUpdate::ResyncRequested {
            expected_seq: Some(exp),
            received_seq: recv,
            ..
        } if exp == SeqNo::new(4) && recv == SeqNo::new(5)
    ));

    let resynced = wait_for_update(&mut channels.updates, |u| {
        matches!(u, BridgeUpdate::SnapshotResynced { .. })
    })
    .await?;
    assert!(matches!(
        resynced,
        BridgeUpdate::SnapshotResynced { seq, ref snapshot, .. }
            if seq == SeqNo::new(5) && snapshot.workspaces.len() == 2
    ));

    let view = handle.snapshot_view().await?;
    assert_eq!(
        view.machine_snapshot(&machine)
            .ok_or("missing resynced snapshot")?
            .seq(),
        SeqNo::new(5)
    );

    handle.shutdown().await;
    tokio::time::timeout(TEST_TIMEOUT, peer_task)
        .await??
        .map_err(|e| format!("peer task failed: {e}"))?;
    Ok(())
}

#[tokio::test]
async fn exponential_backoff_reconnect_after_live_daemon_restart()
-> Result<(), Box<dyn core::error::Error>> {
    let root = TempRoot::new("reconn")?;
    let paths = build_paths(root.path(), "r")?;
    let sock_path = paths.unix_socket_path.clone();

    let make_config = || -> Result<AtcdConfig, Box<dyn core::error::Error>> {
        Ok(AtcdConfig {
            machine_name: MachineName::try_new("restarting-host")?,
            listen: ListenConfig {
                unix_socket: true,
                tcp: None,
            },
            harnesses: HarnessesConfig::default(),
        })
    };

    let daemon1 = LiveDaemon::start(paths.clone(), make_config()?, ServeOptions {
        boot_id_override: Some(BootId::try_new("boot-before-restart")?),
        ..ServeOptions::default()
    })?;

    let machine = MachineName::try_new("devbox")?;
    let (handle, mut channels) = spawn_bridge_worker(
        &[unix_machine("devbox", &sock_path)?],
        BridgeWorkerConfig::default(),
    )?;

    let initial_online = wait_for_update(&mut channels.updates, |u| {
        matches!(u, BridgeUpdate::BecameOnline { .. })
    })
    .await?;
    assert!(matches!(initial_online, BridgeUpdate::BecameOnline {
        reboot_detected: false,
        ..
    }));

    let ResponseBody::Workspace(created_ws) = handle
        .call(&machine, RequestOp::CreateWorkspace {
            sub_path: HomeSubPath::try_new("persisted-proj")?,
        })
        .await?
    else {
        return Err("expected Workspace response".into());
    };

    // Capture `shutdown_started` BEFORE shutting down `daemon1` to measure backoff accurately.
    let shutdown_started = Instant::now();
    daemon1.shutdown().await?;

    let BridgeUpdate::WentOffline {
        attempt: attempt1,
        next_retry_at: retry1,
        ..
    } = wait_for_update(&mut channels.updates, |u| {
        matches!(u, BridgeUpdate::WentOffline { attempt: 1, .. })
    })
    .await?
    else {
        return Err("expected WentOffline attempt 1".into());
    };
    assert_eq!(attempt1, 1);
    assert!(
        retry1 >= shutdown_started + Duration::from_millis(450),
        "attempt 1 retry deadline must reflect 500 ms initial backoff"
    );

    let BridgeUpdate::WentOffline {
        attempt: attempt2,
        next_retry_at: retry2,
        ..
    } = wait_for_update(&mut channels.updates, |u| {
        matches!(u, BridgeUpdate::WentOffline { attempt: 2, .. })
    })
    .await?
    else {
        return Err("expected WentOffline attempt 2".into());
    };
    assert_eq!(attempt2, 2);
    assert!(
        retry2.saturating_duration_since(retry1) >= Duration::from_millis(900),
        "attempt 2 retry deadline must grow to 1000 ms backoff"
    );

    // Restart daemon on the SAME Unix socket & state dir with a new BootId.
    let daemon2 = LiveDaemon::start(paths, make_config()?, ServeOptions {
        boot_id_override: Some(BootId::try_new("boot-after-restart")?),
        ..ServeOptions::default()
    })?;

    let reconnected = wait_for_update(&mut channels.updates, |u| {
        matches!(u, BridgeUpdate::BecameOnline { .. })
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
            assert_eq!(hello.boot_id.as_str(), "boot-after-restart");
            assert_eq!(snapshot.workspaces.len(), 1);
            assert_eq!(snapshot.workspaces[0].workspace_id, created_ws.workspace_id);
            assert_eq!(snapshot.workspaces[0].sub_path.as_str(), "persisted-proj");
        },
        other => return Err(format!("expected BecameOnline after restart, got {other:?}").into()),
    }

    handle.shutdown().await;
    daemon2.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn offline_endpoint_resilience_and_prompt_clean_shutdown()
-> Result<(), Box<dyn core::error::Error>> {
    let root = TempRoot::new("resil")?;
    let paths = build_paths(root.path(), "ok")?;
    let daemon = LiveDaemon::start(
        paths,
        AtcdConfig {
            machine_name: MachineName::try_new("healthy-daemon")?,
            listen: ListenConfig {
                unix_socket: true,
                tcp: None,
            },
            harnesses: HarnessesConfig::default(),
        },
        ServeOptions {
            boot_id_override: Some(BootId::try_new("boot-ok-1")?),
            ..ServeOptions::default()
        },
    )?;

    let missing_sock = root.path().join("never-bound.sock");
    let closed_tcp_addr = {
        let ephemeral = TcpListener::bind("127.0.0.1:0").await?;
        ephemeral.local_addr()?
    };

    let healthy = MachineName::try_new("healthy")?;
    let missing_unix = MachineName::try_new("missing-unix")?;
    let closed_tcp = MachineName::try_new("closed-tcp")?;

    let machines = vec![
        unix_machine(
            "healthy",
            daemon.unix_socket.as_deref().ok_or("missing unix sock")?,
        )?,
        unix_machine("missing-unix", &missing_sock)?,
        tcp_machine("closed-tcp", closed_tcp_addr)?,
    ];

    let (handle, mut channels) = spawn_bridge_worker(&machines, BridgeWorkerConfig::default())?;

    let mut healthy_online = false;
    let mut offline_seen = BTreeSet::new();
    while !healthy_online || offline_seen.len() < 2 {
        let update = tokio::time::timeout(TEST_TIMEOUT, channels.updates.recv())
            .await?
            .ok_or("updates closed prematurely")?;
        match update {
            BridgeUpdate::BecameOnline { machine, .. } if machine == healthy => {
                healthy_online = true;
            },
            BridgeUpdate::WentOffline { machine, .. }
                if machine == missing_unix || machine == closed_tcp =>
            {
                offline_seen.insert(machine);
            },
            _ => {},
        }
    }

    let view = handle.snapshot_view().await?;
    assert!(view.can_create_workspace(&healthy));
    assert!(!view.can_create_workspace(&missing_unix));
    assert!(!view.can_create_workspace(&closed_tcp));

    // Live RPC on healthy machine succeeds.
    let ok_resp = handle
        .call(&healthy, RequestOp::CreateWorkspace {
            sub_path: HomeSubPath::try_new("healthy-ws")?,
        })
        .await?;
    assert!(matches!(ok_resp, ResponseBody::Workspace(_)));

    // Immediate MachineNotOnline on both offline endpoints.
    assert_eq!(
        handle.call(&missing_unix, RequestOp::ListHarnesses).await,
        Err(BridgeCallError::Bridge(BridgeError::MachineNotOnline {
            machine: missing_unix.clone(),
        }))
    );
    assert_eq!(
        handle.call(&closed_tcp, RequestOp::ListHarnesses).await,
        Err(BridgeCallError::Bridge(BridgeError::MachineNotOnline {
            machine: closed_tcp.clone(),
        }))
    );

    // Prompt clean shutdown (< 2 s).
    let shutdown_start = Instant::now();
    tokio::time::timeout(Duration::from_secs(2), handle.shutdown()).await?;
    assert!(
        shutdown_start.elapsed() < Duration::from_secs(2),
        "shutdown took {:?}",
        shutdown_start.elapsed()
    );

    daemon.shutdown().await?;
    Ok(())
}
