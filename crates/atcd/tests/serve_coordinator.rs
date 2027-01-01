use {
    atc_protocol::{
        BootId, ClientControl, DaemonEvent, ExactPathStatus, FileReadResult, FrameDecoder,
        HarnessKind, HomeSubPath, MAX_EDITABLE_FILE_LEN, MAX_FRAME_PAYLOAD_LEN, MachineName,
        MatchedDirEntry, NonEditableReason, PROTOCOL_VERSION, RelFilePath, RequestId, RequestOp,
        ResponseBody, RpcErrorCode, SeqNo, SequencedSnapshot, ServerControl, ServerFrame, TabId,
        WorkspaceGitSummary, WorkspaceId, WriteFileResult, encode_client_control,
        encode_terminal_ack, encode_terminal_input,
    },
    atcd::{
        config::{AtcdConfig, HarnessesConfig, ListenConfig, TcpListenTarget},
        error::DaemonError,
        git::ops::GitEnv,
        paths::AtcdPaths,
        serve::{DaemonServer, ServeOptions},
        store::StateStore,
        terminal::{
            attach::DEFAULT_FLOW_WINDOW_BYTES,
            flow::TerminalWindowSize,
            holder::{
                HolderShellCommand, PtyHolderLaunchSpec, spawn_pty_holder,
                terminate_session_process_groups,
            },
        },
    },
    core::time::Duration,
    nix::{
        errno::Errno,
        sys::{
            signal::{Signal, kill},
            wait::{WaitPidFlag, WaitStatus, waitpid},
        },
        unistd::Pid,
    },
    std::{
        ffi::OsString,
        fs,
        net::{IpAddr, Ipv4Addr, SocketAddr},
        os::unix::fs::{PermissionsExt, symlink},
        path::{Path, PathBuf},
        process::{Command, Stdio},
        sync::atomic::{AtomicU64, Ordering},
        time::Instant,
    },
    tokio::{
        io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
        net::{TcpStream, UnixStream},
        sync::oneshot,
    },
};

static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

fn atcd_bin() -> &'static Path {
    Path::new(env!("CARGO_BIN_EXE_atcd"))
}

fn make_test_root(label: &str) -> Result<PathBuf, Box<dyn core::error::Error>> {
    let id = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
    let root = PathBuf::from(format!("/tmp/atc-srv-{label}-{}-{id}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root)?;
    Ok(root)
}

fn write_executable_script(path: &Path, body: &str) -> Result<(), Box<dyn core::error::Error>> {
    fs::write(path, body)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o755))?;
    Ok(())
}

/// Minimal framed async test client speaking `atc-protocol` over either Unix or TCP streams.
struct TestRpcClient<S> {
    stream: S,
    decoder: FrameDecoder,
    scratch: Vec<u8>,
}

impl<S: AsyncRead + AsyncWrite + Unpin> TestRpcClient<S> {
    fn new(stream: S) -> Self {
        Self {
            stream,
            decoder: FrameDecoder::new(),
            scratch: vec![0_u8; 16_384],
        }
    }

    async fn send_control(
        &mut self,
        control: &ClientControl,
    ) -> Result<(), Box<dyn core::error::Error>> {
        let mut wire = Vec::new();
        encode_client_control(control, &mut wire)?;
        self.stream.write_all(&wire).await?;
        Ok(())
    }

    async fn send_terminal_input(
        &mut self,
        tab_id: TabId,
        data: &[u8],
    ) -> Result<(), Box<dyn core::error::Error>> {
        let mut wire = Vec::new();
        encode_terminal_input(tab_id, data, &mut wire)?;
        self.stream.write_all(&wire).await?;
        Ok(())
    }

    async fn send_terminal_ack(
        &mut self,
        tab_id: TabId,
        consumed_offset: u64,
    ) -> Result<(), Box<dyn core::error::Error>> {
        let mut wire = Vec::new();
        encode_terminal_ack(tab_id, consumed_offset, &mut wire);
        self.stream.write_all(&wire).await?;
        Ok(())
    }

    async fn shutdown_write(&mut self) -> Result<(), Box<dyn core::error::Error>> {
        self.stream.shutdown().await?;
        Ok(())
    }

    async fn next_frame(
        &mut self,
        timeout: Duration,
    ) -> Result<Option<ServerFrame>, Box<dyn core::error::Error>> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Some(frame) = self.decoder.decode_server_frame()? {
                return Ok(Some(frame));
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Err("timed out waiting for ServerFrame".into());
            }
            let n = tokio::time::timeout(deadline - now, self.stream.read(&mut self.scratch))
                .await
                .map_err(|_| "timed out reading from daemon socket")??;
            if n == 0 {
                return Ok(None);
            }
            self.decoder.extend_from_slice(&self.scratch[..n]);
        }
    }

    async fn next_control(
        &mut self,
        timeout: Duration,
    ) -> Result<Option<ServerControl>, Box<dyn core::error::Error>> {
        match self.next_frame(timeout).await? {
            Some(ServerFrame::Control(ctrl)) => Ok(Some(ctrl)),
            Some(ServerFrame::TerminalOutput { .. }) => {
                Err("unexpected 0x02 terminal frame in control-only test".into())
            },
            None => Ok(None),
        }
    }

    /// Reads the next `ServerControl` frame while discarding asynchronous `WorkspaceFilesChanged`
    /// broadcast events (for RPC tests on subscribed clients that mutate files inside open
    /// workspaces).
    async fn next_non_watch_control(
        &mut self,
        timeout: Duration,
    ) -> Result<Option<ServerControl>, Box<dyn core::error::Error>> {
        let deadline = Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err("timed out waiting for non-watch ServerControl".into());
            }
            match self.next_control(remaining).await? {
                Some(ServerControl::Event {
                    event: DaemonEvent::WorkspaceFilesChanged { .. },
                    ..
                }) => continue,
                other => return Ok(other),
            }
        }
    }

    async fn handshake_and_subscribe(
        &mut self,
        req_id: RequestId,
    ) -> Result<(ServerControl, SequencedSnapshot), Box<dyn core::error::Error>> {
        self.send_control(&ClientControl::Hello {
            protocol_version: PROTOCOL_VERSION,
            auth_token: None,
        })
        .await?;
        let hello = self
            .next_control(Duration::from_secs(3))
            .await?
            .ok_or("daemon closed before ServerControl::Hello")?;

        self.send_control(&ClientControl::Request {
            id: req_id,
            op: RequestOp::GetSnapshot,
        })
        .await?;
        let resp = self
            .next_control(Duration::from_secs(3))
            .await?
            .ok_or("daemon closed before GetSnapshot response")?;
        let (seq, snapshot) = match resp {
            ServerControl::Response {
                id,
                result: Ok(ResponseBody::Snapshot { seq, snapshot }),
            } if id == req_id => (seq, snapshot),
            other => return Err(format!("expected Snapshot response, got {other:?}").into()),
        };
        let sequenced = SequencedSnapshot::try_new(seq, snapshot)?;
        Ok((hello, sequenced))
    }
}

async fn connect_unix(
    path: &Path,
) -> Result<TestRpcClient<UnixStream>, Box<dyn core::error::Error>> {
    let stream = UnixStream::connect(path).await?;
    Ok(TestRpcClient::new(stream))
}

async fn connect_tcp(
    addr: SocketAddr,
) -> Result<TestRpcClient<TcpStream>, Box<dyn core::error::Error>> {
    let stream = TcpStream::connect(addr).await?;
    Ok(TestRpcClient::new(stream))
}

#[tokio::test]
async fn handshake_guards_and_duplicate_instance_lock_rejection()
-> Result<(), Box<dyn core::error::Error>> {
    let root = make_test_root("handshake")?;
    let home = root.join("home");
    fs::create_dir_all(&home)?;
    let paths = AtcdPaths::from_roots(home, root.join("cfg"), root.join("state"));
    let cfg = AtcdConfig {
        machine_name: MachineName::try_new("alpha-box")?,
        listen: ListenConfig {
            unix_socket: true,
            tcp: None,
        },
        harnesses: HarnessesConfig::default(),
    };
    let opts = ServeOptions {
        boot_id_override: Some(BootId::try_new("boot-handshake-test")?),
        ..ServeOptions::default()
    };

    let server = DaemonServer::bind(paths.clone(), cfg.clone(), opts.clone())?;
    let sock_path = server
        .bound_unix_socket_path()
        .expect("unix socket bound")
        .to_path_buf();

    // Duplicate starter must fail immediately via `atcd.lock` without unlinking `atcd.sock`.
    assert!(matches!(
        DaemonServer::bind(paths.clone(), cfg.clone(), opts.clone()),
        Err(DaemonError::SocketAlreadyInUse { .. })
    ));
    assert!(sock_path.exists());

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_task = tokio::spawn(async move {
        server
            .run_until(async move {
                let _ = shutdown_rx.await;
            })
            .await
    });

    // 1. Request before Hello -> immediate disconnect.
    let mut bad_pre_hello = connect_unix(&sock_path).await?;
    bad_pre_hello
        .send_control(&ClientControl::Request {
            id: RequestId::new(1),
            op: RequestOp::GetSnapshot,
        })
        .await?;
    assert_eq!(
        bad_pre_hello.next_control(Duration::from_secs(2)).await?,
        None
    );

    // 2. Wrong protocol version -> immediate disconnect.
    let mut bad_ver = connect_unix(&sock_path).await?;
    bad_ver
        .send_control(&ClientControl::Hello {
            protocol_version: 99,
            auth_token: None,
        })
        .await?;
    assert_eq!(bad_ver.next_control(Duration::from_secs(2)).await?, None);

    // 3. Duplicate Hello after handshake -> immediate disconnect.
    let mut dup_hello = connect_unix(&sock_path).await?;
    let (hello, _) = dup_hello.handshake_and_subscribe(RequestId::new(1)).await?;
    assert_eq!(hello, ServerControl::Hello {
        protocol_version: PROTOCOL_VERSION,
        machine_name: MachineName::try_new("alpha-box")?,
        boot_id: BootId::try_new("boot-handshake-test")?,
    });
    dup_hello
        .send_control(&ClientControl::Hello {
            protocol_version: PROTOCOL_VERSION,
            auth_token: None,
        })
        .await?;
    assert_eq!(dup_hello.next_control(Duration::from_secs(2)).await?, None);

    // 4. Oversized frame header (`L > L_max`) -> immediate disconnect.
    let mut raw_oversized = UnixStream::connect(&sock_path).await?;
    let bad_len = u32::try_from(MAX_FRAME_PAYLOAD_LEN + 1)?;
    let mut hdr = Vec::from(bad_len.to_be_bytes());
    hdr.push(0x01);
    raw_oversized.write_all(&hdr).await?;
    let mut eof_buf = [0_u8; 32];
    let n =
        tokio::time::timeout(Duration::from_secs(2), raw_oversized.read(&mut eof_buf)).await??;
    assert_eq!(n, 0);

    // Graceful shutdown unlinks `atcd.sock` and releases `atcd.lock` so a fresh bind succeeds.
    let _ = shutdown_tx.send(());
    server_task.await??;
    assert!(!sock_path.exists());

    let rebound = DaemonServer::bind(paths, cfg, opts)?;
    assert!(rebound.bound_unix_socket_path().is_some_and(Path::exists));
    drop(rebound);
    assert!(!sock_path.exists());

    fs::remove_dir_all(&root)?;
    Ok(())
}

#[tokio::test]
async fn multi_client_unix_and_tcp_broadcast_workspace_lifecycle_and_reject_symlinks_and_stubs()
-> Result<(), Box<dyn core::error::Error>> {
    let root = make_test_root("multiclient")?;
    let home = root.join("home");
    let outside = root.join("outside");
    fs::create_dir_all(&home)?;
    fs::create_dir_all(&outside)?;
    symlink(&outside, home.join("escape_link"))?;
    fs::write(home.join("plain.txt"), b"not a directory")?;

    let paths = AtcdPaths::from_roots(home.clone(), root.join("cfg"), root.join("state"));
    let cfg = AtcdConfig {
        machine_name: MachineName::try_new("dual-transport")?,
        listen: ListenConfig {
            unix_socket: true,
            tcp: Some(TcpListenTarget::Addresses {
                addrs: vec![IpAddr::V4(Ipv4Addr::LOCALHOST)],
                port: 0,
            }),
        },
        harnesses: HarnessesConfig {
            agy: Some("agy".to_owned()),
            opencode: None,
        },
    };
    let opts = ServeOptions {
        boot_id_override: Some(BootId::try_new("boot-dual-test")?),
        ..ServeOptions::default()
    };

    let server = DaemonServer::bind(paths, cfg, opts)?;
    let sock_path = server
        .bound_unix_socket_path()
        .expect("unix socket bound")
        .to_path_buf();
    let tcp_addr = *server
        .bound_tcp_addrs()
        .first()
        .expect("ephemeral loopback TCP listener bound");

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_task = tokio::spawn(async move {
        server
            .run_until(async move {
                let _ = shutdown_rx.await;
            })
            .await
    });

    let mut unix_client = connect_unix(&sock_path).await?;
    let mut tcp_client = connect_tcp(tcp_addr).await?;

    let (_, mut unix_replica) = unix_client
        .handshake_and_subscribe(RequestId::new(1))
        .await?;
    let (_, mut tcp_replica) = tcp_client
        .handshake_and_subscribe(RequestId::new(1))
        .await?;
    assert_eq!(unix_replica.seq(), SeqNo::ZERO);
    assert_eq!(unix_replica.snapshot().configured_harnesses, vec![
        HarnessKind::Agy
    ]);

    // 1. Escaping symlink and non-directory file fail closed without touching outside `$HOME`.
    unix_client
        .send_control(&ClientControl::Request {
            id: RequestId::new(2),
            op: RequestOp::CreateWorkspace {
                sub_path: HomeSubPath::try_new("escape_link/nested")?,
            },
        })
        .await?;
    assert!(matches!(
        unix_client.next_control(Duration::from_secs(3)).await?,
        Some(ServerControl::Response {
            id,
            result: Err(ref err),
        }) if id == RequestId::new(2) && err.code == RpcErrorCode::InvalidPath
    ));
    assert!(!outside.join("nested").exists());

    unix_client
        .send_control(&ClientControl::Request {
            id: RequestId::new(3),
            op: RequestOp::CreateWorkspace {
                sub_path: HomeSubPath::try_new("plain.txt/sub")?,
            },
        })
        .await?;
    assert!(matches!(
        unix_client.next_control(Duration::from_secs(3)).await?,
        Some(ServerControl::Response {
            id,
            result: Err(ref err),
        }) if id == RequestId::new(3) && err.code == RpcErrorCode::NotADirectory
    ));

    // 2. Unix client creates workspace -> both Unix and TCP clients receive consecutive `seq = 1`.
    unix_client
        .send_control(&ClientControl::Request {
            id: RequestId::new(4),
            op: RequestOp::CreateWorkspace {
                sub_path: HomeSubPath::try_new("projects/atc")?,
            },
        })
        .await?;

    let mut created_ws_id: Option<WorkspaceId> = None;
    for _ in 0..2 {
        match unix_client.next_control(Duration::from_secs(3)).await? {
            Some(ServerControl::Event { seq, event }) => {
                assert_eq!(seq, SeqNo::new(1));
                unix_replica.apply(seq, &event)?;
            },
            Some(ServerControl::Response {
                id,
                result: Ok(ResponseBody::Workspace(ws)),
            }) if id == RequestId::new(4) => {
                created_ws_id = Some(ws.workspace_id);
            },
            other => panic!("unexpected frame on unix client: {other:?}"),
        }
    }
    let ws_id = created_ws_id.expect("CreateWorkspace response must arrive");

    match tcp_client.next_control(Duration::from_secs(3)).await? {
        Some(ServerControl::Event { seq, event }) => {
            assert_eq!(seq, SeqNo::new(1));
            tcp_replica.apply(seq, &event)?;
        },
        other => panic!("expected WorkspaceUpserted event on tcp client, got {other:?}"),
    }
    assert_eq!(unix_replica, tcp_replica);
    assert_eq!(unix_replica.snapshot().workspaces.len(), 1);

    // 3. Duplicate workspace creation returns `WorkspaceAlreadyOpen` without advancing `seq`.
    tcp_client
        .send_control(&ClientControl::Request {
            id: RequestId::new(2),
            op: RequestOp::CreateWorkspace {
                sub_path: HomeSubPath::try_new("projects/atc")?,
            },
        })
        .await?;
    assert!(matches!(
        tcp_client.next_control(Duration::from_secs(3)).await?,
        Some(ServerControl::Response {
            id,
            result: Err(ref err),
        }) if id == RequestId::new(2) && err.code == RpcErrorCode::WorkspaceAlreadyOpen
    ));

    // 4. Deterministic Phase 3/4 stubs: unconfigured harness -> `HarnessNotConfigured`, Phase 3 -> `IoError`.
    tcp_client
        .send_control(&ClientControl::Request {
            id: RequestId::new(3),
            op: RequestOp::CreateAgentTab {
                workspace_id: ws_id,
                harness: HarnessKind::Opencode,
            },
        })
        .await?;
    assert!(matches!(
        tcp_client.next_control(Duration::from_secs(3)).await?,
        Some(ServerControl::Response {
            id,
            result: Err(ref err),
        }) if id == RequestId::new(3) && err.code == RpcErrorCode::HarnessNotConfigured
    ));

    tcp_client
        .send_control(&ClientControl::Request {
            id: RequestId::new(4),
            op: RequestOp::GetAgentTabState {
                tab_id: TabId::from_bytes([0xee; 16]),
            },
        })
        .await?;
    assert!(matches!(
        tcp_client.next_control(Duration::from_secs(3)).await?,
        Some(ServerControl::Response {
            id,
            result: Err(ref err),
        }) if id == RequestId::new(4) && err.code == RpcErrorCode::IoError
    ));

    // 5. TCP client closes workspace -> both clients receive consecutive `seq = 2` WorkspaceRemoved.
    tcp_client
        .send_control(&ClientControl::Request {
            id: RequestId::new(5),
            op: RequestOp::CloseWorkspace {
                workspace_id: ws_id,
            },
        })
        .await?;

    let mut saw_close_ack = false;
    for _ in 0..2 {
        match tcp_client.next_control(Duration::from_secs(3)).await? {
            Some(ServerControl::Event { seq, event }) => {
                assert_eq!(seq, SeqNo::new(2));
                assert_eq!(event, DaemonEvent::WorkspaceRemoved {
                    workspace_id: ws_id
                });
                tcp_replica.apply(seq, &event)?;
            },
            Some(ServerControl::Response {
                id,
                result: Ok(ResponseBody::Ack),
            }) if id == RequestId::new(5) => {
                saw_close_ack = true;
            },
            other => panic!("unexpected frame on tcp client: {other:?}"),
        }
    }
    assert!(saw_close_ack);

    match unix_client.next_control(Duration::from_secs(3)).await? {
        Some(ServerControl::Event { seq, event }) => {
            assert_eq!(seq, SeqNo::new(2));
            unix_replica.apply(seq, &event)?;
        },
        other => panic!("expected WorkspaceRemoved on unix client, got {other:?}"),
    }
    assert_eq!(unix_replica, tcp_replica);
    assert!(unix_replica.snapshot().workspaces.is_empty());

    let _ = shutdown_tx.send(());
    server_task.await??;
    fs::remove_dir_all(&root)?;
    Ok(())
}

#[tokio::test]
async fn half_closed_async_rpc_replies_and_slow_harness_probe_does_not_block_sibling_clients()
-> Result<(), Box<dyn core::error::Error>> {
    let root = make_test_root("async-rpcs")?;
    let home = root.join("home");
    let bin_dir = root.join("bin");
    fs::create_dir_all(&home)?;
    fs::create_dir_all(&bin_dir)?;

    // Mock `agy` script sleeps 500 ms before printing its version so we can observe both
    // half-closed async RPC completion and non-blocking sibling RPC throughput.
    let slow_agy = bin_dir.join("agy");
    write_executable_script(&slow_agy, "#!/bin/sh\nsleep 0.5\nprintf 'agy 9.9.9\\n'\n")?;

    let paths = AtcdPaths::from_roots(home, root.join("cfg"), root.join("state"));
    let cfg = AtcdConfig {
        machine_name: MachineName::try_new("probe-host")?,
        listen: ListenConfig {
            unix_socket: true,
            tcp: None,
        },
        harnesses: HarnessesConfig {
            agy: Some("agy".to_owned()),
            opencode: None,
        },
    };
    let opts = ServeOptions {
        boot_id_override: Some(BootId::try_new("boot-probe-test")?),
        harness_probe_timeout: Duration::from_secs(3),
        harness_path_env_override: Some(Some(OsString::from(bin_dir.as_os_str()))),
        harness_cwd_override: Some(root.clone()),
        ..ServeOptions::default()
    };

    let server = DaemonServer::bind(paths, cfg, opts)?;
    let sock_path = server
        .bound_unix_socket_path()
        .expect("unix socket bound")
        .to_path_buf();

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_task = tokio::spawn(async move {
        server
            .run_until(async move {
                let _ = shutdown_rx.await;
            })
            .await
    });

    // 1. Half-closed client: sends Hello + ListHarnesses and immediately calls `shutdown(Write)`!
    let mut half_client = connect_unix(&sock_path).await?;
    half_client
        .send_control(&ClientControl::Hello {
            protocol_version: PROTOCOL_VERSION,
            auth_token: None,
        })
        .await?;
    half_client
        .send_control(&ClientControl::Request {
            id: RequestId::new(42),
            op: RequestOp::ListHarnesses,
        })
        .await?;
    half_client.shutdown_write().await?;

    // 2. While `half_client`'s 500-ms harness probe is in-flight, sibling client completes
    //    Hello + GetSnapshot + CreateWorkspace + CloseWorkspace promptly (< 250 ms).
    let sibling_started = Instant::now();
    let mut sibling = connect_unix(&sock_path).await?;
    let (..) = sibling.handshake_and_subscribe(RequestId::new(1)).await?;
    sibling
        .send_control(&ClientControl::Request {
            id: RequestId::new(2),
            op: RequestOp::CreateWorkspace {
                sub_path: HomeSubPath::try_new("fast/sibling")?,
            },
        })
        .await?;
    let mut ws_id = None;
    for _ in 0..2 {
        if let Some(ServerControl::Response {
            id,
            result: Ok(ResponseBody::Workspace(ws)),
        }) = sibling.next_control(Duration::from_secs(2)).await?
            && id == RequestId::new(2)
        {
            ws_id = Some(ws.workspace_id);
        }
    }
    let ws_id = ws_id.expect("sibling CreateWorkspace must succeed while harness probe runs");
    sibling
        .send_control(&ClientControl::Request {
            id: RequestId::new(3),
            op: RequestOp::CloseWorkspace {
                workspace_id: ws_id,
            },
        })
        .await?;
    let mut closed = false;
    for _ in 0..2 {
        if let Some(ServerControl::Response {
            id,
            result: Ok(ResponseBody::Ack),
        }) = sibling.next_control(Duration::from_secs(2)).await?
            && id == RequestId::new(3)
        {
            closed = true;
        }
    }
    assert!(closed);
    assert!(
        sibling_started.elapsed() < Duration::from_millis(350),
        "slow harness probe must not block sibling clients (took {:?})",
        sibling_started.elapsed()
    );

    // 3. Half-closed client still receives Hello + ListHarnesses response before clean EOF.
    let hello = half_client.next_control(Duration::from_secs(3)).await?;
    assert!(matches!(hello, Some(ServerControl::Hello { .. })));

    let resp = half_client.next_control(Duration::from_secs(3)).await?;
    match resp {
        Some(ServerControl::Response {
            id,
            result: Ok(ResponseBody::Harnesses { harnesses }),
        }) if id == RequestId::new(42) => {
            assert_eq!(harnesses.len(), 2);
            assert_eq!(harnesses[0].harness, HarnessKind::Agy);
            assert!(harnesses[0].configured);
            assert_eq!(harnesses[0].version.as_deref(), Some("agy 9.9.9"));
            assert_eq!(harnesses[1].harness, HarnessKind::Opencode);
            assert!(!harnesses[1].configured);
        },
        other => panic!("expected Harnesses response on half-closed client, got {other:?}"),
    }
    assert_eq!(
        half_client.next_control(Duration::from_secs(2)).await?,
        None
    );

    let _ = shutdown_tx.send(());
    server_task.await??;
    fs::remove_dir_all(&root)?;
    Ok(())
}

#[tokio::test]
async fn atcd_serve_binary_starts_serves_handshake_and_shuts_down_cleanly_on_sigterm()
-> Result<(), Box<dyn core::error::Error>> {
    let root = make_test_root("cli-serve")?;
    let home = root.join("home");
    let xdg_cfg = root.join("xdg-cfg");
    let xdg_state = root.join("xdg-state");
    fs::create_dir_all(&home)?;

    let mut child = Command::new(atcd_bin())
        .arg("serve")
        .env("HOME", &home)
        .env("XDG_CONFIG_HOME", &xdg_cfg)
        .env("XDG_STATE_HOME", &xdg_state)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;

    let sock_path = xdg_state.join("atc/daemon/atcd.sock");
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut client = loop {
        if let Ok(c) = connect_unix(&sock_path).await {
            break c;
        }
        if let Some(status) = child.try_wait()? {
            return Err(format!("atcd serve exited prematurely: {status}").into());
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return Err("timed out waiting for atcd serve Unix socket".into());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };

    let (hello, replica) = client.handshake_and_subscribe(RequestId::new(1)).await?;
    assert!(matches!(hello, ServerControl::Hello { .. }));
    assert_eq!(replica.seq(), SeqNo::ZERO);
    drop(client);

    // Send SIGTERM and confirm graceful exit (`status.success()`) and socket cleanup.
    let raw_pid = i32::try_from(child.id())?;
    kill(Pid::from_raw(raw_pid), Signal::SIGTERM)?;

    let exit_status = tokio::task::spawn_blocking(move || child.wait()).await??;
    assert!(
        exit_status.success(),
        "expected clean exit on SIGTERM, got {exit_status}"
    );
    assert!(!sock_path.exists());

    fs::remove_dir_all(&root)?;
    Ok(())
}

#[tokio::test]
async fn forced_disconnect_cancels_abandoned_harness_probe_immediately()
-> Result<(), Box<dyn core::error::Error>> {
    use {
        nix::{
            errno::Errno,
            fcntl::{OFlag, open},
            poll::{PollFd, PollFlags, PollTimeout, poll},
            sys::stat::Mode,
        },
        std::os::fd::AsFd,
    };

    let root = make_test_root("cancel-probe")?;
    let home = root.join("home");
    let bin_dir = root.join("bin");
    fs::create_dir_all(&home)?;
    fs::create_dir_all(&bin_dir)?;

    let fifo_path = root.join("probe.fifo");
    nix::unistd::mkfifo(&fifo_path, Mode::S_IRWXU)?;

    // Slow harness script writes `READY\n` to the FIFO and holds it open for 30 s.
    let slow_agy = bin_dir.join("agy");
    write_executable_script(
        &slow_agy,
        &format!(
            "#!/bin/sh\n(printf 'READY\\n'; exec sleep 30) > '{}' &\nwait\n",
            fifo_path.display()
        ),
    )?;

    let paths = AtcdPaths::from_roots(home, root.join("cfg"), root.join("state"));
    let cfg = AtcdConfig {
        machine_name: MachineName::try_new("cancel-host")?,
        listen: ListenConfig {
            unix_socket: true,
            tcp: None,
        },
        harnesses: HarnessesConfig {
            agy: Some("agy".to_owned()),
            opencode: None,
        },
    };
    let opts = ServeOptions {
        boot_id_override: Some(BootId::try_new("boot-cancel-test")?),
        // Long probe timeout so the test can only finish promptly if forced disconnect cancels it.
        harness_probe_timeout: Duration::from_secs(10),
        harness_path_env_override: Some(Some(OsString::from(bin_dir.as_os_str()))),
        harness_cwd_override: Some(root.clone()),
        ..ServeOptions::default()
    };

    let server = DaemonServer::bind(paths, cfg, opts)?;
    let sock_path = server
        .bound_unix_socket_path()
        .expect("unix socket bound")
        .to_path_buf();

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_task = tokio::spawn(async move {
        server
            .run_until(async move {
                let _ = shutdown_rx.await;
            })
            .await
    });

    let fifo_fd = open(
        &fifo_path,
        OFlag::O_RDONLY | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC,
        Mode::empty(),
    )?;
    let (ready_tx, ready_rx) = oneshot::channel::<()>();
    let fifo_task = tokio::task::spawn_blocking(move || -> Result<(), String> {
        let deadline = Instant::now() + Duration::from_secs(3);
        let mut received = Vec::new();
        let mut ready_tx = Some(ready_tx);
        let mut buf = [0_u8; 64];

        while Instant::now() < deadline {
            match nix::unistd::read(&fifo_fd, &mut buf) {
                Ok(0) => {
                    if ready_tx.is_none() {
                        return Ok(());
                    }
                    std::thread::sleep(Duration::from_millis(5));
                },
                Ok(n) => {
                    received.extend_from_slice(&buf[..n]);
                    if ready_tx.is_some()
                        && received.windows(b"READY\n".len()).any(|w| w == b"READY\n")
                        && let Some(tx) = ready_tx.take()
                    {
                        let _ = tx.send(());
                    }
                },
                Err(Errno::EAGAIN) => {
                    let rem_ms = deadline
                        .saturating_duration_since(Instant::now())
                        .as_millis()
                        .clamp(1, 50) as u16;
                    let mut pfd = [PollFd::new(fifo_fd.as_fd(), PollFlags::POLLIN)];
                    let _ = poll(&mut pfd, PollTimeout::from(rem_ms));
                },
                Err(Errno::EINTR) => continue,
                Err(err) => return Err(format!("reading probe FIFO failed: {err}")),
            }
        }
        Err("abandoned harness probe did not terminate promptly after forced disconnect".to_owned())
    });

    let mut client = connect_unix(&sock_path).await?;
    let (..) = client.handshake_and_subscribe(RequestId::new(1)).await?;
    client
        .send_control(&ClientControl::Request {
            id: RequestId::new(2),
            op: RequestOp::ListHarnesses,
        })
        .await?;

    // Wait until the probe subprocess is confirmed running, then force disconnect via duplicate Hello.
    tokio::time::timeout(Duration::from_secs(2), ready_rx).await??;
    let cancel_started = Instant::now();
    client
        .send_control(&ClientControl::Hello {
            protocol_version: PROTOCOL_VERSION,
            auth_token: None,
        })
        .await?;

    // Forced disconnect must cancel the probe and kill its process group well before the 10-s timeout.
    fifo_task.await?.map_err(std::io::Error::other)?;
    assert!(
        cancel_started.elapsed() < Duration::from_secs(2),
        "abandoned probe cancellation took {:?}",
        cancel_started.elapsed()
    );

    let _ = shutdown_tx.send(());
    server_task.await??;
    fs::remove_dir_all(&root)?;
    Ok(())
}

fn sh_shell_override(args: &[&str]) -> HolderShellCommand {
    HolderShellCommand::Custom {
        program: PathBuf::from("/bin/sh"),
        args: args.iter().map(|s| (*s).to_owned()).collect(),
        attach_ctty: true,
    }
}

fn terminal_serve_options(
    boot_id: &str,
    shell_args: &[&str],
) -> Result<ServeOptions, Box<dyn core::error::Error>> {
    Ok(ServeOptions {
        boot_id_override: Some(BootId::try_new(boot_id)?),
        atcd_executable_override: Some(atcd_bin().to_path_buf()),
        terminal_shell_override: Some(sh_shell_override(shell_args)),
        terminal_shutdown_grace: Duration::from_millis(400),
        ..ServeOptions::default()
    })
}

async fn create_workspace_via_client<S: AsyncRead + AsyncWrite + Unpin>(
    client: &mut TestRpcClient<S>,
    replica: &mut SequencedSnapshot,
    req_id: RequestId,
    sub_path: &str,
) -> Result<WorkspaceId, Box<dyn core::error::Error>> {
    client
        .send_control(&ClientControl::Request {
            id: req_id,
            op: RequestOp::CreateWorkspace {
                sub_path: HomeSubPath::try_new(sub_path)?,
            },
        })
        .await?;

    let mut ws_id = None;
    let mut saw_event = false;
    while ws_id.is_none() || !saw_event {
        match client.next_frame(Duration::from_secs(5)).await? {
            Some(ServerFrame::Control(ServerControl::Event { seq, event })) => {
                replica.apply(seq, &event)?;
                if matches!(event, DaemonEvent::WorkspaceUpserted { .. }) {
                    saw_event = true;
                }
            },
            Some(ServerFrame::Control(ServerControl::Response {
                id,
                result: Ok(ResponseBody::Workspace(ws)),
            })) if id == req_id => {
                ws_id = Some(ws.workspace_id);
            },
            other => {
                return Err(format!("unexpected frame during CreateWorkspace: {other:?}").into());
            },
        }
    }
    Ok(ws_id.expect("workspace created"))
}

fn extract_marked_value(haystack: &[u8], key: &str) -> Option<String> {
    let text = String::from_utf8_lossy(haystack);
    let prefix = format!("\n{key}=");
    let start = text.find(&prefix)? + prefix.len();
    let rest = &text[start..];
    let end = rest.find(":END")?;
    Some(rest[..end].trim().to_owned())
}

async fn wait_for_process_exit(pid: i32, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    let raw = Pid::from_raw(pid);
    while Instant::now() < deadline {
        // Reap if `pid` happens to be a direct child spawned by an earlier in-process `DaemonServer`.
        if matches!(
            waitpid(raw, Some(WaitPidFlag::WNOHANG)),
            Ok(WaitStatus::Exited(_, _) | WaitStatus::Signaled(_, _, _))
        ) {
            return true;
        }
        if matches!(kill(raw, None), Err(Errno::ESRCH)) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    matches!(
        waitpid(raw, Some(WaitPidFlag::WNOHANG)),
        Ok(WaitStatus::Exited(_, _) | WaitStatus::Signaled(_, _, _))
    ) || matches!(kill(raw, None), Err(Errno::ESRCH))
}

#[cfg(target_os = "linux")]
async fn wait_until_pid_stopped(pid: i32, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    let stat_path = format!("/proc/{pid}/stat");
    while Instant::now() < deadline {
        if let Ok(contents) = fs::read_to_string(&stat_path)
            && atcd::holder_lifecycle::parse_linux_proc_stat_state(&contents)
                .is_some_and(|state| matches!(state, 'T' | 't'))
        {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    false
}

#[cfg(not(target_os = "linux"))]
async fn wait_until_pid_stopped(_pid: i32, _timeout: Duration) -> bool {
    tokio::time::sleep(Duration::from_millis(30)).await;
    true
}

#[tokio::test]
async fn terminal_multi_client_streaming_resize_osc_title_detach_and_close_workspace_guard()
-> Result<(), Box<dyn core::error::Error>> {
    let root = make_test_root("term-multi")?;
    let home = root.join("home");
    fs::create_dir_all(&home)?;
    let paths = AtcdPaths::from_roots(home, root.join("cfg"), root.join("state"));

    // Gate the `pty-holder` launch behind a deterministic barrier file so we can verify
    // `CloseWorkspace` returns `WorkspaceHasOpenTabs` even while a tab is still in `Creating`.
    let creating_started = root.join("creating.started");
    let creating_release = root.join("creating.release");
    let gated_atcd = root.join("gated-atcd.sh");
    write_executable_script(
        &gated_atcd,
        &format!(
            "#!/bin/sh\n: > '{}'\nwhile [ ! -f '{}' ]; do sleep 0.01; done\nexec '{}' \"$@\"\n",
            creating_started.display(),
            creating_release.display(),
            atcd_bin().display(),
        ),
    )?;

    let cfg = AtcdConfig {
        machine_name: MachineName::try_new("term-host")?,
        listen: ListenConfig {
            unix_socket: true,
            tcp: Some(TcpListenTarget::Addresses {
                addrs: vec![IpAddr::V4(Ipv4Addr::LOCALHOST)],
                port: 0,
            }),
        },
        harnesses: HarnessesConfig::default(),
    };
    let mut opts = terminal_serve_options("boot-term-multi", &[])?;
    opts.atcd_executable_override = Some(gated_atcd);

    let server = DaemonServer::bind(paths.clone(), cfg, opts)?;
    let sock_path = server.bound_unix_socket_path().expect("unix").to_path_buf();
    let tcp_addr = server.bound_tcp_addrs()[0];

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_task = tokio::spawn(async move {
        server
            .run_until(async move {
                let _ = shutdown_rx.await;
            })
            .await
    });

    let mut client_a = connect_unix(&sock_path).await?;
    let (_, mut replica_a) = client_a.handshake_and_subscribe(RequestId::new(1)).await?;

    let mut client_b = connect_tcp(tcp_addr).await?;
    let (_, mut replica_b) = client_b.handshake_and_subscribe(RequestId::new(1)).await?;

    let ws_id = create_workspace_via_client(
        &mut client_a,
        &mut replica_a,
        RequestId::new(2),
        "proj/term",
    )
    .await?;
    match client_b.next_control(Duration::from_secs(3)).await? {
        Some(ServerControl::Event { seq, event }) => replica_b.apply(seq, &event)?,
        other => panic!("expected WorkspaceUpserted on client_b, got {other:?}"),
    }

    // Issue CreateTerminalTab on client_a and pause it inside `Creating`.
    client_a
        .send_control(&ClientControl::Request {
            id: RequestId::new(3),
            op: RequestOp::CreateTerminalTab {
                workspace_id: ws_id,
                cols: 90,
                rows: 30,
                pixel_w: 900,
                pixel_h: 600,
            },
        })
        .await?;

    let gate_dl = Instant::now() + Duration::from_secs(3);
    while !creating_started.exists() && Instant::now() < gate_dl {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        creating_started.exists(),
        "CreateTerminalTab should enter Creating phase"
    );

    // While tab is still in `Creating`, CloseWorkspace MUST fail with WorkspaceHasOpenTabs(1).
    client_b
        .send_control(&ClientControl::Request {
            id: RequestId::new(9),
            op: RequestOp::CloseWorkspace {
                workspace_id: ws_id,
            },
        })
        .await?;
    match client_b.next_control(Duration::from_secs(3)).await? {
        Some(ServerControl::Response {
            id,
            result: Err(err),
        }) if id == RequestId::new(9) => {
            assert_eq!(err.code, RpcErrorCode::WorkspaceHasOpenTabs);
            assert_eq!(err.open_tabs, Some(1));
        },
        other => panic!("expected WorkspaceHasOpenTabs during Creating, got {other:?}"),
    }

    // Release spawn gate and verify `TabUpserted` + `Response(Tab)` precede any `0x02` frame!
    fs::write(&creating_release, b"go")?;
    let mut saw_upserted = false;
    let mut created_tab_id = None;
    while !saw_upserted || created_tab_id.is_none() {
        match client_a.next_frame(Duration::from_secs(5)).await? {
            Some(ServerFrame::Control(ServerControl::Event { seq, event })) => {
                replica_a.apply(seq, &event)?;
                assert!(matches!(event, DaemonEvent::TabUpserted { .. }));
                saw_upserted = true;
            },
            Some(ServerFrame::Control(ServerControl::Response {
                id,
                result: Ok(ResponseBody::Tab(tab)),
            })) if id == RequestId::new(3) => {
                created_tab_id = Some(tab.tab_id);
            },
            Some(ServerFrame::TerminalOutput { .. }) => {
                panic!("0x02 terminal frame arrived before TabUpserted + Response(Tab)");
            },
            other => panic!("unexpected frame during CreateTerminalTab: {other:?}"),
        }
    }
    let tab_id = created_tab_id.expect("tab created");

    match client_b.next_control(Duration::from_secs(3)).await? {
        Some(ServerControl::Event { seq, event }) => replica_b.apply(seq, &event)?,
        other => panic!("expected TabUpserted on client_b, got {other:?}"),
    }

    // CloseWorkspace must also fail once the tab is Active.
    client_b
        .send_control(&ClientControl::Request {
            id: RequestId::new(10),
            op: RequestOp::CloseWorkspace {
                workspace_id: ws_id,
            },
        })
        .await?;
    match client_b.next_control(Duration::from_secs(3)).await? {
        Some(ServerControl::Response {
            id,
            result: Err(err),
        }) if id == RequestId::new(10) => {
            assert_eq!(err.code, RpcErrorCode::WorkspaceHasOpenTabs);
            assert_eq!(err.open_tabs, Some(1));
        },
        other => panic!("expected WorkspaceHasOpenTabs error, got {other:?}"),
    }

    // client_b attaches to the terminal tab over TCP.
    client_b
        .send_control(&ClientControl::Request {
            id: RequestId::new(11),
            op: RequestOp::AttachTerminalTab { tab_id },
        })
        .await?;
    match client_b.next_frame(Duration::from_secs(3)).await? {
        Some(ServerFrame::Control(ServerControl::Response {
            id,
            result: Ok(ResponseBody::TerminalAttached { .. }),
        })) if id == RequestId::new(11) => {},
        other => panic!("expected TerminalAttached ahead of 0x02 frames, got {other:?}"),
    }

    // Resize via client_b, then run `stty size` + OSC 2 title update via client_a's 0x03 input.
    client_b
        .send_control(&ClientControl::Request {
            id: RequestId::new(12),
            op: RequestOp::ResizeTerminalTab {
                tab_id,
                cols: 132,
                rows: 43,
                pixel_w: 1320,
                pixel_h: 860,
            },
        })
        .await?;
    loop {
        match client_b.next_frame(Duration::from_secs(3)).await? {
            Some(ServerFrame::Control(ServerControl::Response {
                id,
                result: Ok(ResponseBody::Ack),
            })) if id == RequestId::new(12) => break,
            Some(ServerFrame::TerminalOutput {
                stream_offset,
                data,
                ..
            }) => {
                client_b
                    .send_terminal_ack(tab_id, stream_offset + data.len() as u64)
                    .await?;
            },
            other => panic!("unexpected frame waiting for Resize ack: {other:?}"),
        }
    }

    client_a
        .send_terminal_input(
            tab_id,
            b"k=SZ; printf '\\n%s=%s:END\\n' \"$k\" \"$(stty size)\"\nprintf '\\033]2;build-shell\\007'\n",
        )
        .await?;

    // Both client_a (Unix) and client_b (TCP) observe `SZ=43 132:END` and `TabUpserted("build-shell")`.
    let mut out_a = Vec::new();
    let mut title_a = false;
    let deadline = Instant::now() + Duration::from_secs(5);
    while (extract_marked_value(&out_a, "SZ").as_deref() != Some("43 132") || !title_a)
        && Instant::now() < deadline
    {
        match client_a.next_frame(Duration::from_secs(3)).await? {
            Some(ServerFrame::TerminalOutput {
                tab_id: tid,
                stream_offset,
                data,
            }) => {
                assert_eq!(tid, tab_id);
                out_a.extend_from_slice(&data);
                client_a
                    .send_terminal_ack(tab_id, stream_offset + data.len() as u64)
                    .await?;
            },
            Some(ServerFrame::Control(ServerControl::Event { seq, event })) => {
                replica_a.apply(seq, &event)?;
                if let DaemonEvent::TabUpserted { tab } = event
                    && tab.tab_id == tab_id
                    && tab.title == "build-shell"
                {
                    title_a = true;
                }
            },
            other => panic!("unexpected frame on client_a: {other:?}"),
        }
    }
    assert_eq!(
        extract_marked_value(&out_a, "SZ").as_deref(),
        Some("43 132")
    );
    assert!(title_a, "client_a must receive OSC 2 title update");

    let mut out_b = Vec::new();
    let mut title_b = false;
    let deadline = Instant::now() + Duration::from_secs(5);
    while (extract_marked_value(&out_b, "SZ").as_deref() != Some("43 132") || !title_b)
        && Instant::now() < deadline
    {
        match client_b.next_frame(Duration::from_secs(3)).await? {
            Some(ServerFrame::TerminalOutput {
                tab_id: tid,
                stream_offset,
                data,
            }) => {
                assert_eq!(tid, tab_id);
                out_b.extend_from_slice(&data);
                client_b
                    .send_terminal_ack(tab_id, stream_offset + data.len() as u64)
                    .await?;
            },
            Some(ServerFrame::Control(ServerControl::Event { seq, event })) => {
                replica_b.apply(seq, &event)?;
                if let DaemonEvent::TabUpserted { tab } = event
                    && tab.tab_id == tab_id
                    && tab.title == "build-shell"
                {
                    title_b = true;
                }
            },
            other => panic!("unexpected frame on client_b: {other:?}"),
        }
    }
    assert_eq!(
        extract_marked_value(&out_b, "SZ").as_deref(),
        Some("43 132")
    );
    assert!(title_b, "client_b must receive OSC 2 title update");

    // Detach client_b, then emit a new marker: client_a must see it, client_b must NOT.
    client_b
        .send_control(&ClientControl::Request {
            id: RequestId::new(13),
            op: RequestOp::DetachTerminalTab { tab_id },
        })
        .await?;
    loop {
        match client_b.next_frame(Duration::from_secs(3)).await? {
            Some(ServerFrame::Control(ServerControl::Response {
                id,
                result: Ok(ResponseBody::Ack),
            })) if id == RequestId::new(13) => break,
            Some(ServerFrame::TerminalOutput { .. }) => continue,
            other => panic!("unexpected frame waiting for DetachTerminalTab: {other:?}"),
        }
    }

    client_a
        .send_terminal_input(tab_id, b"k=AFTERDET; printf '\\n%s=YES:END\\n' \"$k\"\n")
        .await?;
    let mut after_a = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while extract_marked_value(&after_a, "AFTERDET").as_deref() != Some("YES")
        && Instant::now() < deadline
    {
        if let Some(ServerFrame::TerminalOutput {
            stream_offset,
            data,
            ..
        }) = client_a.next_frame(Duration::from_secs(3)).await?
        {
            after_a.extend_from_slice(&data);
            client_a
                .send_terminal_ack(tab_id, stream_offset + data.len() as u64)
                .await?;
        }
    }
    assert_eq!(
        extract_marked_value(&after_a, "AFTERDET").as_deref(),
        Some("YES")
    );

    client_b
        .send_control(&ClientControl::Request {
            id: RequestId::new(14),
            op: RequestOp::GetSnapshot,
        })
        .await?;
    match client_b.next_frame(Duration::from_secs(3)).await? {
        Some(ServerFrame::Control(ServerControl::Response {
            id,
            result: Ok(ResponseBody::Snapshot { .. }),
        })) if id == RequestId::new(14) => {},
        other => panic!("expected clean Snapshot on detached client_b, got {other:?}"),
    }

    // CloseTerminalTab deletes tab, artifacts, and unblocks CloseWorkspace.
    client_a
        .send_control(&ClientControl::Request {
            id: RequestId::new(4),
            op: RequestOp::CloseTerminalTab { tab_id },
        })
        .await?;
    let mut saw_removed_a = false;
    let mut saw_close_ack_a = false;
    while !saw_removed_a || !saw_close_ack_a {
        match client_a.next_frame(Duration::from_secs(5)).await? {
            Some(ServerFrame::Control(ServerControl::Event { seq, event })) => {
                replica_a.apply(seq, &event)?;
                if event == (DaemonEvent::TabRemoved { tab_id }) {
                    saw_removed_a = true;
                }
            },
            Some(ServerFrame::Control(ServerControl::Response {
                id,
                result: Ok(ResponseBody::Ack),
            })) if id == RequestId::new(4) => {
                saw_close_ack_a = true;
            },
            Some(ServerFrame::TerminalOutput { .. }) => {},
            other => panic!("unexpected frame during CloseTerminalTab: {other:?}"),
        }
    }
    assert!(!paths.holder_socket_path(tab_id).exists());
    assert!(!paths.tab_scrollback_dir(tab_id).exists());

    client_a
        .send_control(&ClientControl::Request {
            id: RequestId::new(5),
            op: RequestOp::CloseWorkspace {
                workspace_id: ws_id,
            },
        })
        .await?;
    let mut ws_closed = false;
    while !ws_closed {
        match client_a.next_frame(Duration::from_secs(3)).await? {
            Some(ServerFrame::Control(ServerControl::Event { seq, event })) => {
                replica_a.apply(seq, &event)?;
            },
            Some(ServerFrame::Control(ServerControl::Response {
                id,
                result: Ok(ResponseBody::Ack),
            })) if id == RequestId::new(5) => {
                ws_closed = true;
            },
            other => panic!("unexpected frame during CloseWorkspace: {other:?}"),
        }
    }

    let _ = shutdown_tx.send(());
    server_task.await??;
    fs::remove_dir_all(&root)?;
    Ok(())
}

#[tokio::test]
async fn terminal_256kib_flow_control_pauses_without_starving_rpc_and_spills_to_ringlog()
-> Result<(), Box<dyn core::error::Error>> {
    let root = make_test_root("term-flow")?;
    let home = root.join("home");
    let ws_dir = home.join("flow-ws");
    fs::create_dir_all(&ws_dir)?;

    let payload_path = ws_dir.join("burst.bin");
    let mut payload = vec![b'X'; 4_600_000];
    let footer = b"\nFLOW_SPILL_COMPLETE:END\n";
    payload.extend_from_slice(footer);
    fs::write(&payload_path, &payload)?;

    let paths = AtcdPaths::from_roots(home, root.join("cfg"), root.join("state"));
    let cfg = AtcdConfig {
        machine_name: MachineName::try_new("flow-host")?,
        listen: ListenConfig {
            unix_socket: true,
            tcp: None,
        },
        harnesses: HarnessesConfig::default(),
    };
    let opts = terminal_serve_options("boot-term-flow", &[])?;

    let server = DaemonServer::bind(paths, cfg, opts)?;
    let sock_path = server.bound_unix_socket_path().expect("unix").to_path_buf();

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_task = tokio::spawn(async move {
        server
            .run_until(async move {
                let _ = shutdown_rx.await;
            })
            .await
    });

    let mut client = connect_unix(&sock_path).await?;
    let (_, mut replica) = client.handshake_and_subscribe(RequestId::new(1)).await?;
    let ws_id =
        create_workspace_via_client(&mut client, &mut replica, RequestId::new(2), "flow-ws")
            .await?;

    client
        .send_control(&ClientControl::Request {
            id: RequestId::new(3),
            op: RequestOp::CreateTerminalTab {
                workspace_id: ws_id,
                cols: 80,
                rows: 24,
                pixel_w: 640,
                pixel_h: 480,
            },
        })
        .await?;
    let mut tab_id = None;
    let mut saw_evt = false;
    while tab_id.is_none() || !saw_evt {
        match client.next_frame(Duration::from_secs(5)).await? {
            Some(ServerFrame::Control(ServerControl::Event { seq, event })) => {
                replica.apply(seq, &event)?;
                saw_evt = true;
            },
            Some(ServerFrame::Control(ServerControl::Response {
                id,
                result: Ok(ResponseBody::Tab(tab)),
            })) if id == RequestId::new(3) => {
                tab_id = Some(tab.tab_id);
            },
            other => panic!("unexpected frame during CreateTerminalTab: {other:?}"),
        }
    }
    let tab_id = tab_id.expect("tab created");

    client
        .send_terminal_input(tab_id, b"stty -echo -onlcr; cat burst.bin\n")
        .await?;

    let mut paused_bytes = 0_usize;
    let mut next_expected_wire = 0_u64;
    let window_deadline = Instant::now() + Duration::from_secs(5);
    while paused_bytes < DEFAULT_FLOW_WINDOW_BYTES && Instant::now() < window_deadline {
        match client.next_frame(Duration::from_secs(2)).await? {
            Some(ServerFrame::TerminalOutput {
                tab_id: tid,
                stream_offset,
                data,
            }) => {
                assert_eq!(tid, tab_id);
                assert_eq!(stream_offset, next_expected_wire);
                next_expected_wire += data.len() as u64;
                paused_bytes += data.len();
            },
            Some(ServerFrame::Control(ServerControl::Event { seq, event })) => {
                replica.apply(seq, &event)?;
            },
            other => panic!("unexpected frame while filling 256-KiB window: {other:?}"),
        }
    }
    assert_eq!(
        paused_bytes, DEFAULT_FLOW_WINDOW_BYTES,
        "client must pause at exact 256-KiB flow window before sending 0x04 acks"
    );

    // While 0x02 output is paused at 256 KiB (with >4 MiB spilled to RingLog), a `0x01` RPC
    // MUST still succeed immediately without starvation AND without extra 0x02 bytes leaking.
    let rpc_started = Instant::now();
    client
        .send_control(&ClientControl::Request {
            id: RequestId::new(4),
            op: RequestOp::GetSnapshot,
        })
        .await?;
    match client.next_frame(Duration::from_secs(2)).await? {
        Some(ServerFrame::Control(ServerControl::Response {
            id,
            result: Ok(ResponseBody::Snapshot { .. }),
        })) if id == RequestId::new(4) => {},
        other => panic!("expected immediate 0x01 Snapshot while 0x02 paused, got {other:?}"),
    }
    assert!(
        rpc_started.elapsed() < Duration::from_millis(500),
        "0x01 RPC took {:?} while 0x02 flow window was full",
        rpc_started.elapsed()
    );

    // Acknowledge delivered bytes and drain the full 4.6-MiB spill/refill stream cleanly.
    client.send_terminal_ack(tab_id, next_expected_wire).await?;
    let mut total_bytes = paused_bytes;
    let mut tail_window = Vec::new();
    let drain_deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < drain_deadline {
        match client.next_frame(Duration::from_secs(3)).await? {
            Some(ServerFrame::TerminalOutput {
                tab_id: tid,
                stream_offset,
                data,
            }) => {
                assert_eq!(tid, tab_id);
                assert_eq!(stream_offset, next_expected_wire);
                next_expected_wire += data.len() as u64;
                total_bytes += data.len();
                tail_window.extend_from_slice(&data);
                if tail_window.len() > 256 {
                    let drop_n = tail_window.len() - 256;
                    tail_window.drain(..drop_n);
                }
                client.send_terminal_ack(tab_id, next_expected_wire).await?;
                if tail_window.windows(footer.len()).any(|w| w == footer) {
                    break;
                }
            },
            Some(ServerFrame::Control(ServerControl::Event { seq, event })) => {
                replica.apply(seq, &event)?;
            },
            other => panic!("unexpected frame while draining RingLog spill: {other:?}"),
        }
    }

    assert!(
        tail_window.windows(footer.len()).any(|w| w == footer),
        "expected RingLog spill/refill to deliver full 4.6-MiB payload ending in footer"
    );
    assert!(
        total_bytes >= payload.len(),
        "expected at least {} streamed bytes, got {total_bytes}",
        payload.len()
    );

    client
        .send_control(&ClientControl::Request {
            id: RequestId::new(5),
            op: RequestOp::CloseTerminalTab { tab_id },
        })
        .await?;
    loop {
        match client.next_frame(Duration::from_secs(5)).await? {
            Some(ServerFrame::Control(ServerControl::Response {
                id,
                result: Ok(ResponseBody::Ack),
            })) if id == RequestId::new(5) => break,
            _ => {},
        }
    }

    let _ = shutdown_tx.send(());
    server_task.await??;
    fs::remove_dir_all(&root)?;
    Ok(())
}

#[tokio::test]
async fn terminal_large_paste_crc32_backpressure_and_half_close_after_buffered_input()
-> Result<(), Box<dyn core::error::Error>> {
    let root = make_test_root("term-paste")?;
    let home = root.join("home");
    fs::create_dir_all(&home)?;

    let paste_len: usize = 1_572_864;
    let paste_payload: Vec<u8> = (0..paste_len).map(|i| b'A' + (i % 26) as u8).collect();
    let ref_file = root.join("paste.ref");
    fs::write(&ref_file, &paste_payload)?;
    let cksum_out = Command::new("cksum").arg(&ref_file).output()?;
    assert!(cksum_out.status.success());
    let cksum_str = String::from_utf8(cksum_out.stdout)?;
    let mut parts = cksum_str.split_whitespace();
    let expected_crc = parts.next().expect("crc").to_owned();
    let expected_len = parts.next().expect("len").to_owned();
    let expected_cksum_pair = format!("{expected_crc} {expected_len}");

    let paths = AtcdPaths::from_roots(home, root.join("cfg"), root.join("state"));
    let cfg = AtcdConfig {
        machine_name: MachineName::try_new("paste-host")?,
        listen: ListenConfig {
            unix_socket: true,
            tcp: None,
        },
        harnesses: HarnessesConfig::default(),
    };
    let opts = terminal_serve_options("boot-term-paste", &[])?;

    let server = DaemonServer::bind(paths, cfg, opts)?;
    let sock_path = server.bound_unix_socket_path().expect("unix").to_path_buf();

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_task = tokio::spawn(async move {
        server
            .run_until(async move {
                let _ = shutdown_rx.await;
            })
            .await
    });

    let mut observer = connect_unix(&sock_path).await?;
    let (_, mut replica) = observer.handshake_and_subscribe(RequestId::new(1)).await?;
    let ws_id =
        create_workspace_via_client(&mut observer, &mut replica, RequestId::new(2), "paste-ws")
            .await?;

    observer
        .send_control(&ClientControl::Request {
            id: RequestId::new(3),
            op: RequestOp::CreateTerminalTab {
                workspace_id: ws_id,
                cols: 80,
                rows: 24,
                pixel_w: 640,
                pixel_h: 480,
            },
        })
        .await?;
    let mut tab_id = None;
    let mut saw_evt = false;
    while tab_id.is_none() || !saw_evt {
        match observer.next_frame(Duration::from_secs(5)).await? {
            Some(ServerFrame::Control(ServerControl::Event { seq, event })) => {
                replica.apply(seq, &event)?;
                saw_evt = true;
            },
            Some(ServerFrame::Control(ServerControl::Response {
                id,
                result: Ok(ResponseBody::Tab(tab)),
            })) if id == RequestId::new(3) => {
                tab_id = Some(tab.tab_id);
            },
            other => panic!("unexpected frame during CreateTerminalTab: {other:?}"),
        }
    }
    let tab_id = tab_id.expect("tab created");

    let setup_cmd = format!(
        "stty -icanon -echo min 1 time 0; k=RDY; printf '\\n%s=OK:END\\n' \"$k\"; out=$(head -c {paste_len} | cksum); k=CK; printf '\\n%s=%s:END\\n' \"$k\" \"$out\"\n"
    );
    observer
        .send_terminal_input(tab_id, setup_cmd.as_bytes())
        .await?;

    let mut obs_buf = Vec::new();
    let rdy_deadline = Instant::now() + Duration::from_secs(5);
    while extract_marked_value(&obs_buf, "RDY").as_deref() != Some("OK")
        && Instant::now() < rdy_deadline
    {
        if let Some(ServerFrame::TerminalOutput {
            stream_offset,
            data,
            ..
        }) = observer.next_frame(Duration::from_secs(3)).await?
        {
            obs_buf.extend_from_slice(&data);
            observer
                .send_terminal_ack(tab_id, stream_offset + data.len() as u64)
                .await?;
        }
    }
    assert_eq!(extract_marked_value(&obs_buf, "RDY").as_deref(), Some("OK"));

    let sock_for_paste = sock_path.clone();
    let paste_task = tokio::spawn(async move {
        let mut paster = connect_unix(&sock_for_paste)
            .await
            .map_err(|e| e.to_string())?;
        paster
            .send_control(&ClientControl::Hello {
                protocol_version: PROTOCOL_VERSION,
                auth_token: None,
            })
            .await
            .map_err(|e| e.to_string())?;
        let _ = paster
            .next_control(Duration::from_secs(3))
            .await
            .map_err(|e| e.to_string())?;
        for chunk in paste_payload.chunks(32_768) {
            paster
                .send_terminal_input(tab_id, chunk)
                .await
                .map_err(|e| e.to_string())?;
        }
        paster.shutdown_write().await.map_err(|e| e.to_string())?;
        Ok::<(), String>(())
    });

    let ck_deadline = Instant::now() + Duration::from_secs(15);
    while extract_marked_value(&obs_buf, "CK").is_none() && Instant::now() < ck_deadline {
        if let Some(ServerFrame::TerminalOutput {
            stream_offset,
            data,
            ..
        }) = observer.next_frame(Duration::from_secs(5)).await?
        {
            obs_buf.extend_from_slice(&data);
            observer
                .send_terminal_ack(tab_id, stream_offset + data.len() as u64)
                .await?;
        }
    }
    paste_task.await?.map_err(std::io::Error::other)?;

    let actual_ck = extract_marked_value(&obs_buf, "CK").expect("expected CK marker");
    let actual_pair = actual_ck
        .split_whitespace()
        .take(2)
        .collect::<Vec<_>>()
        .join(" ");
    assert_eq!(
        actual_pair, expected_cksum_pair,
        "1.5-MiB multi-frame paste CRC-32 mismatch under backpressure + half-close"
    );

    observer
        .send_control(&ClientControl::Request {
            id: RequestId::new(4),
            op: RequestOp::CloseTerminalTab { tab_id },
        })
        .await?;
    loop {
        match observer.next_frame(Duration::from_secs(5)).await? {
            Some(ServerFrame::Control(ServerControl::Response {
                id,
                result: Ok(ResponseBody::Ack),
            })) if id == RequestId::new(4) => break,
            _ => {},
        }
    }

    let _ = shutdown_tx.send(());
    server_task.await??;
    fs::remove_dir_all(&root)?;
    Ok(())
}

#[tokio::test]
async fn terminal_sigstop_paused_holder_survives_restart_reattaches_sanitized_and_closes_sighup_job()
-> Result<(), Box<dyn core::error::Error>> {
    let root = make_test_root("term-sigstop")?;
    let home = root.join("home");
    let ws_dir = home.join("stop-ws");
    fs::create_dir_all(&ws_dir)?;
    let trigger_file = root.join("emit-offline.trigger");
    let offline_done_file = root.join("offline-emitted.done");

    let paths = AtcdPaths::from_roots(home, root.join("cfg"), root.join("state"));
    let cfg = AtcdConfig {
        machine_name: MachineName::try_new("stop-host")?,
        listen: ListenConfig {
            unix_socket: true,
            tcp: None,
        },
        harnesses: HarnessesConfig::default(),
    };

    let opts1 = terminal_serve_options("boot-sigstop", &["-m"])?;
    let server1 = DaemonServer::bind(paths.clone(), cfg.clone(), opts1)?;
    let sock_path = server1
        .bound_unix_socket_path()
        .expect("unix")
        .to_path_buf();
    let (sd1_tx, sd1_rx) = oneshot::channel::<()>();
    let task1 = tokio::spawn(async move {
        server1
            .run_until(async move {
                let _ = sd1_rx.await;
            })
            .await
    });

    let mut c1 = connect_unix(&sock_path).await?;
    let (_, mut r1) = c1.handshake_and_subscribe(RequestId::new(1)).await?;
    let ws_id = create_workspace_via_client(&mut c1, &mut r1, RequestId::new(2), "stop-ws").await?;

    c1.send_control(&ClientControl::Request {
        id: RequestId::new(3),
        op: RequestOp::CreateTerminalTab {
            workspace_id: ws_id,
            cols: 80,
            rows: 24,
            pixel_w: 640,
            pixel_h: 480,
        },
    })
    .await?;
    let mut tab_id = None;
    let mut saw_evt = false;
    while tab_id.is_none() || !saw_evt {
        match c1.next_frame(Duration::from_secs(5)).await? {
            Some(ServerFrame::Control(ServerControl::Event { seq, event })) => {
                r1.apply(seq, &event)?;
                saw_evt = true;
            },
            Some(ServerFrame::Control(ServerControl::Response {
                id,
                result: Ok(ResponseBody::Tab(tab)),
            })) if id == RequestId::new(3) => {
                tab_id = Some(tab.tab_id);
            },
            other => panic!("unexpected frame: {other:?}"),
        }
    }
    let tab_id = tab_id.expect("tab created");

    // Disable TTY echo and avoid `!` in interactive `/bin/sh -m` (bash 3.2 history expansion)
    // so echoed command characters can never interleave into `\nBGPID=...:END` output markers.
    let cmd = format!(
        "stty -echo\n/bin/sh -c 'trap \"\" HUP; k=BGPID; printf \"\\n%s=%s:END\\n\" \"$k\" \"$$\"; while :; do sleep 1; done' &\n/bin/sh -c 'until [ -f \"{}\" ]; do sleep 0.02; done; printf \"\\033[6nOFFLINE_SANITIZED_OK\\n\"; : > \"{}\"' &\nk=SHPID; printf '\\n%s=%s:END\\n' \"$k\" \"$$\"\n",
        trigger_file.display(),
        offline_done_file.display(),
    );
    c1.send_terminal_input(tab_id, cmd.as_bytes()).await?;

    let mut out1 = Vec::new();
    let dl = Instant::now() + Duration::from_secs(5);
    while (extract_marked_value(&out1, "SHPID").is_none()
        || extract_marked_value(&out1, "BGPID").is_none())
        && Instant::now() < dl
    {
        match c1.next_frame(Duration::from_secs(3)).await {
            Ok(Some(ServerFrame::TerminalOutput {
                stream_offset,
                data,
                ..
            })) => {
                out1.extend_from_slice(&data);
                c1.send_terminal_ack(tab_id, stream_offset + data.len() as u64)
                    .await?;
            },
            Ok(other) => {
                return Err(format!(
                    "stage1 PIDS unexpected frame {other:?}; out1={:?}",
                    String::from_utf8_lossy(&out1)
                )
                .into());
            },
            Err(err) => {
                return Err(format!(
                    "stage1 PIDS timeout ({err}); out1={:?}",
                    String::from_utf8_lossy(&out1)
                )
                .into());
            },
        }
    }
    let shell_pid: i32 = extract_marked_value(&out1, "SHPID")
        .expect("SHPID marker")
        .parse()?;
    let bg_pid: i32 = extract_marked_value(&out1, "BGPID")
        .expect("BGPID marker")
        .parse()?;

    drop(c1);
    let _ = sd1_tx.send(());
    task1.await??;

    let holder_pid = {
        let store = StateStore::open(&paths.state_db_path)?;
        store
            .get_tab(tab_id)?
            .expect("tab persisted")
            .holder_pid
            .expect("holder_pid persisted")
            .as_raw()
    };

    // Trigger offline output containing `\x1b[6n` while Daemon #1 is stopped and confirm
    // `pty-holder` has drained it into on-disk `RingLog` BEFORE pausing `pty-holder` with SIGSTOP.
    fs::write(&trigger_file, b"go")?;
    let emit_dl = Instant::now() + Duration::from_secs(5);
    while Instant::now() < emit_dl {
        if offline_done_file.exists()
            && let Ok(retained) = atcd::terminal::ring_log::RingLog::read_retained_from_dir(
                &paths.tab_scrollback_dir(tab_id),
            )
            && retained
                .bytes
                .windows(b"OFFLINE_SANITIZED_OK".len())
                .any(|w| w == b"OFFLINE_SANITIZED_OK")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert!(
        atcd::terminal::ring_log::RingLog::read_retained_from_dir(
            &paths.tab_scrollback_dir(tab_id),
        )?
        .bytes
        .windows(b"OFFLINE_SANITIZED_OK".len())
        .any(|w| w == b"OFFLINE_SANITIZED_OK"),
        "pty-holder should drain offline output into RingLog while atcd serve is stopped"
    );

    // Pause `pty-holder` with SIGSTOP BEFORE Daemon #2 starts!
    kill(Pid::from_raw(holder_pid), Signal::SIGSTOP)?;
    assert!(wait_until_pid_stopped(holder_pid, Duration::from_secs(2)).await);

    let mut opts2 = terminal_serve_options("boot-sigstop", &["-m"])?;
    opts2.startup_reattach_timeout = Duration::from_millis(250);
    let server2 = DaemonServer::bind(paths.clone(), cfg, opts2)?;
    let sock_path2 = server2
        .bound_unix_socket_path()
        .expect("unix")
        .to_path_buf();
    let (sd2_tx, sd2_rx) = oneshot::channel::<()>();
    let task2 = tokio::spawn(async move {
        server2
            .run_until(async move {
                let _ = sd2_rx.await;
            })
            .await
    });

    let mut c2 = connect_unix(&sock_path2).await?;
    let (_, r2) = c2.handshake_and_subscribe(RequestId::new(1)).await?;
    assert!(
        r2.snapshot().tabs.iter().any(|t| t.tab_id == tab_id),
        "SIGSTOP-paused holder tab must survive startup reattachment timeout"
    );

    // Attach while holder is still paused, then send SIGCONT so supervisor reconnects and live
    // I/O resumes alongside sanitized offline scrollback replay.
    c2.send_control(&ClientControl::Request {
        id: RequestId::new(2),
        op: RequestOp::AttachTerminalTab { tab_id },
    })
    .await?;
    match c2.next_frame(Duration::from_secs(3)).await? {
        Some(ServerFrame::Control(ServerControl::Response {
            id,
            result: Ok(ResponseBody::TerminalAttached { .. }),
        })) if id == RequestId::new(2) => {},
        other => panic!("expected TerminalAttached, got {other:?}"),
    }

    kill(Pid::from_raw(holder_pid), Signal::SIGCONT)?;

    // Send a live marker after SIGCONT to prove the background supervisor reconnected cleanly!
    c2.send_terminal_input(tab_id, b"k=RESUMED; printf '\\n%s=YES:END\\n' \"$k\"\n")
        .await?;

    let mut replay_out = Vec::new();
    let replay_dl = Instant::now() + Duration::from_secs(5);
    while (!replay_out
        .windows(b"OFFLINE_SANITIZED_OK".len())
        .any(|w| w == b"OFFLINE_SANITIZED_OK")
        || extract_marked_value(&replay_out, "RESUMED").as_deref() != Some("YES"))
        && Instant::now() < replay_dl
    {
        match c2.next_frame(Duration::from_secs(3)).await {
            Ok(Some(ServerFrame::TerminalOutput {
                stream_offset,
                data,
                ..
            })) => {
                replay_out.extend_from_slice(&data);
                c2.send_terminal_ack(tab_id, stream_offset + data.len() as u64)
                    .await?;
            },
            Ok(other) => {
                return Err(format!(
                    "unexpected frame during SIGCONT replay: {other:?}; replay_out={:?}",
                    String::from_utf8_lossy(&replay_out)
                )
                .into());
            },
            Err(err) => {
                return Err(format!(
                    "SIGCONT replay wait failed ({err}); replay_out={:?}",
                    String::from_utf8_lossy(&replay_out)
                )
                .into());
            },
        }
    }
    assert!(
        replay_out
            .windows(b"OFFLINE_SANITIZED_OK".len())
            .any(|w| w == b"OFFLINE_SANITIZED_OK"),
        "reattached client must receive offline scrollback after SIGCONT"
    );
    assert_eq!(
        extract_marked_value(&replay_out, "RESUMED").as_deref(),
        Some("YES"),
        "background supervisor must reconnect and forward live input after SIGCONT"
    );
    assert!(
        !replay_out
            .windows(b"\x1b[6n".len())
            .any(|w| w == b"\x1b[6n"),
        "offline scrollback must sanitize \\x1b[6n cursor position queries"
    );

    // Pause `pty-holder` with SIGSTOP AGAIN, then invoke CloseTerminalTab.
    kill(Pid::from_raw(holder_pid), Signal::SIGSTOP)?;
    assert!(wait_until_pid_stopped(holder_pid, Duration::from_secs(2)).await);

    c2.send_control(&ClientControl::Request {
        id: RequestId::new(3),
        op: RequestOp::CloseTerminalTab { tab_id },
    })
    .await?;
    loop {
        match c2.next_frame(Duration::from_secs(5)).await? {
            Some(ServerFrame::Control(ServerControl::Response {
                id,
                result: Ok(ResponseBody::Ack),
            })) if id == RequestId::new(3) => break,
            Some(ServerFrame::Control(ServerControl::Event { .. }))
            | Some(ServerFrame::TerminalOutput { .. }) => {},
            other => panic!("unexpected frame closing SIGSTOP-paused tab: {other:?}"),
        }
    }

    assert!(
        wait_for_process_exit(holder_pid, Duration::from_secs(3)).await,
        "paused pty-holder {holder_pid} must exit after CloseTerminalTab"
    );
    assert!(
        wait_for_process_exit(shell_pid, Duration::from_secs(3)).await,
        "shell {shell_pid} must exit after CloseTerminalTab"
    );
    assert!(
        wait_for_process_exit(bg_pid, Duration::from_secs(3)).await,
        "SIGHUP-ignoring background job {bg_pid} must exit after CloseTerminalTab"
    );

    let _ = sd2_tx.send(());
    task2.await??;
    fs::remove_dir_all(&root)?;
    Ok(())
}

#[tokio::test]
async fn terminal_same_boot_restart_dead_pruning_orphan_sweep_and_simulated_reboot()
-> Result<(), Box<dyn core::error::Error>> {
    let root = make_test_root("term-restart")?;
    let home = root.join("home");
    fs::create_dir_all(&home)?;
    let paths = AtcdPaths::from_roots(home, root.join("cfg"), root.join("state"));
    let cfg = AtcdConfig {
        machine_name: MachineName::try_new("restart-host")?,
        listen: ListenConfig {
            unix_socket: true,
            tcp: None,
        },
        harnesses: HarnessesConfig::default(),
    };

    let server1 = DaemonServer::bind(
        paths.clone(),
        cfg.clone(),
        terminal_serve_options("boot-A", &[])?,
    )?;
    let sock1 = server1
        .bound_unix_socket_path()
        .expect("unix")
        .to_path_buf();
    let (sd1_tx, sd1_rx) = oneshot::channel::<()>();
    let task1 = tokio::spawn(async move {
        server1
            .run_until(async move {
                let _ = sd1_rx.await;
            })
            .await
    });

    let mut c1 = connect_unix(&sock1).await?;
    let (_, mut r1) = c1.handshake_and_subscribe(RequestId::new(1)).await?;
    let ws_id =
        create_workspace_via_client(&mut c1, &mut r1, RequestId::new(2), "restart-ws").await?;

    let mut created_tabs = Vec::new();
    for idx in 0..2_u64 {
        let req_id = RequestId::new(10 + idx);
        c1.send_control(&ClientControl::Request {
            id: req_id,
            op: RequestOp::CreateTerminalTab {
                workspace_id: ws_id,
                cols: 80,
                rows: 24,
                pixel_w: 640,
                pixel_h: 480,
            },
        })
        .await?;
        let mut tid = None;
        let mut saw_evt = false;
        while tid.is_none() || !saw_evt {
            match c1.next_frame(Duration::from_secs(5)).await? {
                Some(ServerFrame::Control(ServerControl::Event { seq, event })) => {
                    r1.apply(seq, &event)?;
                    if matches!(event, DaemonEvent::TabUpserted { .. }) {
                        saw_evt = true;
                    }
                },
                Some(ServerFrame::Control(ServerControl::Response {
                    id,
                    result: Ok(ResponseBody::Tab(tab)),
                })) if id == req_id => {
                    tid = Some(tab.tab_id);
                },
                Some(ServerFrame::TerminalOutput { .. }) => {},
                other => panic!("unexpected frame creating tab {idx}: {other:?}"),
            }
        }
        created_tabs.push(tid.expect("tab created"));
    }
    let tab_alive = created_tabs[0];
    let tab_dead = created_tabs[1];

    c1.send_terminal_input(
        tab_alive,
        b"k=ALIVE; printf '\\n%s=%s:END\\n' \"$k\" \"$$\"\n",
    )
    .await?;
    let mut alive_buf = Vec::new();
    let dl = Instant::now() + Duration::from_secs(5);
    while extract_marked_value(&alive_buf, "ALIVE").is_none() && Instant::now() < dl {
        if let Some(ServerFrame::TerminalOutput {
            tab_id,
            stream_offset,
            data,
        }) = c1.next_frame(Duration::from_secs(3)).await?
            && tab_id == tab_alive
        {
            alive_buf.extend_from_slice(&data);
            c1.send_terminal_ack(tab_alive, stream_offset + data.len() as u64)
                .await?;
        }
    }
    let alive_shell_pid: i32 = extract_marked_value(&alive_buf, "ALIVE")
        .expect("ALIVE marker")
        .parse()?;

    drop(c1);
    let _ = sd1_tx.send(());
    task1.await??;

    assert!(
        kill(Pid::from_raw(alive_shell_pid), None).is_ok(),
        "live shell PID {alive_shell_pid} must survive atcd serve shutdown"
    );

    let (alive_holder_pid, dead_holder_pid) = {
        let store = StateStore::open(&paths.state_db_path)?;
        let h_alive = store
            .get_tab(tab_alive)?
            .expect("tab_alive row")
            .holder_pid
            .expect("alive holder_pid")
            .as_raw();
        let h_dead = store
            .get_tab(tab_dead)?
            .expect("tab_dead row")
            .holder_pid
            .expect("dead holder_pid")
            .as_raw();
        (h_alive, h_dead)
    };
    kill(Pid::from_raw(dead_holder_pid), Signal::SIGKILL)?;
    assert!(wait_for_process_exit(dead_holder_pid, Duration::from_secs(3)).await);

    let orphan_tab_id = TabId::from_bytes([0xde; 16]);
    let orphan_spec = PtyHolderLaunchSpec {
        tab_id: orphan_tab_id,
        workspace_dir: paths.home_dir.join("restart-ws"),
        holder_socket_path: paths.holder_socket_path(orphan_tab_id),
        scrollback_dir: paths.tab_scrollback_dir(orphan_tab_id),
        initial_size: TerminalWindowSize::default(),
        shell: sh_shell_override(&[]),
        max_segment_payload_len: 65_536,
        shutdown_grace_ms: 300,
    };
    let mut orphan_spawned = spawn_pty_holder(atcd_bin(), &orphan_spec)?;
    let orphan_holder_pid = orphan_spawned.holder_pid.as_raw();

    let orphan_dir_only_id = TabId::from_bytes([0xef; 16]);
    let orphan_dir_only = paths.tab_scrollback_dir(orphan_dir_only_id);
    fs::create_dir_all(&orphan_dir_only)?;

    // Daemon #2 starts on SAME boot (`boot-A`).
    let server2 = DaemonServer::bind(
        paths.clone(),
        cfg.clone(),
        terminal_serve_options("boot-A", &[])?,
    )?;
    let sock2 = server2
        .bound_unix_socket_path()
        .expect("unix")
        .to_path_buf();
    let (sd2_tx, sd2_rx) = oneshot::channel::<()>();
    let task2 = tokio::spawn(async move {
        server2
            .run_until(async move {
                let _ = sd2_rx.await;
            })
            .await
    });

    let mut c2 = connect_unix(&sock2).await?;
    let (_, r2) = c2.handshake_and_subscribe(RequestId::new(1)).await?;
    assert_eq!(r2.snapshot().workspaces.len(), 1);
    assert_eq!(r2.snapshot().tabs.len(), 1);
    assert_eq!(r2.snapshot().tabs[0].tab_id, tab_alive);
    assert!(!paths.holder_socket_path(tab_dead).exists());
    assert!(!paths.tab_scrollback_dir(tab_dead).exists());
    assert!(!paths.holder_socket_path(orphan_tab_id).exists());
    assert!(!paths.tab_scrollback_dir(orphan_tab_id).exists());
    assert!(!orphan_dir_only.exists());

    let _ = tokio::task::spawn_blocking(move || orphan_spawned.child.wait()).await?;
    assert!(wait_for_process_exit(orphan_holder_pid, Duration::from_secs(3)).await);

    c2.send_control(&ClientControl::Request {
        id: RequestId::new(2),
        op: RequestOp::AttachTerminalTab { tab_id: tab_alive },
    })
    .await?;
    match c2.next_frame(Duration::from_secs(3)).await? {
        Some(ServerFrame::Control(ServerControl::Response {
            id,
            result: Ok(ResponseBody::TerminalAttached { ring_offset }),
        })) if id == RequestId::new(2) => {
            assert!(
                ring_offset > 0,
                "expected non-empty retained scrollback offset"
            );
        },
        other => panic!("expected TerminalAttached, got {other:?}"),
    }

    c2.send_terminal_input(
        tab_alive,
        b"k=STILL; printf '\\n%s=%s:END\\n' \"$k\" \"$$\"\n",
    )
    .await?;
    let mut reattach_buf = Vec::new();
    let dl = Instant::now() + Duration::from_secs(5);
    while (extract_marked_value(&reattach_buf, "ALIVE").is_none()
        || extract_marked_value(&reattach_buf, "STILL").is_none())
        && Instant::now() < dl
    {
        if let Some(ServerFrame::TerminalOutput {
            stream_offset,
            data,
            ..
        }) = c2.next_frame(Duration::from_secs(3)).await?
        {
            reattach_buf.extend_from_slice(&data);
            c2.send_terminal_ack(tab_alive, stream_offset + data.len() as u64)
                .await?;
        }
    }
    assert_eq!(
        extract_marked_value(&reattach_buf, "ALIVE").as_deref(),
        Some(alive_shell_pid.to_string().as_str()),
        "historical scrollback marker must replay after same-boot restart"
    );
    assert_eq!(
        extract_marked_value(&reattach_buf, "STILL").as_deref(),
        Some(alive_shell_pid.to_string().as_str()),
        "reattached terminal must talk to the exact same surviving shell PID"
    );

    drop(c2);
    let _ = sd2_tx.send(());
    task2.await??;

    // Daemon #3 starts with a NEW boot ID (`boot-B`), simulating an OS reboot.
    let server3 = DaemonServer::bind(paths.clone(), cfg, terminal_serve_options("boot-B", &[])?)?;
    let sock3 = server3
        .bound_unix_socket_path()
        .expect("unix")
        .to_path_buf();
    let (sd3_tx, sd3_rx) = oneshot::channel::<()>();
    let task3 = tokio::spawn(async move {
        server3
            .run_until(async move {
                let _ = sd3_rx.await;
            })
            .await
    });

    let mut c3 = connect_unix(&sock3).await?;
    let (_, r3) = c3.handshake_and_subscribe(RequestId::new(1)).await?;
    assert_eq!(r3.snapshot().workspaces.len(), 1);
    assert_eq!(r3.snapshot().workspaces[0].workspace_id, ws_id);
    assert!(
        r3.snapshot().tabs.is_empty(),
        "simulated OS reboot must restore persisted workspace with 0 open tabs"
    );
    assert_eq!(fs::read_dir(&paths.holders_dir)?.count(), 0);
    assert_eq!(fs::read_dir(&paths.scrollback_dir)?.count(), 0);

    drop(c3);
    let _ = sd3_tx.send(());
    task3.await??;

    // Clean up host test processes from `tab_alive` (since reboot was simulated).
    let _ = kill(Pid::from_raw(alive_holder_pid), Signal::SIGKILL);
    tokio::task::spawn_blocking(move || {
        terminate_session_process_groups(
            Pid::from_raw(alive_shell_pid),
            &[],
            Duration::from_millis(200),
        );
    })
    .await?;

    fs::remove_dir_all(&root)?;
    Ok(())
}

#[tokio::test]
async fn orphan_sweep_preserves_paused_live_orphan_and_cleans_up_after_sigcont()
-> Result<(), Box<dyn core::error::Error>> {
    let root = make_test_root("orphan-paused")?;
    let home = root.join("home");
    let ws_dir = home.join("ws");
    fs::create_dir_all(&ws_dir)?;
    let paths = AtcdPaths::from_roots(home, root.join("cfg"), root.join("state"));
    paths.ensure_state_dirs()?;

    let orphan_id = TabId::from_bytes([0xcc; 16]);
    let spec = PtyHolderLaunchSpec {
        tab_id: orphan_id,
        workspace_dir: ws_dir,
        holder_socket_path: paths.holder_socket_path(orphan_id),
        scrollback_dir: paths.tab_scrollback_dir(orphan_id),
        initial_size: TerminalWindowSize::default(),
        shell: sh_shell_override(&[]),
        max_segment_payload_len: 65_536,
        shutdown_grace_ms: 300,
    };
    let mut spawned = spawn_pty_holder(atcd_bin(), &spec)?;
    let holder_pid = spawned.holder_pid.as_raw();

    // Pause the live orphan with SIGSTOP so the 200-ms orphan sweep times out.
    kill(Pid::from_raw(holder_pid), Signal::SIGSTOP)?;
    assert!(wait_until_pid_stopped(holder_pid, Duration::from_secs(2)).await);

    atcd::terminal::tab::sweep_same_boot_orphans(
        &paths,
        &std::collections::HashSet::new(),
        Duration::from_millis(300),
    )
    .await;

    // Socket and scrollback MUST remain intact so a later sweep can still reach and terminate it.
    assert!(
        paths.holder_socket_path(orphan_id).exists(),
        "paused live orphan socket must not be unlinked on timeout"
    );
    assert!(
        paths.tab_scrollback_dir(orphan_id).exists(),
        "paused live orphan scrollback must not be deleted on timeout"
    );

    // Resume with SIGCONT and sweep again: now the orphan is terminated and cleaned up cleanly.
    kill(Pid::from_raw(holder_pid), Signal::SIGCONT)?;
    atcd::terminal::tab::sweep_same_boot_orphans(
        &paths,
        &std::collections::HashSet::new(),
        Duration::from_millis(300),
    )
    .await;

    let _ = tokio::task::spawn_blocking(move || spawned.child.wait()).await?;
    assert!(wait_for_process_exit(holder_pid, Duration::from_secs(3)).await);
    assert!(!paths.holder_socket_path(orphan_id).exists());
    assert!(!paths.tab_scrollback_dir(orphan_id).exists());

    fs::remove_dir_all(&root)?;
    Ok(())
}

#[tokio::test]
async fn shutdown_terminates_multiple_concurrent_in_flight_creates_with_sighup_jobs_in_parallel()
-> Result<(), Box<dyn core::error::Error>> {
    let root = make_test_root("shutdown-creates")?;
    let home = root.join("home");
    fs::create_dir_all(&home)?;
    let paths = AtcdPaths::from_roots(home, root.join("cfg"), root.join("state"));

    let started_dir = root.join("started");
    fs::create_dir_all(&started_dir)?;
    let release_file = root.join("release.go");
    let pids_file = root.join("shell.pids");

    // Gate each `pty-holder` launch inside `spawn_blocking` until `release_file` appears.
    let gated_atcd = root.join("gated-atcd.sh");
    write_executable_script(
        &gated_atcd,
        &format!(
            "#!/bin/sh\n: > '{}'/\"$$\"\nwhile [ ! -f '{}' ]; do sleep 0.01; done\nexec '{}' \"$@\"\n",
            started_dir.display(),
            release_file.display(),
            atcd_bin().display(),
        ),
    )?;

    let cfg = AtcdConfig {
        machine_name: MachineName::try_new("shutdown-host")?,
        listen: ListenConfig {
            unix_socket: true,
            tcp: None,
        },
        harnesses: HarnessesConfig::default(),
    };
    let mut opts = terminal_serve_options("boot-shutdown-creates", &[])?;
    opts.atcd_executable_override = Some(gated_atcd);
    // 1.2s grace per tab: 3 sequential teardowns (> 3.6s) would blow a shared 3s timeout, whereas
    // parallel cleanup finishes cleanly for all 3 unpersisted holders.
    opts.terminal_shutdown_grace = Duration::from_millis(1_200);
    opts.terminal_shell_override = Some(HolderShellCommand::Custom {
        program: PathBuf::from("/bin/sh"),
        args: vec![
            "-c".to_owned(),
            format!(
                "trap '' HUP; printf '%s\\n' \"$$\" >> '{}'; while :; do sleep 1; done",
                pids_file.display()
            ),
        ],
        attach_ctty: true,
    });

    let server = DaemonServer::bind(paths.clone(), cfg, opts)?;
    let sock_path = server.bound_unix_socket_path().expect("unix").to_path_buf();
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_task = tokio::spawn(async move {
        server
            .run_until(async move {
                let _ = shutdown_rx.await;
            })
            .await
    });

    let mut client = connect_unix(&sock_path).await?;
    let (_, mut replica) = client.handshake_and_subscribe(RequestId::new(1)).await?;
    let ws_id =
        create_workspace_via_client(&mut client, &mut replica, RequestId::new(2), "create-sd")
            .await?;

    // Launch 3 concurrent CreateTerminalTab requests that all pause inside `spawn_blocking`.
    for idx in 0..3_u64 {
        client
            .send_control(&ClientControl::Request {
                id: RequestId::new(10 + idx),
                op: RequestOp::CreateTerminalTab {
                    workspace_id: ws_id,
                    cols: 80,
                    rows: 24,
                    pixel_w: 640,
                    pixel_h: 480,
                },
            })
            .await?;
    }

    let gate_dl = Instant::now() + Duration::from_secs(3);
    while fs::read_dir(&started_dir)?.count() < 3 && Instant::now() < gate_dl {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        fs::read_dir(&started_dir)?.count(),
        3,
        "all 3 CreateTerminalTab spawns should be in flight inside spawn_blocking"
    );

    // Trigger daemon shutdown FIRST, then release the spawn gate so all 3 holders finish starting
    // during shutdown and must be terminated cleanly in parallel without leaking shells.
    let _ = shutdown_tx.send(());
    tokio::time::sleep(Duration::from_millis(30)).await;
    fs::write(&release_file, b"go")?;

    tokio::time::timeout(Duration::from_secs(10), server_task).await???;

    // Zero unpersisted tabs, sockets, scrollback dirs, or surviving SIGHUP-ignoring shells remain.
    let store = StateStore::open(&paths.state_db_path)?;
    assert!(store.list_tabs()?.is_empty());
    assert_eq!(fs::read_dir(&paths.holders_dir)?.count(), 0);
    assert_eq!(fs::read_dir(&paths.scrollback_dir)?.count(), 0);

    if let Ok(contents) = fs::read_to_string(&pids_file) {
        for line in contents.lines() {
            if let Ok(pid) = line.trim().parse::<i32>() {
                assert!(
                    wait_for_process_exit(pid, Duration::from_secs(3)).await,
                    "unpersisted SIGHUP-ignoring shell {pid} leaked past daemon shutdown"
                );
            }
        }
    }

    fs::remove_dir_all(&root)?;
    Ok(())
}

#[tokio::test]
async fn close_terminal_tab_remains_retryable_after_sqlite_delete_failure()
-> Result<(), Box<dyn core::error::Error>> {
    let root = make_test_root("close-retry")?;
    let home = root.join("home");
    fs::create_dir_all(&home)?;
    let paths = AtcdPaths::from_roots(home, root.join("cfg"), root.join("state"));
    let cfg = AtcdConfig {
        machine_name: MachineName::try_new("retry-host")?,
        listen: ListenConfig {
            unix_socket: true,
            tcp: None,
        },
        harnesses: HarnessesConfig::default(),
    };
    let opts = terminal_serve_options("boot-close-retry", &[])?;

    let server = DaemonServer::bind(paths.clone(), cfg, opts)?;
    let sock_path = server.bound_unix_socket_path().expect("unix").to_path_buf();
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_task = tokio::spawn(async move {
        server
            .run_until(async move {
                let _ = shutdown_rx.await;
            })
            .await
    });

    let mut client = connect_unix(&sock_path).await?;
    let (_, mut replica) = client.handshake_and_subscribe(RequestId::new(1)).await?;
    let ws_id =
        create_workspace_via_client(&mut client, &mut replica, RequestId::new(2), "retry-ws")
            .await?;

    client
        .send_control(&ClientControl::Request {
            id: RequestId::new(3),
            op: RequestOp::CreateTerminalTab {
                workspace_id: ws_id,
                cols: 80,
                rows: 24,
                pixel_w: 640,
                pixel_h: 480,
            },
        })
        .await?;
    let mut tab_id = None;
    let mut saw_evt = false;
    while tab_id.is_none() || !saw_evt {
        match client.next_frame(Duration::from_secs(5)).await? {
            Some(ServerFrame::Control(ServerControl::Event { seq, event })) => {
                replica.apply(seq, &event)?;
                saw_evt = true;
            },
            Some(ServerFrame::Control(ServerControl::Response {
                id,
                result: Ok(ResponseBody::Tab(tab)),
            })) if id == RequestId::new(3) => {
                tab_id = Some(tab.tab_id);
            },
            other => panic!("unexpected frame during CreateTerminalTab: {other:?}"),
        }
    }
    let tab_id = tab_id.expect("tab created");

    // Inject a deterministic transient SQLite failure on `DELETE FROM tabs`.
    let fault_conn = rusqlite::Connection::open(&paths.state_db_path)?;
    fault_conn.execute_batch(
        "CREATE TRIGGER test_fail_tab_delete
         BEFORE DELETE ON tabs
         BEGIN
             SELECT RAISE(ABORT, 'injected sqlite delete failure');
         END;",
    )?;

    // First CloseTerminalTab terminates the holder, then hits the injected SQLite failure.
    client
        .send_control(&ClientControl::Request {
            id: RequestId::new(4),
            op: RequestOp::CloseTerminalTab { tab_id },
        })
        .await?;
    loop {
        match client.next_frame(Duration::from_secs(5)).await? {
            Some(ServerFrame::Control(ServerControl::Response {
                id,
                result: Err(err),
            })) if id == RequestId::new(4) => {
                assert_eq!(err.code, RpcErrorCode::IoError);
                break;
            },
            Some(ServerFrame::TerminalOutput { .. }) => {},
            other => panic!("expected IoError from injected SQLite delete failure, got {other:?}"),
        }
    }

    // CloseWorkspace is still blocked by the persisted row until CloseTerminalTab is retried.
    client
        .send_control(&ClientControl::Request {
            id: RequestId::new(5),
            op: RequestOp::CloseWorkspace {
                workspace_id: ws_id,
            },
        })
        .await?;
    match client.next_control(Duration::from_secs(3)).await? {
        Some(ServerControl::Response {
            id,
            result: Err(err),
        }) if id == RequestId::new(5) => {
            assert_eq!(err.code, RpcErrorCode::WorkspaceHasOpenTabs);
            assert_eq!(err.open_tabs, Some(1));
        },
        other => panic!("expected WorkspaceHasOpenTabs before retry, got {other:?}"),
    }

    // Clear the transient SQLite fault and retry CloseTerminalTab: must succeed (NOT NotFound!)
    // and unblock CloseWorkspace.
    fault_conn.execute_batch("DROP TRIGGER test_fail_tab_delete;")?;
    drop(fault_conn);

    client
        .send_control(&ClientControl::Request {
            id: RequestId::new(6),
            op: RequestOp::CloseTerminalTab { tab_id },
        })
        .await?;
    let mut saw_removed = false;
    let mut saw_ack = false;
    while !saw_removed || !saw_ack {
        match client.next_frame(Duration::from_secs(5)).await? {
            Some(ServerFrame::Control(ServerControl::Event { seq, event })) => {
                replica.apply(seq, &event)?;
                if event == (DaemonEvent::TabRemoved { tab_id }) {
                    saw_removed = true;
                }
            },
            Some(ServerFrame::Control(ServerControl::Response {
                id,
                result: Ok(ResponseBody::Ack),
            })) if id == RequestId::new(6) => {
                saw_ack = true;
            },
            other => panic!("unexpected frame retrying CloseTerminalTab: {other:?}"),
        }
    }

    client
        .send_control(&ClientControl::Request {
            id: RequestId::new(7),
            op: RequestOp::CloseWorkspace {
                workspace_id: ws_id,
            },
        })
        .await?;
    let mut ws_closed = false;
    while !ws_closed {
        match client.next_frame(Duration::from_secs(3)).await? {
            Some(ServerFrame::Control(ServerControl::Event { seq, event })) => {
                replica.apply(seq, &event)?;
            },
            Some(ServerFrame::Control(ServerControl::Response {
                id,
                result: Ok(ResponseBody::Ack),
            })) if id == RequestId::new(7) => {
                ws_closed = true;
            },
            other => panic!("unexpected frame closing workspace after retry: {other:?}"),
        }
    }

    let _ = shutdown_tx.send(());
    server_task.await??;
    fs::remove_dir_all(&root)?;
    Ok(())
}

#[tokio::test]
async fn shutdown_reclaims_sigstop_paused_pre_readiness_holder_and_releases_lock()
-> Result<(), Box<dyn core::error::Error>> {
    let root = make_test_root("pre-ready-stop")?;
    let home = root.join("home");
    fs::create_dir_all(&home)?;
    let paths = AtcdPaths::from_roots(home, root.join("cfg"), root.join("state"));

    let pid_file = root.join("pre-ready.pid");
    let paused_holder = root.join("paused-pre-ready.sh");
    // Emits its PID to `pid_file` and never prints a readiness JSON line to stdout.
    write_executable_script(
        &paused_holder,
        &format!(
            "#!/bin/sh\nprintf '%s\\n' \"$$\" > '{}'\nwhile :; do sleep 1; done\n",
            pid_file.display()
        ),
    )?;

    let cfg = AtcdConfig {
        machine_name: MachineName::try_new("pre-ready-host")?,
        listen: ListenConfig {
            unix_socket: true,
            tcp: None,
        },
        harnesses: HarnessesConfig::default(),
    };
    let mut opts = terminal_serve_options("boot-pre-ready", &[])?;
    opts.atcd_executable_override = Some(paused_holder);
    // Deliberately long readiness timeout so shutdown must cancel immediately without waiting.
    opts.terminal_readiness_timeout = Duration::from_secs(30);

    let server = DaemonServer::bind(paths.clone(), cfg.clone(), opts.clone())?;
    let sock_path = server.bound_unix_socket_path().expect("unix").to_path_buf();
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_task = tokio::spawn(async move {
        server
            .run_until(async move {
                let _ = shutdown_rx.await;
            })
            .await
    });

    let mut client = connect_unix(&sock_path).await?;
    let (_, mut replica) = client.handshake_and_subscribe(RequestId::new(1)).await?;
    let ws_id =
        create_workspace_via_client(&mut client, &mut replica, RequestId::new(2), "pre-ready-ws")
            .await?;

    client
        .send_control(&ClientControl::Request {
            id: RequestId::new(3),
            op: RequestOp::CreateTerminalTab {
                workspace_id: ws_id,
                cols: 80,
                rows: 24,
                pixel_w: 640,
                pixel_h: 480,
            },
        })
        .await?;

    let dl = Instant::now() + Duration::from_secs(3);
    let pre_ready_pid: i32 = loop {
        if let Ok(raw) = fs::read_to_string(&pid_file)
            && let Ok(pid) = raw.trim().parse::<i32>()
        {
            break pid;
        }
        assert!(
            Instant::now() < dl,
            "timed out waiting for pre-readiness holder PID"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };

    // Pause the pre-readiness child with SIGSTOP and NEVER resume it from the test.
    kill(Pid::from_raw(pre_ready_pid), Signal::SIGSTOP)?;
    assert!(wait_until_pid_stopped(pre_ready_pid, Duration::from_secs(2)).await);

    // Daemon shutdown must cancel readiness waiting promptly, resume/terminate/reap the paused
    // child, unlink `atcd.sock`, and release `atcd.lock` so a replacement daemon can bind.
    let shutdown_started = Instant::now();
    let _ = shutdown_tx.send(());
    tokio::time::timeout(Duration::from_secs(4), server_task).await???;
    assert!(
        shutdown_started.elapsed() < Duration::from_secs(4),
        "daemon shutdown hung on SIGSTOP-paused pre-readiness holder"
    );
    assert!(
        wait_for_process_exit(pre_ready_pid, Duration::from_secs(3)).await,
        "SIGSTOP-paused pre-readiness holder {pre_ready_pid} was not terminated on shutdown"
    );
    assert!(!sock_path.exists());

    // Replacement daemon must acquire `atcd.lock` and bind `atcd.sock` cleanly right away.
    let replacement = DaemonServer::bind(paths, cfg, opts)?;
    drop(replacement);

    fs::remove_dir_all(&root)?;
    Ok(())
}

#[tokio::test]
async fn match_workspace_paths_completes_folders_tracks_open_workspaces_and_never_mutates_disk()
-> Result<(), Box<dyn core::error::Error>> {
    let root = make_test_root("match-ws")?;
    let home = root.join("home");
    let outside = root.join("outside");
    fs::create_dir_all(home.join("projects/alpha"))?;
    fs::create_dir_all(home.join("projects/alpine"))?;
    fs::create_dir_all(home.join("projects/beta"))?;
    fs::create_dir_all(&outside)?;
    fs::write(home.join("projects/readme.md"), b"doc")?;
    symlink(
        home.join("projects/alpha"),
        home.join("projects/alpha_link"),
    )?;
    symlink(&outside, home.join("projects/al_escape"))?;
    symlink(&outside, home.join("escape_root"))?;

    let paths = AtcdPaths::from_roots(home.clone(), root.join("cfg"), root.join("state"));
    let cfg = AtcdConfig {
        machine_name: MachineName::try_new("match-box")?,
        listen: ListenConfig {
            unix_socket: true,
            tcp: None,
        },
        harnesses: HarnessesConfig::default(),
    };
    let opts = ServeOptions {
        boot_id_override: Some(BootId::try_new("boot-match-test")?),
        ..ServeOptions::default()
    };

    let server = DaemonServer::bind(paths, cfg, opts)?;
    let sock_path = server.bound_unix_socket_path().expect("unix").to_path_buf();
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_task = tokio::spawn(async move {
        server
            .run_until(async move {
                let _ = shutdown_rx.await;
            })
            .await
    });

    let mut client = connect_unix(&sock_path).await?;
    let (_, mut replica) = client.handshake_and_subscribe(RequestId::new(1)).await?;

    // Open `projects/alpha` as a workspace.
    let ws_id = create_workspace_via_client(
        &mut client,
        &mut replica,
        RequestId::new(2),
        "projects/alpha",
    )
    .await?;

    // 1. Exact path on opened workspace and its in-home symlink alias both classify as `AlreadyOpened`.
    client
        .send_control(&ClientControl::Request {
            id: RequestId::new(3),
            op: RequestOp::MatchWorkspacePaths {
                sub_prefix: "projects/alpha".to_owned(),
            },
        })
        .await?;
    let resp_open = client
        .next_control(Duration::from_secs(2))
        .await?
        .ok_or("missing MatchWorkspacePaths response")?;
    match resp_open {
        ServerControl::Response {
            id,
            result: Ok(ResponseBody::WorkspacePathMatches(matched)),
        } if id == RequestId::new(3) => {
            assert_eq!(matched.normalized_sub_path.as_str(), "projects/alpha");
            assert_eq!(matched.exact_status, ExactPathStatus::AlreadyOpened);
            assert_eq!(matched.matches, vec![MatchedDirEntry {
                sub_path: HomeSubPath::try_new("projects/alpha_link")?,
                already_opened: true,
            }]);
        },
        other => return Err(format!("unexpected MatchWorkspacePaths response: {other:?}").into()),
    }

    // 2. Partial prefix returns `NewFolder`, omits escaping symlinks and files, marks open alias.
    client
        .send_control(&ClientControl::Request {
            id: RequestId::new(4),
            op: RequestOp::MatchWorkspacePaths {
                sub_prefix: "projects/al".to_owned(),
            },
        })
        .await?;
    let resp_prefix = client
        .next_control(Duration::from_secs(2))
        .await?
        .ok_or("missing prefix MatchWorkspacePaths response")?;
    match resp_prefix {
        ServerControl::Response {
            id,
            result: Ok(ResponseBody::WorkspacePathMatches(matched)),
        } if id == RequestId::new(4) => {
            assert_eq!(matched.normalized_sub_path.as_str(), "projects/al");
            assert_eq!(matched.exact_status, ExactPathStatus::NewFolder);
            assert_eq!(matched.matches, vec![
                MatchedDirEntry {
                    sub_path: HomeSubPath::try_new("projects/alpha")?,
                    already_opened: true,
                },
                MatchedDirEntry {
                    sub_path: HomeSubPath::try_new("projects/alpha_link")?,
                    already_opened: true,
                },
                MatchedDirEntry {
                    sub_path: HomeSubPath::try_new("projects/alpine")?,
                    already_opened: false,
                },
            ]);
        },
        other => return Err(format!("unexpected prefix response: {other:?}").into()),
    }

    // 3. Regular file reports `NotADirectory`; missing nested folder reports `NewFolder` without creating it.
    client
        .send_control(&ClientControl::Request {
            id: RequestId::new(5),
            op: RequestOp::MatchWorkspacePaths {
                sub_prefix: "projects/readme.md".to_owned(),
            },
        })
        .await?;
    let resp_file = client
        .next_control(Duration::from_secs(2))
        .await?
        .ok_or("missing file MatchWorkspacePaths response")?;
    assert!(matches!(
        resp_file,
        ServerControl::Response {
            id,
            result: Ok(ResponseBody::WorkspacePathMatches(ref m)),
        } if id == RequestId::new(5)
            && m.exact_status == ExactPathStatus::NotADirectory
            && m.matches.is_empty()
    ));

    client
        .send_control(&ClientControl::Request {
            id: RequestId::new(6),
            op: RequestOp::MatchWorkspacePaths {
                sub_prefix: "never_created/sub".to_owned(),
            },
        })
        .await?;
    let resp_new = client
        .next_control(Duration::from_secs(2))
        .await?
        .ok_or("missing NewFolder response")?;
    assert!(matches!(
        resp_new,
        ServerControl::Response {
            id,
            result: Ok(ResponseBody::WorkspacePathMatches(ref m)),
        } if id == RequestId::new(6)
            && m.exact_status == ExactPathStatus::NewFolder
            && m.matches.is_empty()
    ));
    assert!(
        !home.join("never_created").exists(),
        "MatchWorkspacePaths must never create missing directories"
    );

    // 4. Invalid prefixes and escaping symlinks return `RpcErrorCode::InvalidPath`.
    for (req_num, bad_prefix) in [
        (7_u64, "../outside"),
        (8_u64, "/etc"),
        (9_u64, "escape_root/child"),
    ] {
        client
            .send_control(&ClientControl::Request {
                id: RequestId::new(req_num),
                op: RequestOp::MatchWorkspacePaths {
                    sub_prefix: bad_prefix.to_owned(),
                },
            })
            .await?;
        let resp_err = client
            .next_control(Duration::from_secs(2))
            .await?
            .ok_or("missing InvalidPath response")?;
        assert!(matches!(
            resp_err,
            ServerControl::Response {
                id,
                result: Err(ref err),
            } if id == RequestId::new(req_num) && err.code == RpcErrorCode::InvalidPath
        ));
    }
    assert!(!outside.join("child").exists());

    // 5. Closing the workspace transitions `projects/alpha` back to `ExistingDirectory` and
    //    succeeds cleanly even on a half-closed client connection.
    client
        .send_control(&ClientControl::Request {
            id: RequestId::new(10),
            op: RequestOp::CloseWorkspace {
                workspace_id: ws_id,
            },
        })
        .await?;
    // Drain WorkspaceRemoved event + Ack response.
    let _ = client.next_control(Duration::from_secs(2)).await?;
    let _ = client.next_control(Duration::from_secs(2)).await?;

    let mut half_closed = connect_unix(&sock_path).await?;
    half_closed
        .send_control(&ClientControl::Hello {
            protocol_version: PROTOCOL_VERSION,
            auth_token: None,
        })
        .await?;
    half_closed
        .send_control(&ClientControl::Request {
            id: RequestId::new(11),
            op: RequestOp::MatchWorkspacePaths {
                sub_prefix: "projects/alpha_link".to_owned(),
            },
        })
        .await?;
    half_closed.shutdown_write().await?;

    let _hello = half_closed
        .next_control(Duration::from_secs(2))
        .await?
        .ok_or("missing Hello on half-closed client")?;
    let resp_after_close = half_closed
        .next_control(Duration::from_secs(2))
        .await?
        .ok_or("missing MatchWorkspacePaths response on half-closed client")?;
    assert!(matches!(
        resp_after_close,
        ServerControl::Response {
            id,
            result: Ok(ResponseBody::WorkspacePathMatches(ref m)),
        } if id == RequestId::new(11)
            && m.exact_status == ExactPathStatus::ExistingDirectory
    ));
    assert_eq!(
        half_closed.next_control(Duration::from_secs(2)).await?,
        None
    );

    let _ = shutdown_tx.send(());
    server_task.await??;
    fs::remove_dir_all(&root)?;
    Ok(())
}

#[tokio::test]
async fn read_and_write_file_enforce_boundaries_conflicts_mode_preservation_and_concurrency()
-> Result<(), Box<dyn core::error::Error>> {
    let root = make_test_root("file-ops")?;
    let home = root.join("home");
    let ws_dir = home.join("repo");
    let outside = root.join("outside");
    fs::create_dir_all(ws_dir.join("scripts"))?;
    fs::create_dir_all(&outside)?;

    let script_path = ws_dir.join("scripts/build.sh");
    let initial_text = "#!/bin/sh\necho \"hello\x07world\"\n";
    fs::write(&script_path, initial_text)?;
    fs::set_permissions(&script_path, fs::Permissions::from_mode(0o755))?;
    fs::write(ws_dir.join("binary.bin"), [0xff_u8, 0x00, 0xfe])?;

    let exact_max_path = ws_dir.join("exact_8mib.txt");
    let exact_max_text = "a".repeat(usize::try_from(MAX_EDITABLE_FILE_LEN)?);
    fs::write(&exact_max_path, &exact_max_text)?;

    let over_max_file = fs::File::create(ws_dir.join("over_8mib.txt"))?;
    over_max_file.set_len(MAX_EDITABLE_FILE_LEN + 1)?;
    drop(over_max_file);

    fs::write(outside.join("secret.txt"), "secret")?;
    symlink(outside.join("secret.txt"), ws_dir.join("escape.txt"))?;
    nix::unistd::mkfifo(
        &ws_dir.join("pipe.fifo"),
        nix::sys::stat::Mode::from_bits_truncate(0o600),
    )?;

    let paths = AtcdPaths::from_roots(home.clone(), root.join("cfg"), root.join("state"));
    let cfg = AtcdConfig {
        machine_name: MachineName::try_new("file-box")?,
        listen: ListenConfig {
            unix_socket: true,
            tcp: None,
        },
        harnesses: HarnessesConfig::default(),
    };
    let opts = ServeOptions {
        boot_id_override: Some(BootId::try_new("boot-fileops-test")?),
        ..ServeOptions::default()
    };

    let server = DaemonServer::bind(paths, cfg, opts)?;
    let sock_path = server.bound_unix_socket_path().expect("unix").to_path_buf();
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_task = tokio::spawn(async move {
        server
            .run_until(async move {
                let _ = shutdown_rx.await;
            })
            .await
    });

    let mut client1 = connect_unix(&sock_path).await?;
    let (_, mut replica1) = client1.handshake_and_subscribe(RequestId::new(1)).await?;
    let mut client2 = connect_unix(&sock_path).await?;
    let (_, _replica2) = client2.handshake_and_subscribe(RequestId::new(1)).await?;

    let ws_id =
        create_workspace_via_client(&mut client1, &mut replica1, RequestId::new(2), "repo").await?;
    // Drain WorkspaceUpserted broadcast on client2.
    let _ = client2.next_control(Duration::from_secs(2)).await?;

    // 1. Read UTF-8 file with control characters over Base64 wire encoding.
    let script_rel = RelFilePath::try_new("scripts/build.sh")?;
    client1
        .send_control(&ClientControl::Request {
            id: RequestId::new(3),
            op: RequestOp::ReadFile {
                workspace_id: ws_id,
                rel_path: script_rel.clone(),
            },
        })
        .await?;
    let v1_sha = match client1
        .next_control(Duration::from_secs(2))
        .await?
        .ok_or("missing ReadFile response")?
    {
        ServerControl::Response {
            id,
            result: Ok(ResponseBody::FileRead(FileReadResult::Utf8 { content, sha256 })),
        } if id == RequestId::new(3) => {
            assert_eq!(content, initial_text);
            sha256
        },
        other => return Err(format!("unexpected ReadFile response: {other:?}").into()),
    };

    // 2. Exact `8`-MiB file succeeds over Base64 wire framing; `8 MiB + 1` returns `TooLarge`;
    //    invalid UTF-8 returns `InvalidUtf8`.
    let exact_max_rel = RelFilePath::try_new("exact_8mib.txt")?;
    client1
        .send_control(&ClientControl::Request {
            id: RequestId::new(4),
            op: RequestOp::ReadFile {
                workspace_id: ws_id,
                rel_path: exact_max_rel.clone(),
            },
        })
        .await?;
    let exact_max_sha = match client1
        .next_control(Duration::from_secs(5))
        .await?
        .ok_or("missing 8-MiB ReadFile response")?
    {
        ServerControl::Response {
            id,
            result: Ok(ResponseBody::FileRead(FileReadResult::Utf8 { content, sha256 })),
        } if id == RequestId::new(4) => {
            assert_eq!(content.len(), usize::try_from(MAX_EDITABLE_FILE_LEN)?);
            sha256
        },
        other => return Err(format!("unexpected 8-MiB ReadFile response: {other:?}").into()),
    };

    // 2b. `WriteFile` at exact `8` MiB succeeds end-to-end; `8 MiB + 1` fails without modifying disk.
    let updated_exact_max = "b".repeat(usize::try_from(MAX_EDITABLE_FILE_LEN)?);
    client1
        .send_control(&ClientControl::Request {
            id: RequestId::new(15),
            op: RequestOp::WriteFile {
                workspace_id: ws_id,
                rel_path: exact_max_rel.clone(),
                content: updated_exact_max.clone(),
                expected_sha256: exact_max_sha,
            },
        })
        .await?;
    let updated_exact_max_sha = match client1
        .next_non_watch_control(Duration::from_secs(5))
        .await?
        .ok_or("missing 8-MiB WriteFile response")?
    {
        ServerControl::Response {
            id,
            result: Ok(ResponseBody::FileWritten(WriteFileResult::Saved { new_sha256 })),
        } if id == RequestId::new(15) => new_sha256,
        other => return Err(format!("unexpected 8-MiB WriteFile response: {other:?}").into()),
    };
    assert_eq!(fs::metadata(&exact_max_path)?.len(), MAX_EDITABLE_FILE_LEN);
    assert!(fs::read(&exact_max_path)?.iter().all(|&b| b == b'b'));

    let over_max_write = "c".repeat(usize::try_from(MAX_EDITABLE_FILE_LEN)? + 1);
    client1
        .send_control(&ClientControl::Request {
            id: RequestId::new(16),
            op: RequestOp::WriteFile {
                workspace_id: ws_id,
                rel_path: exact_max_rel,
                content: over_max_write,
                expected_sha256: updated_exact_max_sha,
            },
        })
        .await?;
    assert!(matches!(
        client1.next_non_watch_control(Duration::from_secs(5)).await?,
        Some(ServerControl::Response {
            id,
            result: Err(ref err),
        }) if id == RequestId::new(16) && err.code == RpcErrorCode::IoError
    ));
    // File on disk must remain untouched after rejecting `MAX_EDITABLE_FILE_LEN + 1` write.
    assert_eq!(fs::metadata(&exact_max_path)?.len(), MAX_EDITABLE_FILE_LEN);
    assert!(fs::read(&exact_max_path)?.iter().all(|&b| b == b'b'));

    client1
        .send_control(&ClientControl::Request {
            id: RequestId::new(5),
            op: RequestOp::ReadFile {
                workspace_id: ws_id,
                rel_path: RelFilePath::try_new("over_8mib.txt")?,
            },
        })
        .await?;
    assert!(matches!(
        client1.next_non_watch_control(Duration::from_secs(2)).await?,
        Some(ServerControl::Response {
            id,
            result: Ok(ResponseBody::FileRead(FileReadResult::NonEditable {
                reason: NonEditableReason::TooLarge,
                byte_len,
            })),
        }) if id == RequestId::new(5) && byte_len == MAX_EDITABLE_FILE_LEN + 1
    ));

    client1
        .send_control(&ClientControl::Request {
            id: RequestId::new(6),
            op: RequestOp::ReadFile {
                workspace_id: ws_id,
                rel_path: RelFilePath::try_new("binary.bin")?,
            },
        })
        .await?;
    assert!(matches!(
        client1.next_non_watch_control(Duration::from_secs(2)).await?,
        Some(ServerControl::Response {
            id,
            result: Ok(ResponseBody::FileRead(FileReadResult::NonEditable {
                reason: NonEditableReason::InvalidUtf8,
                byte_len: 3,
            })),
        }) if id == RequestId::new(6)
    ));

    // 3. Escaping symlink, FIFO, and directory reject with `InvalidPath`; missing file rejects `NotFound`.
    for (req_num, path_str, expected_code) in [
        (7_u64, "escape.txt", RpcErrorCode::InvalidPath),
        (8_u64, "pipe.fifo", RpcErrorCode::InvalidPath),
        (9_u64, "scripts", RpcErrorCode::InvalidPath),
        (10_u64, "missing.rs", RpcErrorCode::NotFound),
    ] {
        client1
            .send_control(&ClientControl::Request {
                id: RequestId::new(req_num),
                op: RequestOp::ReadFile {
                    workspace_id: ws_id,
                    rel_path: RelFilePath::try_new(path_str)?,
                },
            })
            .await?;
        assert!(matches!(
            client1.next_non_watch_control(Duration::from_secs(2)).await?,
            Some(ServerControl::Response {
                id,
                result: Err(ref err),
            }) if id == RequestId::new(req_num) && err.code == expected_code
        ));
    }

    // 4. WriteFile with matching SHA-256 saves atomically and preserves mode `0o755`.
    let v2_text = "#!/bin/sh\necho v2\n";
    client1
        .send_control(&ClientControl::Request {
            id: RequestId::new(11),
            op: RequestOp::WriteFile {
                workspace_id: ws_id,
                rel_path: script_rel.clone(),
                content: v2_text.to_owned(),
                expected_sha256: v1_sha,
            },
        })
        .await?;
    let v2_sha = match client1
        .next_non_watch_control(Duration::from_secs(2))
        .await?
        .ok_or("missing WriteFile v2 response")?
    {
        ServerControl::Response {
            id,
            result: Ok(ResponseBody::FileWritten(WriteFileResult::Saved { new_sha256 })),
        } if id == RequestId::new(11) => new_sha256,
        other => return Err(format!("unexpected WriteFile v2 response: {other:?}").into()),
    };
    assert_eq!(fs::read_to_string(&script_path)?, v2_text);
    assert_eq!(
        fs::metadata(&script_path)?.permissions().mode() & 0o777,
        0o755
    );

    // 5. External modification causes `Conflict { current_sha256 }` without touching disk,
    //    followed by explicit guarded overwrite using `current_sha256`.
    let external_text = "#!/bin/sh\necho agent_edit\n";
    fs::write(&script_path, external_text)?;
    client1
        .send_control(&ClientControl::Request {
            id: RequestId::new(12),
            op: RequestOp::WriteFile {
                workspace_id: ws_id,
                rel_path: script_rel.clone(),
                content: "stale user edit\n".to_owned(),
                expected_sha256: v2_sha,
            },
        })
        .await?;
    let external_sha = match client1
        .next_non_watch_control(Duration::from_secs(2))
        .await?
        .ok_or("missing WriteFile conflict response")?
    {
        ServerControl::Response {
            id,
            result: Ok(ResponseBody::FileWritten(WriteFileResult::Conflict { current_sha256 })),
        } if id == RequestId::new(12) => current_sha256,
        other => return Err(format!("unexpected WriteFile conflict response: {other:?}").into()),
    };
    assert_eq!(fs::read_to_string(&script_path)?, external_text);

    let guarded_text = "#!/bin/sh\necho guarded_overwrite\n";
    client1
        .send_control(&ClientControl::Request {
            id: RequestId::new(13),
            op: RequestOp::WriteFile {
                workspace_id: ws_id,
                rel_path: script_rel.clone(),
                content: guarded_text.to_owned(),
                expected_sha256: external_sha,
            },
        })
        .await?;
    let v3_sha = match client1
        .next_non_watch_control(Duration::from_secs(2))
        .await?
        .ok_or("missing guarded WriteFile response")?
    {
        ServerControl::Response {
            id,
            result: Ok(ResponseBody::FileWritten(WriteFileResult::Saved { new_sha256 })),
        } if id == RequestId::new(13) => new_sha256,
        other => return Err(format!("unexpected guarded WriteFile response: {other:?}").into()),
    };
    assert_eq!(fs::read_to_string(&script_path)?, guarded_text);

    // 6. Two concurrent clients racing `WriteFile` with the same `v3_sha`: exactly one saves and
    //    the other receives `Conflict` carrying the winner's digest.
    let req1 = ClientControl::Request {
        id: RequestId::new(14),
        op: RequestOp::WriteFile {
            workspace_id: ws_id,
            rel_path: script_rel.clone(),
            content: "client1 wins\n".to_owned(),
            expected_sha256: v3_sha,
        },
    };
    let req2 = ClientControl::Request {
        id: RequestId::new(14),
        op: RequestOp::WriteFile {
            workspace_id: ws_id,
            rel_path: script_rel,
            content: "client2 wins\n".to_owned(),
            expected_sha256: v3_sha,
        },
    };
    let (send1, send2) = tokio::join!(client1.send_control(&req1), client2.send_control(&req2));
    send1?;
    send2?;
    let (r1, r2) = tokio::join!(
        client1.next_non_watch_control(Duration::from_secs(2)),
        client2.next_non_watch_control(Duration::from_secs(2)),
    );
    let w1 = match r1?.ok_or("missing concurrent response 1")? {
        ServerControl::Response {
            result: Ok(ResponseBody::FileWritten(res)),
            ..
        } => res,
        other => return Err(format!("unexpected concurrent response 1: {other:?}").into()),
    };
    let w2 = match r2?.ok_or("missing concurrent response 2")? {
        ServerControl::Response {
            result: Ok(ResponseBody::FileWritten(res)),
            ..
        } => res,
        other => return Err(format!("unexpected concurrent response 2: {other:?}").into()),
    };
    match (w1, w2) {
        (WriteFileResult::Saved { new_sha256 }, WriteFileResult::Conflict { current_sha256 })
        | (WriteFileResult::Conflict { current_sha256 }, WriteFileResult::Saved { new_sha256 }) => {
            assert_eq!(new_sha256, current_sha256);
        },
        other => {
            return Err(format!("expected one Saved and one Conflict, got {other:?}").into());
        },
    }

    let _ = shutdown_tx.send(());
    server_task.await??;
    fs::remove_dir_all(&root)?;
    Ok(())
}

fn run_git_isolated(
    cwd: &Path,
    args: &[&str],
    git_env: &GitEnv,
) -> Result<(), Box<dyn core::error::Error>> {
    let mut cmd = Command::new("git");
    cmd.current_dir(cwd)
        .args(args)
        .env("GIT_OPTIONAL_LOCKS", "0")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("LC_ALL", "C")
        .env("GIT_AUTHOR_NAME", "ATC Test")
        .env("GIT_AUTHOR_EMAIL", "atc-test@example.com")
        .env("GIT_COMMITTER_NAME", "ATC Test")
        .env("GIT_COMMITTER_EMAIL", "atc-test@example.com");
    for var in [
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_INDEX_FILE",
        "GIT_COMMON_DIR",
        "GIT_OBJECT_DIRECTORY",
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
        "GIT_PREFIX",
    ] {
        cmd.env_remove(var);
    }
    if let Some(cfg) = &git_env.git_config_global {
        cmd.env("GIT_CONFIG_GLOBAL", cfg);
    }
    if let Some(xdg) = &git_env.xdg_config_home {
        cmd.env("XDG_CONFIG_HOME", xdg);
    }
    if let Some(home) = &git_env.home {
        cmd.env("HOME", home);
    }
    if git_env.disable_system_config {
        cmd.env("GIT_CONFIG_NOSYSTEM", "1");
    }
    let output = cmd.output()?;
    if !output.status.success() {
        return Err(format!(
            "git {:?} failed ({:?}): {}",
            args,
            output.status.code(),
            String::from_utf8_lossy(&output.stderr)
        )
        .into());
    }
    Ok(())
}

#[tokio::test]
async fn workspace_watcher_coalesces_bursts_refreshes_git_summary_handles_git_init_and_tears_down()
-> Result<(), Box<dyn core::error::Error>> {
    let root = make_test_root("watch")?;
    let home = root.join("home");
    let git_repo = home.join("git_repo");
    let plain_repo = home.join("plain_repo");
    fs::create_dir_all(&git_repo)?;
    fs::create_dir_all(&plain_repo)?;

    let git_env = GitEnv {
        disable_system_config: true,
        home: Some(root.join("fake_home")),
        xdg_config_home: Some(root.join("fake_xdg")),
        ..GitEnv::default()
    };

    run_git_isolated(&git_repo, &["init", "-b", "main"], &git_env)?;
    fs::write(git_repo.join("README.md"), "# Watch Test\n")?;
    run_git_isolated(&git_repo, &["add", "README.md"], &git_env)?;
    run_git_isolated(&git_repo, &["commit", "-m", "initial"], &git_env)?;

    let paths = AtcdPaths::from_roots(home.clone(), root.join("config"), root.join("state"));
    let cfg = AtcdConfig {
        machine_name: MachineName::try_new("watch-test")?,
        listen: ListenConfig {
            unix_socket: true,
            tcp: None,
        },
        harnesses: HarnessesConfig::default(),
    };
    let opts = ServeOptions {
        boot_id_override: Some(BootId::try_new("boot-watch-1")?),
        git_env: git_env.clone(),
        ..ServeOptions::default()
    };
    let server = DaemonServer::bind(paths, cfg, opts)?;
    let unix_path = server
        .bound_unix_socket_path()
        .expect("unix socket bound")
        .to_path_buf();

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_task = tokio::spawn(async move {
        server
            .run_until(async move {
                let _ = shutdown_rx.await;
            })
            .await
    });

    let mut client = TestRpcClient::new(UnixStream::connect(&unix_path).await?);
    let (_hello, mut replica) = client.handshake_and_subscribe(RequestId::new(1)).await?;

    // Helper to drain any pending events for up to `quiet_window` while validating consecutive SeqNo.
    async fn drain_events_quiet(
        client: &mut TestRpcClient<UnixStream>,
        replica: &mut SequencedSnapshot,
        quiet_window: Duration,
    ) -> Result<Vec<DaemonEvent>, Box<dyn core::error::Error>> {
        let mut drained = Vec::new();
        loop {
            match client.next_control(quiet_window).await {
                Ok(Some(ServerControl::Event { seq, event })) => {
                    replica.apply(seq, &event)?;
                    drained.push(event);
                },
                Ok(Some(other)) => {
                    return Err(format!("unexpected non-event during drain: {other:?}").into());
                },
                Ok(None) => return Err("daemon closed unexpectedly during drain".into()),
                Err(_) => return Ok(drained),
            }
        }
    }

    // 1. Create Git workspace -> initial git_summary is main (0 ahead, 0 behind).
    client
        .send_control(&ClientControl::Request {
            id: RequestId::new(2),
            op: RequestOp::CreateWorkspace {
                sub_path: HomeSubPath::try_new("git_repo")?,
            },
        })
        .await?;
    let mut git_ws = None;
    let mut saw_create_evt = false;
    while git_ws.is_none() || !saw_create_evt {
        match client.next_control(Duration::from_secs(5)).await? {
            Some(ServerControl::Event { seq, event }) => {
                replica.apply(seq, &event)?;
                if matches!(event, DaemonEvent::WorkspaceUpserted { .. }) {
                    saw_create_evt = true;
                }
            },
            Some(ServerControl::Response {
                id,
                result: Ok(ResponseBody::Workspace(ws)),
            }) if id == RequestId::new(2) => {
                git_ws = Some(ws);
            },
            other => return Err(format!("unexpected CreateWorkspace message: {other:?}").into()),
        }
    }
    let git_ws = git_ws.ok_or("missing git_ws")?;
    let git_ws_id = git_ws.workspace_id;
    assert_eq!(
        git_ws.git_summary,
        Some(WorkspaceGitSummary {
            head_branch: Some("main".to_owned()),
            ahead_of_default: Some(0),
            behind_default: Some(0),
        })
    );
    let _ = drain_events_quiet(&mut client, &mut replica, Duration::from_millis(250)).await?;

    // 2. Coalesced create, modify, and delete burst emits `WorkspaceFilesChanged` without `.git`
    //    paths and without redundant `WorkspaceUpserted`.
    fs::write(git_repo.join("alpha.txt"), "v1\n")?;
    fs::write(git_repo.join("alpha.txt"), "v2\n")?;
    fs::write(git_repo.join("beta.txt"), "temp\n")?;
    fs::remove_file(git_repo.join("beta.txt"))?;

    let alpha_rel = RelFilePath::try_new("alpha.txt")?;
    let mut saw_alpha = false;
    let burst_deadline = Instant::now() + Duration::from_secs(5);
    while !saw_alpha && Instant::now() < burst_deadline {
        let remaining = burst_deadline.saturating_duration_since(Instant::now());
        match client.next_control(remaining).await? {
            Some(ServerControl::Event { seq, event }) => {
                replica.apply(seq, &event)?;
                match event {
                    DaemonEvent::WorkspaceFilesChanged {
                        workspace_id,
                        changed_paths,
                        git_changed,
                    } if workspace_id == git_ws_id => {
                        for p in &changed_paths {
                            assert!(
                                !p.segments().any(|seg| seg == ".git"),
                                ".git path leaked into WorkspaceFilesChanged: {p}"
                            );
                        }
                        if changed_paths.contains(&alpha_rel) {
                            saw_alpha = true;
                            assert!(!git_changed, "plain file burst should not set git_changed");
                        }
                    },
                    DaemonEvent::WorkspaceUpserted { workspace }
                        if workspace.workspace_id == git_ws_id =>
                    {
                        return Err(format!(
                            "unexpected WorkspaceUpserted for plain file edits: {workspace:?}"
                        )
                        .into());
                    },
                    _ => {},
                }
            },
            other => return Err(format!("unexpected message during burst: {other:?}").into()),
        }
    }
    assert!(
        saw_alpha,
        "expected coalesced WorkspaceFilesChanged for alpha.txt"
    );

    // 3. Branch checkout emits `WorkspaceFilesChanged { git_changed: true }` followed by
    //    `WorkspaceUpserted` preserving `sub_path`, `created_at_utc`, and `updated_at_utc`.
    run_git_isolated(&git_repo, &["checkout", "-b", "feat/watch"], &git_env)?;
    let mut saw_checkout_git_changed = false;
    let mut saw_checkout_upsert = false;
    let checkout_deadline = Instant::now() + Duration::from_secs(5);
    while !(saw_checkout_git_changed && saw_checkout_upsert) && Instant::now() < checkout_deadline {
        let remaining = checkout_deadline.saturating_duration_since(Instant::now());
        match client.next_control(remaining).await? {
            Some(ServerControl::Event { seq, event }) => {
                replica.apply(seq, &event)?;
                match event {
                    DaemonEvent::WorkspaceFilesChanged {
                        workspace_id,
                        git_changed: true,
                        ..
                    } if workspace_id == git_ws_id => {
                        saw_checkout_git_changed = true;
                    },
                    DaemonEvent::WorkspaceUpserted { workspace }
                        if workspace.workspace_id == git_ws_id
                            && workspace.git_summary
                                == Some(WorkspaceGitSummary {
                                    head_branch: Some("feat/watch".to_owned()),
                                    ahead_of_default: Some(0),
                                    behind_default: Some(0),
                                }) =>
                    {
                        assert_eq!(workspace.sub_path, git_ws.sub_path);
                        assert_eq!(workspace.created_at_utc, git_ws.created_at_utc);
                        assert_eq!(workspace.updated_at_utc, git_ws.updated_at_utc);
                        saw_checkout_upsert = true;
                    },
                    _ => {},
                }
            },
            other => return Err(format!("unexpected message during checkout: {other:?}").into()),
        }
    }
    assert!(saw_checkout_git_changed);
    assert!(saw_checkout_upsert);

    // 4. `git commit` emits `WorkspaceFilesChanged { git_changed: true }` followed by
    //    `WorkspaceUpserted` updating `ahead_of_default` from 0 to 1.
    run_git_isolated(&git_repo, &["add", "alpha.txt"], &git_env)?;
    run_git_isolated(&git_repo, &["commit", "-m", "add alpha"], &git_env)?;
    let mut saw_commit_git_changed = false;
    let mut saw_commit_upsert = false;
    let commit_deadline = Instant::now() + Duration::from_secs(5);
    while !(saw_commit_git_changed && saw_commit_upsert) && Instant::now() < commit_deadline {
        let remaining = commit_deadline.saturating_duration_since(Instant::now());
        match client.next_control(remaining).await? {
            Some(ServerControl::Event { seq, event }) => {
                replica.apply(seq, &event)?;
                match event {
                    DaemonEvent::WorkspaceFilesChanged {
                        workspace_id,
                        git_changed: true,
                        ..
                    } if workspace_id == git_ws_id => {
                        saw_commit_git_changed = true;
                    },
                    DaemonEvent::WorkspaceUpserted { workspace }
                        if workspace.workspace_id == git_ws_id
                            && workspace.git_summary
                                == Some(WorkspaceGitSummary {
                                    head_branch: Some("feat/watch".to_owned()),
                                    ahead_of_default: Some(1),
                                    behind_default: Some(0),
                                }) =>
                    {
                        saw_commit_upsert = true;
                    },
                    _ => {},
                }
            },
            other => return Err(format!("unexpected message during commit: {other:?}").into()),
        }
    }
    assert!(saw_commit_git_changed);
    assert!(saw_commit_upsert);

    // 5. Staging a file mutates `.git/index` (`git_changed: true`) without changing `git_summary`,
    //    so redundant `WorkspaceUpserted` MUST be suppressed.
    let _ = drain_events_quiet(&mut client, &mut replica, Duration::from_millis(250)).await?;
    fs::write(git_repo.join("staged_only.txt"), "stage me\n")?;
    run_git_isolated(&git_repo, &["add", "staged_only.txt"], &git_env)?;
    let mut saw_stage_git_changed = false;
    let stage_deadline = Instant::now() + Duration::from_secs(5);
    while !saw_stage_git_changed && Instant::now() < stage_deadline {
        let remaining = stage_deadline.saturating_duration_since(Instant::now());
        match client.next_control(remaining).await? {
            Some(ServerControl::Event { seq, event }) => {
                replica.apply(seq, &event)?;
                match event {
                    DaemonEvent::WorkspaceFilesChanged {
                        workspace_id,
                        git_changed: true,
                        ..
                    } if workspace_id == git_ws_id => {
                        saw_stage_git_changed = true;
                    },
                    DaemonEvent::WorkspaceUpserted { workspace }
                        if workspace.workspace_id == git_ws_id =>
                    {
                        return Err(format!(
                            "redundant WorkspaceUpserted emitted when git_summary was unchanged: {workspace:?}"
                        )
                        .into());
                    },
                    _ => {},
                }
            },
            other => return Err(format!("unexpected message during stage: {other:?}").into()),
        }
    }
    assert!(saw_stage_git_changed);
    let post_stage_events =
        drain_events_quiet(&mut client, &mut replica, Duration::from_millis(450)).await?;
    for evt in post_stage_events {
        assert!(
            !matches!(
                evt,
                DaemonEvent::WorkspaceUpserted { ref workspace }
                    if workspace.workspace_id == git_ws_id
            ),
            "redundant WorkspaceUpserted emitted after unchanged git_summary: {evt:?}"
        );
    }

    // 6. `CloseWorkspace` tears down the watcher cleanly; subsequent writes emit zero events.
    client
        .send_control(&ClientControl::Request {
            id: RequestId::new(3),
            op: RequestOp::CloseWorkspace {
                workspace_id: git_ws_id,
            },
        })
        .await?;
    let mut saw_removed = false;
    let mut saw_close_ack = false;
    while !(saw_removed && saw_close_ack) {
        match client.next_control(Duration::from_secs(5)).await? {
            Some(ServerControl::Event { seq, event }) => {
                replica.apply(seq, &event)?;
                if matches!(
                    event,
                    DaemonEvent::WorkspaceRemoved { workspace_id } if workspace_id == git_ws_id
                ) {
                    saw_removed = true;
                }
            },
            Some(ServerControl::Response {
                id,
                result: Ok(ResponseBody::Ack),
            }) if id == RequestId::new(3) => {
                saw_close_ack = true;
            },
            other => {
                return Err(format!("unexpected message during CloseWorkspace: {other:?}").into());
            },
        }
    }
    fs::write(git_repo.join("after_close.txt"), "should not emit\n")?;
    let post_close_events =
        drain_events_quiet(&mut client, &mut replica, Duration::from_millis(350)).await?;
    assert!(
        post_close_events.is_empty(),
        "closed workspace must not emit watch events: {post_close_events:?}"
    );

    // 7. `git init` inside an open non-Git workspace transitions `git_summary` from `None` -> `Some`.
    client
        .send_control(&ClientControl::Request {
            id: RequestId::new(4),
            op: RequestOp::CreateWorkspace {
                sub_path: HomeSubPath::try_new("plain_repo")?,
            },
        })
        .await?;
    let mut plain_ws = None;
    let mut saw_plain_evt = false;
    while plain_ws.is_none() || !saw_plain_evt {
        match client.next_control(Duration::from_secs(5)).await? {
            Some(ServerControl::Event { seq, event }) => {
                replica.apply(seq, &event)?;
                if matches!(event, DaemonEvent::WorkspaceUpserted { .. }) {
                    saw_plain_evt = true;
                }
            },
            Some(ServerControl::Response {
                id,
                result: Ok(ResponseBody::Workspace(ws)),
            }) if id == RequestId::new(4) => {
                plain_ws = Some(ws);
            },
            other => return Err(format!("unexpected plain CreateWorkspace: {other:?}").into()),
        }
    }
    let plain_ws = plain_ws.ok_or("missing plain_ws")?;
    let plain_ws_id = plain_ws.workspace_id;
    assert_eq!(plain_ws.git_summary, None);
    let _ = drain_events_quiet(&mut client, &mut replica, Duration::from_millis(250)).await?;

    run_git_isolated(&plain_repo, &["init", "-b", "main"], &git_env)?;
    let mut saw_init_upsert = false;
    let init_deadline = Instant::now() + Duration::from_secs(5);
    while !saw_init_upsert && Instant::now() < init_deadline {
        let remaining = init_deadline.saturating_duration_since(Instant::now());
        match client.next_control(remaining).await? {
            Some(ServerControl::Event { seq, event }) => {
                replica.apply(seq, &event)?;
                if let DaemonEvent::WorkspaceUpserted { workspace } = event
                    && workspace.workspace_id == plain_ws_id
                    && workspace.git_summary
                        == Some(WorkspaceGitSummary {
                            head_branch: Some("main".to_owned()),
                            ahead_of_default: None,
                            behind_default: None,
                        })
                {
                    saw_init_upsert = true;
                }
            },
            other => return Err(format!("unexpected message during git init: {other:?}").into()),
        }
    }
    assert!(
        saw_init_upsert,
        "expected git_summary transition None -> Some on git init"
    );

    // 8. Clean daemon shutdown tears down all remaining watchers promptly.
    let _ = shutdown_tx.send(());
    tokio::time::timeout(Duration::from_secs(5), server_task).await???;
    fs::remove_dir_all(&root)?;
    Ok(())
}
