use {
    atc_protocol::{
        BootId, ClientControl, DaemonEvent, FrameDecoder, HarnessKind, HomeSubPath,
        MAX_FRAME_PAYLOAD_LEN, MachineName, PROTOCOL_VERSION, RequestId, RequestOp, ResponseBody,
        RpcErrorCode, SeqNo, SequencedSnapshot, ServerControl, ServerFrame, WorkspaceId,
        encode_client_control,
    },
    atcd::{
        config::{AtcdConfig, HarnessesConfig, ListenConfig, TcpListenTarget},
        error::DaemonError,
        paths::AtcdPaths,
        serve::{DaemonServer, ServeOptions},
    },
    core::time::Duration,
    nix::{
        sys::signal::{Signal, kill},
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

    async fn shutdown_write(&mut self) -> Result<(), Box<dyn core::error::Error>> {
        self.stream.shutdown().await?;
        Ok(())
    }

    async fn next_control(
        &mut self,
        timeout: Duration,
    ) -> Result<Option<ServerControl>, Box<dyn core::error::Error>> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Some(frame) = self.decoder.decode_server_frame()? {
                match frame {
                    ServerFrame::Control(ctrl) => return Ok(Some(ctrl)),
                    ServerFrame::TerminalOutput { .. } => {
                        return Err("unexpected 0x02 terminal frame in control-only test".into());
                    },
                }
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Err("timed out waiting for ServerControl frame".into());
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
            op: RequestOp::ReadWorkspaceTree {
                workspace_id: ws_id,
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
