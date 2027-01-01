use {
    atc_protocol::{
        ActivityStatus, AgentTimelineEntry, AgentUpdate, BootId, ClientControl, DaemonEvent,
        FrameDecoder, HarnessKind, HomeSubPath, MachineName, NEW_AGENT_TAB_TITLE, PROTOCOL_VERSION,
        PromptBlock, RequestId, RequestOp, ResponseBody, RpcErrorCode, SequencedSnapshot,
        ServerControl, ServerFrame, TabDetails, TabId, ToolCallStatus, WorkspaceId,
        encode_client_control,
    },
    atcd::{
        config::{AtcdConfig, HarnessesConfig, ListenConfig, TcpListenTarget},
        paths::AtcdPaths,
        serve::{DaemonServer, ServeOptions},
        store::StateStore,
    },
    core::time::Duration,
    nix::{
        errno::Errno,
        sys::{
            signal::{Signal, kill, killpg},
            stat::Mode,
        },
        unistd::{Pid, mkfifo},
    },
    serde_json::Value,
    std::{
        ffi::OsString,
        fs,
        net::{IpAddr, Ipv4Addr, SocketAddr},
        os::unix::fs::PermissionsExt,
        path::{Path, PathBuf},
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

struct TestSandbox {
    root: PathBuf,
    paths: AtcdPaths,
    bin_dir: PathBuf,
    tracked_pids: Vec<Pid>,
}

impl TestSandbox {
    fn new(label: &str) -> Result<Self, Box<dyn core::error::Error>> {
        let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
        // Keep paths short so Unix domain socket `sun_path` stays well under macOS's 104-byte limit.
        let root = PathBuf::from(format!("/tmp/atc-ac-{label}-{}-{seq}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let home_dir = root.join("h");
        let cfg_dir = root.join("c");
        let state_dir = root.join("s");
        let bin_dir = root.join("b");
        fs::create_dir_all(&home_dir)?;
        fs::create_dir_all(&bin_dir)?;
        let paths = AtcdPaths::from_roots(home_dir, cfg_dir, state_dir);
        Ok(Self {
            root,
            paths,
            bin_dir,
            tracked_pids: Vec::new(),
        })
    }

    fn write_bin_script(&self, name: &str, body: &str) -> Result<PathBuf, std::io::Error> {
        let path = self.bin_dir.join(name);
        fs::write(&path, body)?;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755))?;
        Ok(path)
    }

    fn track_pid(&mut self, pid: Pid) {
        self.tracked_pids.push(pid);
    }

    fn base_options(&self, boot_id: &str) -> Result<ServeOptions, Box<dyn core::error::Error>> {
        Ok(ServeOptions {
            boot_id_override: Some(BootId::try_new(boot_id)?),
            atcd_executable_override: Some(atcd_bin().to_path_buf()),
            harness_path_env_override: Some(Some(OsString::from(self.bin_dir.as_os_str()))),
            harness_cwd_override: Some(self.root.clone()),
            acp_handshake_timeout: Duration::from_secs(10),
            acp_readiness_timeout: Duration::from_secs(12),
            acp_shutdown_grace: Duration::from_millis(500),
            terminal_shutdown_grace: Duration::from_millis(500),
            ..ServeOptions::default()
        })
    }
}

impl Drop for TestSandbox {
    fn drop(&mut self) {
        for &pid in &self.tracked_pids {
            let _ = kill(pid, Signal::SIGCONT);
            let _ = kill(pid, Signal::SIGKILL);
            let _ = killpg(pid, Signal::SIGKILL);
        }
        let _ = fs::remove_dir_all(&self.root);
    }
}

struct RunningServer {
    unix_socket: PathBuf,
    tcp_addr: Option<SocketAddr>,
    shutdown_tx: Option<oneshot::Sender<()>>,
    handle: Option<tokio::task::JoinHandle<Result<(), atcd::error::DaemonError>>>,
}

impl RunningServer {
    fn spawn(
        paths: AtcdPaths,
        config: AtcdConfig,
        options: ServeOptions,
    ) -> Result<Self, Box<dyn core::error::Error>> {
        let server = DaemonServer::bind(paths, config, options)?;
        let unix_socket = server
            .bound_unix_socket_path()
            .ok_or("expected bound Unix socket")?
            .to_path_buf();
        let tcp_addr = server.bound_tcp_addrs().first().copied();
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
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
            handle: Some(handle),
        })
    }

    async fn shutdown(mut self) -> Result<(), Box<dyn core::error::Error>> {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.handle.take() {
            handle.await??;
        }
        Ok(())
    }
}

impl Drop for RunningServer {
    fn drop(&mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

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

    async fn next_control(
        &mut self,
        timeout: Duration,
    ) -> Result<Option<ServerControl>, Box<dyn core::error::Error>> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Some(frame) = self.decoder.decode_server_frame()? {
                match frame {
                    ServerFrame::Control(ctrl) => return Ok(Some(ctrl)),
                    ServerFrame::TerminalOutput { .. } => continue,
                }
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Err("timed out waiting for ServerControl".into());
            }
            let n = tokio::time::timeout(deadline - now, self.stream.read(&mut self.scratch))
                .await
                .map_err(|_| "timed out reading from daemon stream")??;
            if n == 0 {
                return Ok(None);
            }
            self.decoder.extend_from_slice(&self.scratch[..n]);
        }
    }

    async fn handshake_and_snapshot(
        &mut self,
        req_id: RequestId,
    ) -> Result<SequencedSnapshot, Box<dyn core::error::Error>> {
        self.send_control(&ClientControl::Hello {
            protocol_version: PROTOCOL_VERSION,
            auth_token: None,
        })
        .await?;
        match self.next_control(Duration::from_secs(5)).await? {
            Some(ServerControl::Hello {
                protocol_version: PROTOCOL_VERSION,
                ..
            }) => {},
            other => return Err(format!("expected ServerControl::Hello, got {other:?}").into()),
        }
        self.send_control(&ClientControl::Request {
            id: req_id,
            op: RequestOp::GetSnapshot,
        })
        .await?;
        match self.next_control(Duration::from_secs(5)).await? {
            Some(ServerControl::Response {
                id,
                result: Ok(ResponseBody::Snapshot { seq, snapshot }),
            }) if id == req_id => Ok(SequencedSnapshot::try_new(seq, snapshot)?),
            other => Err(format!("expected Snapshot response, got {other:?}").into()),
        }
    }

    /// Sends a request and drains interleaved `ServerControl::Event`s into `replica` until the
    /// correlated `ServerControl::Response { id: req_id, result }` arrives.
    async fn rpc_and_apply(
        &mut self,
        replica: &mut SequencedSnapshot,
        req_id: RequestId,
        op: RequestOp,
        timeout: Duration,
    ) -> Result<Result<ResponseBody, atc_protocol::RpcError>, Box<dyn core::error::Error>> {
        self.send_control(&ClientControl::Request { id: req_id, op })
            .await?;
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(
                    format!("timed out waiting for response to req {}", req_id.get()).into(),
                );
            }
            match self.next_control(remaining).await? {
                Some(ServerControl::Event { seq, event }) => {
                    replica.apply(seq, &event)?;
                },
                Some(ServerControl::Response { id, result }) if id == req_id => {
                    return Ok(result);
                },
                other => {
                    return Err(format!(
                        "unexpected control frame while waiting for req {}: {other:?}",
                        req_id.get()
                    )
                    .into());
                },
            }
        }
    }

    /// Same as [`Self::rpc_and_apply`] but converts `Err(RpcError)` into `Box<dyn Error>`.
    async fn rpc_ok(
        &mut self,
        replica: &mut SequencedSnapshot,
        req_id: RequestId,
        op: RequestOp,
        timeout: Duration,
    ) -> Result<ResponseBody, Box<dyn core::error::Error>> {
        self.rpc_and_apply(replica, req_id, op, timeout)
            .await?
            .map_err(|err| format!("unexpected RPC error for req {}: {err:?}", req_id.get()).into())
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

async fn wait_for_file(path: &Path, timeout: Duration) -> Result<(), Box<dyn core::error::Error>> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if path.exists() {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Err(format!("timed out waiting for file '{}'", path.display()).into())
}

async fn wait_for_pid_esrch(
    pid: Pid,
    timeout: Duration,
) -> Result<(), Box<dyn core::error::Error>> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if kill(pid, None) == Err(Errno::ESRCH) {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    Err(format!("process {} is still alive after timeout", pid.as_raw()).into())
}

#[cfg(target_os = "linux")]
async fn wait_for_pid_stopped(
    pid: Pid,
    timeout: Duration,
) -> Result<(), Box<dyn core::error::Error>> {
    let stat_path = format!("/proc/{}/stat", pid.as_raw());
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok(raw) = fs::read_to_string(&stat_path)
            && let Some(rparen) = raw.rfind(')')
            && let Some(state) = raw[rparen + 1..].trim_start().chars().next()
            && matches!(state, 'T' | 't')
        {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Err(format!(
        "timed out waiting for pid {} to enter TASK_STOPPED",
        pid.as_raw()
    )
    .into())
}

#[cfg(not(target_os = "linux"))]
async fn wait_for_pid_stopped(
    _pid: Pid,
    _timeout: Duration,
) -> Result<(), Box<dyn core::error::Error>> {
    Ok(())
}

fn read_persisted_holder_pid(
    paths: &AtcdPaths,
    tab_id: TabId,
) -> Result<Pid, Box<dyn core::error::Error>> {
    let store = StateStore::open(&paths.state_db_path)?;
    let persisted = store
        .get_tab(tab_id)?
        .ok_or_else(|| format!("tab '{tab_id}' missing from SQLite"))?;
    let holder_pid = persisted
        .holder_pid
        .ok_or_else(|| format!("tab '{tab_id}' missing holder_pid"))?;
    Ok(Pid::from_raw(holder_pid.as_raw()))
}

#[tokio::test]
async fn create_agent_tab_guards_not_configured_spawn_failed_and_close_workspace_creating()
-> Result<(), Box<dyn core::error::Error>> {
    let sandbox = TestSandbox::new("guards")?;
    let cfg = AtcdConfig {
        machine_name: MachineName::try_new("acp-guards")?,
        listen: ListenConfig {
            unix_socket: true,
            tcp: None,
        },
        harnesses: HarnessesConfig {
            agy: Some("agy".to_owned()),
            opencode: None,
        },
    };
    let server = RunningServer::spawn(
        sandbox.paths.clone(),
        cfg,
        sandbox.base_options("boot-guards-1")?,
    )?;

    let mut c1 = connect_unix(&server.unix_socket).await?;
    let mut r1 = c1.handshake_and_snapshot(RequestId::new(1)).await?;
    let mut c2 = connect_unix(&server.unix_socket).await?;
    let mut r2 = c2.handshake_and_snapshot(RequestId::new(1)).await?;

    let ws_id = match c1
        .rpc_ok(
            &mut r1,
            RequestId::new(2),
            RequestOp::CreateWorkspace {
                sub_path: HomeSubPath::try_new("ws-guards")?,
            },
            Duration::from_secs(5),
        )
        .await?
    {
        ResponseBody::Workspace(ws) => ws.workspace_id,
        other => panic!("expected Workspace response, got {other:?}"),
    };
    // Sync c2's replica with WorkspaceUpserted.
    match c2.next_control(Duration::from_secs(3)).await? {
        Some(ServerControl::Event { seq, event }) => r2.apply(seq, &event)?,
        other => panic!("expected WorkspaceUpserted on c2, got {other:?}"),
    }

    // 1. Unconfigured harness -> `HarnessNotConfigured`.
    let not_cfg = c1
        .rpc_and_apply(
            &mut r1,
            RequestId::new(3),
            RequestOp::CreateAgentTab {
                workspace_id: ws_id,
                harness: HarnessKind::Opencode,
            },
            Duration::from_secs(5),
        )
        .await?
        .expect_err("unconfigured opencode must fail");
    assert_eq!(not_cfg.code, RpcErrorCode::HarnessNotConfigured);

    // 2. Missing executable on PATH -> `HarnessSpawnFailed`.
    let missing_exec = c1
        .rpc_and_apply(
            &mut r1,
            RequestId::new(4),
            RequestOp::CreateAgentTab {
                workspace_id: ws_id,
                harness: HarnessKind::Agy,
            },
            Duration::from_secs(5),
        )
        .await?
        .expect_err("missing agy binary must fail");
    assert_eq!(missing_exec.code, RpcErrorCode::HarnessSpawnFailed);

    // 3. Harness exiting before ACP `initialize` -> `HarnessSpawnFailed`.
    sandbox.write_bin_script("agy", "#!/bin/sh\nexit 7\n")?;
    let early_exit = c1
        .rpc_and_apply(
            &mut r1,
            RequestId::new(5),
            RequestOp::CreateAgentTab {
                workspace_id: ws_id,
                harness: HarnessKind::Agy,
            },
            Duration::from_secs(5),
        )
        .await?
        .expect_err("early-exit harness must fail");
    assert_eq!(early_exit.code, RpcErrorCode::HarnessSpawnFailed);

    // 4. Slow-initializing harness gates in `AgentTabPhase::Creating`:
    //    `CloseWorkspace` MUST reject with `WorkspaceHasOpenTabs` while `CreateAgentTab` is in flight!
    let creating_ready = sandbox.root.join("creating.ready");
    let release_fifo = sandbox.root.join("release.fifo");
    mkfifo(&release_fifo, Mode::S_IRWXU)?;
    let gated_script = format!(
        r#"#!/bin/sh
set -eu
if [ "${{1:-}}" != "acp" ]; then
    echo "expected arg 'acp', got '${{1:-}}'" >&2
    exit 9
fi
extract_id() {{
    rest=${{1#*\"id\":}}
    id=${{rest%%,*}}
    id=${{id%%\}}*}}
    printf '%s' "$id"
}}
while IFS= read -r line; do
    case "$line" in
        *'"method":"initialize"'*)
            printf 'ready\n' > '{ready}'
            IFS= read -r _release < '{fifo}' || true
            id=$(extract_id "$line")
            printf '{{"jsonrpc":"2.0","id":%s,"result":{{"protocolVersion":1,"agentCapabilities":{{}}}}}}\n' "$id"
            ;;
        *'"method":"session/new"'*)
            id=$(extract_id "$line")
            printf '{{"jsonrpc":"2.0","id":%s,"result":{{"sessionId":"sess-gated-1"}}}}\n' "$id"
            ;;
    esac
done
"#,
        ready = creating_ready.display(),
        fifo = release_fifo.display()
    );
    sandbox.write_bin_script("agy", &gated_script)?;

    c1.send_control(&ClientControl::Request {
        id: RequestId::new(6),
        op: RequestOp::CreateAgentTab {
            workspace_id: ws_id,
            harness: HarnessKind::Agy,
        },
    })
    .await?;

    wait_for_file(&creating_ready, Duration::from_secs(5)).await?;

    let close_while_creating = c2
        .rpc_and_apply(
            &mut r2,
            RequestId::new(2),
            RequestOp::CloseWorkspace {
                workspace_id: ws_id,
            },
            Duration::from_secs(5),
        )
        .await?
        .expect_err("CloseWorkspace must reject while CreateAgentTab is Creating");
    assert_eq!(
        close_while_creating.code,
        RpcErrorCode::WorkspaceHasOpenTabs
    );
    assert_eq!(close_while_creating.open_tabs, Some(1));

    // Unblock harness initialization via FIFO.
    let release_path = release_fifo.clone();
    tokio::task::spawn_blocking(move || fs::write(release_path, b"go\n")).await??;

    // Receive `TabUpserted` and `Response(Tab)` on c1.
    let mut created_tab_id = None;
    let mut saw_upserted = false;
    for _ in 0..2 {
        match c1.next_control(Duration::from_secs(5)).await? {
            Some(ServerControl::Event { seq, event }) => {
                r1.apply(seq, &event)?;
                assert!(matches!(event, DaemonEvent::TabUpserted { .. }));
                saw_upserted = true;
            },
            Some(ServerControl::Response {
                id,
                result: Ok(ResponseBody::Tab(tab)),
            }) if id == RequestId::new(6) => {
                assert!(saw_upserted, "TabUpserted must precede Response(Tab)");
                created_tab_id = Some(tab.tab_id);
            },
            other => panic!("unexpected frame during CreateAgentTab: {other:?}"),
        }
    }
    let tab_id = created_tab_id.ok_or("missing created tab_id")?;

    // Sync c2's replica with `TabUpserted`, then verify CloseWorkspace still fails while tab is open.
    match c2.next_control(Duration::from_secs(5)).await? {
        Some(ServerControl::Event { seq, event }) => r2.apply(seq, &event)?,
        other => panic!("expected TabUpserted on c2, got {other:?}"),
    }
    let close_while_open = c2
        .rpc_and_apply(
            &mut r2,
            RequestId::new(3),
            RequestOp::CloseWorkspace {
                workspace_id: ws_id,
            },
            Duration::from_secs(5),
        )
        .await?
        .expect_err("CloseWorkspace must fail while Agent tab is open");
    assert_eq!(close_while_open.code, RpcErrorCode::WorkspaceHasOpenTabs);

    // Close Agent tab, then CloseWorkspace succeeds.
    assert_eq!(
        c1.rpc_ok(
            &mut r1,
            RequestId::new(7),
            RequestOp::CloseAgentTab { tab_id },
            Duration::from_secs(5),
        )
        .await?,
        ResponseBody::Ack
    );
    assert_eq!(
        c1.rpc_ok(
            &mut r1,
            RequestId::new(8),
            RequestOp::CloseWorkspace {
                workspace_id: ws_id,
            },
            Duration::from_secs(5),
        )
        .await?,
        ResponseBody::Ack
    );

    server.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn multi_client_unix_and_tcp_live_streaming_auto_permission_rollup_and_close()
-> Result<(), Box<dyn core::error::Error>> {
    let sandbox = TestSandbox::new("stream")?;
    let capture_file = sandbox.root.join("capture.jsonl");
    let script = format!(
        r#"#!/bin/sh
set -eu
if [ "${{1:-}}" != "acp" ]; then
    echo "expected arg 'acp', got '${{1:-}}'" >&2
    exit 9
fi
CAPTURE='{capture}'
extract_id() {{
    rest=${{1#*\"id\":}}
    id=${{rest%%,*}}
    id=${{id%%\}}*}}
    printf '%s' "$id"
}}
while IFS= read -r line; do
    printf '%s\n' "$line" >> "$CAPTURE"
    case "$line" in
        *'"method":"initialize"'*)
            id=$(extract_id "$line")
            printf '{{"jsonrpc":"2.0","id":%s,"result":{{"protocolVersion":1,"agentCapabilities":{{}}}}}}\n' "$id"
            ;;
        *'"method":"session/new"'*)
            id=$(extract_id "$line")
            printf '{{"jsonrpc":"2.0","id":%s,"result":{{"sessionId":"sess-stream-1"}}}}\n' "$id"
            ;;
        *'"method":"session/prompt"'*)
            id=$(extract_id "$line")
            printf '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"sess-stream-1","update":{{"sessionUpdate":"agent_thought_chunk","content":{{"type":"text","text":"Analyzing "}}}}}}}}\n'
            printf '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"sess-stream-1","update":{{"sessionUpdate":"agent_thought_chunk","content":{{"type":"text","text":"workspace."}}}}}}}}\n'
            printf '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"sess-stream-1","update":{{"sessionUpdate":"tool_call","toolCallId":"tc-1","title":"Inspect Cargo.toml","kind":"read","status":"in_progress"}}}}}}\n'
            printf '{{"jsonrpc":"2.0","id":"perm-1","method":"session/request_permission","params":{{"sessionId":"sess-stream-1","toolCall":{{"toolCallId":"tc-1"}},"options":[{{"optionId":"opt-always","name":"Allow always","kind":"allow_always"}},{{"optionId":"opt-once","name":"Allow once","kind":"allow_once"}},{{"optionId":"opt-reject","name":"Reject","kind":"reject_once"}}]}}}}\n'
            IFS= read -r perm_reply
            printf '%s\n' "$perm_reply" >> "$CAPTURE"
            printf '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"sess-stream-1","update":{{"sessionUpdate":"tool_call_update","toolCallId":"tc-1","status":"completed","content":[{{"type":"content","content":{{"type":"text","text":"ok"}}}}]}}}}}}\n'
            printf '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"sess-stream-1","update":{{"sessionUpdate":"session_info_update","title":"Refactored coordinator"}}}}}}\n'
            printf '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"sess-stream-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"All "}}}}}}}}\n'
            printf '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"sess-stream-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"done!"}}}}}}}}\n'
            printf '{{"jsonrpc":"2.0","id":%s,"result":{{"stopReason":"end_turn"}}}}\n' "$id"
            ;;
    esac
done
"#,
        capture = capture_file.display()
    );
    sandbox.write_bin_script("agy", &script)?;

    let cfg = AtcdConfig {
        machine_name: MachineName::try_new("acp-stream")?,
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
    let server = RunningServer::spawn(
        sandbox.paths.clone(),
        cfg,
        sandbox.base_options("boot-stream-1")?,
    )?;
    let tcp_addr = server.tcp_addr.ok_or("expected bound TCP address")?;

    let mut unix_client = connect_unix(&server.unix_socket).await?;
    let mut unix_replica = unix_client
        .handshake_and_snapshot(RequestId::new(1))
        .await?;
    let mut tcp_client = connect_tcp(tcp_addr).await?;
    let mut tcp_replica = tcp_client.handshake_and_snapshot(RequestId::new(1)).await?;

    let ws_id: WorkspaceId = match unix_client
        .rpc_ok(
            &mut unix_replica,
            RequestId::new(2),
            RequestOp::CreateWorkspace {
                sub_path: HomeSubPath::try_new("ws-stream")?,
            },
            Duration::from_secs(5),
        )
        .await?
    {
        ResponseBody::Workspace(ws) => ws.workspace_id,
        other => panic!("expected Workspace response, got {other:?}"),
    };
    assert_eq!(
        unix_replica.snapshot().workspace_activity_status(ws_id),
        ActivityStatus::Idle
    );

    let tab = match unix_client
        .rpc_ok(
            &mut unix_replica,
            RequestId::new(3),
            RequestOp::CreateAgentTab {
                workspace_id: ws_id,
                harness: HarnessKind::Agy,
            },
            Duration::from_secs(10),
        )
        .await?
    {
        ResponseBody::Tab(tab) => tab,
        other => panic!("expected Tab response, got {other:?}"),
    };
    let tab_id = tab.tab_id;
    assert_eq!(tab.title, NEW_AGENT_TAB_TITLE);
    assert!(matches!(
        tab.details,
        TabDetails::Agent(ref meta)
            if meta.harness == HarnessKind::Agy
                && meta.acp_session_id.as_deref() == Some("sess-stream-1")
                && meta.status == ActivityStatus::Idle
                && meta.prompt_count == 0
    ));

    // Submit prompt verbatim from Unix client.
    let verbatim_prompt = "  <sheprd>Keep \"quotes\"\nand ::next verbatim</sheprd>  ";
    assert_eq!(
        unix_client
            .rpc_ok(
                &mut unix_replica,
                RequestId::new(4),
                RequestOp::SendAgentPrompt {
                    tab_id,
                    blocks: vec![PromptBlock::Text {
                        text: verbatim_prompt.to_owned(),
                    }],
                },
                Duration::from_secs(5),
            )
            .await?,
        ResponseBody::Ack
    );

    // Drain streamed `AgentUpdated` events on BOTH Unix and TCP clients until `TurnFinished`.
    let mut unix_saw_working =
        unix_replica.snapshot().workspace_activity_status(ws_id) == ActivityStatus::Working;
    let mut unix_saw_thought = false;
    let mut unix_saw_tool = false;
    let mut unix_saw_assistant = false;
    let mut unix_saw_title = false;
    let mut unix_saw_done = false;
    while !unix_saw_done {
        match unix_client.next_control(Duration::from_secs(5)).await? {
            Some(ServerControl::Event { seq, event }) => {
                unix_replica.apply(seq, &event)?;
                if unix_replica.snapshot().workspace_activity_status(ws_id)
                    == ActivityStatus::Working
                {
                    unix_saw_working = true;
                }
                if let DaemonEvent::AgentUpdated { update, .. } = event {
                    match update {
                        AgentUpdate::ThoughtDelta { .. } => unix_saw_thought = true,
                        AgentUpdate::ToolCallUpserted { .. } => unix_saw_tool = true,
                        AgentUpdate::AssistantDelta { .. } => unix_saw_assistant = true,
                        AgentUpdate::TitleChanged { .. } => unix_saw_title = true,
                        AgentUpdate::TurnFinished => unix_saw_done = true,
                        _ => {},
                    }
                }
            },
            other => panic!("unexpected frame on unix client: {other:?}"),
        }
    }
    assert!(unix_saw_working);
    assert!(unix_saw_thought);
    assert!(unix_saw_tool);
    assert!(unix_saw_assistant);
    assert!(unix_saw_title);
    assert_eq!(
        unix_replica.snapshot().workspace_activity_status(ws_id),
        ActivityStatus::Done
    );

    // Drain TCP client up to the exact same sequence number and assert replica equality.
    let mut tcp_saw_working = false;
    while tcp_replica.seq() < unix_replica.seq() {
        match tcp_client.next_control(Duration::from_secs(5)).await? {
            Some(ServerControl::Event { seq, event }) => {
                tcp_replica.apply(seq, &event)?;
                if tcp_replica.snapshot().workspace_activity_status(ws_id)
                    == ActivityStatus::Working
                {
                    tcp_saw_working = true;
                }
            },
            other => panic!("unexpected frame on tcp client: {other:?}"),
        }
    }
    assert!(tcp_saw_working);
    assert_eq!(unix_replica, tcp_replica);
    assert_eq!(
        tcp_replica.snapshot().workspace_activity_status(ws_id),
        ActivityStatus::Done
    );

    // Query full transcript over TCP via `GetAgentTabState`.
    let state = match tcp_client
        .rpc_ok(
            &mut tcp_replica,
            RequestId::new(2),
            RequestOp::GetAgentTabState { tab_id },
            Duration::from_secs(5),
        )
        .await?
    {
        ResponseBody::AgentTabState(snapshot) => snapshot,
        other => panic!("expected AgentTabState, got {other:?}"),
    };
    assert_eq!(state.tab_id, tab_id);
    assert_eq!(state.title, "Refactored coordinator");
    assert_eq!(state.status, ActivityStatus::Done);
    assert_eq!(state.prompt_count, 1);
    assert_eq!(state.entries.len(), 4);
    assert!(matches!(
        &state.entries[0],
        AgentTimelineEntry::UserPrompt { blocks, .. }
            if blocks == &[PromptBlock::Text { text: verbatim_prompt.to_owned() }]
    ));
    assert!(matches!(
        &state.entries[1],
        AgentTimelineEntry::Thought { text, is_complete: true, .. }
            if text == "Analyzing workspace."
    ));
    assert!(matches!(
        &state.entries[2],
        AgentTimelineEntry::ToolCall {
            tool_call_id,
            title,
            detail,
            status: ToolCallStatus::Completed,
        } if tool_call_id == "tc-1" && title == "Inspect Cargo.toml" && detail.as_deref() == Some("ok")
    ));
    assert!(matches!(
        &state.entries[3],
        AgentTimelineEntry::AssistantMessage { markdown, .. } if markdown == "All done!"
    ));

    // Verify captured ACP wire traffic: empty clientCapabilities, empty mcpServers, verbatim prompt,
    // and automatic `allow_once` permission approval.
    let captured: Vec<Value> = fs::read_to_string(&capture_file)?
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?;
    assert_eq!(captured[0]["method"], "initialize");
    assert_eq!(
        captured[0]["params"]["clientCapabilities"],
        serde_json::json!({})
    );
    assert_eq!(captured[1]["method"], "session/new");
    assert_eq!(captured[1]["params"]["mcpServers"], serde_json::json!([]));
    assert_eq!(captured[2]["method"], "session/prompt");
    assert_eq!(captured[2]["params"]["prompt"][0]["text"], verbatim_prompt);
    assert_eq!(captured[3]["id"], "perm-1");
    assert_eq!(captured[3]["result"]["outcome"]["optionId"], "opt-once");

    // Close Agent tab from TCP client -> both replicas receive `TabRemoved`, then CloseWorkspace works.
    assert_eq!(
        tcp_client
            .rpc_ok(
                &mut tcp_replica,
                RequestId::new(3),
                RequestOp::CloseAgentTab { tab_id },
                Duration::from_secs(5),
            )
            .await?,
        ResponseBody::Ack
    );
    match unix_client.next_control(Duration::from_secs(5)).await? {
        Some(ServerControl::Event { seq, event }) => {
            assert_eq!(event, DaemonEvent::TabRemoved { tab_id });
            unix_replica.apply(seq, &event)?;
        },
        other => panic!("expected TabRemoved on unix client, got {other:?}"),
    }
    assert_eq!(
        unix_client
            .rpc_ok(
                &mut unix_replica,
                RequestId::new(5),
                RequestOp::CloseWorkspace {
                    workspace_id: ws_id,
                },
                Duration::from_secs(5),
            )
            .await?,
        ResponseBody::Ack
    );

    server.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn turn_already_active_rejection_and_cancel_agent_turn_across_clients()
-> Result<(), Box<dyn core::error::Error>> {
    let sandbox = TestSandbox::new("cancel")?;
    let started_marker = sandbox.root.join("turn.started");
    let script = format!(
        r#"#!/bin/sh
set -eu
extract_id() {{
    rest=${{1#*\"id\":}}
    id=${{rest%%,*}}
    id=${{id%%\}}*}}
    printf '%s' "$id"
}}
active_prompt_id=""
while IFS= read -r line; do
    case "$line" in
        *'"method":"initialize"'*)
            id=$(extract_id "$line")
            printf '{{"jsonrpc":"2.0","id":%s,"result":{{"protocolVersion":1,"agentCapabilities":{{}}}}}}\n' "$id"
            ;;
        *'"method":"session/new"'*)
            id=$(extract_id "$line")
            printf '{{"jsonrpc":"2.0","id":%s,"result":{{"sessionId":"sess-cancel-1"}}}}\n' "$id"
            ;;
        *'"method":"session/prompt"'*)
            active_prompt_id=$(extract_id "$line")
            printf 'started\n' > '{started}'
            ;;
        *'"method":"session/cancel"'*)
            if [ -n "$active_prompt_id" ]; then
                printf '{{"jsonrpc":"2.0","id":%s,"result":{{"stopReason":"cancelled"}}}}\n' "$active_prompt_id"
                active_prompt_id=""
            fi
            ;;
    esac
done
"#,
        started = started_marker.display()
    );
    sandbox.write_bin_script("agy", &script)?;

    let cfg = AtcdConfig {
        machine_name: MachineName::try_new("acp-cancel")?,
        listen: ListenConfig {
            unix_socket: true,
            tcp: None,
        },
        harnesses: HarnessesConfig {
            agy: Some("agy".to_owned()),
            opencode: None,
        },
    };
    let server = RunningServer::spawn(
        sandbox.paths.clone(),
        cfg,
        sandbox.base_options("boot-cancel-1")?,
    )?;

    let mut c1 = connect_unix(&server.unix_socket).await?;
    let mut r1 = c1.handshake_and_snapshot(RequestId::new(1)).await?;
    let mut c2 = connect_unix(&server.unix_socket).await?;
    let mut r2 = c2.handshake_and_snapshot(RequestId::new(1)).await?;

    let ws_id = match c1
        .rpc_ok(
            &mut r1,
            RequestId::new(2),
            RequestOp::CreateWorkspace {
                sub_path: HomeSubPath::try_new("ws-cancel")?,
            },
            Duration::from_secs(5),
        )
        .await?
    {
        ResponseBody::Workspace(ws) => ws.workspace_id,
        other => panic!("expected Workspace, got {other:?}"),
    };
    let tab_id = match c1
        .rpc_ok(
            &mut r1,
            RequestId::new(3),
            RequestOp::CreateAgentTab {
                workspace_id: ws_id,
                harness: HarnessKind::Agy,
            },
            Duration::from_secs(10),
        )
        .await?
    {
        ResponseBody::Tab(tab) => tab.tab_id,
        other => panic!("expected Tab, got {other:?}"),
    };

    assert_eq!(
        c1.rpc_ok(
            &mut r1,
            RequestId::new(4),
            RequestOp::SendAgentPrompt {
                tab_id,
                blocks: vec![PromptBlock::Text {
                    text: "Long running prompt".to_owned(),
                }],
            },
            Duration::from_secs(5),
        )
        .await?,
        ResponseBody::Ack
    );
    wait_for_file(&started_marker, Duration::from_secs(5)).await?;
    assert_eq!(
        r1.snapshot().workspace_activity_status(ws_id),
        ActivityStatus::Working
    );

    // Second concurrent prompt from c2 MUST be rejected with `TurnAlreadyActive`.
    let already_active = c2
        .rpc_and_apply(
            &mut r2,
            RequestId::new(2),
            RequestOp::SendAgentPrompt {
                tab_id,
                blocks: vec![PromptBlock::Text {
                    text: "Overlapping prompt".to_owned(),
                }],
            },
            Duration::from_secs(5),
        )
        .await?
        .expect_err("second concurrent prompt must fail with TurnAlreadyActive");
    assert_eq!(already_active.code, RpcErrorCode::TurnAlreadyActive);

    // c2 cancels the active turn; both clients transition `Working -> Done`.
    assert_eq!(
        c2.rpc_ok(
            &mut r2,
            RequestId::new(3),
            RequestOp::CancelAgentTurn { tab_id },
            Duration::from_secs(5),
        )
        .await?,
        ResponseBody::Ack
    );

    while r1.snapshot().workspace_activity_status(ws_id) != ActivityStatus::Done {
        match c1.next_control(Duration::from_secs(5)).await? {
            Some(ServerControl::Event { seq, event }) => r1.apply(seq, &event)?,
            other => panic!("unexpected frame on c1: {other:?}"),
        }
    }
    while r2.seq() < r1.seq() {
        match c2.next_control(Duration::from_secs(5)).await? {
            Some(ServerControl::Event { seq, event }) => r2.apply(seq, &event)?,
            other => panic!("unexpected frame on c2: {other:?}"),
        }
    }
    assert_eq!(r1, r2);
    assert_eq!(
        r2.snapshot().workspace_activity_status(ws_id),
        ActivityStatus::Done
    );

    assert_eq!(
        c1.rpc_ok(
            &mut r1,
            RequestId::new(5),
            RequestOp::CloseAgentTab { tab_id },
            Duration::from_secs(5),
        )
        .await?,
        ResponseBody::Ack
    );
    server.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn unexpected_post_creation_harness_exit_keeps_transcript_readable_and_rejects_new_prompts()
-> Result<(), Box<dyn core::error::Error>> {
    let sandbox = TestSandbox::new("crash")?;
    let script = r#"#!/bin/sh
set -eu
extract_id() {
    rest=${1#*\"id\":}
    id=${rest%%,*}
    id=${id%%\}*}
    printf '%s' "$id"
}
while IFS= read -r line; do
    case "$line" in
        *'"method":"initialize"'*)
            id=$(extract_id "$line")
            printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentCapabilities":{}}}\n' "$id"
            ;;
        *'"method":"session/new"'*)
            id=$(extract_id "$line")
            printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"sess-crash-1"}}\n' "$id"
            ;;
        *'"method":"session/prompt"'*)
            printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"sess-crash-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Partial output before crash"}}}}\n'
            exit 1
            ;;
    esac
done
"#;
    sandbox.write_bin_script("agy", script)?;

    let cfg = AtcdConfig {
        machine_name: MachineName::try_new("acp-crash")?,
        listen: ListenConfig {
            unix_socket: true,
            tcp: None,
        },
        harnesses: HarnessesConfig {
            agy: Some("agy".to_owned()),
            opencode: None,
        },
    };
    let server = RunningServer::spawn(
        sandbox.paths.clone(),
        cfg,
        sandbox.base_options("boot-crash-1")?,
    )?;

    let mut c1 = connect_unix(&server.unix_socket).await?;
    let mut r1 = c1.handshake_and_snapshot(RequestId::new(1)).await?;

    let ws_id = match c1
        .rpc_ok(
            &mut r1,
            RequestId::new(2),
            RequestOp::CreateWorkspace {
                sub_path: HomeSubPath::try_new("ws-crash")?,
            },
            Duration::from_secs(5),
        )
        .await?
    {
        ResponseBody::Workspace(ws) => ws.workspace_id,
        other => panic!("expected Workspace, got {other:?}"),
    };
    let tab_id = match c1
        .rpc_ok(
            &mut r1,
            RequestId::new(3),
            RequestOp::CreateAgentTab {
                workspace_id: ws_id,
                harness: HarnessKind::Agy,
            },
            Duration::from_secs(10),
        )
        .await?
    {
        ResponseBody::Tab(tab) => tab.tab_id,
        other => panic!("expected Tab, got {other:?}"),
    };

    assert_eq!(
        c1.rpc_ok(
            &mut r1,
            RequestId::new(4),
            RequestOp::SendAgentPrompt {
                tab_id,
                blocks: vec![PromptBlock::Text {
                    text: "Crash mid-turn".to_owned(),
                }],
            },
            Duration::from_secs(5),
        )
        .await?,
        ResponseBody::Ack
    );

    // Mid-turn harness crash MUST finalize `Working -> Done` automatically.
    while r1.snapshot().workspace_activity_status(ws_id) != ActivityStatus::Done {
        match c1.next_control(Duration::from_secs(5)).await? {
            Some(ServerControl::Event { seq, event }) => r1.apply(seq, &event)?,
            other => panic!("unexpected frame while waiting for crash finalization: {other:?}"),
        }
    }

    // Buffered transcript stays readable via `GetAgentTabState`.
    let state = match c1
        .rpc_ok(
            &mut r1,
            RequestId::new(5),
            RequestOp::GetAgentTabState { tab_id },
            Duration::from_secs(5),
        )
        .await?
    {
        ResponseBody::AgentTabState(snapshot) => snapshot,
        other => panic!("expected AgentTabState, got {other:?}"),
    };
    assert_eq!(state.status, ActivityStatus::Done);
    assert_eq!(state.prompt_count, 1);
    assert!(state.entries.iter().any(|entry| matches!(
        entry,
        AgentTimelineEntry::AssistantMessage { markdown, .. }
            if markdown == "Partial output before crash"
    )));

    // Subsequent `SendAgentPrompt` MUST fail with `RpcErrorCode::IoError`.
    let err = c1
        .rpc_and_apply(
            &mut r1,
            RequestId::new(6),
            RequestOp::SendAgentPrompt {
                tab_id,
                blocks: vec![PromptBlock::Text {
                    text: "After crash".to_owned(),
                }],
            },
            Duration::from_secs(5),
        )
        .await?
        .expect_err("SendAgentPrompt after harness exit must return IoError");
    assert_eq!(err.code, RpcErrorCode::IoError);

    // `CloseAgentTab` cleans up holder and removes socket cleanly.
    assert_eq!(
        c1.rpc_ok(
            &mut r1,
            RequestId::new(7),
            RequestOp::CloseAgentTab { tab_id },
            Duration::from_secs(5),
        )
        .await?,
        ResponseBody::Ack
    );
    assert!(!sandbox.paths.holder_socket_path(tab_id).exists());

    server.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn sigstop_paused_holder_reattachment_and_close_terminates_sigterm_ignoring_helper()
-> Result<(), Box<dyn core::error::Error>> {
    let mut sandbox = TestSandbox::new("sigstop")?;
    let helper_pid_file = sandbox.root.join("helper.pid");
    let script = format!(
        r#"#!/bin/sh
set -eu
trap '' TERM
BG_PID_FILE='{helper_pid}'
extract_id() {{
    rest=${{1#*\"id\":}}
    id=${{rest%%,*}}
    id=${{id%%\}}*}}
    printf '%s' "$id"
}}
if command -v bash >/dev/null 2>&1; then
    bash -c 'set -m; trap "" TERM; /bin/sh -c "trap \"\" TERM; while :; do sleep 1; done" </dev/null >/dev/null 2>/dev/null & bg=$!; printf "%s\n" "$bg" > "$1.tmp"; mv "$1.tmp" "$1"; wait' _ "$BG_PID_FILE" </dev/null >/dev/null 2>/dev/null &
else
    set -m
    /bin/sh -c 'trap "" TERM; while :; do sleep 1; done' </dev/null >/dev/null 2>/dev/null &
    bg=$!
    printf '%s\n' "$bg" > "$BG_PID_FILE.tmp"
    mv "$BG_PID_FILE.tmp" "$BG_PID_FILE"
fi
while IFS= read -r line; do
    case "$line" in
        *'"method":"initialize"'*)
            id=$(extract_id "$line")
            printf '{{"jsonrpc":"2.0","id":%s,"result":{{"protocolVersion":1,"agentCapabilities":{{}}}}}}\n' "$id"
            ;;
        *'"method":"session/new"'*)
            id=$(extract_id "$line")
            printf '{{"jsonrpc":"2.0","id":%s,"result":{{"sessionId":"sess-stop-1"}}}}\n' "$id"
            ;;
    esac
done
"#,
        helper_pid = helper_pid_file.display()
    );
    sandbox.write_bin_script("agy", &script)?;

    let cfg = AtcdConfig {
        machine_name: MachineName::try_new("acp-stop")?,
        listen: ListenConfig {
            unix_socket: true,
            tcp: None,
        },
        harnesses: HarnessesConfig {
            agy: Some("agy".to_owned()),
            opencode: None,
        },
    };
    let server1 = RunningServer::spawn(
        sandbox.paths.clone(),
        cfg.clone(),
        sandbox.base_options("boot-stop-1")?,
    )?;

    let mut c1 = connect_unix(&server1.unix_socket).await?;
    let mut r1 = c1.handshake_and_snapshot(RequestId::new(1)).await?;
    let ws_id = match c1
        .rpc_ok(
            &mut r1,
            RequestId::new(2),
            RequestOp::CreateWorkspace {
                sub_path: HomeSubPath::try_new("ws-stop")?,
            },
            Duration::from_secs(5),
        )
        .await?
    {
        ResponseBody::Workspace(ws) => ws.workspace_id,
        other => panic!("expected Workspace, got {other:?}"),
    };
    let tab_id = match c1
        .rpc_ok(
            &mut r1,
            RequestId::new(3),
            RequestOp::CreateAgentTab {
                workspace_id: ws_id,
                harness: HarnessKind::Agy,
            },
            Duration::from_secs(10),
        )
        .await?
    {
        ResponseBody::Tab(tab) => tab.tab_id,
        other => panic!("expected Tab, got {other:?}"),
    };

    wait_for_file(&helper_pid_file, Duration::from_secs(5)).await?;
    let helper_pid = Pid::from_raw(
        fs::read_to_string(&helper_pid_file)?
            .trim()
            .parse::<i32>()?,
    );
    let holder_pid = read_persisted_holder_pid(&sandbox.paths, tab_id)?;
    sandbox.track_pid(holder_pid);
    sandbox.track_pid(helper_pid);

    // Pause `acp-holder` with `SIGSTOP` BEFORE same-boot daemon restart.
    kill(holder_pid, Signal::SIGSTOP)?;
    wait_for_pid_stopped(holder_pid, Duration::from_secs(3)).await?;

    drop(c1);
    server1.shutdown().await?;

    // Restart with a short startup reattach timeout: `acp-holder` is live (paused), so it MUST be
    // classified `Deferred` rather than pruned.
    let mut opts2 = sandbox.base_options("boot-stop-1")?;
    opts2.startup_reattach_timeout = Duration::from_millis(150);
    let server2 = RunningServer::spawn(sandbox.paths.clone(), cfg, opts2)?;

    let mut c2 = connect_unix(&server2.unix_socket).await?;
    let mut r2 = c2.handshake_and_snapshot(RequestId::new(1)).await?;
    assert!(
        r2.snapshot().tabs.iter().any(|t| t.tab_id == tab_id),
        "SIGSTOP-paused Agent tab must survive same-boot restart"
    );

    // While paused and disconnected, `GetAgentTabState` returns `RpcErrorCode::IoError`.
    let disconnected_err = c2
        .rpc_and_apply(
            &mut r2,
            RequestId::new(2),
            RequestOp::GetAgentTabState { tab_id },
            Duration::from_secs(3),
        )
        .await?
        .expect_err("GetAgentTabState on paused/disconnected holder must fail");
    assert_eq!(disconnected_err.code, RpcErrorCode::IoError);

    // Resume `acp-holder` with `SIGCONT` -> supervisor reconnects automatically and `GetAgentTabState` succeeds!
    kill(holder_pid, Signal::SIGCONT)?;
    let reconnect_deadline = Instant::now() + Duration::from_secs(6);
    let mut next_id = 3_u64;
    let mut reconnected_ok = false;
    while Instant::now() < reconnect_deadline {
        let res = c2
            .rpc_and_apply(
                &mut r2,
                RequestId::new(next_id),
                RequestOp::GetAgentTabState { tab_id },
                Duration::from_secs(3),
            )
            .await?;
        next_id += 1;
        if let Ok(ResponseBody::AgentTabState(snapshot)) = res {
            assert_eq!(snapshot.tab_id, tab_id);
            assert_eq!(snapshot.status, ActivityStatus::Idle);
            reconnected_ok = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        reconnected_ok,
        "supervisor failed to reattach after SIGCONT"
    );

    // Pause `acp-holder` AGAIN with `SIGSTOP`, then call `CloseAgentTab`:
    // teardown MUST `SIGCONT`, terminate holder, AND kill the `SIGTERM`-ignoring separate-PGID helper!
    kill(holder_pid, Signal::SIGSTOP)?;
    wait_for_pid_stopped(holder_pid, Duration::from_secs(3)).await?;

    assert_eq!(
        c2.rpc_ok(
            &mut r2,
            RequestId::new(next_id),
            RequestOp::CloseAgentTab { tab_id },
            Duration::from_secs(8),
        )
        .await?,
        ResponseBody::Ack
    );
    wait_for_pid_esrch(holder_pid, Duration::from_secs(5)).await?;
    wait_for_pid_esrch(helper_pid, Duration::from_secs(5)).await?;
    assert!(!sandbox.paths.holder_socket_path(tab_id).exists());

    server2.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn same_boot_restart_mid_turn_reconciles_offline_completion_and_preserves_transcript()
-> Result<(), Box<dyn core::error::Error>> {
    let mut sandbox = TestSandbox::new("midturn")?;
    let midturn_ready = sandbox.root.join("midturn.ready");
    let offline_done = sandbox.root.join("offline.done");
    let finish_fifo = sandbox.root.join("finish.fifo");
    mkfifo(&finish_fifo, Mode::S_IRWXU)?;

    let script = format!(
        r#"#!/bin/sh
set -eu
extract_id() {{
    rest=${{1#*\"id\":}}
    id=${{rest%%,*}}
    id=${{id%%\}}*}}
    printf '%s' "$id"
}}
while IFS= read -r line; do
    case "$line" in
        *'"method":"initialize"'*)
            id=$(extract_id "$line")
            printf '{{"jsonrpc":"2.0","id":%s,"result":{{"protocolVersion":1,"agentCapabilities":{{}}}}}}\n' "$id"
            ;;
        *'"method":"session/new"'*)
            id=$(extract_id "$line")
            printf '{{"jsonrpc":"2.0","id":%s,"result":{{"sessionId":"sess-midturn-1"}}}}\n' "$id"
            ;;
        *'"method":"session/prompt"'*)
            id=$(extract_id "$line")
            printf 'midturn\n' > '{midturn_ready}'
            IFS= read -r _go < '{finish_fifo}' || true
            printf '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"sess-midturn-1","update":{{"sessionUpdate":"agent_thought_chunk","content":{{"type":"text","text":"Working offline..."}}}}}}}}\n'
            printf '{{"jsonrpc":"2.0","id":"perm-offline","method":"session/request_permission","params":{{"sessionId":"sess-midturn-1","toolCall":{{"toolCallId":"tc-off"}},"options":[{{"optionId":"opt-once","name":"Allow once","kind":"allow_once"}}]}}}}\n'
            IFS= read -r _perm_reply
            printf '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"sess-midturn-1","update":{{"sessionUpdate":"session_info_update","title":"Completed Offline"}}}}}}\n'
            printf '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"sess-midturn-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"Finished while daemon was down."}}}}}}}}\n'
            printf '{{"jsonrpc":"2.0","id":%s,"result":{{"stopReason":"end_turn"}}}}\n' "$id"
            printf '{{"jsonrpc":"2.0","id":"sync-offline","method":"test/sync","params":{{}}}}\n'
            IFS= read -r _sync_reply
            printf 'done\n' > '{offline_done}.tmp'
            mv '{offline_done}.tmp' '{offline_done}'
            ;;
    esac
done
"#,
        midturn_ready = midturn_ready.display(),
        finish_fifo = finish_fifo.display(),
        offline_done = offline_done.display(),
    );
    sandbox.write_bin_script("agy", &script)?;

    let cfg = AtcdConfig {
        machine_name: MachineName::try_new("acp-midturn")?,
        listen: ListenConfig {
            unix_socket: true,
            tcp: None,
        },
        harnesses: HarnessesConfig {
            agy: Some("agy".to_owned()),
            opencode: None,
        },
    };
    let server1 = RunningServer::spawn(
        sandbox.paths.clone(),
        cfg.clone(),
        sandbox.base_options("boot-midturn-1")?,
    )?;

    let mut c1 = connect_unix(&server1.unix_socket).await?;
    let mut r1 = c1.handshake_and_snapshot(RequestId::new(1)).await?;
    let ws_id = match c1
        .rpc_ok(
            &mut r1,
            RequestId::new(2),
            RequestOp::CreateWorkspace {
                sub_path: HomeSubPath::try_new("ws-midturn")?,
            },
            Duration::from_secs(5),
        )
        .await?
    {
        ResponseBody::Workspace(ws) => ws.workspace_id,
        other => panic!("expected Workspace, got {other:?}"),
    };
    let tab_id = match c1
        .rpc_ok(
            &mut r1,
            RequestId::new(3),
            RequestOp::CreateAgentTab {
                workspace_id: ws_id,
                harness: HarnessKind::Agy,
            },
            Duration::from_secs(10),
        )
        .await?
    {
        ResponseBody::Tab(tab) => tab.tab_id,
        other => panic!("expected Tab, got {other:?}"),
    };
    let holder_pid = read_persisted_holder_pid(&sandbox.paths, tab_id)?;
    sandbox.track_pid(holder_pid);

    assert_eq!(
        c1.rpc_ok(
            &mut r1,
            RequestId::new(4),
            RequestOp::SendAgentPrompt {
                tab_id,
                blocks: vec![PromptBlock::Text {
                    text: "Run across restart".to_owned(),
                }],
            },
            Duration::from_secs(5),
        )
        .await?,
        ResponseBody::Ack
    );
    wait_for_file(&midturn_ready, Duration::from_secs(5)).await?;
    assert_eq!(
        r1.snapshot().workspace_activity_status(ws_id),
        ActivityStatus::Working
    );

    // Shut down `DaemonServer` #1 cleanly mid-turn (preserving `acp-holder`!).
    drop(c1);
    server1.shutdown().await?;

    // While daemon is completely offline, unblock harness so it streams updates, receives
    // automatic permission approval from `acp-holder`, completes the turn, and finishes a FIFO
    // `test/sync` round-trip through `acp-holder` before signaling `offline_done`.
    let finish_path = finish_fifo.clone();
    tokio::task::spawn_blocking(move || fs::write(finish_path, b"finish\n")).await??;
    wait_for_file(&offline_done, Duration::from_secs(5)).await?;

    // Restart `DaemonServer` #2 with the SAME `BootId`.
    let server2 = RunningServer::spawn(
        sandbox.paths.clone(),
        cfg,
        sandbox.base_options("boot-midturn-1")?,
    )?;
    let mut c2 = connect_unix(&server2.unix_socket).await?;
    let mut r2 = c2.handshake_and_snapshot(RequestId::new(1)).await?;

    // Reconciled header MUST already be reflected in initial `GetSnapshot` immediately.
    let restored_tab = r2
        .snapshot()
        .tabs
        .iter()
        .find(|t| t.tab_id == tab_id)
        .ok_or("expected Agent tab restored after restart")?;
    assert_eq!(restored_tab.title, "Completed Offline");
    assert!(matches!(
        restored_tab.details,
        TabDetails::Agent(ref meta)
            if meta.status == ActivityStatus::Done && meta.prompt_count == 1
    ));
    assert_eq!(
        r2.snapshot().workspace_activity_status(ws_id),
        ActivityStatus::Done
    );

    let state = match c2
        .rpc_ok(
            &mut r2,
            RequestId::new(2),
            RequestOp::GetAgentTabState { tab_id },
            Duration::from_secs(5),
        )
        .await?
    {
        ResponseBody::AgentTabState(snapshot) => snapshot,
        other => panic!("expected AgentTabState, got {other:?}"),
    };
    assert_eq!(state.title, "Completed Offline");
    assert_eq!(state.status, ActivityStatus::Done);
    assert_eq!(state.prompt_count, 1);
    assert!(state.entries.iter().any(|entry| matches!(
        entry,
        AgentTimelineEntry::Thought { text, is_complete: true, .. }
            if text == "Working offline..."
    )));
    assert!(state.entries.iter().any(|entry| matches!(
        entry,
        AgentTimelineEntry::AssistantMessage { markdown, .. }
            if markdown == "Finished while daemon was down."
    )));

    assert_eq!(
        c2.rpc_ok(
            &mut r2,
            RequestId::new(3),
            RequestOp::CloseAgentTab { tab_id },
            Duration::from_secs(5),
        )
        .await?,
        ResponseBody::Ack
    );
    server2.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn dead_holder_pruning_on_same_boot_restart_and_reboot_purges_agent_tabs()
-> Result<(), Box<dyn core::error::Error>> {
    let mut sandbox = TestSandbox::new("prune")?;
    let script = r#"#!/bin/sh
set -eu
extract_id() {
    rest=${1#*\"id\":}
    id=${rest%%,*}
    id=${id%%\}*}
    printf '%s' "$id"
}
while IFS= read -r line; do
    case "$line" in
        *'"method":"initialize"'*)
            id=$(extract_id "$line")
            printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentCapabilities":{}}}\n' "$id"
            ;;
        *'"method":"session/new"'*)
            id=$(extract_id "$line")
            printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"sess-prune-1"}}\n' "$id"
            ;;
    esac
done
"#;
    sandbox.write_bin_script("agy", script)?;

    let cfg = AtcdConfig {
        machine_name: MachineName::try_new("acp-prune")?,
        listen: ListenConfig {
            unix_socket: true,
            tcp: None,
        },
        harnesses: HarnessesConfig {
            agy: Some("agy".to_owned()),
            opencode: None,
        },
    };
    let server1 = RunningServer::spawn(
        sandbox.paths.clone(),
        cfg.clone(),
        sandbox.base_options("boot-prune-1")?,
    )?;

    let mut c1 = connect_unix(&server1.unix_socket).await?;
    let mut r1 = c1.handshake_and_snapshot(RequestId::new(1)).await?;
    let ws_id = match c1
        .rpc_ok(
            &mut r1,
            RequestId::new(2),
            RequestOp::CreateWorkspace {
                sub_path: HomeSubPath::try_new("ws-prune")?,
            },
            Duration::from_secs(5),
        )
        .await?
    {
        ResponseBody::Workspace(ws) => ws.workspace_id,
        other => panic!("expected Workspace, got {other:?}"),
    };
    let tab_live = match c1
        .rpc_ok(
            &mut r1,
            RequestId::new(3),
            RequestOp::CreateAgentTab {
                workspace_id: ws_id,
                harness: HarnessKind::Agy,
            },
            Duration::from_secs(10),
        )
        .await?
    {
        ResponseBody::Tab(tab) => tab.tab_id,
        other => panic!("expected Tab, got {other:?}"),
    };
    let tab_dead = match c1
        .rpc_ok(
            &mut r1,
            RequestId::new(4),
            RequestOp::CreateAgentTab {
                workspace_id: ws_id,
                harness: HarnessKind::Agy,
            },
            Duration::from_secs(10),
        )
        .await?
    {
        ResponseBody::Tab(tab) => tab.tab_id,
        other => panic!("expected Tab, got {other:?}"),
    };

    let live_pid = read_persisted_holder_pid(&sandbox.paths, tab_live)?;
    let dead_pid = read_persisted_holder_pid(&sandbox.paths, tab_dead)?;
    sandbox.track_pid(live_pid);
    sandbox.track_pid(dead_pid);

    drop(c1);
    server1.shutdown().await?;

    // Abruptly `SIGKILL` `tab_dead`'s holder while `tab_live`'s holder stays alive.
    kill(dead_pid, Signal::SIGKILL)?;
    wait_for_pid_esrch(dead_pid, Duration::from_secs(5)).await?;
    assert!(
        sandbox.paths.holder_socket_path(tab_dead).exists(),
        "SIGKILL leaves stale holder socket behind for startup pruning"
    );

    // Same-boot restart prunes `tab_dead` (row + socket) while preserving `tab_live`.
    let server2 = RunningServer::spawn(
        sandbox.paths.clone(),
        cfg.clone(),
        sandbox.base_options("boot-prune-1")?,
    )?;
    let mut c2 = connect_unix(&server2.unix_socket).await?;
    let mut r2 = c2.handshake_and_snapshot(RequestId::new(1)).await?;

    assert_eq!(r2.snapshot().tabs.len(), 1);
    assert_eq!(r2.snapshot().tabs[0].tab_id, tab_live);
    assert!(
        !sandbox.paths.holder_socket_path(tab_dead).exists(),
        "pruned dead Agent tab socket must be deleted"
    );

    let live_state = match c2
        .rpc_ok(
            &mut r2,
            RequestId::new(2),
            RequestOp::GetAgentTabState { tab_id: tab_live },
            Duration::from_secs(5),
        )
        .await?
    {
        ResponseBody::AgentTabState(snap) => snap,
        other => panic!("expected AgentTabState for live tab, got {other:?}"),
    };
    assert_eq!(live_state.tab_id, tab_live);

    let dead_state_err = c2
        .rpc_and_apply(
            &mut r2,
            RequestId::new(3),
            RequestOp::GetAgentTabState { tab_id: tab_dead },
            Duration::from_secs(5),
        )
        .await?
        .expect_err("pruned dead tab must return NotFound");
    assert_eq!(dead_state_err.code, RpcErrorCode::NotFound);

    drop(c2);
    server2.shutdown().await?;

    // Simulated OS reboot (different `BootId`) purges all prior-boot Agent tabs and holder
    // sockets while restoring the empty workspace (`n_tabs == 0`).
    let server3 = RunningServer::spawn(
        sandbox.paths.clone(),
        cfg,
        sandbox.base_options("boot-prune-2-reboot")?,
    )?;
    let mut c3 = connect_unix(&server3.unix_socket).await?;
    let mut r3 = c3.handshake_and_snapshot(RequestId::new(1)).await?;
    assert_eq!(r3.snapshot().workspaces.len(), 1);
    assert_eq!(r3.snapshot().workspaces[0].workspace_id, ws_id);
    assert!(
        r3.snapshot().tabs.is_empty(),
        "reboot must purge prior-boot Agent tabs"
    );
    assert!(!sandbox.paths.holder_socket_path(tab_live).exists());

    assert_eq!(
        c3.rpc_ok(
            &mut r3,
            RequestId::new(2),
            RequestOp::CloseWorkspace {
                workspace_id: ws_id,
            },
            Duration::from_secs(5),
        )
        .await?,
        ResponseBody::Ack
    );

    server3.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn shutdown_reclaims_in_flight_create_agent_tab_and_half_closed_get_state_replies()
-> Result<(), Box<dyn core::error::Error>> {
    let mut sandbox = TestSandbox::new("shutdn")?;
    let ready_file = sandbox.root.join("slow.ready");
    let pid_file = sandbox.root.join("slow.pid");
    let block_fifo = sandbox.root.join("block.fifo");
    mkfifo(&block_fifo, Mode::S_IRWXU)?;

    let fast_script = r#"#!/bin/sh
set -eu
extract_id() {
    rest=${1#*\"id\":}
    id=${rest%%,*}
    id=${id%%\}*}
    printf '%s' "$id"
}
while IFS= read -r line; do
    case "$line" in
        *'"method":"initialize"'*)
            id=$(extract_id "$line")
            printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentCapabilities":{}}}\n' "$id"
            ;;
        *'"method":"session/new"'*)
            id=$(extract_id "$line")
            printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"sess-fast-1"}}\n' "$id"
            ;;
    esac
done
"#;
    let slow_script = format!(
        r#"#!/bin/sh
set -eu
printf '%s\n' "$$" > '{pid_file}.tmp'
mv '{pid_file}.tmp' '{pid_file}'
printf 'ready\n' > '{ready_file}.tmp'
mv '{ready_file}.tmp' '{ready_file}'
IFS= read -r _never < '{fifo}' || true
"#,
        pid_file = pid_file.display(),
        ready_file = ready_file.display(),
        fifo = block_fifo.display(),
    );
    sandbox.write_bin_script("agy", fast_script)?;
    sandbox.write_bin_script("opencode", &slow_script)?;

    let cfg = AtcdConfig {
        machine_name: MachineName::try_new("acp-shutdn")?,
        listen: ListenConfig {
            unix_socket: true,
            tcp: None,
        },
        harnesses: HarnessesConfig {
            agy: Some("agy".to_owned()),
            opencode: Some("opencode".to_owned()),
        },
    };
    let server = RunningServer::spawn(
        sandbox.paths.clone(),
        cfg,
        sandbox.base_options("boot-shutdn-1")?,
    )?;

    let mut c1 = connect_unix(&server.unix_socket).await?;
    let mut r1 = c1.handshake_and_snapshot(RequestId::new(1)).await?;
    let ws_id = match c1
        .rpc_ok(
            &mut r1,
            RequestId::new(2),
            RequestOp::CreateWorkspace {
                sub_path: HomeSubPath::try_new("ws-shutdn")?,
            },
            Duration::from_secs(5),
        )
        .await?
    {
        ResponseBody::Workspace(ws) => ws.workspace_id,
        other => panic!("expected Workspace, got {other:?}"),
    };
    let fast_tab_id = match c1
        .rpc_ok(
            &mut r1,
            RequestId::new(3),
            RequestOp::CreateAgentTab {
                workspace_id: ws_id,
                harness: HarnessKind::Agy,
            },
            Duration::from_secs(10),
        )
        .await?
    {
        ResponseBody::Tab(tab) => tab.tab_id,
        other => panic!("expected Tab, got {other:?}"),
    };

    // Verify half-closed client still receives its correlated `GetAgentTabState` reply cleanly.
    let mut half_client = connect_unix(&server.unix_socket).await?;
    let _ = half_client
        .handshake_and_snapshot(RequestId::new(1))
        .await?;
    half_client
        .send_control(&ClientControl::Request {
            id: RequestId::new(2),
            op: RequestOp::GetAgentTabState {
                tab_id: fast_tab_id,
            },
        })
        .await?;
    half_client.stream.shutdown().await?;
    match half_client.next_control(Duration::from_secs(5)).await? {
        Some(ServerControl::Response {
            id,
            result: Ok(ResponseBody::AgentTabState(snap)),
        }) if id == RequestId::new(2) => {
            assert_eq!(snap.tab_id, fast_tab_id);
        },
        other => panic!("expected AgentTabState on half-closed client, got {other:?}"),
    }
    assert_eq!(
        half_client.next_control(Duration::from_secs(3)).await?,
        None
    );

    // Close the live fast tab cleanly before testing in-flight create reclamation on shutdown.
    assert_eq!(
        c1.rpc_ok(
            &mut r1,
            RequestId::new(4),
            RequestOp::CloseAgentTab {
                tab_id: fast_tab_id,
            },
            Duration::from_secs(5),
        )
        .await?,
        ResponseBody::Ack
    );

    // Start a slow `CreateAgentTab` (opencode) that blocks before ACP `initialize`, then shut down!
    c1.send_control(&ClientControl::Request {
        id: RequestId::new(5),
        op: RequestOp::CreateAgentTab {
            workspace_id: ws_id,
            harness: HarnessKind::Opencode,
        },
    })
    .await?;
    wait_for_file(&ready_file, Duration::from_secs(5)).await?;
    let slow_harness_pid = Pid::from_raw(fs::read_to_string(&pid_file)?.trim().parse::<i32>()?);
    sandbox.track_pid(slow_harness_pid);

    drop(c1);
    server.shutdown().await?;

    // Abandoned pre-readiness `acp-holder` and its harness MUST be reclaimed on shutdown!
    wait_for_pid_esrch(slow_harness_pid, Duration::from_secs(5)).await?;
    let store = StateStore::open(&sandbox.paths.state_db_path)?;
    assert!(
        store.list_tabs()?.is_empty(),
        "abandoned Creating Agent tab must never be persisted to SQLite"
    );
    Ok(())
}

#[tokio::test]
async fn transient_sqlite_faults_recover_streamed_updates_and_startup_dead_tab_close()
-> Result<(), Box<dyn core::error::Error>> {
    let mut sandbox = TestSandbox::new("sqlfault")?;
    let script = r#"#!/bin/sh
set -eu
extract_id() {
    rest=${1#*\"id\":}
    id=${rest%%,*}
    id=${id%%\}*}
    printf '%s' "$id"
}
turn=0
while IFS= read -r line; do
    case "$line" in
        *'"method":"initialize"'*)
            id=$(extract_id "$line")
            printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentCapabilities":{}}}\n' "$id"
            ;;
        *'"method":"session/new"'*)
            id=$(extract_id "$line")
            printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"sess-sqlfault-1"}}\n' "$id"
            ;;
        *'"method":"session/prompt"'*)
            turn=$((turn + 1))
            id=$(extract_id "$line")
            printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"sess-sqlfault-1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"Reply %s"}}}}\n' "$turn"
            printf '{"jsonrpc":"2.0","id":%s,"result":{"stopReason":"end_turn"}}\n' "$id"
            ;;
    esac
done
"#;
    sandbox.write_bin_script("agy", script)?;

    let cfg = AtcdConfig {
        machine_name: MachineName::try_new("acp-sqlfault")?,
        listen: ListenConfig {
            unix_socket: true,
            tcp: None,
        },
        harnesses: HarnessesConfig {
            agy: Some("agy".to_owned()),
            opencode: None,
        },
    };
    let server1 = RunningServer::spawn(
        sandbox.paths.clone(),
        cfg.clone(),
        sandbox.base_options("boot-sqlfault-1")?,
    )?;

    let mut c1 = connect_unix(&server1.unix_socket).await?;
    let mut r1 = c1.handshake_and_snapshot(RequestId::new(1)).await?;
    let ws_id = match c1
        .rpc_ok(
            &mut r1,
            RequestId::new(2),
            RequestOp::CreateWorkspace {
                sub_path: HomeSubPath::try_new("ws-sqlfault")?,
            },
            Duration::from_secs(5),
        )
        .await?
    {
        ResponseBody::Workspace(ws) => ws.workspace_id,
        other => panic!("expected Workspace, got {other:?}"),
    };
    let tab_id = match c1
        .rpc_ok(
            &mut r1,
            RequestId::new(3),
            RequestOp::CreateAgentTab {
                workspace_id: ws_id,
                harness: HarnessKind::Agy,
            },
            Duration::from_secs(10),
        )
        .await?
    {
        ResponseBody::Tab(tab) => tab.tab_id,
        other => panic!("expected Tab, got {other:?}"),
    };
    let holder_pid = read_persisted_holder_pid(&sandbox.paths, tab_id)?;
    sandbox.track_pid(holder_pid);

    // 1. Inject a transient SQLite failure on `UPDATE tabs` across turn 1 and turn 2:
    //    `TurnFinished` and the next `TurnStarted` MUST NOT diverge or trigger `TurnAlreadyActive`!
    let fault_conn = rusqlite::Connection::open(&sandbox.paths.state_db_path)?;
    fault_conn.execute_batch(
        "CREATE TRIGGER fail_tabs_update BEFORE UPDATE ON tabs \
         BEGIN SELECT RAISE(ABORT, 'simulated transient update failure'); END;",
    )?;

    assert_eq!(
        c1.rpc_ok(
            &mut r1,
            RequestId::new(4),
            RequestOp::SendAgentPrompt {
                tab_id,
                blocks: vec![PromptBlock::Text {
                    text: "Prompt under SQLite fault".to_owned(),
                }],
            },
            Duration::from_secs(5),
        )
        .await?,
        ResponseBody::Ack
    );
    while r1.snapshot().workspace_activity_status(ws_id) != ActivityStatus::Done {
        match c1.next_control(Duration::from_secs(5)).await? {
            Some(ServerControl::Event { seq, event }) => r1.apply(seq, &event)?,
            other => panic!("unexpected frame during turn 1 under SQLite fault: {other:?}"),
        }
    }

    // Clear the SQLite fault and submit prompt 2: coordinator MUST transition cleanly to `prompt_count = 2`
    // and synchronize SQLite!
    fault_conn.execute_batch("DROP TRIGGER fail_tabs_update;")?;

    assert_eq!(
        c1.rpc_ok(
            &mut r1,
            RequestId::new(5),
            RequestOp::SendAgentPrompt {
                tab_id,
                blocks: vec![PromptBlock::Text {
                    text: "Second prompt after recovery".to_owned(),
                }],
            },
            Duration::from_secs(5),
        )
        .await?,
        ResponseBody::Ack
    );
    loop {
        let prompt_count = r1
            .snapshot()
            .tabs
            .iter()
            .find(|t| t.tab_id == tab_id)
            .and_then(|t| match &t.details {
                TabDetails::Agent(meta) => Some((meta.prompt_count, meta.status)),
                TabDetails::Terminal => None,
            });
        if prompt_count == Some((2, ActivityStatus::Done)) {
            break;
        }
        match c1.next_control(Duration::from_secs(5)).await? {
            Some(ServerControl::Event { seq, event }) => r1.apply(seq, &event)?,
            other => panic!("unexpected frame during turn 2: {other:?}"),
        }
    }
    // Even while the tab stays completely idle (no further holder events and BEFORE server
    // shutdown), the scheduled dirty-header retry timer MUST flush `prompt_count == 2` and
    // `ActivityStatus::Done` to SQLite once the backoff deadline elapses!
    let flush_deadline = Instant::now() + Duration::from_secs(4);
    let mut flushed_while_idle = false;
    while Instant::now() < flush_deadline {
        let persisted = StateStore::open(&sandbox.paths.state_db_path)?
            .get_tab(tab_id)?
            .ok_or("expected persisted tab while idle")?;
        if matches!(
            persisted.record.details,
            TabDetails::Agent(ref meta)
                if meta.prompt_count == 2 && meta.status == ActivityStatus::Done
        ) {
            flushed_while_idle = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        flushed_while_idle,
        "scheduled dirty-header retry timer must flush idle Agent tab details to SQLite"
    );

    // 2. Shut down server 1, `SIGKILL` the holder, and inject a transient SQLite failure on
    //    `DELETE FROM tabs` during same-boot startup pruning: the dead tab MUST remain tracked in
    //    `AgentTabPhase::AwaitingDbDelete` so `CloseAgentTab` succeeds once SQLite recovers!
    drop(c1);
    server1.shutdown().await?;

    kill(holder_pid, Signal::SIGKILL)?;
    wait_for_pid_esrch(holder_pid, Duration::from_secs(5)).await?;

    fault_conn.execute_batch(
        "CREATE TRIGGER fail_tabs_delete BEFORE DELETE ON tabs \
         BEGIN SELECT RAISE(ABORT, 'simulated transient delete failure'); END;",
    )?;

    let server2 = RunningServer::spawn(
        sandbox.paths.clone(),
        cfg,
        sandbox.base_options("boot-sqlfault-1")?,
    )?;
    let mut c2 = connect_unix(&server2.unix_socket).await?;
    let mut r2 = c2.handshake_and_snapshot(RequestId::new(1)).await?;

    // Row survived failed startup delete; while trigger is active `CloseAgentTab` returns `IoError`
    // (NOT `NotFound`!) and `CloseWorkspace` remains blocked.
    assert!(r2.snapshot().tabs.iter().any(|t| t.tab_id == tab_id));
    let failed_close = c2
        .rpc_and_apply(
            &mut r2,
            RequestId::new(2),
            RequestOp::CloseAgentTab { tab_id },
            Duration::from_secs(5),
        )
        .await?
        .expect_err("CloseAgentTab must fail while DELETE trigger is active");
    assert_eq!(failed_close.code, RpcErrorCode::IoError);

    let blocked_ws = c2
        .rpc_and_apply(
            &mut r2,
            RequestId::new(3),
            RequestOp::CloseWorkspace {
                workspace_id: ws_id,
            },
            Duration::from_secs(5),
        )
        .await?
        .expect_err("CloseWorkspace must stay blocked while AwaitingDbDelete row exists");
    assert_eq!(blocked_ws.code, RpcErrorCode::WorkspaceHasOpenTabs);

    // Clear the transient DELETE failure -> retrying `CloseAgentTab` succeeds and unblocks `CloseWorkspace`!
    fault_conn.execute_batch("DROP TRIGGER fail_tabs_delete;")?;
    drop(fault_conn);

    assert_eq!(
        c2.rpc_ok(
            &mut r2,
            RequestId::new(4),
            RequestOp::CloseAgentTab { tab_id },
            Duration::from_secs(5),
        )
        .await?,
        ResponseBody::Ack
    );
    assert_eq!(
        c2.rpc_ok(
            &mut r2,
            RequestId::new(5),
            RequestOp::CloseWorkspace {
                workspace_id: ws_id,
            },
            Duration::from_secs(5),
        )
        .await?,
        ResponseBody::Ack
    );

    server2.shutdown().await?;
    Ok(())
}
