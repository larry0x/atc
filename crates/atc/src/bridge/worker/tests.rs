use {
    super::{
        transport::{TransportEvent, run_transport_writer},
        *,
    },
    crate::config::MachineEndpoint,
    atc_protocol::{
        ActivityStatus, AgentTabMeta, AgentTabSnapshot, AgentTimelineEntry, AgentUpdate, BootId,
        ClientControl, ClientFrame, DaemonEvent, DaemonSnapshot, FrameDecoder, HarnessKind,
        HomeSubPath, MachineName, NEW_AGENT_TAB_TITLE, PROTOCOL_VERSION, PromptBlock, RequestId,
        RequestOp, ResponseBody, RpcError, RpcErrorCode, SeqNo, ServerControl, ServerFrame,
        TabDetails, TabId, TabRecord, UtcTimestamp, WorkspaceId, WorkspaceRecord,
        apply_agent_update,
    },
    core::time::Duration,
    std::{
        collections::BTreeMap,
        net::SocketAddr,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Instant,
    },
    tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
        sync::{mpsc, watch},
    },
};

const TEST_TIMEOUT: Duration = Duration::from_secs(5);

struct MockPeer {
    listener: TcpListener,
    addr: SocketAddr,
}

impl MockPeer {
    async fn bind() -> Result<Self, Box<dyn core::error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        Ok(Self { listener, addr })
    }

    fn machine_config(&self, name: &str) -> Result<MachineConfig, Box<dyn core::error::Error>> {
        Ok(MachineConfig {
            name: MachineName::try_new(name)?,
            endpoint: MachineEndpoint::parse(&format!("tcp://{}", self.addr))?,
        })
    }

    async fn accept(&self) -> Result<MockPeerConn, Box<dyn core::error::Error>> {
        let (stream, _) = tokio::time::timeout(TEST_TIMEOUT, self.listener.accept()).await??;
        stream.set_nodelay(true)?;
        Ok(MockPeerConn::new(stream))
    }

    async fn accept_and_handshake(
        &self,
        server_name: &str,
        boot_id: &str,
        seq: SeqNo,
        snapshot: DaemonSnapshot,
    ) -> Result<MockPeerConn, Box<dyn core::error::Error>> {
        let mut conn = self.accept().await?;
        conn.complete_handshake(server_name, boot_id, seq, snapshot)
            .await?;
        Ok(conn)
    }
}

struct MockPeerConn {
    stream: TcpStream,
    decoder: FrameDecoder,
    scratch: Vec<u8>,
}

impl MockPeerConn {
    fn new(stream: TcpStream) -> Self {
        Self {
            stream,
            decoder: FrameDecoder::new(),
            scratch: vec![0_u8; 16_384],
        }
    }

    async fn recv_frame(&mut self) -> Result<Option<ClientFrame>, Box<dyn core::error::Error>> {
        let deadline = tokio::time::Instant::now() + TEST_TIMEOUT;
        loop {
            if let Some(frame) = self.decoder.decode_client_frame()? {
                return Ok(Some(frame));
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err("timed out waiting for ClientFrame".into());
            }
            let n = tokio::time::timeout(remaining, self.stream.read(&mut self.scratch)).await??;
            if n == 0 {
                return Ok(None);
            }
            self.decoder.extend_from_slice(&self.scratch[..n]);
        }
    }

    async fn send_frame(&mut self, frame: &ServerFrame) -> Result<(), Box<dyn core::error::Error>> {
        let wire = frame.encode_to_vec()?;
        self.stream.write_all(&wire).await?;
        Ok(())
    }

    async fn send_control(
        &mut self,
        control: ServerControl,
    ) -> Result<(), Box<dyn core::error::Error>> {
        self.send_frame(&ServerFrame::Control(control)).await
    }

    async fn complete_handshake(
        &mut self,
        server_name: &str,
        boot_id: &str,
        seq: SeqNo,
        snapshot: DaemonSnapshot,
    ) -> Result<(), Box<dyn core::error::Error>> {
        let hello = self.recv_frame().await?;
        assert!(matches!(
            hello,
            Some(ClientFrame::Control(ClientControl::Hello {
                protocol_version: PROTOCOL_VERSION,
                ..
            }))
        ));
        self.send_control(ServerControl::Hello {
            protocol_version: PROTOCOL_VERSION,
            machine_name: MachineName::try_new(server_name)?,
            boot_id: BootId::try_new(boot_id)?,
        })
        .await?;

        let Some(ClientFrame::Control(ClientControl::Request {
            id,
            op: RequestOp::GetSnapshot,
        })) = self.recv_frame().await?
        else {
            return Err("expected initial GetSnapshot request".into());
        };
        self.send_control(ServerControl::Response {
            id,
            result: Ok(ResponseBody::Snapshot { seq, snapshot }),
        })
        .await
    }
}

fn ts(ms: i64) -> Result<UtcTimestamp, atc_protocol::ProtocolError> {
    UtcTimestamp::from_unix_millis(1_798_600_000_000 + ms)
}

fn make_workspace(
    id_byte: u8,
    sub_path: &str,
) -> Result<WorkspaceRecord, atc_protocol::ProtocolError> {
    let stamp = ts(i64::from(id_byte) * 100)?;
    Ok(WorkspaceRecord {
        workspace_id: WorkspaceId::from_bytes([id_byte; 16]),
        sub_path: HomeSubPath::try_new(sub_path)?,
        git_summary: None,
        created_at_utc: stamp.clone(),
        updated_at_utc: stamp,
    })
}

fn make_terminal_tab(tab_byte: u8, ws_byte: u8) -> Result<TabRecord, atc_protocol::ProtocolError> {
    let stamp = ts(i64::from(tab_byte) * 100)?;
    Ok(TabRecord {
        tab_id: TabId::from_bytes([tab_byte; 16]),
        workspace_id: WorkspaceId::from_bytes([ws_byte; 16]),
        title: format!("Term {tab_byte}"),
        details: TabDetails::Terminal,
        created_at_utc: stamp.clone(),
        updated_at_utc: stamp,
    })
}

fn make_agent_tab(
    tab_byte: u8,
    ws_byte: u8,
    title: &str,
    status: ActivityStatus,
    prompt_count: u64,
    status_seq: u64,
) -> Result<TabRecord, atc_protocol::ProtocolError> {
    let stamp = ts(i64::from(tab_byte) * 100)?;
    Ok(TabRecord {
        tab_id: TabId::from_bytes([tab_byte; 16]),
        workspace_id: WorkspaceId::from_bytes([ws_byte; 16]),
        title: title.to_owned(),
        details: TabDetails::Agent(AgentTabMeta {
            harness: HarnessKind::Agy,
            acp_session_id: Some(format!("sess-{tab_byte}")),
            status,
            prompt_count,
            status_updated_seq: SeqNo::new(status_seq),
            status_updated_at_utc: stamp.clone(),
        }),
        created_at_utc: stamp.clone(),
        updated_at_utc: stamp,
    })
}

async fn recv_update_timeout(
    rx: &mut mpsc::Receiver<SequencedBridgeUpdate>,
) -> Result<BridgeUpdate, Box<dyn core::error::Error>> {
    let envelope = tokio::time::timeout(TEST_TIMEOUT, rx.recv())
        .await?
        .ok_or("updates channel closed unexpectedly")?;
    Ok(envelope.update)
}

async fn wait_for_update<F>(
    rx: &mut mpsc::Receiver<SequencedBridgeUpdate>,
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
        let envelope = tokio::time::timeout(remaining, rx.recv())
            .await?
            .ok_or("updates channel closed before matching BridgeUpdate")?;
        if predicate(&envelope.update) {
            return Ok(envelope.update);
        }
    }
}

async fn attach_terminal_via_mock(
    handle: &BridgeHandle,
    machine: &MachineName,
    tab_id: TabId,
    conn: &mut MockPeerConn,
) -> Result<(), Box<dyn core::error::Error>> {
    let call_handle = handle.clone();
    let machine_clone = machine.clone();
    let attach_task = tokio::spawn(async move {
        call_handle
            .call(&machine_clone, RequestOp::AttachTerminalTab { tab_id })
            .await
    });

    let Some(ClientFrame::Control(ClientControl::Request {
        id,
        op: RequestOp::AttachTerminalTab { tab_id: req_tab },
    })) = conn.recv_frame().await?
    else {
        return Err("expected AttachTerminalTab request".into());
    };
    assert_eq!(req_tab, tab_id);
    conn.send_control(ServerControl::Response {
        id,
        result: Ok(ResponseBody::TerminalAttached { ring_offset: 0 }),
    })
    .await?;

    let resp = tokio::time::timeout(TEST_TIMEOUT, attach_task).await???;
    assert_eq!(resp, ResponseBody::TerminalAttached { ring_offset: 0 });
    Ok(())
}

#[test]
fn spawn_rejects_duplicate_machine_names_synchronously() -> Result<(), Box<dyn core::error::Error>>
{
    let cfgs = vec![
        MachineConfig {
            name: MachineName::try_new("dup")?,
            endpoint: MachineEndpoint::parse("tcp://127.0.0.1:7640")?,
        },
        MachineConfig {
            name: MachineName::try_new("dup")?,
            endpoint: MachineEndpoint::parse("tcp://127.0.0.1:7641")?,
        },
    ];
    let err = BridgeWorker::spawn(&cfgs, BridgeWorkerConfig::default())
        .err()
        .ok_or("expected duplicate machine name error")?;
    assert_eq!(err, BridgeError::DuplicateMachineName {
        name: MachineName::try_new("dup")?,
    });
    Ok(())
}

#[tokio::test]
async fn writer_prioritizes_control_and_ack_ahead_of_terminal_input()
-> Result<(), Box<dyn core::error::Error>> {
    let (writer_io, mut reader_io) = tokio::io::duplex(64 * 1_024);
    let (control_tx, control_rx) = mpsc::channel(8);
    let (input_tx, input_rx) = mpsc::channel(8);
    let (event_tx, _event_rx) = mpsc::channel::<TransportEvent>(8);
    let (cancel_tx, cancel_rx) = watch::channel(false);

    let tab_id = TabId::from_bytes([0x42; 16]);
    let input_1 = ClientFrame::TerminalInput {
        tab_id,
        data: b"input-1".to_vec(),
    };
    let input_2 = ClientFrame::TerminalInput {
        tab_id,
        data: b"input-2".to_vec(),
    };
    let control = ClientFrame::Control(ClientControl::Request {
        id: RequestId::new(9),
        op: RequestOp::ListHarnesses,
    });
    let ack = ClientFrame::TerminalAck {
        tab_id,
        consumed_offset: 65_536,
    };

    // Enqueue 0x03 inputs first, then 0x01 control and 0x04 ack before spawning writer.
    input_tx.send(input_1.encode_to_vec()?).await?;
    input_tx.send(input_2.encode_to_vec()?).await?;
    control_tx.send(control.encode_to_vec()?).await?;
    control_tx.send(ack.encode_to_vec()?).await?;

    let writer_task = tokio::spawn(run_transport_writer(
        MachineName::try_new("box")?,
        1,
        writer_io,
        control_rx,
        input_rx,
        event_tx,
        cancel_rx,
    ));

    let mut decoder = FrameDecoder::new();
    let mut scratch = vec![0_u8; 4_096];
    let mut decoded = Vec::new();
    while decoded.len() < 4 {
        let n = tokio::time::timeout(TEST_TIMEOUT, reader_io.read(&mut scratch)).await??;
        assert!(n > 0);
        decoder.extend_from_slice(&scratch[..n]);
        while let Some(frame) = decoder.decode_client_frame()? {
            decoded.push(frame);
        }
    }

    assert_eq!(decoded, vec![control, ack, input_1, input_2]);

    cancel_tx.send_replace(true);
    tokio::time::timeout(TEST_TIMEOUT, writer_task).await??;
    Ok(())
}

#[tokio::test]
async fn callbacks_fire_and_shutdown_is_idempotent_and_concurrent_safe()
-> Result<(), Box<dyn core::error::Error>> {
    let peer = MockPeer::bind().await?;
    let update_wakes = Arc::new(AtomicUsize::new(0));
    let terminal_wakes = Arc::new(AtomicUsize::new(0));

    let u_counter = Arc::clone(&update_wakes);
    let t_counter = Arc::clone(&terminal_wakes);
    let config = BridgeWorkerConfig {
        on_update: Some(Arc::new(move || {
            u_counter.fetch_add(1, Ordering::Relaxed);
        })),
        on_terminal_output: Some(Arc::new(move || {
            t_counter.fetch_add(1, Ordering::Relaxed);
        })),
        ..BridgeWorkerConfig::default()
    };

    let tab = make_terminal_tab(1, 1)?;
    let snapshot = DaemonSnapshot {
        configured_harnesses: Vec::new(),
        workspaces: vec![make_workspace(1, "proj")?],
        tabs: vec![tab.clone()],
    };
    let machine = MachineName::try_new("alpha")?;
    let (handle, mut channels) = spawn_bridge_worker(&[peer.machine_config("alpha")?], config)?;

    let mut conn = peer
        .accept_and_handshake("srv-alpha", "boot-1", SeqNo::new(1), snapshot)
        .await?;
    let online = recv_update_timeout(&mut channels.updates).await?;
    assert!(matches!(online, BridgeUpdate::BecameOnline { .. }));
    assert!(update_wakes.load(Ordering::Relaxed) >= 1);

    attach_terminal_via_mock(&handle, &machine, tab.tab_id, &mut conn).await?;
    conn.send_frame(&ServerFrame::TerminalOutput {
        tab_id: tab.tab_id,
        stream_offset: 0,
        data: b"hello".to_vec(),
    })
    .await?;

    let chunk = tokio::time::timeout(TEST_TIMEOUT, channels.terminal_output.recv())
        .await?
        .ok_or("expected terminal output chunk")?;
    assert_eq!(chunk.data, b"hello");
    assert!(terminal_wakes.load(Ordering::Relaxed) >= 1);

    // Concurrent and repeated shutdown calls must all resolve cleanly.
    let h1 = handle.clone();
    let h2 = handle.clone();
    tokio::time::timeout(TEST_TIMEOUT, async move {
        tokio::join!(h1.shutdown(), h2.shutdown());
    })
    .await?;
    tokio::time::timeout(TEST_TIMEOUT, handle.shutdown()).await?;
    assert_eq!(
        handle.snapshot_view().await,
        Err(BridgeCallError::WorkerStopped)
    );
    Ok(())
}

#[tokio::test]
async fn in_flight_calls_fail_on_peer_drop_and_worker_shutdown()
-> Result<(), Box<dyn core::error::Error>> {
    let peer = MockPeer::bind().await?;
    let machine = MachineName::try_new("box")?;
    let (handle, mut channels) = spawn_bridge_worker(
        &[peer.machine_config("box")?],
        BridgeWorkerConfig::default(),
    )?;

    // Part 1: peer drops socket while call is in flight -> Disconnected.
    let mut conn1 = peer
        .accept_and_handshake("srv", "boot-1", SeqNo::new(1), DaemonSnapshot::default())
        .await?;
    let _ = wait_for_update(&mut channels.updates, |u| {
        matches!(u, BridgeUpdate::BecameOnline { .. })
    })
    .await?;

    let h1 = handle.clone();
    let m1 = machine.clone();
    let call1 = tokio::spawn(async move { h1.call(&m1, RequestOp::ListHarnesses).await });
    let req1 = conn1.recv_frame().await?;
    assert!(matches!(
        req1,
        Some(ClientFrame::Control(ClientControl::Request {
            op: RequestOp::ListHarnesses,
            ..
        }))
    ));
    drop(conn1);

    let err1 = tokio::time::timeout(TEST_TIMEOUT, call1).await??;
    assert!(matches!(err1, Err(BridgeCallError::Disconnected { .. })));

    // Part 2: reconnect after 500 ms backoff, issue another call, then shutdown() -> WorkerStopped.
    let mut conn2 = peer
        .accept_and_handshake("srv", "boot-1", SeqNo::new(1), DaemonSnapshot::default())
        .await?;
    let _ = wait_for_update(&mut channels.updates, |u| {
        matches!(u, BridgeUpdate::BecameOnline { .. })
    })
    .await?;

    let h2 = handle.clone();
    let m2 = machine.clone();
    let call2 = tokio::spawn(async move { h2.call(&m2, RequestOp::ListHarnesses).await });
    let req2 = conn2.recv_frame().await?;
    assert!(matches!(
        req2,
        Some(ClientFrame::Control(ClientControl::Request {
            op: RequestOp::ListHarnesses,
            ..
        }))
    ));

    handle.shutdown().await;
    let err2 = tokio::time::timeout(TEST_TIMEOUT, call2).await??;
    assert_eq!(err2, Err(BridgeCallError::WorkerStopped));
    Ok(())
}

#[tokio::test]
async fn full_terminal_input_queue_returns_error_without_disconnecting()
-> Result<(), Box<dyn core::error::Error>> {
    let peer = MockPeer::bind().await?;
    let machine = MachineName::try_new("box")?;
    let tab = make_terminal_tab(1, 1)?;
    let snapshot = DaemonSnapshot {
        configured_harnesses: Vec::new(),
        workspaces: vec![make_workspace(1, "proj")?],
        tabs: vec![tab.clone()],
    };

    let config = BridgeWorkerConfig {
        terminal_input_outbound_capacity: 1,
        ..BridgeWorkerConfig::default()
    };
    let (handle, mut channels) = spawn_bridge_worker(&[peer.machine_config("box")?], config)?;

    let mut conn = peer
        .accept_and_handshake("srv", "boot-1", SeqNo::new(1), snapshot)
        .await?;
    let _ = wait_for_update(&mut channels.updates, |u| {
        matches!(u, BridgeUpdate::BecameOnline { .. })
    })
    .await?;

    // Pause reading on peer and push 256-KiB 0x03 chunks until kernel + 1-slot input queue fill.
    let payload = vec![b'x'; 256 * 1_024];
    let mut hit_queue_full = false;
    for _ in 0..64 {
        match handle
            .send_terminal_input(&machine, tab.tab_id, payload.clone())
            .await
        {
            Ok(()) => {},
            Err(BridgeCallError::TerminalInputQueueFull { machine: err_m }) => {
                assert_eq!(err_m, machine);
                hit_queue_full = true;
                break;
            },
            Err(other) => return Err(format!("unexpected terminal input error: {other}").into()),
        }
    }
    assert!(hit_queue_full, "expected TerminalInputQueueFull");

    // Connection must remain Online: issue RPC on the SAME socket while peer drains queued 0x03s.
    let call_handle = handle.clone();
    let call_machine = machine.clone();
    let rpc_task = tokio::spawn(async move {
        call_handle
            .call(&call_machine, RequestOp::ListHarnesses)
            .await
    });

    loop {
        match conn.recv_frame().await? {
            Some(ClientFrame::TerminalInput { .. }) => continue,
            Some(ClientFrame::Control(ClientControl::Request {
                id,
                op: RequestOp::ListHarnesses,
            })) => {
                conn.send_control(ServerControl::Response {
                    id,
                    result: Ok(ResponseBody::Harnesses {
                        harnesses: Vec::new(),
                    }),
                })
                .await?;
                break;
            },
            other => return Err(format!("unexpected frame while draining: {other:?}").into()),
        }
    }

    let rpc_res = tokio::time::timeout(TEST_TIMEOUT, rpc_task).await???;
    assert_eq!(rpc_res, ResponseBody::Harnesses {
        harnesses: Vec::new(),
    });
    assert!(handle.snapshot_view().await?.is_machine_online(&machine));

    handle.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn saturated_updates_emits_lagged_without_blocking_terminal_or_calls()
-> Result<(), Box<dyn core::error::Error>> {
    let peer = MockPeer::bind().await?;
    let machine = MachineName::try_new("box")?;
    let tab = make_terminal_tab(1, 1)?;
    let snapshot = DaemonSnapshot {
        configured_harnesses: Vec::new(),
        workspaces: vec![make_workspace(1, "w1")?],
        tabs: vec![tab.clone()],
    };

    let config = BridgeWorkerConfig {
        update_channel_capacity: 1,
        ..BridgeWorkerConfig::default()
    };
    let (handle, mut channels) = spawn_bridge_worker(&[peer.machine_config("box")?], config)?;

    let mut conn = peer
        .accept_and_handshake("srv", "boot-1", SeqNo::new(1), snapshot)
        .await?;

    // Leave `BecameOnline` unread in the 1-slot `updates` channel so it is immediately full.
    // Attach terminal tab while `updates` is saturated.
    let deadline = tokio::time::Instant::now() + TEST_TIMEOUT;
    while !handle.snapshot_view().await?.is_machine_online(&machine) {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    attach_terminal_via_mock(&handle, &machine, tab.tab_id, &mut conn).await?;

    // Emit 3 state events while `updates` channel is full (all 3 dropped into `dropped_updates`).
    for i in 2_u8..=4 {
        conn.send_control(ServerControl::Event {
            seq: SeqNo::new(u64::from(i)),
            event: DaemonEvent::WorkspaceUpserted {
                workspace: make_workspace(i, &format!("w{i}"))?,
            },
        })
        .await?;
    }

    // While `updates` is still completely full and unread:
    // 1. Same-machine RPC call succeeds immediately.
    let rpc_handle = handle.clone();
    let rpc_machine = machine.clone();
    let rpc_task = tokio::spawn(async move {
        rpc_handle
            .call(&rpc_machine, RequestOp::ListHarnesses)
            .await
    });
    let Some(ClientFrame::Control(ClientControl::Request {
        id,
        op: RequestOp::ListHarnesses,
    })) = conn.recv_frame().await?
    else {
        return Err("expected ListHarnesses request".into());
    };
    conn.send_control(ServerControl::Response {
        id,
        result: Ok(ResponseBody::Harnesses {
            harnesses: Vec::new(),
        }),
    })
    .await?;
    assert_eq!(
        tokio::time::timeout(TEST_TIMEOUT, rpc_task).await???,
        ResponseBody::Harnesses {
            harnesses: Vec::new(),
        }
    );

    // 2. Terminal output arrives unblocked on `channels.terminal_output`.
    conn.send_frame(&ServerFrame::TerminalOutput {
        tab_id: tab.tab_id,
        stream_offset: 0,
        data: b"live-pty".to_vec(),
    })
    .await?;
    let chunk = tokio::time::timeout(TEST_TIMEOUT, channels.terminal_output.recv())
        .await?
        .ok_or("expected terminal output chunk")?;
    assert_eq!(chunk.data, b"live-pty");

    // 3. Draining `updates` delivers `BecameOnline` followed automatically by `Lagged` with zero
    //    further daemon events required.
    let first = recv_update_timeout(&mut channels.updates).await?;
    assert!(matches!(first, BridgeUpdate::BecameOnline { .. }));
    let second = recv_update_timeout(&mut channels.updates).await?;
    assert_eq!(second, BridgeUpdate::Lagged { dropped_count: 3 });

    // `snapshot_view` stays authoritative across lag.
    let view = handle.snapshot_view().await?;
    assert_eq!(
        view.machine_snapshot(&machine)
            .ok_or("missing online snapshot")?
            .snapshot()
            .workspaces
            .len(),
        4
    );

    handle.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn handshake_timeout_recovers_before_hello_and_before_initial_snapshot()
-> Result<(), Box<dyn core::error::Error>> {
    let peer = MockPeer::bind().await?;
    let machine = MachineName::try_new("slow-peer")?;
    let config = BridgeWorkerConfig {
        handshake_timeout: Duration::from_millis(120),
        ..BridgeWorkerConfig::default()
    };
    let (handle, mut channels) = spawn_bridge_worker(&[peer.machine_config("slow-peer")?], config)?;

    // Attempt 1: accept TCP, read ClientControl::Hello, stall without replying.
    let mut conn1 = peer.accept().await?;
    let first_hello = conn1.recv_frame().await?;
    assert!(matches!(
        first_hello,
        Some(ClientFrame::Control(ClientControl::Hello { .. }))
    ));
    // Worker must close stalled socket on timeout and emit WentOffline attempt 1.
    assert_eq!(conn1.recv_frame().await?, None);
    let offline1 = recv_update_timeout(&mut channels.updates).await?;
    assert!(matches!(offline1, BridgeUpdate::WentOffline {
        attempt: 1,
        ..
    }));

    // Attempt 2: accept TCP, reply with ServerControl::Hello, read GetSnapshot, then stall.
    let mut conn2 = peer.accept().await?;
    let _ = conn2.recv_frame().await?;
    conn2
        .send_control(ServerControl::Hello {
            protocol_version: PROTOCOL_VERSION,
            machine_name: MachineName::try_new("srv")?,
            boot_id: BootId::try_new("boot-1")?,
        })
        .await?;
    let snap_req = conn2.recv_frame().await?;
    assert!(matches!(
        snap_req,
        Some(ClientFrame::Control(ClientControl::Request {
            op: RequestOp::GetSnapshot,
            ..
        }))
    ));
    assert_eq!(conn2.recv_frame().await?, None);
    let offline2 = recv_update_timeout(&mut channels.updates).await?;
    assert!(matches!(offline2, BridgeUpdate::WentOffline {
        attempt: 2,
        ..
    }));

    // Attempt 3: complete full handshake and verify live RPC works.
    let mut conn3 = peer
        .accept_and_handshake("srv", "boot-1", SeqNo::new(1), DaemonSnapshot::default())
        .await?;
    let online = recv_update_timeout(&mut channels.updates).await?;
    assert!(matches!(online, BridgeUpdate::BecameOnline { .. }));

    let rpc_handle = handle.clone();
    let rpc_machine = machine.clone();
    let rpc_task = tokio::spawn(async move {
        rpc_handle
            .call(&rpc_machine, RequestOp::ListHarnesses)
            .await
    });
    let Some(ClientFrame::Control(ClientControl::Request {
        id,
        op: RequestOp::ListHarnesses,
    })) = conn3.recv_frame().await?
    else {
        return Err("expected ListHarnesses after recovery".into());
    };
    conn3
        .send_control(ServerControl::Response {
            id,
            result: Ok(ResponseBody::Harnesses {
                harnesses: Vec::new(),
            }),
        })
        .await?;
    assert_eq!(
        tokio::time::timeout(TEST_TIMEOUT, rpc_task).await???,
        ResponseBody::Harnesses {
            harnesses: Vec::new(),
        }
    );

    handle.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn saturated_terminal_output_coalesces_healthy_tabs_and_isolates_runaway_peer()
-> Result<(), Box<dyn core::error::Error>> {
    // Part A: healthy machine coalesces 600 interleaved 64-byte chunks across 2 tabs + post-gap
    // chunk without disconnecting, serves same-machine RPCs unblocked, and preserves trailing
    // chunks across TabRemoved + EOF.
    let healthy_peer = MockPeer::bind().await?;
    let healthy_name = MachineName::try_new("healthy")?;
    let tab1 = make_terminal_tab(1, 1)?;
    let tab2 = make_terminal_tab(2, 1)?;
    let snapshot = DaemonSnapshot {
        configured_harnesses: Vec::new(),
        workspaces: vec![make_workspace(1, "ws")?],
        tabs: vec![tab1.clone(), tab2.clone()],
    };

    let config_a = BridgeWorkerConfig {
        terminal_output_channel_capacity: 1,
        max_pending_terminal_updates_per_machine: 16,
        max_pending_terminal_bytes_per_machine: 64 * 1_024,
        ..BridgeWorkerConfig::default()
    };
    let (handle_a, mut channels_a) =
        spawn_bridge_worker(&[healthy_peer.machine_config("healthy")?], config_a)?;

    let mut conn = healthy_peer
        .accept_and_handshake("srv-healthy", "boot-1", SeqNo::new(1), snapshot)
        .await?;
    let _ = wait_for_update(&mut channels_a.updates, |u| {
        matches!(u, BridgeUpdate::BecameOnline { .. })
    })
    .await?;

    attach_terminal_via_mock(&handle_a, &healthy_name, tab1.tab_id, &mut conn).await?;
    attach_terminal_via_mock(&handle_a, &healthy_name, tab2.tab_id, &mut conn).await?;

    // Fill the 1-slot `terminal_output` channel without reading it.
    let mut expected_tab1_pre = Vec::new();
    let mut expected_tab2 = Vec::new();
    let init_chunk = vec![0x11_u8; 64];
    expected_tab1_pre.extend_from_slice(&init_chunk);
    conn.send_frame(&ServerFrame::TerminalOutput {
        tab_id: tab1.tab_id,
        stream_offset: 0,
        data: init_chunk,
    })
    .await?;

    // Stream 600 interleaved 64-byte chunks (300 per tab) while channel is unread.
    let mut off1 = 64_u64;
    let mut off2 = 0_u64;
    for i in 0_u32..300 {
        let b1 = vec![(i & 0xff) as u8; 64];
        expected_tab1_pre.extend_from_slice(&b1);
        conn.send_frame(&ServerFrame::TerminalOutput {
            tab_id: tab1.tab_id,
            stream_offset: off1,
            data: b1,
        })
        .await?;
        off1 += 64;

        let b2 = vec![((i.wrapping_add(128)) & 0xff) as u8; 64];
        expected_tab2.extend_from_slice(&b2);
        conn.send_frame(&ServerFrame::TerminalOutput {
            tab_id: tab2.tab_id,
            stream_offset: off2,
            data: b2,
        })
        .await?;
        off2 += 64;
    }

    // Stream a post-gap chunk + contiguous continuation on tab1.
    let gap_offset = 100_000_u64;
    let gap_part1 = vec![0xaa_u8; 32];
    let gap_part2 = vec![0xbb_u8; 32];
    conn.send_frame(&ServerFrame::TerminalOutput {
        tab_id: tab1.tab_id,
        stream_offset: gap_offset,
        data: gap_part1.clone(),
    })
    .await?;
    conn.send_frame(&ServerFrame::TerminalOutput {
        tab_id: tab1.tab_id,
        stream_offset: gap_offset + 32,
        data: gap_part2.clone(),
    })
    .await?;

    // Same-machine RPC must complete while `terminal_output` is still unread and full.
    let rpc_handle = handle_a.clone();
    let rpc_name = healthy_name.clone();
    let rpc_task =
        tokio::spawn(async move { rpc_handle.call(&rpc_name, RequestOp::ListHarnesses).await });
    let Some(ClientFrame::Control(ClientControl::Request {
        id,
        op: RequestOp::ListHarnesses,
    })) = conn.recv_frame().await?
    else {
        return Err("expected ListHarnesses while terminal_output saturated".into());
    };
    conn.send_control(ServerControl::Response {
        id,
        result: Ok(ResponseBody::Harnesses {
            harnesses: Vec::new(),
        }),
    })
    .await?;
    assert_eq!(
        tokio::time::timeout(TEST_TIMEOUT, rpc_task).await???,
        ResponseBody::Harnesses {
            harnesses: Vec::new(),
        }
    );

    // Drain `terminal_output` while still online and verify all pre-gap, tab2, and post-gap bytes
    // survived coalescing intact.
    let mut got_tab1_pre = Vec::new();
    let mut got_tab2 = Vec::new();
    let mut got_tab1_gap: Option<(u64, Vec<u8>)> = None;

    let expected_total =
        expected_tab1_pre.len() + expected_tab2.len() + gap_part1.len() + gap_part2.len();
    let mut received_total = 0_usize;
    while received_total < expected_total {
        let chunk = tokio::time::timeout(TEST_TIMEOUT, channels_a.terminal_output.recv())
            .await?
            .ok_or("terminal_output closed prematurely")?;
        received_total += chunk.data.len();
        if chunk.tab_id == tab1.tab_id {
            if chunk.gap_detected {
                assert_eq!(chunk.stream_offset, gap_offset);
                got_tab1_gap = Some((chunk.stream_offset, chunk.data));
            } else {
                assert_eq!(chunk.stream_offset, got_tab1_pre.len() as u64);
                got_tab1_pre.extend_from_slice(&chunk.data);
            }
        } else {
            assert_eq!(chunk.tab_id, tab2.tab_id);
            assert!(!chunk.gap_detected);
            assert_eq!(chunk.stream_offset, got_tab2.len() as u64);
            got_tab2.extend_from_slice(&chunk.data);
        }
    }

    assert_eq!(got_tab1_pre, expected_tab1_pre);
    assert_eq!(got_tab2, expected_tab2);
    let mut expected_gap_bytes = gap_part1;
    expected_gap_bytes.extend_from_slice(&gap_part2);
    assert_eq!(got_tab1_gap, Some((gap_offset, expected_gap_bytes)));

    drop(conn);
    let _ = wait_for_update(
        &mut channels_a.updates,
        |u| matches!(u, BridgeUpdate::WentOffline { machine, .. } if *machine == healthy_name),
    )
    .await?;
    handle_a.shutdown().await;

    // Part B: runaway peer exceeding `max_pending_terminal_bytes_per_machine` disconnects ONLY the
    // offending machine while sibling stays Online and shutdown completes promptly.
    let runaway_peer = MockPeer::bind().await?;
    let sibling_peer = MockPeer::bind().await?;
    let runaway_name = MachineName::try_new("runaway")?;
    let sibling_name = MachineName::try_new("sibling")?;
    let runaway_tab = make_terminal_tab(5, 5)?;
    let runaway_snap = DaemonSnapshot {
        configured_harnesses: Vec::new(),
        workspaces: vec![make_workspace(5, "r")?],
        tabs: vec![runaway_tab.clone()],
    };

    let config_b = BridgeWorkerConfig {
        terminal_output_channel_capacity: 1,
        max_pending_terminal_updates_per_machine: 64,
        max_pending_terminal_bytes_per_machine: 1_024,
        ..BridgeWorkerConfig::default()
    };
    let (handle_b, mut channels_b) = spawn_bridge_worker(
        &[
            runaway_peer.machine_config("runaway")?,
            sibling_peer.machine_config("sibling")?,
        ],
        config_b,
    )?;

    let (mut runaway_conn, mut sibling_conn) = tokio::try_join!(
        runaway_peer.accept_and_handshake("srv-runaway", "boot-r", SeqNo::new(1), runaway_snap),
        sibling_peer.accept_and_handshake(
            "srv-sibling",
            "boot-s",
            SeqNo::new(1),
            DaemonSnapshot::default()
        ),
    )?;

    let mut online_seen = BTreeMap::new();
    while online_seen.len() < 2 {
        if let BridgeUpdate::BecameOnline { machine, .. } =
            recv_update_timeout(&mut channels_b.updates).await?
        {
            online_seen.insert(machine, true);
        }
    }

    attach_terminal_via_mock(
        &handle_b,
        &runaway_name,
        runaway_tab.tab_id,
        &mut runaway_conn,
    )
    .await?;

    // Start an in-flight RPC on `runaway` (never answered by peer).
    let call_handle = handle_b.clone();
    let call_runaway = runaway_name.clone();
    let runaway_rpc = tokio::spawn(async move {
        call_handle
            .call(&call_runaway, RequestOp::ListHarnesses)
            .await
    });
    let _ = runaway_conn.recv_frame().await?;

    // Flood 4 x 512 bytes (1st fills 1-slot channel, 2nd+3rd = 1024 B pending, 4th overflows).
    for idx in 0_u64..4 {
        runaway_conn
            .send_frame(&ServerFrame::TerminalOutput {
                tab_id: runaway_tab.tab_id,
                stream_offset: idx * 512,
                data: vec![idx as u8; 512],
            })
            .await?;
    }

    let runaway_offline = wait_for_update(
        &mut channels_b.updates,
        |u| matches!(u, BridgeUpdate::WentOffline { machine, .. } if *machine == runaway_name),
    )
    .await?;
    assert!(matches!(runaway_offline, BridgeUpdate::WentOffline {
        attempt: 1,
        ..
    }));

    // In-flight call on `runaway` fails cleanly with Disconnected.
    let rpc_err = tokio::time::timeout(TEST_TIMEOUT, runaway_rpc).await??;
    assert!(matches!(rpc_err, Err(BridgeCallError::Disconnected { .. })));

    // Sibling remains Online and serves live RPCs cleanly.
    let sib_handle = handle_b.clone();
    let sib_name = sibling_name.clone();
    let sib_rpc =
        tokio::spawn(async move { sib_handle.call(&sib_name, RequestOp::ListHarnesses).await });
    let Some(ClientFrame::Control(ClientControl::Request {
        id,
        op: RequestOp::ListHarnesses,
    })) = sibling_conn.recv_frame().await?
    else {
        return Err("expected ListHarnesses on sibling".into());
    };
    sibling_conn
        .send_control(ServerControl::Response {
            id,
            result: Ok(ResponseBody::Harnesses {
                harnesses: Vec::new(),
            }),
        })
        .await?;
    assert_eq!(
        tokio::time::timeout(TEST_TIMEOUT, sib_rpc).await???,
        ResponseBody::Harnesses {
            harnesses: Vec::new(),
        }
    );
    assert!(
        handle_b
            .snapshot_view()
            .await?
            .is_machine_online(&sibling_name)
    );

    // The 1st 512-byte chunk had already entered the 1-slot channel; the 1024 bytes queued in
    // `pending_terminal` were purged when `runaway` disconnected, so no stale pending chunks remain.
    let first_chunk = tokio::time::timeout(TEST_TIMEOUT, channels_b.terminal_output.recv())
        .await?
        .ok_or("expected initial runaway chunk in channel")?;
    assert_eq!(first_chunk.machine, runaway_name);
    assert_eq!(first_chunk.data.len(), 512);
    assert_eq!(
        channels_b.terminal_output.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    );

    let shutdown_start = Instant::now();
    tokio::time::timeout(Duration::from_secs(1), handle_b.shutdown()).await?;
    assert!(shutdown_start.elapsed() < Duration::from_secs(1));
    Ok(())
}

#[tokio::test]
async fn terminal_reattach_fences_output_generations_purges_pending_and_rejects_stale_acks()
-> Result<(), Box<dyn core::error::Error>> {
    let peer = MockPeer::bind().await?;
    let machine = MachineName::try_new("box")?;
    let tab = make_terminal_tab(7, 1)?;
    let snapshot = DaemonSnapshot {
        configured_harnesses: Vec::new(),
        workspaces: vec![make_workspace(1, "ws")?],
        tabs: vec![tab.clone()],
    };

    let terminal_wakes = Arc::new(AtomicUsize::new(0));
    let wakes_counter = Arc::clone(&terminal_wakes);
    let config = BridgeWorkerConfig {
        terminal_output_channel_capacity: 1,
        on_terminal_output: Some(Arc::new(move || {
            wakes_counter.fetch_add(1, Ordering::Relaxed);
        })),
        ..BridgeWorkerConfig::default()
    };
    let (handle, mut channels) = spawn_bridge_worker(&[peer.machine_config("box")?], config)?;

    let mut conn = peer
        .accept_and_handshake("srv", "boot-1", SeqNo::new(1), snapshot)
        .await?;
    let _ = wait_for_update(&mut channels.updates, |u| {
        matches!(u, BridgeUpdate::BecameOnline { .. })
    })
    .await?;

    // 1. First attachment -> generation g1.
    let h1 = handle.clone();
    let m1 = machine.clone();
    let t1 = tab.tab_id;
    let attach1_task = tokio::spawn(async move { h1.attach_terminal_tab(&m1, t1).await });
    let Some(ClientFrame::Control(ClientControl::Request {
        id: attach1_id,
        op: RequestOp::AttachTerminalTab { tab_id: req_tab },
    })) = conn.recv_frame().await?
    else {
        return Err("expected first AttachTerminalTab request".into());
    };
    assert_eq!(req_tab, tab.tab_id);
    conn.send_control(ServerControl::Response {
        id: attach1_id,
        result: Ok(ResponseBody::TerminalAttached { ring_offset: 0 }),
    })
    .await?;
    let attach1 = tokio::time::timeout(TEST_TIMEOUT, attach1_task).await???;
    let g1 = attach1.generation;
    assert_eq!(
        handle
            .snapshot_view()
            .await?
            .terminal_attachment_generation(&machine, tab.tab_id),
        Some(g1)
    );

    // Send 2 chunks on g1 without reading `channels.terminal_output`:
    // chunk 1 fills the 1-slot channel; chunk 2 sits in `pending_terminal` and must be purged on reattach.
    conn.send_frame(&ServerFrame::TerminalOutput {
        tab_id: tab.tab_id,
        stream_offset: 0,
        data: b"old-in-channel".to_vec(),
    })
    .await?;
    conn.send_frame(&ServerFrame::TerminalOutput {
        tab_id: tab.tab_id,
        stream_offset: b"old-in-channel".len() as u64,
        data: b"old-in-pending".to_vec(),
    })
    .await?;

    // Wait deterministically until the worker has processed both g1 chunks (1 in channel, 1 in pending).
    let wait_deadline = tokio::time::Instant::now() + TEST_TIMEOUT;
    while terminal_wakes.load(Ordering::Relaxed) < 2 {
        assert!(
            tokio::time::Instant::now() < wait_deadline,
            "timed out waiting for both g1 terminal chunks to be processed"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    // 2. Reattach the SAME tab -> generation g2 > g1, resetting offsets to 0 and purging pending g1.
    let h2 = handle.clone();
    let m2 = machine.clone();
    let t2 = tab.tab_id;
    let attach2_task = tokio::spawn(async move { h2.attach_terminal_tab(&m2, t2).await });
    let Some(ClientFrame::Control(ClientControl::Request {
        id: attach2_id,
        op: RequestOp::AttachTerminalTab { tab_id: req_tab2 },
    })) = conn.recv_frame().await?
    else {
        return Err("expected second AttachTerminalTab request".into());
    };
    assert_eq!(req_tab2, tab.tab_id);
    conn.send_control(ServerControl::Response {
        id: attach2_id,
        result: Ok(ResponseBody::TerminalAttached { ring_offset: 128 }),
    })
    .await?;
    let attach2 = tokio::time::timeout(TEST_TIMEOUT, attach2_task).await???;
    let g2 = attach2.generation;
    assert_eq!(attach2.ring_offset, 128);
    assert!(g2 > g1);
    assert_eq!(
        handle
            .snapshot_view()
            .await?
            .terminal_attachment_generation(&machine, tab.tab_id),
        Some(g2)
    );

    // Send new replay chunk for g2 starting at stream_offset 0.
    conn.send_frame(&ServerFrame::TerminalOutput {
        tab_id: tab.tab_id,
        stream_offset: 0,
        data: b"new-replay-g2".to_vec(),
    })
    .await?;

    // 3. Drain `channels.terminal_output`: first chunk is stale g1 (in channel), second is fresh g2
    //    (pending g1 chunk was purged on reattach so it never appears!).
    let first_chunk = tokio::time::timeout(TEST_TIMEOUT, channels.terminal_output.recv())
        .await?
        .ok_or("expected queued g1 chunk")?;
    assert_eq!(first_chunk.attachment_generation, g1);
    assert_eq!(first_chunk.stream_offset, 0);
    assert_eq!(first_chunk.data, b"old-in-channel");

    let second_chunk = tokio::time::timeout(TEST_TIMEOUT, channels.terminal_output.recv())
        .await?
        .ok_or("expected fresh g2 replay chunk")?;
    assert_eq!(second_chunk.attachment_generation, g2);
    assert_eq!(second_chunk.stream_offset, 0);
    assert_eq!(second_chunk.data, b"new-replay-g2");

    // 4. Stale g1 consumption report is rejected with StaleTerminalAttachment and emits NO 0x04 ack.
    let stale_err = handle
        .record_terminal_consumed(&machine, tab.tab_id, g1, 65_536, true)
        .await;
    assert_eq!(
        stale_err,
        Err(BridgeCallError::StaleTerminalAttachment {
            machine: machine.clone(),
            tab_id: tab.tab_id,
            expected: Some(g2),
            received: g1,
        })
    );

    // 5. Current g2 consumption report succeeds and transmits 0x04 TerminalAck (clamped to received len).
    assert!(
        handle
            .record_terminal_consumed(&machine, tab.tab_id, g2, 65_536, true)
            .await?
    );
    let ack_frame = conn.recv_frame().await?;
    assert_eq!(
        ack_frame,
        Some(ClientFrame::TerminalAck {
            tab_id: tab.tab_id,
            consumed_offset: b"new-replay-g2".len() as u64,
        })
    );

    handle.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn create_terminal_tab_returns_matching_generation_and_preserves_generic_call()
-> Result<(), Box<dyn core::error::Error>> {
    let peer = MockPeer::bind().await?;
    let machine = MachineName::try_new("box")?;
    let ws = make_workspace(1, "ws")?;
    let snapshot = DaemonSnapshot {
        configured_harnesses: Vec::new(),
        workspaces: vec![ws.clone()],
        tabs: Vec::new(),
    };
    let (handle, mut channels) = spawn_bridge_worker(
        &[peer.machine_config("box")?],
        BridgeWorkerConfig::default(),
    )?;

    let mut conn = peer
        .accept_and_handshake("srv", "boot-1", SeqNo::new(1), snapshot)
        .await?;
    let _ = wait_for_update(&mut channels.updates, |u| {
        matches!(u, BridgeUpdate::BecameOnline { .. })
    })
    .await?;

    // 1. Typed `create_terminal_tab` returns `CreatedTerminalTab` with matching generation.
    let expected_tab1 = make_terminal_tab(10, 1)?;
    let h1 = handle.clone();
    let m1 = machine.clone();
    let ws_id = ws.workspace_id;
    let create_task =
        tokio::spawn(async move { h1.create_terminal_tab(&m1, ws_id, 100, 30, 800, 600).await });

    let Some(ClientFrame::Control(ClientControl::Request {
        id: req_id,
        op:
            RequestOp::CreateTerminalTab {
                workspace_id,
                cols,
                rows,
                pixel_w,
                pixel_h,
            },
    })) = conn.recv_frame().await?
    else {
        return Err("expected CreateTerminalTab request".into());
    };
    assert_eq!(workspace_id, ws.workspace_id);
    assert_eq!((cols, rows, pixel_w, pixel_h), (100, 30, 800, 600));

    conn.send_control(ServerControl::Response {
        id: req_id,
        result: Ok(ResponseBody::Tab(expected_tab1.clone())),
    })
    .await?;

    let created = tokio::time::timeout(TEST_TIMEOUT, create_task).await???;
    assert_eq!(created.tab, expected_tab1);
    assert_eq!(
        handle
            .snapshot_view()
            .await?
            .terminal_attachment_generation(&machine, created.tab.tab_id),
        Some(created.generation)
    );

    // Incoming 0x02 terminal output carries the exact same generation, and `record_terminal_consumed`
    // accepts that generation and transmits `0x04 TerminalAck`.
    conn.send_frame(&ServerFrame::TerminalOutput {
        tab_id: created.tab.tab_id,
        stream_offset: 0,
        data: b"shell-ready\n".to_vec(),
    })
    .await?;
    let chunk = tokio::time::timeout(TEST_TIMEOUT, channels.terminal_output.recv())
        .await?
        .ok_or("expected terminal output chunk after create_terminal_tab")?;
    assert_eq!(chunk.tab_id, created.tab.tab_id);
    assert_eq!(chunk.attachment_generation, created.generation);
    assert_eq!(chunk.data, b"shell-ready\n");

    assert!(
        handle
            .record_terminal_consumed(
                &machine,
                created.tab.tab_id,
                created.generation,
                chunk.data.len() as u64,
                true,
            )
            .await?
    );
    assert_eq!(
        conn.recv_frame().await?,
        Some(ClientFrame::TerminalAck {
            tab_id: created.tab.tab_id,
            consumed_offset: chunk.data.len() as u64,
        })
    );

    // 2. Generic `BridgeHandle::call(..., RequestOp::CreateTerminalTab { .. })` keeps working.
    let expected_tab2 = make_terminal_tab(11, 1)?;
    let h2 = handle.clone();
    let m2 = machine.clone();
    let generic_task = tokio::spawn(async move {
        h2.call(&m2, RequestOp::CreateTerminalTab {
            workspace_id: ws_id,
            cols: 80,
            rows: 24,
            pixel_w: 0,
            pixel_h: 0,
        })
        .await
    });
    let Some(ClientFrame::Control(ClientControl::Request {
        id: req2_id,
        op: RequestOp::CreateTerminalTab { .. },
    })) = conn.recv_frame().await?
    else {
        return Err("expected second CreateTerminalTab request".into());
    };
    conn.send_control(ServerControl::Response {
        id: req2_id,
        result: Ok(ResponseBody::Tab(expected_tab2.clone())),
    })
    .await?;
    assert_eq!(
        tokio::time::timeout(TEST_TIMEOUT, generic_task).await???,
        ResponseBody::Tab(expected_tab2.clone())
    );
    let gen2 = handle
        .snapshot_view()
        .await?
        .terminal_attachment_generation(&machine, expected_tab2.tab_id)
        .ok_or("expected generation for generic CreateTerminalTab")?;
    assert!(gen2 > created.generation);

    handle.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn create_terminal_tab_and_get_agent_tab_state_error_paths()
-> Result<(), Box<dyn core::error::Error>> {
    let peer = MockPeer::bind().await?;
    let machine = MachineName::try_new("box")?;
    let unknown = MachineName::try_new("unknown")?;
    let ws = make_workspace(1, "ws")?;
    let agent_tab = make_agent_tab(2, 1, NEW_AGENT_TAB_TITLE, ActivityStatus::Idle, 0, 1)?;
    let snapshot = DaemonSnapshot {
        configured_harnesses: vec![HarnessKind::Agy],
        workspaces: vec![ws.clone()],
        tabs: vec![agent_tab.clone()],
    };
    let (handle, mut channels) = spawn_bridge_worker(
        &[peer.machine_config("box")?],
        BridgeWorkerConfig::default(),
    )?;

    // Unknown machine rejected locally before connect.
    assert_eq!(
        handle
            .create_terminal_tab(&unknown, ws.workspace_id, 80, 24, 0, 0)
            .await,
        Err(BridgeCallError::Bridge(BridgeError::UnknownMachine {
            machine: unknown.clone(),
        }))
    );
    assert_eq!(
        handle.get_agent_tab_state(&unknown, agent_tab.tab_id).await,
        Err(BridgeCallError::Bridge(BridgeError::UnknownMachine {
            machine: unknown,
        }))
    );

    let mut conn1 = peer
        .accept_and_handshake("srv", "boot-1", SeqNo::new(1), snapshot.clone())
        .await?;
    let _ = wait_for_update(&mut channels.updates, |u| {
        matches!(u, BridgeUpdate::BecameOnline { .. })
    })
    .await?;

    // 1. RpcError on create_terminal_tab.
    let h = handle.clone();
    let m = machine.clone();
    let ws_id = ws.workspace_id;
    let t = tokio::spawn(async move { h.create_terminal_tab(&m, ws_id, 80, 24, 0, 0).await });
    let Some(ClientFrame::Control(ClientControl::Request { id, .. })) = conn1.recv_frame().await?
    else {
        return Err("expected CreateTerminalTab request".into());
    };
    let rpc_err = RpcError::new(RpcErrorCode::NotFound, "workspace missing");
    conn1
        .send_control(ServerControl::Response {
            id,
            result: Err(rpc_err.clone()),
        })
        .await?;
    assert_eq!(
        tokio::time::timeout(TEST_TIMEOUT, t).await??,
        Err(BridgeCallError::Rpc(rpc_err))
    );

    // 2. Non-terminal TabDetails returned for create_terminal_tab -> Disconnected & no attachment.
    let h = handle.clone();
    let m = machine.clone();
    let t = tokio::spawn(async move { h.create_terminal_tab(&m, ws_id, 80, 24, 0, 0).await });
    let Some(ClientFrame::Control(ClientControl::Request { id, .. })) = conn1.recv_frame().await?
    else {
        return Err("expected CreateTerminalTab request".into());
    };
    conn1
        .send_control(ServerControl::Response {
            id,
            result: Ok(ResponseBody::Tab(agent_tab.clone())),
        })
        .await?;
    assert!(matches!(
        tokio::time::timeout(TEST_TIMEOUT, t).await??,
        Err(BridgeCallError::Disconnected { .. })
    ));
    assert_eq!(
        handle
            .snapshot_view()
            .await?
            .terminal_attachment_generation(&machine, agent_tab.tab_id),
        None
    );

    // 3. Unexpected ResponseBody::Ack for create_terminal_tab -> Disconnected.
    let h = handle.clone();
    let m = machine.clone();
    let t = tokio::spawn(async move { h.create_terminal_tab(&m, ws_id, 80, 24, 0, 0).await });
    let Some(ClientFrame::Control(ClientControl::Request { id, .. })) = conn1.recv_frame().await?
    else {
        return Err("expected CreateTerminalTab request".into());
    };
    conn1
        .send_control(ServerControl::Response {
            id,
            result: Ok(ResponseBody::Ack),
        })
        .await?;
    assert!(matches!(
        tokio::time::timeout(TEST_TIMEOUT, t).await??,
        Err(BridgeCallError::Disconnected { .. })
    ));

    // 4. RpcError and unexpected response body on get_agent_tab_state.
    let h = handle.clone();
    let m = machine.clone();
    let tid = agent_tab.tab_id;
    let t = tokio::spawn(async move { h.get_agent_tab_state(&m, tid).await });
    let Some(ClientFrame::Control(ClientControl::Request { id, .. })) = conn1.recv_frame().await?
    else {
        return Err("expected GetAgentTabState request".into());
    };
    let tab_err = RpcError::new(RpcErrorCode::NotFound, "tab missing");
    conn1
        .send_control(ServerControl::Response {
            id,
            result: Err(tab_err.clone()),
        })
        .await?;
    assert_eq!(
        tokio::time::timeout(TEST_TIMEOUT, t).await??,
        Err(BridgeCallError::Rpc(tab_err))
    );

    let h = handle.clone();
    let m = machine.clone();
    let t = tokio::spawn(async move { h.get_agent_tab_state(&m, tid).await });
    let Some(ClientFrame::Control(ClientControl::Request { id, .. })) = conn1.recv_frame().await?
    else {
        return Err("expected GetAgentTabState request".into());
    };
    conn1
        .send_control(ServerControl::Response {
            id,
            result: Ok(ResponseBody::Ack),
        })
        .await?;
    assert!(matches!(
        tokio::time::timeout(TEST_TIMEOUT, t).await??,
        Err(BridgeCallError::Disconnected { .. })
    ));

    // 5. Peer disconnect while both create_terminal_tab and get_agent_tab_state are in flight -> Disconnected.
    let h1 = handle.clone();
    let m1 = machine.clone();
    let c_task =
        tokio::spawn(async move { h1.create_terminal_tab(&m1, ws_id, 80, 24, 0, 0).await });
    let h2 = handle.clone();
    let m2 = machine.clone();
    let a_task = tokio::spawn(async move { h2.get_agent_tab_state(&m2, tid).await });
    let _ = conn1.recv_frame().await?;
    let _ = conn1.recv_frame().await?;
    drop(conn1);

    assert!(matches!(
        tokio::time::timeout(TEST_TIMEOUT, c_task).await??,
        Err(BridgeCallError::Disconnected { .. })
    ));
    assert!(matches!(
        tokio::time::timeout(TEST_TIMEOUT, a_task).await??,
        Err(BridgeCallError::Disconnected { .. })
    ));

    // 6. Reconnect, issue both calls, then shut down worker -> WorkerStopped.
    let mut conn2 = peer
        .accept_and_handshake("srv", "boot-1", SeqNo::new(1), snapshot)
        .await?;
    let _ = wait_for_update(&mut channels.updates, |u| {
        matches!(u, BridgeUpdate::BecameOnline { .. })
    })
    .await?;

    let h1 = handle.clone();
    let m1 = machine.clone();
    let c_task =
        tokio::spawn(async move { h1.create_terminal_tab(&m1, ws_id, 80, 24, 0, 0).await });
    let h2 = handle.clone();
    let m2 = machine.clone();
    let a_task = tokio::spawn(async move { h2.get_agent_tab_state(&m2, tid).await });
    let _ = conn2.recv_frame().await?;
    let _ = conn2.recv_frame().await?;

    handle.shutdown().await;
    assert_eq!(
        tokio::time::timeout(TEST_TIMEOUT, c_task).await??,
        Err(BridgeCallError::WorkerStopped)
    );
    assert_eq!(
        tokio::time::timeout(TEST_TIMEOUT, a_task).await??,
        Err(BridgeCallError::WorkerStopped)
    );
    // Calls issued after shutdown also fail with WorkerStopped.
    assert_eq!(
        handle
            .create_terminal_tab(&machine, ws_id, 80, 24, 0, 0)
            .await,
        Err(BridgeCallError::WorkerStopped)
    );
    assert_eq!(
        handle.get_agent_tab_state(&machine, tid).await,
        Err(BridgeCallError::WorkerStopped)
    );
    Ok(())
}

#[tokio::test]
async fn get_agent_tab_state_stamps_wire_ordered_snapshot_seq_for_dedup()
-> Result<(), Box<dyn core::error::Error>> {
    let peer = MockPeer::bind().await?;
    let machine = MachineName::try_new("box")?;
    let ws = make_workspace(1, "ws")?;
    let agent_tab = make_agent_tab(2, 1, NEW_AGENT_TAB_TITLE, ActivityStatus::Idle, 0, 1)?;
    let initial_snapshot = DaemonSnapshot {
        configured_harnesses: vec![HarnessKind::Agy],
        workspaces: vec![ws.clone()],
        tabs: vec![agent_tab.clone()],
    };
    let (handle, mut channels) = spawn_bridge_worker(
        &[peer.machine_config("box")?],
        BridgeWorkerConfig::default(),
    )?;

    let mut conn = peer
        .accept_and_handshake("srv", "boot-1", SeqNo::new(1), initial_snapshot)
        .await?;
    let _ = wait_for_update(&mut channels.updates, |u| {
        matches!(u, BridgeUpdate::BecameOnline { .. })
    })
    .await?;

    // Stream seq 2 and seq 3 BEFORE issuing `get_agent_tab_state`, leaving `channels.updates` unread
    // so both updates sit queued on `BridgeChannels::updates` when the oneshot resolves.
    let turn_start_ts = ts(2_000)?;
    let evt2 = DaemonEvent::AgentUpdated {
        tab_id: agent_tab.tab_id,
        updated_at_utc: turn_start_ts.clone(),
        update: AgentUpdate::TurnStarted {
            entry_id: "u1".to_owned(),
            blocks: vec![PromptBlock::Text {
                text: "Say hello".to_owned(),
            }],
            submitted_at_utc: turn_start_ts.clone(),
        },
    };
    let evt3 = DaemonEvent::AgentUpdated {
        tab_id: agent_tab.tab_id,
        updated_at_utc: ts(2_100)?,
        update: AgentUpdate::AssistantDelta {
            entry_id: "a1".to_owned(),
            markdown_delta: "Hello".to_owned(),
        },
    };
    let evt4 = DaemonEvent::AgentUpdated {
        tab_id: agent_tab.tab_id,
        updated_at_utc: ts(2_200)?,
        update: AgentUpdate::AssistantDelta {
            entry_id: "a1".to_owned(),
            markdown_delta: " world".to_owned(),
        },
    };
    let evt5 = DaemonEvent::AgentUpdated {
        tab_id: agent_tab.tab_id,
        updated_at_utc: ts(2_300)?,
        update: AgentUpdate::AssistantDelta {
            entry_id: "a1".to_owned(),
            markdown_delta: "!".to_owned(),
        },
    };
    let evt6 = DaemonEvent::AgentUpdated {
        tab_id: agent_tab.tab_id,
        updated_at_utc: ts(2_400)?,
        update: AgentUpdate::TurnFinished,
    };

    conn.send_control(ServerControl::Event {
        seq: SeqNo::new(2),
        event: evt2,
    })
    .await?;
    conn.send_control(ServerControl::Event {
        seq: SeqNo::new(3),
        event: evt3,
    })
    .await?;

    let h = handle.clone();
    let m = machine.clone();
    let tid = agent_tab.tab_id;
    let fetch_task = tokio::spawn(async move { h.get_agent_tab_state(&m, tid).await });

    let Some(ClientFrame::Control(ClientControl::Request {
        id: req_id,
        op: RequestOp::GetAgentTabState { tab_id: req_tab },
    })) = conn.recv_frame().await?
    else {
        return Err("expected GetAgentTabState request".into());
    };
    assert_eq!(req_tab, agent_tab.tab_id);

    // Send seq 4 BEFORE the response, then reply with snapshot reflecting seq 2..=4, then
    // immediately stream seq 5 and seq 6 AFTER the response on the same wire stream.
    conn.send_control(ServerControl::Event {
        seq: SeqNo::new(4),
        event: evt4,
    })
    .await?;

    let snapshot_at_4 = AgentTabSnapshot {
        tab_id: agent_tab.tab_id,
        title: "Say hello".to_owned(),
        status: ActivityStatus::Working,
        prompt_count: 1,
        entries: vec![
            AgentTimelineEntry::UserPrompt {
                entry_id: "u1".to_owned(),
                blocks: vec![PromptBlock::Text {
                    text: "Say hello".to_owned(),
                }],
                submitted_at_utc: turn_start_ts.clone(),
            },
            AgentTimelineEntry::AssistantMessage {
                entry_id: "a1".to_owned(),
                markdown: "Hello world".to_owned(),
            },
        ],
    };
    conn.send_control(ServerControl::Response {
        id: req_id,
        result: Ok(ResponseBody::AgentTabState(snapshot_at_4.clone())),
    })
    .await?;
    conn.send_control(ServerControl::Event {
        seq: SeqNo::new(5),
        event: evt5,
    })
    .await?;
    conn.send_control(ServerControl::Event {
        seq: SeqNo::new(6),
        event: evt6,
    })
    .await?;

    let sequenced_state = tokio::time::timeout(TEST_TIMEOUT, fetch_task).await???;
    assert_eq!(sequenced_state.snapshot_seq, SeqNo::new(4));
    assert_eq!(sequenced_state.snapshot, snapshot_at_4);

    // Drain queued updates 2..=6 and prove race-free deduplication:
    // skip seq <= snapshot_seq (2, 3, 4) and apply strictly seq > snapshot_seq (5, 6).
    let mut materialized = sequenced_state.snapshot;
    let mut skipped_seqs = Vec::new();
    let mut applied_seqs = Vec::new();
    for _ in 0..5 {
        let BridgeUpdate::DaemonEventApplied {
            seq,
            event: DaemonEvent::AgentUpdated { update, .. },
            ..
        } = recv_update_timeout(&mut channels.updates).await?
        else {
            return Err("expected DaemonEventApplied(AgentUpdated)".into());
        };
        if seq <= sequenced_state.snapshot_seq {
            skipped_seqs.push(seq);
        } else {
            applied_seqs.push(seq);
            apply_agent_update(&mut materialized, &update)?;
        }
    }
    assert_eq!(skipped_seqs, vec![
        SeqNo::new(2),
        SeqNo::new(3),
        SeqNo::new(4)
    ]);
    assert_eq!(applied_seqs, vec![SeqNo::new(5), SeqNo::new(6)]);
    assert_eq!(materialized.status, ActivityStatus::Done);
    assert_eq!(materialized.entries, vec![
        AgentTimelineEntry::UserPrompt {
            entry_id: "u1".to_owned(),
            blocks: vec![PromptBlock::Text {
                text: "Say hello".to_owned(),
            }],
            submitted_at_utc: turn_start_ts,
        },
        AgentTimelineEntry::AssistantMessage {
            entry_id: "a1".to_owned(),
            markdown: "Hello world!".to_owned(),
        },
    ]);

    // In-session resync in flight: `snapshot_seq` reflects last applied seq (6) until resync lands.
    conn.send_control(ServerControl::Event {
        seq: SeqNo::new(10),
        event: DaemonEvent::WorkspaceUpserted {
            workspace: make_workspace(9, "gap-ws")?,
        },
    })
    .await?;
    let Some(ClientFrame::Control(ClientControl::Request {
        id: resync_id,
        op: RequestOp::GetSnapshot,
    })) = conn.recv_frame().await?
    else {
        return Err("expected automatic resync GetSnapshot".into());
    };
    let _ = wait_for_update(&mut channels.updates, |u| {
        matches!(u, BridgeUpdate::ResyncRequested { .. })
    })
    .await?;

    let h = handle.clone();
    let m = machine.clone();
    let during_resync = tokio::spawn(async move { h.get_agent_tab_state(&m, tid).await });
    let Some(ClientFrame::Control(ClientControl::Request {
        id: req_during_id,
        op: RequestOp::GetAgentTabState { .. },
    })) = conn.recv_frame().await?
    else {
        return Err("expected GetAgentTabState during resync".into());
    };
    conn.send_control(ServerControl::Response {
        id: req_during_id,
        result: Ok(ResponseBody::AgentTabState(materialized.clone())),
    })
    .await?;
    let state_during_resync = tokio::time::timeout(TEST_TIMEOUT, during_resync).await???;
    assert_eq!(state_during_resync.snapshot_seq, SeqNo::new(6));

    // Complete resync at seq 10 -> re-fetch now stamps `snapshot_seq == 10`.
    conn.send_control(ServerControl::Response {
        id: resync_id,
        result: Ok(ResponseBody::Snapshot {
            seq: SeqNo::new(10),
            snapshot: DaemonSnapshot {
                configured_harnesses: vec![HarnessKind::Agy],
                workspaces: vec![ws, make_workspace(9, "gap-ws")?],
                tabs: vec![make_agent_tab(
                    2,
                    1,
                    "Say hello",
                    ActivityStatus::Done,
                    1,
                    10,
                )?],
            },
        }),
    })
    .await?;
    let _ = wait_for_update(
        &mut channels.updates,
        |u| matches!(u, BridgeUpdate::SnapshotResynced { seq, .. } if *seq == SeqNo::new(10)),
    )
    .await?;

    let h = handle.clone();
    let m = machine.clone();
    let after_resync = tokio::spawn(async move { h.get_agent_tab_state(&m, tid).await });
    let Some(ClientFrame::Control(ClientControl::Request {
        id: req_after_id,
        op: RequestOp::GetAgentTabState { .. },
    })) = conn.recv_frame().await?
    else {
        return Err("expected GetAgentTabState after resync".into());
    };
    conn.send_control(ServerControl::Response {
        id: req_after_id,
        result: Ok(ResponseBody::AgentTabState(materialized)),
    })
    .await?;
    let state_after_resync = tokio::time::timeout(TEST_TIMEOUT, after_resync).await???;
    assert_eq!(state_after_resync.snapshot_seq, SeqNo::new(10));

    handle.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn pending_terminal_purged_on_tab_removed_workspace_removed_resync_and_went_offline()
-> Result<(), Box<dyn core::error::Error>> {
    let peer = MockPeer::bind().await?;
    let machine = MachineName::try_new("box")?;
    let ws1 = make_workspace(1, "ws1")?;
    let ws2 = make_workspace(2, "ws2")?;
    let tab_remove = make_terminal_tab(10, 1)?;
    let tab_ws_remove = make_terminal_tab(11, 2)?;
    let tab_resync_gone = make_terminal_tab(12, 1)?;
    let tab_keep = make_terminal_tab(13, 1)?;

    let initial_snapshot = DaemonSnapshot {
        configured_harnesses: Vec::new(),
        workspaces: vec![ws1.clone(), ws2.clone()],
        tabs: vec![
            tab_remove.clone(),
            tab_resync_gone.clone(),
            tab_keep.clone(),
        ],
    };

    let config = BridgeWorkerConfig {
        terminal_output_channel_capacity: 1,
        max_pending_terminal_updates_per_machine: 8,
        max_pending_terminal_bytes_per_machine: 1_024,
        ..BridgeWorkerConfig::default()
    };
    let (handle, mut channels) = spawn_bridge_worker(&[peer.machine_config("box")?], config)?;

    let mut conn = peer
        .accept_and_handshake("srv", "boot-1", SeqNo::new(1), initial_snapshot)
        .await?;
    let _ = wait_for_update(&mut channels.updates, |u| {
        matches!(u, BridgeUpdate::BecameOnline { .. })
    })
    .await?;

    // Helper closure-like RPC barrier so we know the actor processed all prior wire frames.
    async fn sync_barrier(
        handle: &BridgeHandle,
        machine: &MachineName,
        conn: &mut MockPeerConn,
    ) -> Result<(), Box<dyn core::error::Error>> {
        let h = handle.clone();
        let m = machine.clone();
        let task = tokio::spawn(async move { h.call(&m, RequestOp::ListHarnesses).await });
        let Some(ClientFrame::Control(ClientControl::Request {
            id,
            op: RequestOp::ListHarnesses,
        })) = conn.recv_frame().await?
        else {
            return Err("expected ListHarnesses barrier".into());
        };
        conn.send_control(ServerControl::Response {
            id,
            result: Ok(ResponseBody::Harnesses {
                harnesses: Vec::new(),
            }),
        })
        .await?;
        let _ = tokio::time::timeout(TEST_TIMEOUT, task).await???;
        Ok(())
    }

    for tab in [&tab_remove, &tab_resync_gone, &tab_keep] {
        attach_terminal_via_mock(&handle, &machine, tab.tab_id, &mut conn).await?;
    }

    // 1. `TabRemoved` purges `tab_remove`'s 1024-byte pending chunk and resets its byte usage.
    conn.send_frame(&ServerFrame::TerminalOutput {
        tab_id: tab_keep.tab_id,
        stream_offset: 0,
        data: vec![b'k'; 64],
    })
    .await?;
    conn.send_frame(&ServerFrame::TerminalOutput {
        tab_id: tab_remove.tab_id,
        stream_offset: 0,
        data: vec![b'r'; 1_024],
    })
    .await?;
    sync_barrier(&handle, &machine, &mut conn).await?;

    conn.send_control(ServerControl::Event {
        seq: SeqNo::new(2),
        event: DaemonEvent::TabRemoved {
            tab_id: tab_remove.tab_id,
        },
    })
    .await?;
    let _ = wait_for_update(&mut channels.updates, |u| {
        matches!(
            u,
            BridgeUpdate::DaemonEventApplied {
                event: DaemonEvent::TabRemoved { tab_id },
                ..
            } if *tab_id == tab_remove.tab_id
        )
    })
    .await?;

    // If `tab_remove`'s 1024 B were not purged from `pending_terminal_usage`, buffering 1024 B on
    // `tab_keep` while the 1-slot channel is still unread would exceed 1024 B and disconnect!
    conn.send_frame(&ServerFrame::TerminalOutput {
        tab_id: tab_keep.tab_id,
        stream_offset: 64,
        data: vec![b'a'; 1_024],
    })
    .await?;
    sync_barrier(&handle, &machine, &mut conn).await?;
    assert!(handle.snapshot_view().await?.is_machine_online(&machine));

    let c1 = tokio::time::timeout(TEST_TIMEOUT, channels.terminal_output.recv())
        .await?
        .ok_or("expected tab_keep in-channel chunk")?;
    assert_eq!(c1.tab_id, tab_keep.tab_id);
    assert_eq!(c1.data, vec![b'k'; 64]);
    let c2 = tokio::time::timeout(TEST_TIMEOUT, channels.terminal_output.recv())
        .await?
        .ok_or("expected tab_keep pending chunk")?;
    assert_eq!(c2.tab_id, tab_keep.tab_id);
    assert_eq!(c2.data, vec![b'a'; 1_024]);
    assert_eq!(
        channels.terminal_output.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    );

    // 2. `WorkspaceRemoved` prunes any attached tab absent from snapshot and purges its pending bytes.
    //    Simulate a `CreateTerminalTab` attachment whose `TabUpserted` has not entered the snapshot
    //    before `WorkspaceRemoved` removes `ws2`.
    {
        let h = handle.clone();
        let m = machine.clone();
        let ws2_id = ws2.workspace_id;
        let create_task =
            tokio::spawn(async move { h.create_terminal_tab(&m, ws2_id, 80, 24, 0, 0).await });
        let Some(ClientFrame::Control(ClientControl::Request {
            id,
            op: RequestOp::CreateTerminalTab { .. },
        })) = conn.recv_frame().await?
        else {
            return Err("expected CreateTerminalTab for ws2".into());
        };
        conn.send_control(ServerControl::Response {
            id,
            result: Ok(ResponseBody::Tab(tab_ws_remove.clone())),
        })
        .await?;
        let _ = tokio::time::timeout(TEST_TIMEOUT, create_task).await???;
    }

    conn.send_frame(&ServerFrame::TerminalOutput {
        tab_id: tab_keep.tab_id,
        stream_offset: 1_088,
        data: vec![b'k'; 64],
    })
    .await?;
    conn.send_frame(&ServerFrame::TerminalOutput {
        tab_id: tab_ws_remove.tab_id,
        stream_offset: 0,
        data: vec![b'w'; 1_024],
    })
    .await?;
    sync_barrier(&handle, &machine, &mut conn).await?;

    conn.send_control(ServerControl::Event {
        seq: SeqNo::new(3),
        event: DaemonEvent::WorkspaceRemoved {
            workspace_id: ws2.workspace_id,
        },
    })
    .await?;
    let _ = wait_for_update(&mut channels.updates, |u| {
        matches!(
            u,
            BridgeUpdate::DaemonEventApplied {
                event: DaemonEvent::WorkspaceRemoved { workspace_id },
                ..
            } if *workspace_id == ws2.workspace_id
        )
    })
    .await?;

    conn.send_frame(&ServerFrame::TerminalOutput {
        tab_id: tab_keep.tab_id,
        stream_offset: 1_152,
        data: vec![b'b'; 1_024],
    })
    .await?;
    sync_barrier(&handle, &machine, &mut conn).await?;
    assert!(handle.snapshot_view().await?.is_machine_online(&machine));

    let c1 = tokio::time::timeout(TEST_TIMEOUT, channels.terminal_output.recv())
        .await?
        .ok_or("expected tab_keep chunk after WorkspaceRemoved")?;
    assert_eq!(c1.tab_id, tab_keep.tab_id);
    assert_eq!(c1.data, vec![b'k'; 64]);
    let c2 = tokio::time::timeout(TEST_TIMEOUT, channels.terminal_output.recv())
        .await?
        .ok_or("expected tab_keep 1024-byte chunk after WorkspaceRemoved")?;
    assert_eq!(c2.tab_id, tab_keep.tab_id);
    assert_eq!(c2.data, vec![b'b'; 1_024]);
    assert_eq!(
        channels.terminal_output.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    );

    // 3. `SnapshotResynced` purges `tab_resync_gone`'s 1024-byte pending chunk and resets usage.
    conn.send_frame(&ServerFrame::TerminalOutput {
        tab_id: tab_keep.tab_id,
        stream_offset: 2_176,
        data: vec![b'k'; 64],
    })
    .await?;
    conn.send_frame(&ServerFrame::TerminalOutput {
        tab_id: tab_resync_gone.tab_id,
        stream_offset: 0,
        data: vec![b's'; 1_024],
    })
    .await?;
    sync_barrier(&handle, &machine, &mut conn).await?;

    assert!(handle.request_resync(&machine).await?);
    let Some(ClientFrame::Control(ClientControl::Request {
        id: resync_id,
        op: RequestOp::GetSnapshot,
    })) = conn.recv_frame().await?
    else {
        return Err("expected GetSnapshot resync".into());
    };
    let pruned_snapshot = DaemonSnapshot {
        configured_harnesses: Vec::new(),
        workspaces: vec![ws1],
        tabs: vec![tab_keep.clone()],
    };
    conn.send_control(ServerControl::Response {
        id: resync_id,
        result: Ok(ResponseBody::Snapshot {
            seq: SeqNo::new(4),
            snapshot: pruned_snapshot.clone(),
        }),
    })
    .await?;
    let _ = wait_for_update(&mut channels.updates, |u| {
        matches!(u, BridgeUpdate::SnapshotResynced { .. })
    })
    .await?;

    conn.send_frame(&ServerFrame::TerminalOutput {
        tab_id: tab_keep.tab_id,
        stream_offset: 2_240,
        data: vec![b'c'; 1_024],
    })
    .await?;
    sync_barrier(&handle, &machine, &mut conn).await?;
    assert!(handle.snapshot_view().await?.is_machine_online(&machine));

    let c1 = tokio::time::timeout(TEST_TIMEOUT, channels.terminal_output.recv())
        .await?
        .ok_or("expected tab_keep chunk after SnapshotResynced")?;
    assert_eq!(c1.tab_id, tab_keep.tab_id);
    assert_eq!(c1.data, vec![b'k'; 64]);
    let c2 = tokio::time::timeout(TEST_TIMEOUT, channels.terminal_output.recv())
        .await?
        .ok_or("expected tab_keep 1024-byte chunk after SnapshotResynced")?;
    assert_eq!(c2.tab_id, tab_keep.tab_id);
    assert_eq!(c2.data, vec![b'c'; 1_024]);
    assert_eq!(
        channels.terminal_output.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    );

    // 4. `WentOffline` purges queued pending chunks and resets `pending_terminal_usage` for reconnect.
    conn.send_frame(&ServerFrame::TerminalOutput {
        tab_id: tab_keep.tab_id,
        stream_offset: 3_264,
        data: vec![b'o'; 64],
    })
    .await?;
    conn.send_frame(&ServerFrame::TerminalOutput {
        tab_id: tab_keep.tab_id,
        stream_offset: 3_328,
        data: vec![b'p'; 1_024],
    })
    .await?;
    sync_barrier(&handle, &machine, &mut conn).await?;

    drop(conn);
    let _ = wait_for_update(&mut channels.updates, |u| {
        matches!(u, BridgeUpdate::WentOffline { .. })
    })
    .await?;

    // Only the 64-byte chunk already in the channel remains; the 1024-byte pending chunk was purged.
    let stale_in_channel = tokio::time::timeout(TEST_TIMEOUT, channels.terminal_output.recv())
        .await?
        .ok_or("expected pre-disconnect in-channel chunk")?;
    assert_eq!(stale_in_channel.data, vec![b'o'; 64]);
    assert_eq!(
        channels.terminal_output.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    );

    // Reconnect after 500 ms backoff and verify full 1024-byte pending budget is available again.
    let mut conn2 = peer
        .accept_and_handshake("srv", "boot-1", SeqNo::new(4), pruned_snapshot)
        .await?;
    let _ = wait_for_update(&mut channels.updates, |u| {
        matches!(u, BridgeUpdate::BecameOnline { .. })
    })
    .await?;

    let reattached = {
        let h = handle.clone();
        let m = machine.clone();
        let tid = tab_keep.tab_id;
        let t = tokio::spawn(async move { h.attach_terminal_tab(&m, tid).await });
        let Some(ClientFrame::Control(ClientControl::Request {
            id,
            op: RequestOp::AttachTerminalTab { .. },
        })) = conn2.recv_frame().await?
        else {
            return Err("expected AttachTerminalTab after reconnect".into());
        };
        conn2
            .send_control(ServerControl::Response {
                id,
                result: Ok(ResponseBody::TerminalAttached { ring_offset: 0 }),
            })
            .await?;
        tokio::time::timeout(TEST_TIMEOUT, t).await???
    };

    conn2
        .send_frame(&ServerFrame::TerminalOutput {
            tab_id: tab_keep.tab_id,
            stream_offset: 0,
            data: vec![b'n'; 64],
        })
        .await?;
    conn2
        .send_frame(&ServerFrame::TerminalOutput {
            tab_id: tab_keep.tab_id,
            stream_offset: 64,
            data: vec![b'z'; 1_024],
        })
        .await?;
    sync_barrier(&handle, &machine, &mut conn2).await?;
    assert!(handle.snapshot_view().await?.is_machine_online(&machine));

    let c1 = tokio::time::timeout(TEST_TIMEOUT, channels.terminal_output.recv())
        .await?
        .ok_or("expected fresh chunk 1 after reconnect")?;
    assert_eq!(c1.attachment_generation, reattached.generation);
    assert_eq!(c1.data, vec![b'n'; 64]);
    let c2 = tokio::time::timeout(TEST_TIMEOUT, channels.terminal_output.recv())
        .await?
        .ok_or("expected fresh chunk 2 after reconnect")?;
    assert_eq!(c2.attachment_generation, reattached.generation);
    assert_eq!(c2.data, vec![b'z'; 1_024]);

    handle.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn app_state_snapshot_recovery_discards_queued_lifecycle_event_and_lagged_updates()
-> Result<(), Box<dyn core::error::Error>> {
    use crate::app::{AppState, AppUpdateEffects, WorkspaceKey};

    // Part 1: Multiple lifecycle updates (BecameOnline, ResyncRequested, SnapshotResynced,
    // DaemonEventApplied, WentOffline, BecameOnline) queued in `channels.updates` while
    // `snapshot_view()` is fetched and applied to `AppState`.
    let peer = MockPeer::bind().await?;
    let cfg = peer.machine_config("box")?;
    let machine = cfg.name.clone();
    let config = BridgeWorkerConfig {
        update_channel_capacity: 16,
        ..BridgeWorkerConfig::default()
    };
    let (handle, mut channels) = spawn_bridge_worker(core::slice::from_ref(&cfg), config)?;
    let mut app = AppState::from_machines(core::slice::from_ref(&cfg));

    let ws1 = make_workspace(1, "repo-1")?;
    let ws2 = make_workspace(2, "repo-2")?;
    let ws3 = make_workspace(3, "repo-3")?;
    let tab1 = make_terminal_tab(10, 1)?;
    let tab2 = make_terminal_tab(11, 1)?;
    let tab3 = make_terminal_tab(12, 1)?;

    // Initial connect with [ws1, tab1] (queues BecameOnline #1; leave unread).
    let mut conn1 = peer
        .accept_and_handshake("srv", "boot-1", SeqNo::new(1), DaemonSnapshot {
            configured_harnesses: vec![HarnessKind::Agy],
            workspaces: vec![ws1.clone()],
            tabs: vec![tab1.clone()],
        })
        .await?;

    // Trigger a sequence gap so the worker emits ResyncRequested + SnapshotResynced ([ws1, ws2], [tab1, tab2]).
    conn1
        .send_control(ServerControl::Event {
            seq: SeqNo::new(5),
            event: DaemonEvent::WorkspaceUpserted {
                workspace: ws2.clone(),
            },
        })
        .await?;
    let Some(ClientFrame::Control(ClientControl::Request {
        id: resync_id,
        op: RequestOp::GetSnapshot,
    })) = conn1.recv_frame().await?
    else {
        return Err("expected GetSnapshot resync request".into());
    };
    conn1
        .send_control(ServerControl::Response {
            id: resync_id,
            result: Ok(ResponseBody::Snapshot {
                seq: SeqNo::new(5),
                snapshot: DaemonSnapshot {
                    configured_harnesses: vec![HarnessKind::Agy],
                    workspaces: vec![ws1.clone(), ws2.clone()],
                    tabs: vec![tab1.clone(), tab2.clone()],
                },
            }),
        })
        .await?;

    // Stream DaemonEventApplied adding live tab3 at seq 6 (all updates still unread in `channels.updates`).
    conn1
        .send_control(ServerControl::Event {
            seq: SeqNo::new(6),
            event: DaemonEvent::TabUpserted { tab: tab3.clone() },
        })
        .await?;

    // Wait until the worker actor has processed seq 6, then fetch `snapshot_view()` while
    // BecameOnline, ResyncRequested, SnapshotResynced (missing tab3), and DaemonEventApplied sit queued.
    let deadline = tokio::time::Instant::now() + TEST_TIMEOUT;
    let view = loop {
        let candidate = handle.snapshot_view().await?;
        if candidate
            .machine_snapshot(&machine)
            .is_some_and(|s| s.seq() == SeqNo::new(6))
        {
            break candidate;
        }
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(10)).await;
    };

    let fx_snap = app.apply_view_snapshot(&view);
    assert_eq!(fx_snap.reconnected_machines, vec![machine.clone()]);
    assert_eq!(app.applied_update_seq(), view.update_seq());
    let ws1_key = WorkspaceKey {
        machine: machine.clone(),
        workspace_id: ws1.workspace_id,
    };
    assert_eq!(app.workspace_open_tab_count(&ws1_key), 3);

    // Drain every queued update into AppState: older SnapshotResynced / BecameOnline /
    // DaemonEventApplied must be discarded with zero resyncs and zero removed live tabs.
    let mut drained_count = 0usize;
    let mut saw_snapshot_resynced = false;
    while let Ok(env) = channels.updates.try_recv() {
        assert!(env.seq <= view.update_seq());
        if matches!(env.update, BridgeUpdate::SnapshotResynced { .. }) {
            saw_snapshot_resynced = true;
        }
        let fx = app.apply_bridge_update(&env, Instant::now());
        assert_eq!(fx, AppUpdateEffects::default());
        drained_count += 1;
    }
    assert!(drained_count >= 4, "expected at least 4 queued updates");
    assert!(saw_snapshot_resynced);
    assert_eq!(app.workspace_open_tab_count(&ws1_key), 3);

    // Drop peer -> reconnect -> fetch snapshot_view() before draining queued WentOffline + BecameOnline.
    drop(conn1);
    let mut conn2 = peer
        .accept_and_handshake("srv", "boot-1", SeqNo::new(7), DaemonSnapshot {
            configured_harnesses: vec![HarnessKind::Agy],
            workspaces: vec![ws1.clone(), ws2.clone()],
            tabs: vec![tab1.clone(), tab2.clone(), tab3.clone()],
        })
        .await?;
    let view2 = loop {
        let candidate = handle.snapshot_view().await?;
        if candidate
            .machine_snapshot(&machine)
            .is_some_and(|s| s.seq() == SeqNo::new(7))
        {
            break candidate;
        }
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    let fx_snap2 = app.apply_view_snapshot(&view2);
    assert_eq!(fx_snap2.reconnected_machines, vec![machine.clone()]);
    assert!(fx_snap2.offline_machines.is_empty());

    let mut saw_went_offline = false;
    while let Ok(env) = channels.updates.try_recv() {
        assert!(env.seq <= view2.update_seq());
        if matches!(env.update, BridgeUpdate::WentOffline { .. }) {
            saw_went_offline = true;
        }
        let fx = app.apply_bridge_update(&env, Instant::now());
        assert_eq!(fx, AppUpdateEffects::default());
    }
    assert!(saw_went_offline);
    assert_eq!(app.workspace_open_tab_count(&ws1_key), 3);

    // Post-snapshot live event (seq 8) applies cleanly on top of recovered state.
    conn2
        .send_control(ServerControl::Event {
            seq: SeqNo::new(8),
            event: DaemonEvent::WorkspaceUpserted {
                workspace: ws3.clone(),
            },
        })
        .await?;
    let post_env = tokio::time::timeout(TEST_TIMEOUT, channels.updates.recv())
        .await?
        .ok_or("expected post-snapshot update")?;
    assert!(post_env.seq > view2.update_seq());
    let fx_post = app.apply_bridge_update(&post_env, Instant::now());
    assert!(!fx_post.needs_snapshot_resync);
    assert_eq!(app.sorted_workspaces().len(), 3);
    assert_eq!(app.workspace_open_tab_count(&ws1_key), 3);

    handle.shutdown().await;

    // Part 2: Saturated 1-slot `updates` channel emits `Lagged` stamped with `lagged_through_seq`;
    // a snapshot fetched after those drops covers that `Lagged`, so draining it does not trigger
    // a redundant resync.
    let lag_peer = MockPeer::bind().await?;
    let lag_cfg = lag_peer.machine_config("lag-box")?;
    let lag_machine = lag_cfg.name.clone();
    let (lag_handle, mut lag_channels) =
        spawn_bridge_worker(core::slice::from_ref(&lag_cfg), BridgeWorkerConfig {
            update_channel_capacity: 1,
            ..BridgeWorkerConfig::default()
        })?;
    let mut lag_app = AppState::from_machines(core::slice::from_ref(&lag_cfg));

    let mut lag_conn = lag_peer
        .accept_and_handshake("srv", "boot-1", SeqNo::new(1), DaemonSnapshot {
            configured_harnesses: Vec::new(),
            workspaces: vec![make_workspace(1, "w1")?],
            tabs: Vec::new(),
        })
        .await?;

    // Leave BecameOnline unread to saturate the 1-slot channel, then emit 2 dropped events.
    let lag_deadline = tokio::time::Instant::now() + TEST_TIMEOUT;
    while !lag_handle
        .snapshot_view()
        .await?
        .is_machine_online(&lag_machine)
    {
        assert!(tokio::time::Instant::now() < lag_deadline);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    for i in 2_u8..=3 {
        lag_conn
            .send_control(ServerControl::Event {
                seq: SeqNo::new(u64::from(i)),
                event: DaemonEvent::WorkspaceUpserted {
                    workspace: make_workspace(i, &format!("w{i}"))?,
                },
            })
            .await?;
    }
    let lag_view = loop {
        let candidate = lag_handle.snapshot_view().await?;
        if candidate
            .machine_snapshot(&lag_machine)
            .is_some_and(|s| s.seq() == SeqNo::new(3))
        {
            break candidate;
        }
        assert!(tokio::time::Instant::now() < lag_deadline);
        tokio::time::sleep(Duration::from_millis(10)).await;
    };

    // Apply snapshot at update_seq == 3; then read BecameOnline (#1) and flushed Lagged (#3).
    let _ = lag_app.apply_view_snapshot(&lag_view);
    assert_eq!(lag_app.sorted_workspaces().len(), 3);

    let queued_online = tokio::time::timeout(TEST_TIMEOUT, lag_channels.updates.recv())
        .await?
        .ok_or("expected queued BecameOnline")?;
    assert_eq!(
        lag_app.apply_bridge_update(&queued_online, Instant::now()),
        AppUpdateEffects::default()
    );
    let queued_lag = tokio::time::timeout(TEST_TIMEOUT, lag_channels.updates.recv())
        .await?
        .ok_or("expected flushed Lagged")?;
    assert!(matches!(queued_lag.update, BridgeUpdate::Lagged {
        dropped_count: 2
    }));
    assert!(queued_lag.seq <= lag_view.update_seq());
    // Covered Lagged must NOT trigger a redundant resync!
    assert_eq!(
        lag_app.apply_bridge_update(&queued_lag, Instant::now()),
        AppUpdateEffects::default()
    );

    // Subsequent event (seq 4) applies cleanly.
    lag_conn
        .send_control(ServerControl::Event {
            seq: SeqNo::new(4),
            event: DaemonEvent::WorkspaceUpserted {
                workspace: make_workspace(4, "w4")?,
            },
        })
        .await?;
    let next_env = tokio::time::timeout(TEST_TIMEOUT, lag_channels.updates.recv())
        .await?
        .ok_or("expected post-lag update")?;
    assert!(next_env.seq > lag_view.update_seq());
    let fx_next = lag_app.apply_bridge_update(&next_env, Instant::now());
    assert!(!fx_next.needs_snapshot_resync);
    assert_eq!(lag_app.sorted_workspaces().len(), 4);

    lag_handle.shutdown().await;
    Ok(())
}
