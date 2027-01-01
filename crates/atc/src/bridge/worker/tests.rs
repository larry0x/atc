use {
    super::{
        transport::{TransportEvent, run_transport_writer},
        *,
    },
    crate::config::MachineEndpoint,
    atc_protocol::{
        BootId, ClientControl, ClientFrame, DaemonEvent, DaemonSnapshot, FrameDecoder, HomeSubPath,
        MachineName, PROTOCOL_VERSION, RequestId, RequestOp, ResponseBody, SeqNo, ServerControl,
        ServerFrame, TabDetails, TabId, TabRecord, UtcTimestamp, WorkspaceId, WorkspaceRecord,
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

async fn recv_update_timeout(
    rx: &mut mpsc::Receiver<BridgeUpdate>,
) -> Result<BridgeUpdate, Box<dyn core::error::Error>> {
    let update = tokio::time::timeout(TEST_TIMEOUT, rx.recv())
        .await?
        .ok_or("updates channel closed unexpectedly")?;
    Ok(update)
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

    // Emit TabRemoved + close connection BEFORE draining `terminal_output`.
    conn.send_control(ServerControl::Event {
        seq: SeqNo::new(2),
        event: DaemonEvent::TabRemoved {
            tab_id: tab1.tab_id,
        },
    })
    .await?;
    drop(conn);

    let _ = wait_for_update(
        &mut channels_a.updates,
        |u| matches!(u, BridgeUpdate::WentOffline { machine, .. } if *machine == healthy_name),
    )
    .await?;

    // Drain `terminal_output` and verify all pre-gap, tab2, and post-gap bytes survived intact.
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

    // Already-buffered chunks from `runaway` (3 x 512 = 1536 bytes: 512 in channel + 1024 pending)
    // are preserved; overflowing 4th chunk was NOT buffered.
    let mut drained_bytes = 0_usize;
    while drained_bytes < 1_536 {
        let chunk = tokio::time::timeout(TEST_TIMEOUT, channels_b.terminal_output.recv())
            .await?
            .ok_or("expected preserved runaway chunks")?;
        assert_eq!(chunk.machine, runaway_name);
        drained_bytes += chunk.data.len();
    }
    assert_eq!(drained_bytes, 1_536);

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
