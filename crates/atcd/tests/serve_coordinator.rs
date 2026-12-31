mod common;

use {
    atc_protocol::{
        ClientControl, ClientFrame, DaemonEvent, DiffSection, HarnessKind, HomeSubPath,
        MachineName, PROTOCOL_VERSION, RelFilePath, RequestOp, ResponseBody, RpcErrorCode, SeqNo,
        SequencedSnapshot, ServerControl, ServerFrame,
    },
    atcd::{
        boot_id::BootId,
        config::{AtcdConfig, HarnessesConfig, ListenConfig, TcpListenTarget},
        error::DaemonError,
        pty_holder::HolderShellCommand,
        serve::{DaemonServer, ServeOptions},
        terminal_attach::DEFAULT_TERMINAL_FLOW_WINDOW_BYTES,
    },
    common::{RunningDaemon, TempTestRoot, TestClient, atcd_bin_path, posix_cksum_crc32},
    core::time::Duration,
    nix::{
        sys::signal::{Signal, kill},
        unistd::Pid,
    },
    std::{
        fs,
        net::{IpAddr, Ipv4Addr},
        os::unix::fs::{PermissionsExt, symlink},
        path::PathBuf,
        time::Instant,
    },
};

fn base_test_options(env_root: &TempTestRoot, boot_str: &str) -> ServeOptions {
    let config = AtcdConfig {
        machine_name: MachineName::try_new("test-host").expect("valid machine name"),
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
    let mut opts = ServeOptions::new(
        env_root.paths.clone(),
        config,
        BootId::try_new(boot_str).expect("valid boot id"),
        atcd_bin_path(),
    );
    opts.terminal_shell = HolderShellCommand::Custom {
        program: PathBuf::from("/bin/sh"),
        args: Vec::new(),
    };
    opts
}

#[test]
fn protocol_handshake_guards_workspace_lifecycle_and_duplicate_starter_isolation() {
    let root = TempTestRoot::new("ws");
    let opts = base_test_options(&root, "boot-ws-1");
    let mut daemon = RunningDaemon::start(opts.clone()).expect("start DaemonServer");
    let sock_path = daemon
        .endpoints
        .unix_socket_path
        .clone()
        .expect("unix socket bound");

    // 1. Pre-handshake RPC request is rejected immediately by closing the connection.
    {
        let mut bad_client = TestClient::connect_unix(&sock_path);
        let _ = bad_client.send_request_async(RequestOp::GetSnapshot);
        assert!(bad_client.expect_eof());
    }

    // 2. Unsupported `protocol_version` in `Hello` is rejected immediately.
    {
        let mut bad_ver = TestClient::connect_unix(&sock_path);
        bad_ver.send_frame(&ClientFrame::Control(ClientControl::Hello {
            protocol_version: PROTOCOL_VERSION + 1,
            auth_token: None,
        }));
        assert!(bad_ver.expect_eof());
    }

    // 3. Duplicate `Hello` after handshake completion is rejected immediately.
    {
        let mut dup_hello = TestClient::connect_unix(&sock_path);
        let _ = dup_hello.handshake();
        dup_hello.send_frame(&ClientFrame::Control(ClientControl::Hello {
            protocol_version: PROTOCOL_VERSION,
            auth_token: None,
        }));
        assert!(dup_hello.expect_eof());
    }

    // 4. Valid handshake, `GetSnapshot`, consecutive `SequencedSnapshot` events, symlink containment,
    //    duplicate starter `SocketAlreadyInUse`, and `WorkspaceHasOpenTabs` guard.
    let mut client = TestClient::connect_unix(&sock_path);
    let (machine, boot_id) = client.handshake();
    assert_eq!(machine.as_str(), "test-host");
    assert_eq!(boot_id, "boot-ws-1");

    let ResponseBody::Snapshot { seq, snapshot } = client
        .request(RequestOp::GetSnapshot)
        .expect("GetSnapshot must succeed")
    else {
        panic!("expected Snapshot response");
    };
    assert_eq!(seq, SeqNo::ZERO);
    assert_eq!(snapshot.configured_harnesses, vec![HarnessKind::Agy]);
    assert!(snapshot.workspaces.is_empty());
    assert!(snapshot.tabs.is_empty());
    let mut replica = SequencedSnapshot::try_new(seq, snapshot).expect("valid snapshot");

    // Escaping symlink inside `$HOME` is rejected BEFORE creating subdirectories outside `$HOME`.
    let outside_dir = root.root.join("outside-target");
    fs::create_dir_all(&outside_dir).expect("create outside dir");
    symlink(&outside_dir, root.paths.home_dir.join("escape-link")).expect("create escape symlink");
    let escape_err = client
        .request(RequestOp::CreateWorkspace {
            sub_path: HomeSubPath::try_new("escape-link/new-child").expect("subpath"),
        })
        .expect_err("escaping symlink must fail");
    assert_eq!(escape_err.code, RpcErrorCode::InvalidPath);
    assert!(!outside_dir.join("new-child").exists());

    // Missing nested workspace directory is created automatically and broadcasts `WorkspaceUpserted`.
    let ResponseBody::Workspace(ws) = client
        .request(RequestOp::CreateWorkspace {
            sub_path: HomeSubPath::try_new("projects/alpha").expect("subpath"),
        })
        .expect("CreateWorkspace must succeed")
    else {
        panic!("expected Workspace response");
    };
    assert!(root.paths.home_dir.join("projects/alpha").is_dir());

    // Duplicate `CreateWorkspace` (both direct and via an in-home symlink alias) fails with `WorkspaceAlreadyOpen`.
    symlink(
        root.paths.home_dir.join("projects"),
        root.paths.home_dir.join("proj-alias"),
    )
    .expect("create in-home alias");
    for dup_sub in ["projects/alpha", "proj-alias/alpha"] {
        let dup_err = client
            .request(RequestOp::CreateWorkspace {
                sub_path: HomeSubPath::try_new(dup_sub).expect("subpath"),
            })
            .expect_err("duplicate workspace must fail");
        assert_eq!(dup_err.code, RpcErrorCode::WorkspaceAlreadyOpen);
    }

    // Phase 3 & Phase 4 stub validation contracts.
    assert_eq!(
        client
            .request(RequestOp::MatchWorkspacePaths {
                sub_prefix: "../escape".to_owned(),
            })
            .expect_err("traversal prefix must fail")
            .code,
        RpcErrorCode::InvalidPath
    );
    assert_eq!(
        client
            .request(RequestOp::CreateAgentTab {
                workspace_id: ws.workspace_id,
                harness: HarnessKind::Opencode,
            })
            .expect_err("unconfigured harness must fail")
            .code,
        RpcErrorCode::HarnessNotConfigured
    );
    assert_eq!(
        client
            .request(RequestOp::CreateAgentTab {
                workspace_id: ws.workspace_id,
                harness: HarnessKind::Agy,
            })
            .expect_err("Phase 4 stub must fail deterministically")
            .code,
        RpcErrorCode::HarnessSpawnFailed
    );
    assert_eq!(
        client
            .request(RequestOp::ReadGitDiff {
                workspace_id: ws.workspace_id,
                section: DiffSection::Staged,
                rel_path: RelFilePath::try_new("README.md").expect("rel path"),
            })
            .expect_err("Phase 3 stub")
            .code,
        RpcErrorCode::IoError
    );

    // Open a live Terminal tab inside `ws`, then attempt a duplicate `DaemonServer::bind_and_initialize`!
    let ResponseBody::Tab(tab) = client
        .request(RequestOp::CreateTerminalTab {
            workspace_id: ws.workspace_id,
            cols: 80,
            rows: 24,
            pixel_w: 0,
            pixel_h: 0,
        })
        .expect("CreateTerminalTab must succeed")
    else {
        panic!("expected Tab response");
    };

    match DaemonServer::bind_and_initialize(opts) {
        Err(DaemonError::SocketAlreadyInUse { .. }) => {},
        Ok(_) => panic!("duplicate starter must fail with SocketAlreadyInUse"),
        Err(other) => panic!("expected SocketAlreadyInUse, got {other}"),
    }

    // Verify the live Terminal tab was completely undisturbed by the duplicate starter!
    client.send_terminal_input(
        tab.tab_id,
        b"k=ALIVE_CHECK; printf '\\n%s=%s:END\\n' \"$k\" \"ok\"\n",
    );
    assert_eq!(
        client.wait_for_marker(tab.tab_id, "\nALIVE_CHECK=", ":END", Duration::from_secs(5)),
        "ok"
    );

    // `CloseWorkspace` while `tab` is open fails with `WorkspaceHasOpenTabs { open_tabs: Some(1) }`.
    let has_tabs_err = client
        .request(RequestOp::CloseWorkspace {
            workspace_id: ws.workspace_id,
        })
        .expect_err("CloseWorkspace with open tab must fail");
    assert_eq!(has_tabs_err.code, RpcErrorCode::WorkspaceHasOpenTabs);
    assert_eq!(has_tabs_err.open_tabs, Some(1));

    // Close the Terminal tab, then close the workspace and verify every broadcasted `DaemonEvent`
    // applied consecutively to `replica` leaving `0` workspaces and `0` tabs!
    assert_eq!(
        client
            .request(RequestOp::CloseTerminalTab { tab_id: tab.tab_id })
            .expect("CloseTerminalTab"),
        ResponseBody::Ack
    );
    assert_eq!(
        client
            .request(RequestOp::CloseWorkspace {
                workspace_id: ws.workspace_id,
            })
            .expect("CloseWorkspace"),
        ResponseBody::Ack
    );
    assert!(
        root.paths.home_dir.join("projects/alpha").is_dir(),
        "CloseWorkspace must leave on-disk workspace directory untouched"
    );

    for (evt_seq, evt) in &client.events {
        replica
            .apply(*evt_seq, evt)
            .expect("strictly consecutive valid DaemonEvent stream");
    }
    assert!(replica.snapshot().workspaces.is_empty());
    assert!(replica.snapshot().tabs.is_empty());

    daemon.stop();
}

#[test]
fn multi_client_unix_and_tcp_streaming_flow_control_spill_osc_titles_resize_and_detach() {
    let root = TempTestRoot::new("stream");
    let opts = base_test_options(&root, "boot-stream-1");
    let mut daemon = RunningDaemon::start(opts).expect("start DaemonServer");
    let unix_sock = daemon
        .endpoints
        .unix_socket_path
        .clone()
        .expect("unix socket");
    let tcp_addr = daemon.endpoints.tcp_local_addrs[0];

    // Verify `CreateTerminalTab` emits `0x01` `Event::TabUpserted` and `Response(Tab)` BEFORE any `0x02` frame!
    let mut client_a = TestClient::connect_unix(&unix_sock);
    let _ = client_a.handshake();
    let _ = client_a
        .request(RequestOp::GetSnapshot)
        .expect("GetSnapshot");
    let ResponseBody::Workspace(ws) = client_a
        .request(RequestOp::CreateWorkspace {
            sub_path: HomeSubPath::try_new("stream-ws").expect("subpath"),
        })
        .expect("CreateWorkspace")
    else {
        panic!("expected Workspace");
    };

    let create_req_id = client_a.send_request_async(RequestOp::CreateTerminalTab {
        workspace_id: ws.workspace_id,
        cols: 80,
        rows: 24,
        pixel_w: 640,
        pixel_h: 384,
    });
    let mut saw_tab_upserted = false;
    let tab_id = loop {
        match client_a
            .read_next_server_frame()
            .expect("frame during CreateTerminalTab")
        {
            ServerFrame::Control(ServerControl::Event {
                seq,
                event: DaemonEvent::TabUpserted { tab },
            }) => {
                saw_tab_upserted = true;
                client_a
                    .events
                    .push((seq, DaemonEvent::TabUpserted { tab }));
            },
            ServerFrame::Control(ServerControl::Response {
                id,
                result: Ok(ResponseBody::Tab(tab)),
            }) if id == create_req_id => {
                assert!(
                    saw_tab_upserted,
                    "Event::TabUpserted must arrive on 0x01 before Response(Tab)"
                );
                break tab.tab_id;
            },
            ServerFrame::TerminalOutput { .. } => {
                panic!("0x02 TerminalOutput must never precede 0x01 TabUpserted and Response(Tab)");
            },
            other => panic!("unexpected frame during CreateTerminalTab: {other:?}"),
        }
    };

    // Emit terminal queries (`\x1b[6n`, `\x1b[c`, `\x1b]10;?\x07`) + marker before Client B attaches over TCP.
    client_a.send_terminal_input(
        tab_id,
        b"printf '\\033[6n\\033[c\\033]10;?\\007'; k=REPLAY_HDR; printf '\\n%s=%s:END\\n' \"$k\" \"ready\"\n",
    );
    assert_eq!(
        client_a.wait_for_marker(tab_id, "\nREPLAY_HDR=", ":END", Duration::from_secs(5)),
        "ready"
    );

    // Client B connects over loopback TCP and attaches to `tab_id`.
    let mut client_b = TestClient::connect_tcp(tcp_addr);
    let _ = client_b.handshake();
    let _ = client_b
        .request(RequestOp::GetSnapshot)
        .expect("TCP GetSnapshot");
    let ResponseBody::TerminalAttached { ring_offset } = client_b
        .request(RequestOp::AttachTerminalTab { tab_id })
        .expect("TCP AttachTerminalTab")
    else {
        panic!("expected TerminalAttached");
    };
    assert_eq!(ring_offset, 0);
    assert_eq!(
        client_b.wait_for_marker(tab_id, "\nREPLAY_HDR=", ":END", Duration::from_secs(5)),
        "ready"
    );

    // Replay sanitizer MUST strip `\x1b[6n`, `\x1b[c`, and `\x1b]10;?\x07` from Client B's replay!
    let replay_b = &client_b.terminal_bytes[&tab_id];
    assert!(!replay_b.windows(4).any(|w| w == b"\x1b[6n"));
    assert!(!replay_b.windows(3).any(|w| w == b"\x1b[c"));
    assert!(!replay_b.windows(7).any(|w| w == b"\x1b]10;?\x07"));

    // Flow-control window pause (`256` KiB) + `4`-MiB `RingLog` spill & refill:
    // Pause `0x04` ACKs on Client B and emit `4,500,000` bytes (`> 4` MiB live buffer cap!).
    let acked_before_flood = client_b.expected_next_offset[&tab_id];
    client_b.set_auto_ack(false);

    client_a.send_terminal_input(
        tab_id,
        b"head -c 4500000 /dev/zero | tr '\\0' 'Z'; k=SPILL_OK; printf '\\n%s=%s:END\\n' \"$k\" \"done\"\n",
    );
    assert_eq!(
        client_a.wait_for_marker(tab_id, "\nSPILL_OK=", ":END", Duration::from_secs(10)),
        "done"
    );

    // Drain Client B briefly without sending ACKs: Client B must pause strictly at `acked_before_flood + 262_144`!
    client_b.drain_for(Duration::from_millis(150));
    let paused_offset = client_b.expected_next_offset[&tab_id];
    assert_eq!(
        paused_offset - acked_before_flood,
        DEFAULT_TERMINAL_FLOW_WINDOW_BYTES,
        "unacknowledged 0x02 bytes must stop strictly at the 256-KiB flow-control window"
    );

    // Even while Client B's `0x02` stream is paused and spilled to disk, `0x01` RPCs on Client B remain instant!
    assert!(matches!(
        client_b.request(RequestOp::GetSnapshot),
        Ok(ResponseBody::Snapshot { .. })
    ));

    // Resume `0x04` ACKs on Client B: all `4,500,000` spilled `'Z'` bytes + `SPILL_OK=done` refill losslessly!
    client_b.set_auto_ack(true);
    client_b.send_terminal_ack(tab_id, paused_offset);
    assert_eq!(
        client_b.wait_for_marker(tab_id, "\nSPILL_OK=", ":END", Duration::from_secs(10)),
        "done"
    );
    let z_count = client_b.terminal_bytes[&tab_id]
        .iter()
        .filter(|&&b| b == b'Z')
        .count();
    assert!(
        z_count >= 4_500_000,
        "expected all 4,500,000 spilled bytes on Client B, got {z_count}"
    );

    // `OSC 2` window-title update broadcasts `DaemonEvent::TabUpserted`.
    client_a.send_terminal_input(tab_id, b"printf '\\033]2;atc-build-runner\\007'\n");
    let (_, title_evt) = client_b.wait_for_event(Duration::from_secs(5), |_, evt| {
        matches!(evt, DaemonEvent::TabUpserted { tab } if tab.tab_id == tab_id && tab.title == "atc-build-runner")
    });
    assert!(matches!(title_evt, DaemonEvent::TabUpserted { .. }));

    // `ResizeTerminalTab` updates `TIOCSWINSZ` (`43` rows, `132` cols).
    assert_eq!(
        client_b
            .request(RequestOp::ResizeTerminalTab {
                tab_id,
                cols: 132,
                rows: 43,
                pixel_w: 1056,
                pixel_h: 688,
            })
            .expect("ResizeTerminalTab"),
        ResponseBody::Ack
    );
    client_a.send_terminal_input(
        tab_id,
        b"sz=$(stty size); k=WINSZ; printf '\\n%s=%s:END\\n' \"$k\" \"$sz\"\n",
    );
    assert_eq!(
        client_a.wait_for_marker(tab_id, "\nWINSZ=", ":END", Duration::from_secs(5)),
        "43 132"
    );

    // `DetachTerminalTab` halts `0x02` frames to Client B while Client A continues streaming.
    assert_eq!(
        client_b
            .request(RequestOp::DetachTerminalTab { tab_id })
            .expect("DetachTerminalTab"),
        ResponseBody::Ack
    );
    let len_b_after_detach = client_b.terminal_bytes[&tab_id].len();
    client_a.send_terminal_input(
        tab_id,
        b"k=POST_DETACH; printf '\\n%s=%s:END\\n' \"$k\" \"only-a\"\n",
    );
    assert_eq!(
        client_a.wait_for_marker(tab_id, "\nPOST_DETACH=", ":END", Duration::from_secs(5)),
        "only-a"
    );
    client_b.drain_for(Duration::from_millis(100));
    assert_eq!(client_b.terminal_bytes[&tab_id].len(), len_b_after_detach);

    let _ = client_a
        .request(RequestOp::CloseTerminalTab { tab_id })
        .expect("CloseTerminalTab");
    daemon.stop();
}

#[test]
fn lossless_multi_frame_terminal_input_backpressure_verified_by_crc32() {
    let root = TempTestRoot::new("paste");
    let opts = base_test_options(&root, "boot-paste-1");
    let mut daemon = RunningDaemon::start(opts).expect("start DaemonServer");
    let unix_sock = daemon
        .endpoints
        .unix_socket_path
        .clone()
        .expect("unix socket");

    let mut client = TestClient::connect_unix(&unix_sock);
    let _ = client.handshake();
    let ResponseBody::Workspace(ws) = client
        .request(RequestOp::CreateWorkspace {
            sub_path: HomeSubPath::try_new("paste-ws").expect("subpath"),
        })
        .expect("CreateWorkspace")
    else {
        panic!("expected Workspace");
    };
    let ResponseBody::Tab(tab) = client
        .request(RequestOp::CreateTerminalTab {
            workspace_id: ws.workspace_id,
            cols: 80,
            rows: 24,
            pixel_w: 0,
            pixel_h: 0,
        })
        .expect("CreateTerminalTab")
    else {
        panic!("expected Tab");
    };

    // Switch TTY to raw non-echo mode (`stty -icanon -echo min 1 time 0`) so macOS XNU `MAX_CANON`
    // (`1,024`) never discards non-newline paste bytes, then pipe `81,920` bytes directly into `cksum`!
    client.send_terminal_input(
        tab.tab_id,
        b"stty -icanon -echo min 1 time 0; \
          k=RAW_READY; printf '\\n%s=%s:END\\n' \"$k\" \"1\"; \
          ck=$(head -c 81920 | cksum); \
          set -- $ck; \
          k2=PASTE_CRC; printf '\\n%s=%s:%s:END\\n' \"$k2\" \"$1\" \"$2\"\n",
    );
    assert_eq!(
        client.wait_for_marker(tab.tab_id, "\nRAW_READY=", ":END", Duration::from_secs(5)),
        "1"
    );

    let total_bytes = 81_920_usize;
    let mut payload = Vec::with_capacity(total_bytes);
    let mut lcg: u32 = 0x1234_5678;
    for _ in 0..total_bytes {
        lcg = lcg.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        let ascii = b'!' + ((lcg >> 24) as u8 % 90);
        payload.push(ascii);
    }
    let expected_crc = posix_cksum_crc32(&payload);

    for chunk in payload.chunks(4_096) {
        client.send_terminal_input(tab.tab_id, chunk);
    }

    let got = client.wait_for_marker(tab.tab_id, "\nPASTE_CRC=", ":END", Duration::from_secs(10));
    assert_eq!(got, format!("{expected_crc}:{total_bytes}"));

    let _ = client
        .request(RequestOp::CloseTerminalTab { tab_id: tab.tab_id })
        .expect("CloseTerminalTab");
    daemon.stop();
}

#[test]
fn off_thread_rpcs_keep_event_loop_responsive_preserve_tab_on_overload_and_flush_half_closed_clients()
 {
    let root = TempTestRoot::new("async");
    let bin_dir = root.root.join("mock-bin");
    fs::create_dir_all(&bin_dir).expect("create mock-bin");

    let started_file = root.root.join("agy_probe_started");
    let release_file = root.root.join("agy_probe_release");
    let mock_agy = bin_dir.join("agy");
    fs::write(
        &mock_agy,
        format!(
            "#!/bin/sh\n\
             : > '{}'\n\
             while [ ! -f '{}' ]; do sleep 0.01; done\n\
             printf 'agy 9.9.9\\n'\n",
            started_file.display(),
            release_file.display()
        ),
    )
    .expect("write mock agy");
    fs::set_permissions(&mock_agy, fs::Permissions::from_mode(0o755)).expect("chmod mock agy");

    // 1 worker thread + 1 queued slot (`capacity = 2` total) and a 10-second probe timeout so
    // parallel `cargo test` CPU load never causes false 500-ms probe timeouts.
    let mut opts = base_test_options(&root, "boot-async-1");
    opts.config.harnesses.agy = Some(mock_agy.to_string_lossy().into_owned());
    opts.worker_threads = 1;
    opts.max_queued_worker_tasks = 1;
    opts.version_probe_timeout = Duration::from_secs(10);
    opts.shutdown_grace_timeout = Duration::from_millis(250);

    let mut daemon = RunningDaemon::start(opts).expect("start DaemonServer");
    let unix_sock = daemon
        .endpoints
        .unix_socket_path
        .clone()
        .expect("unix socket");

    // Open two workspaces (`ws` with two live Terminal tabs `tab_keep` and `tab_hup`, plus empty
    // `ws_creating`) BEFORE saturating the worker pool.
    let mut ctrl = TestClient::connect_unix(&unix_sock);
    let _ = ctrl.handshake();
    let ResponseBody::Workspace(ws) = ctrl
        .request(RequestOp::CreateWorkspace {
            sub_path: HomeSubPath::try_new("async-ws").expect("subpath"),
        })
        .expect("CreateWorkspace")
    else {
        panic!("expected Workspace");
    };
    let ResponseBody::Workspace(ws_creating) = ctrl
        .request(RequestOp::CreateWorkspace {
            sub_path: HomeSubPath::try_new("creating-ws").expect("subpath"),
        })
        .expect("CreateWorkspace creating-ws")
    else {
        panic!("expected Workspace creating-ws");
    };
    let ResponseBody::Tab(tab_keep) = ctrl
        .request(RequestOp::CreateTerminalTab {
            workspace_id: ws.workspace_id,
            cols: 80,
            rows: 24,
            pixel_w: 0,
            pixel_h: 0,
        })
        .expect("CreateTerminalTab tab_keep")
    else {
        panic!("expected Tab");
    };
    let ResponseBody::Tab(tab_hup) = ctrl
        .request(RequestOp::CreateTerminalTab {
            workspace_id: ws.workspace_id,
            cols: 80,
            rows: 24,
            pixel_w: 0,
            pixel_h: 0,
        })
        .expect("CreateTerminalTab tab_hup")
    else {
        panic!("expected Tab");
    };

    // Configure `tab_hup` to ignore `SIGHUP` so closing it exercises the full grace-timeout escalation off-thread.
    ctrl.send_terminal_input(
        tab_hup.tab_id,
        b"trap '' HUP; k=HUP_TRAP; printf '\\n%s=%s:END\\n' \"$k\" \"armed\"\n",
    );
    assert_eq!(
        ctrl.wait_for_marker(
            tab_hup.tab_id,
            "\nHUP_TRAP=",
            ":END",
            Duration::from_secs(5)
        ),
        "armed"
    );

    // 1. Half-close client pipelines `[Hello, Request(1, ListHarnesses)]` and immediately calls `shutdown(Shutdown::Write)`.
    let mut half_closed = TestClient::connect_unix(&unix_sock);
    half_closed.send_frame(&ClientFrame::Control(ClientControl::Hello {
        protocol_version: PROTOCOL_VERSION,
        auth_token: None,
    }));
    let hc_req_id = half_closed.send_request_async(RequestOp::ListHarnesses);
    half_closed.shutdown_write();

    // Wait deterministically for `started_file` confirming the single worker thread is occupied.
    let wait_dl = Instant::now() + Duration::from_secs(5);
    while !started_file.exists() {
        assert!(
            Instant::now() < wait_dl,
            "timed out waiting for mock agy worker start"
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    // 2. Occupy the single queued slot deterministically by pipelining `[CreateTerminalTab(ws_creating), CloseWorkspace(ws_creating)]`
    //    on `queued_client`: while `CreateTerminalTab` waits in the 1-slot queue (`TerminalTabPhase::Creating`,
    //    not yet in SQLite!), `CloseWorkspace(ws_creating)` MUST reject with `WorkspaceHasOpenTabs { open_tabs: Some(1) }`!
    let mut queued_client = TestClient::connect_unix(&unix_sock);
    let _ = queued_client.handshake();
    let queued_create_id = queued_client.send_request_async(RequestOp::CreateTerminalTab {
        workspace_id: ws_creating.workspace_id,
        cols: 80,
        rows: 24,
        pixel_w: 0,
        pixel_h: 0,
    });
    let close_creating_ws_id = queued_client.send_request_async(RequestOp::CloseWorkspace {
        workspace_id: ws_creating.workspace_id,
    });
    let close_creating_err = queued_client
        .wait_response(close_creating_ws_id)
        .expect_err("CloseWorkspace must count in-flight Creating tabs");
    assert_eq!(close_creating_err.code, RpcErrorCode::WorkspaceHasOpenTabs);
    assert_eq!(close_creating_err.open_tabs, Some(1));

    // 3. Now BOTH the active worker and the 1-slot queue are 100% occupied!
    //    `CloseTerminalTab` on `tab_keep` MUST reject with `RpcErrorCode::IoError` AND leave `tab_keep`
    //    completely connected and interactive!
    let overload_err = ctrl
        .request(RequestOp::CloseTerminalTab {
            tab_id: tab_keep.tab_id,
        })
        .expect_err("CloseTerminalTab must reject cleanly when worker queue is saturated");
    assert_eq!(overload_err.code, RpcErrorCode::IoError);

    ctrl.send_terminal_input(
        tab_keep.tab_id,
        b"k=STILL_CONNECTED; printf '\\n%s=%s:END\\n' \"$k\" \"yes\"\n",
    );
    assert_eq!(
        ctrl.wait_for_marker(
            tab_keep.tab_id,
            "\nSTILL_CONNECTED=",
            ":END",
            Duration::from_secs(5)
        ),
        "yes"
    );

    // 4. Release the gate file: BOTH `half_closed` (after its initial `ServerControl::Hello`) and
    //    `queued_client` receive `agy 9.9.9`!
    fs::write(&release_file, b"go\n").expect("write release_file");

    match half_closed.read_next_server_frame() {
        Some(ServerFrame::Control(ServerControl::Hello { .. })) => {},
        other => panic!("expected Hello on half_closed, got {other:?}"),
    }
    let ResponseBody::Harnesses { harnesses: hc_list } = half_closed
        .wait_response(hc_req_id)
        .expect("half-closed client must receive off-thread ListHarnesses reply")
    else {
        panic!("expected Harnesses on half_closed");
    };
    assert_eq!(hc_list.len(), 2);
    assert_eq!(hc_list[0].version.as_deref(), Some("agy 9.9.9"));
    assert!(half_closed.expect_eof());

    let ResponseBody::Tab(created_after_gate) = queued_client
        .wait_response(queued_create_id)
        .expect("queued CreateTerminalTab after gate release")
    else {
        panic!("expected Tab on queued_client");
    };
    assert_eq!(
        queued_client
            .request(RequestOp::CloseTerminalTab {
                tab_id: created_after_gate.tab_id,
            })
            .expect("close created_after_gate"),
        ResponseBody::Ack
    );
    assert_eq!(
        queued_client
            .request(RequestOp::CloseWorkspace {
                workspace_id: ws_creating.workspace_id,
            })
            .expect("CloseWorkspace ws_creating after tab closed"),
        ResponseBody::Ack
    );

    // 5. Close `tab_hup` (which traps `SIGHUP`) asynchronously while verifying `GetSnapshot` on
    //    `queued_client` responds without blocking on the 250-ms `SIGHUP` grace window!
    let close_hup_id = ctrl.send_request_async(RequestOp::CloseTerminalTab {
        tab_id: tab_hup.tab_id,
    });
    assert!(matches!(
        queued_client.request(RequestOp::GetSnapshot),
        Ok(ResponseBody::Snapshot { .. })
    ));
    assert_eq!(
        ctrl.wait_response(close_hup_id)
            .expect("CloseTerminalTab on SIGHUP-trapping shell"),
        ResponseBody::Ack
    );
    assert_eq!(
        ctrl.request(RequestOp::CloseTerminalTab {
            tab_id: tab_keep.tab_id,
        })
        .expect("CloseTerminalTab tab_keep"),
        ResponseBody::Ack
    );

    daemon.stop();
}

#[test]
fn paused_sigstop_holder_survives_parallel_same_boot_startup_and_reattaches_on_sigcont() {
    let root = TempTestRoot::new("pause");
    let mut opts = base_test_options(&root, "boot-pause-1");
    opts.startup_holder_connect_timeout = Duration::from_millis(180);

    let mut daemon1 = RunningDaemon::start(opts.clone()).expect("start daemon1");
    let sock_path = daemon1
        .endpoints
        .unix_socket_path
        .clone()
        .expect("unix socket");

    let mut c1 = TestClient::connect_unix(&sock_path);
    let _ = c1.handshake();
    let ResponseBody::Workspace(ws) = c1
        .request(RequestOp::CreateWorkspace {
            sub_path: HomeSubPath::try_new("pause-ws").expect("subpath"),
        })
        .expect("CreateWorkspace")
    else {
        panic!("expected Workspace");
    };
    let ResponseBody::Tab(tab_paused) = c1
        .request(RequestOp::CreateTerminalTab {
            workspace_id: ws.workspace_id,
            cols: 80,
            rows: 24,
            pixel_w: 0,
            pixel_h: 0,
        })
        .expect("CreateTerminalTab")
    else {
        panic!("expected Tab");
    };

    c1.send_terminal_input(
        tab_paused.tab_id,
        b"k=BEFORE_STOP; printf '\\n%s=%s:END\\n' \"$k\" \"ok\"\n",
    );
    assert_eq!(
        c1.wait_for_marker(
            tab_paused.tab_id,
            "\nBEFORE_STOP=",
            ":END",
            Duration::from_secs(5)
        ),
        "ok"
    );

    // Read `holder_pid` from SQLite via `StateStore::open` after stopping `daemon1`, then `SIGSTOP` the live holder!
    drop(c1);
    daemon1.stop();

    let holder_pid = {
        let store =
            atcd::store::StateStore::open(&root.paths.state_db_path).expect("open state.db");
        let persisted = store
            .get_tab(tab_paused.tab_id)
            .expect("query tab")
            .expect("tab exists");
        persisted.holder_pid.expect("holder_pid recorded")
    };
    kill(Pid::from_raw(holder_pid.as_raw()), Signal::SIGSTOP).expect("SIGSTOP pty-holder");

    // Start `daemon2` on the same boot while `pty-holder` is `SIGSTOP`ped!
    let restart_started = Instant::now();
    let mut daemon2 = RunningDaemon::start(opts).expect("start daemon2 with paused holder");
    assert!(
        restart_started.elapsed() < Duration::from_secs(3),
        "parallel startup reattachment must bound total wait to startup_holder_connect_timeout"
    );

    let mut c2 = TestClient::connect_unix(&sock_path);
    let _ = c2.handshake();
    let ResponseBody::Snapshot { snapshot, .. } =
        c2.request(RequestOp::GetSnapshot).expect("GetSnapshot")
    else {
        panic!("expected Snapshot");
    };
    assert_eq!(
        snapshot.tabs.len(),
        1,
        "paused live holder must NOT be pruned during same-boot startup"
    );
    assert_eq!(snapshot.tabs[0].tab_id, tab_paused.tab_id);

    // Attach, queue a `ResizeTerminalTab` (`110x35`), and send `0x03` input while `pty-holder` is STILL `SIGSTOP`ped!
    let _ = c2
        .request(RequestOp::AttachTerminalTab {
            tab_id: tab_paused.tab_id,
        })
        .expect("AttachTerminalTab while paused");
    assert_eq!(
        c2.request(RequestOp::ResizeTerminalTab {
            tab_id: tab_paused.tab_id,
            cols: 110,
            rows: 35,
            pixel_w: 0,
            pixel_h: 0,
        })
        .expect("ResizeTerminalTab while paused"),
        ResponseBody::Ack
    );
    c2.send_terminal_input(
        tab_paused.tab_id,
        b"sz=$(stty size); k=AFTER_CONT; printf '\\n%s=%s:END\\n' \"$k\" \"$sz\"\n",
    );

    // Resume `pty-holder` with `SIGCONT`: `poll(2)` wakes on `AwaitingHello` `POLLIN` with zero
    // worker threads, applies the queued resize + input, and streams `35 110`!
    kill(Pid::from_raw(holder_pid.as_raw()), Signal::SIGCONT).expect("SIGCONT pty-holder");
    assert_eq!(
        c2.wait_for_marker(
            tab_paused.tab_id,
            "\nAFTER_CONT=",
            ":END",
            Duration::from_secs(5)
        ),
        "35 110"
    );

    let _ = c2
        .request(RequestOp::CloseTerminalTab {
            tab_id: tab_paused.tab_id,
        })
        .expect("CloseTerminalTab");
    daemon2.stop();
}
