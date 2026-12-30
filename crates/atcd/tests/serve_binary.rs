#![forbid(unsafe_code)]

use {
    atc_protocol::{
        ClientControl, ClientFrame, DaemonEvent, FrameDecoder, HarnessKind, HomeSubPath,
        PROTOCOL_VERSION, RequestId, RequestOp, ResponseBody, SequencedSnapshot, ServerControl,
        ServerFrame, TabId,
    },
    core::time::Duration,
    nix::{
        sys::signal::{Signal, kill},
        unistd::Pid,
    },
    rusqlite::{Connection, params},
    std::{
        collections::BTreeMap,
        fs,
        io::{ErrorKind, Read, Write},
        net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream},
        os::unix::{fs::PermissionsExt, net::UnixStream},
        path::{Path, PathBuf},
        process::{Child, Command, Stdio},
        time::Instant,
    },
};

const IO_TIMEOUT: Duration = Duration::from_secs(6);

enum ClientStream {
    Unix(UnixStream),
    Tcp(TcpStream),
}

impl Read for ClientStream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Self::Unix(s) => s.read(buf),
            Self::Tcp(s) => s.read(buf),
        }
    }
}

impl Write for ClientStream {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            Self::Unix(s) => s.write(buf),
            Self::Tcp(s) => s.write(buf),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Self::Unix(s) => s.flush(),
            Self::Tcp(s) => s.flush(),
        }
    }
}

struct E2eClient {
    stream: ClientStream,
    decoder: FrameDecoder,
    next_id: u64,
    events: Vec<(atc_protocol::SeqNo, DaemonEvent)>,
    outputs: BTreeMap<TabId, Vec<u8>>,
}

impl E2eClient {
    fn connect_unix(path: &Path) -> Result<Self, Box<dyn core::error::Error>> {
        let stream = UnixStream::connect(path)?;
        stream.set_read_timeout(Some(IO_TIMEOUT))?;
        stream.set_write_timeout(Some(IO_TIMEOUT))?;
        Ok(Self {
            stream: ClientStream::Unix(stream),
            decoder: FrameDecoder::new(),
            next_id: 1,
            events: Vec::new(),
            outputs: BTreeMap::new(),
        })
    }

    fn connect_tcp(addr: SocketAddr) -> Result<Self, Box<dyn core::error::Error>> {
        let stream = TcpStream::connect(addr)?;
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(IO_TIMEOUT))?;
        stream.set_write_timeout(Some(IO_TIMEOUT))?;
        Ok(Self {
            stream: ClientStream::Tcp(stream),
            decoder: FrameDecoder::new(),
            next_id: 1,
            events: Vec::new(),
            outputs: BTreeMap::new(),
        })
    }

    fn send(&mut self, frame: &ClientFrame) -> Result<(), Box<dyn core::error::Error>> {
        let bytes = frame.encode_to_vec()?;
        self.stream.write_all(&bytes)?;
        self.stream.flush()?;
        Ok(())
    }

    fn recv(&mut self) -> Result<ServerFrame, Box<dyn core::error::Error>> {
        loop {
            if let Some(frame) = self.decoder.decode_server_frame()? {
                return Ok(frame);
            }
            let mut buf = [0_u8; 16_384];
            match self.stream.read(&mut buf) {
                Ok(0) => return Err("daemon closed socket unexpectedly".into()),
                Ok(n) => self.decoder.extend_from_slice(&buf[..n]),
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(err) => return Err(Box::new(err)),
            }
        }
    }

    fn handshake(&mut self) -> Result<(String, String), Box<dyn core::error::Error>> {
        self.send(&ClientFrame::Control(ClientControl::Hello {
            protocol_version: PROTOCOL_VERSION,
            auth_token: None,
        }))?;
        match self.recv()? {
            ServerFrame::Control(ServerControl::Hello {
                protocol_version,
                machine_name,
                boot_id,
            }) => {
                assert_eq!(protocol_version, PROTOCOL_VERSION);
                Ok((machine_name.as_str().to_owned(), boot_id))
            },
            other => Err(format!("expected Hello, got {other:?}").into()),
        }
    }

    fn call(&mut self, op: RequestOp) -> Result<ResponseBody, Box<dyn core::error::Error>> {
        let id = RequestId::new(self.next_id);
        self.next_id += 1;
        self.send(&ClientFrame::Control(ClientControl::Request { id, op }))?;
        loop {
            match self.recv()? {
                ServerFrame::Control(ServerControl::Response {
                    id: resp_id,
                    result,
                }) if resp_id == id => {
                    return result.map_err(|rpc_err| {
                        format!("RPC error {:?}: {}", rpc_err.code, rpc_err.message).into()
                    });
                },
                ServerFrame::Control(ServerControl::Event { seq, event }) => {
                    self.events.push((seq, event));
                },
                ServerFrame::TerminalOutput {
                    tab_id,
                    stream_offset,
                    data,
                } => {
                    let end = stream_offset + (data.len() as u64);
                    self.outputs
                        .entry(tab_id)
                        .or_default()
                        .extend_from_slice(&data);
                    self.send(&ClientFrame::TerminalAck {
                        tab_id,
                        consumed_offset: end,
                    })?;
                },
                other => return Err(format!("unexpected frame: {other:?}").into()),
            }
        }
    }

    fn wait_for_output_marker(
        &mut self,
        tab_id: TabId,
        marker: &[u8],
    ) -> Result<(), Box<dyn core::error::Error>> {
        let deadline = Instant::now() + IO_TIMEOUT;
        while !self
            .outputs
            .get(&tab_id)
            .is_some_and(|b| b.windows(marker.len()).any(|w| w == marker))
        {
            if Instant::now() >= deadline {
                let got = self
                    .outputs
                    .get(&tab_id)
                    .map(|b| String::from_utf8_lossy(b).into_owned())
                    .unwrap_or_default();
                return Err(format!(
                    "timed out waiting for marker {:?}; received so far: {got:?}",
                    String::from_utf8_lossy(marker)
                )
                .into());
            }
            match self.recv()? {
                ServerFrame::Control(ServerControl::Event { seq, event }) => {
                    self.events.push((seq, event));
                },
                ServerFrame::TerminalOutput {
                    tab_id: tid,
                    stream_offset,
                    data,
                } => {
                    let end = stream_offset + (data.len() as u64);
                    self.outputs
                        .entry(tid)
                        .or_default()
                        .extend_from_slice(&data);
                    self.send(&ClientFrame::TerminalAck {
                        tab_id: tid,
                        consumed_offset: end,
                    })?;
                },
                other => return Err(format!("unexpected frame while streaming: {other:?}").into()),
            }
        }
        Ok(())
    }
}

struct SpawnedAtcdDaemon {
    child: Child,
}

impl SpawnedAtcdDaemon {
    fn spawn(
        home_dir: &Path,
        xdg_config_home: &Path,
        xdg_state_home: &Path,
        explicit_serve_arg: bool,
        socket_path: &Path,
    ) -> Result<Self, Box<dyn core::error::Error>> {
        let exe = env!("CARGO_BIN_EXE_atcd");
        let mut cmd = Command::new(exe);
        if explicit_serve_arg {
            cmd.arg("serve");
        }
        cmd.env("HOME", home_dir)
            .env("XDG_CONFIG_HOME", xdg_config_home)
            .env("XDG_STATE_HOME", xdg_state_home)
            .env("SHELL", "/bin/sh")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());

        let mut child = cmd.spawn()?;
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if let Some(status) = child.try_wait()? {
                return Err(format!("atcd exited prematurely during startup: {status}").into());
            }
            if UnixStream::connect(socket_path).is_ok() {
                return Ok(Self { child });
            }
            std::thread::sleep(Duration::from_millis(15));
        }
        let _ = child.kill();
        let _ = child.wait();
        Err("timed out waiting for atcd serve to bind atcd.sock".into())
    }

    fn kill_and_reap(mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for SpawnedAtcdDaemon {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn free_loopback_port() -> Result<u16, std::io::Error> {
    let listener = TcpListener::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0))?;
    let port = listener.local_addr()?.port();
    drop(listener);
    Ok(port)
}

#[test]
fn real_atcd_binary_survives_sigkill_restart_streams_multi_client_and_recovers_simulated_reboot()
-> Result<(), Box<dyn core::error::Error>> {
    // Keep `/tmp` root concise so `holders/<uuid>.sock` stays well within macOS 104-byte `SUN_LEN`.
    let root = PathBuf::from(format!("/tmp/atc-bin-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);

    let home = root.join("h");
    let xdg_cfg = root.join("c");
    let xdg_state = root.join("s");
    fs::create_dir_all(&home)?;
    fs::create_dir_all(xdg_cfg.join("atc"))?;

    let mock_agy = root.join("mock-agy");
    fs::write(&mock_agy, "#!/bin/sh\nprintf 'agy 0.9.9-e2e\\n'\n")?;
    fs::set_permissions(&mock_agy, fs::Permissions::from_mode(0o755))?;

    let tcp_port = free_loopback_port()?;
    let toml_text = format!(
        "machine_name = \"e2e-node\"\n\n[listen]\nunix_socket = true\naddrs = [\"127.0.0.1\"]\nport = {tcp_port}\n\n[harnesses]\nagy = \"{}\"\n",
        mock_agy.display()
    );
    fs::write(xdg_cfg.join("atc/atcd.toml"), toml_text)?;

    let sock_path = xdg_state.join("atc/daemon/atcd.sock");
    let tcp_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), tcp_port);

    // 1. Launch `atcd` with zero CLI arguments (verifying `AtcdCommand::Serve` default mode!).
    let daemon_1 = SpawnedAtcdDaemon::spawn(&home, &xdg_cfg, &xdg_state, false, &sock_path)?;

    let mut unix_client = E2eClient::connect_unix(&sock_path)?;
    let (machine_1, boot_1) = unix_client.handshake()?;
    assert_eq!(machine_1, "e2e-node");
    assert!(!boot_1.is_empty());

    let mut tcp_client = E2eClient::connect_tcp(tcp_addr)?;
    let (machine_2, boot_2) = tcp_client.handshake()?;
    assert_eq!(machine_2, "e2e-node");
    assert_eq!(boot_2, boot_1);

    let ResponseBody::Harnesses { harnesses } = unix_client.call(RequestOp::ListHarnesses)? else {
        panic!("expected Harnesses");
    };
    assert_eq!(harnesses.len(), 2);
    assert_eq!(harnesses[0].harness, HarnessKind::Agy);
    assert!(harnesses[0].configured);
    assert_eq!(harnesses[0].version.as_deref(), Some("agy 0.9.9-e2e"));
    assert_eq!(harnesses[1].harness, HarnessKind::Opencode);
    assert!(!harnesses[1].configured);

    let ResponseBody::Snapshot {
        seq: init_seq,
        snapshot: init_snap,
    } = tcp_client.call(RequestOp::GetSnapshot)?
    else {
        panic!("expected Snapshot");
    };
    assert_eq!(init_snap.configured_harnesses, vec![HarnessKind::Agy]);
    let mut tcp_replica = SequencedSnapshot::try_new(init_seq, init_snap)?;

    let ResponseBody::Workspace(ws) = unix_client.call(RequestOp::CreateWorkspace {
        sub_path: HomeSubPath::try_new("e2e-space")?,
    })?
    else {
        panic!("expected Workspace");
    };

    let ResponseBody::Tab(tab) = unix_client.call(RequestOp::CreateTerminalTab {
        workspace_id: ws.workspace_id,
        cols: 100,
        rows: 30,
        pixel_w: 800,
        pixel_h: 480,
    })?
    else {
        panic!("expected Tab");
    };
    let tab_id = tab.tab_id;

    let ResponseBody::TerminalAttached { .. } =
        tcp_client.call(RequestOp::AttachTerminalTab { tab_id })?
    else {
        panic!("expected TerminalAttached");
    };

    // Start a gate-synchronized command that prints its shell PID and then waits until `atcd`
    // has been SIGKILLed before emitting its OSC 2 title and offline scrollback!
    unix_client.send(&ClientFrame::TerminalInput {
        tab_id,
        data: b"stty -echo\nk=SHPID_A; printf '\\n%s=%s:END\\n' \"$k\" \"$$\"\n(while [ ! -f .daemon-killed ]; do sleep 0.02; done; printf '\\033]2;survived-sigkill\\007\\nWHILE_DEAD_%s:END\\n' \"$$\" && touch .done) &\n".to_vec(),
    })?;

    unix_client.wait_for_output_marker(tab_id, b"SHPID_A=")?;
    tcp_client.wait_for_output_marker(tab_id, b"SHPID_A=")?;
    // Ensure trailing `:END` after `SHPID_A=` is present on `unix_client`.
    while extract_between(
        &String::from_utf8_lossy(&unix_client.outputs[&tab_id]),
        "SHPID_A=",
        ":END",
    )
    .is_none()
    {
        unix_client.wait_for_output_marker(tab_id, b":END")?;
    }

    let first_out = String::from_utf8_lossy(&unix_client.outputs[&tab_id]);
    let sh_pid_a = extract_between(&first_out, "SHPID_A=", ":END")
        .expect("SHPID_A")
        .to_owned();

    for (s, ev) in tcp_client.events.drain(..) {
        tcp_replica.apply(s, &ev)?;
    }
    assert_eq!(tcp_replica.snapshot().workspaces.len(), 1);
    assert_eq!(tcp_replica.snapshot().tabs.len(), 1);

    drop(unix_client);
    drop(tcp_client);

    // 2. Kill `atcd` with SIGKILL (`kill -9`), release `.daemon-killed`, and wait for the detached
    //    `atcd pty-holder` child shell to emit `WHILE_DEAD_<pid>:END` while zero coordinator is running!
    daemon_1.kill_and_reap();
    fs::write(home.join("e2e-space/.daemon-killed"), b"1")?;
    let done_marker_file = home.join("e2e-space/.done");
    let wait_deadline = Instant::now() + Duration::from_secs(4);
    while !done_marker_file.exists() {
        assert!(
            Instant::now() < wait_deadline,
            "detached pty-holder command did not complete while atcd was dead"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    std::thread::sleep(Duration::from_millis(60));

    // 3. Restart `atcd serve` (explicit `serve` subcommand) on the exact same `atcd.sock` and `tcp_port`!
    let daemon_2 = SpawnedAtcdDaemon::spawn(&home, &xdg_cfg, &xdg_state, true, &sock_path)?;
    let mut reconnect_client = E2eClient::connect_tcp(tcp_addr)?;
    let (_, boot_reconnected) = reconnect_client.handshake()?;
    assert_eq!(boot_reconnected, boot_1);

    let ResponseBody::Snapshot {
        snapshot: snap_after_kill,
        ..
    } = reconnect_client.call(RequestOp::GetSnapshot)?
    else {
        panic!("expected Snapshot");
    };
    assert_eq!(snap_after_kill.workspaces.len(), 1);
    assert_eq!(snap_after_kill.tabs.len(), 1);
    assert_eq!(snap_after_kill.tabs[0].tab_id, tab_id);
    assert_eq!(snap_after_kill.tabs[0].title, "survived-sigkill");

    let _ = reconnect_client.call(RequestOp::AttachTerminalTab { tab_id })?;
    reconnect_client.send(&ClientFrame::TerminalInput {
        tab_id,
        data: b"k=SHPID_B; printf '\\n%s=%s:END\\n' \"$k\" \"$$\"\n".to_vec(),
    })?;
    reconnect_client.wait_for_output_marker(tab_id, b"SHPID_B=")?;
    // Ensure the `:END` suffix after `SHPID_B=` has also arrived.
    let deadline_b = Instant::now() + IO_TIMEOUT;
    while extract_between(
        &String::from_utf8_lossy(&reconnect_client.outputs[&tab_id]),
        "SHPID_B=",
        ":END",
    )
    .is_none()
    {
        assert!(
            Instant::now() < deadline_b,
            "timed out waiting for SHPID_B=:END"
        );
        if let ServerFrame::TerminalOutput {
            tab_id: tid,
            stream_offset,
            data,
        } = reconnect_client.recv()?
        {
            let end = stream_offset + (data.len() as u64);
            reconnect_client
                .outputs
                .entry(tid)
                .or_default()
                .extend_from_slice(&data);
            reconnect_client.send(&ClientFrame::TerminalAck {
                tab_id: tid,
                consumed_offset: end,
            })?;
        }
    }

    let full_text = String::from_utf8_lossy(&reconnect_client.outputs[&tab_id]);
    assert!(
        full_text.contains(&format!("WHILE_DEAD_{sh_pid_a}:END")),
        "missing offline scrollback in replay: {full_text}"
    );
    let sh_pid_b = extract_between(&full_text, "SHPID_B=", ":END").expect("SHPID_B");
    assert_eq!(sh_pid_a, sh_pid_b);

    // Read `holder_pid` from `state.db` before stopping `daemon_2` so we can terminate the
    // prior-boot holder when simulating an OS reboot below.
    let db_path = xdg_state.join("atc/daemon/state.db");
    let raw_holder_pid: Option<i32> = {
        let conn = Connection::open(&db_path)?;
        conn.query_row(
            "SELECT holder_pid FROM tabs WHERE id = ?1",
            params![tab_id.to_string()],
            |row| row.get(0),
        )?
    };

    drop(reconnect_client);
    daemon_2.kill_and_reap();

    // 4. Simulate OS reboot: kill prior-boot processes and mutate `meta.boot_id` in `state.db`.
    if let Ok(sh_raw) = sh_pid_a.parse::<i32>() {
        let _ = kill(Pid::from_raw(sh_raw), Signal::SIGKILL);
    }
    if let Some(hpid) = raw_holder_pid {
        let _ = kill(Pid::from_raw(hpid), Signal::SIGKILL);
    }
    {
        let conn = Connection::open(&db_path)?;
        conn.execute(
            "UPDATE meta SET value = '00000000-0000-0000-0000-000000000001' WHERE key = 'boot_id'",
            [],
        )?;
    }

    let daemon_3 = SpawnedAtcdDaemon::spawn(&home, &xdg_cfg, &xdg_state, true, &sock_path)?;
    let mut post_reboot_client = E2eClient::connect_unix(&sock_path)?;
    let (_, boot_3) = post_reboot_client.handshake()?;
    assert_eq!(boot_3, boot_1);

    let ResponseBody::Snapshot {
        snapshot: post_reboot_snap,
        ..
    } = post_reboot_client.call(RequestOp::GetSnapshot)?
    else {
        panic!("expected Snapshot");
    };
    assert_eq!(post_reboot_snap.workspaces.len(), 1);
    assert_eq!(post_reboot_snap.workspaces[0].workspace_id, ws.workspace_id);
    assert!(post_reboot_snap.tabs.is_empty());
    assert_eq!(
        fs::read_dir(xdg_state.join("atc/daemon/holders"))?.count(),
        0
    );
    assert_eq!(
        fs::read_dir(xdg_state.join("atc/daemon/scrollback"))?.count(),
        0
    );

    drop(post_reboot_client);
    daemon_3.kill_and_reap();
    fs::remove_dir_all(&root)?;
    Ok(())
}

fn extract_between<'a>(text: &'a str, prefix: &str, suffix: &str) -> Option<&'a str> {
    let start = text.find(prefix)? + prefix.len();
    let rest = &text[start..];
    let end = rest.find(suffix)?;
    Some(&rest[..end])
}
