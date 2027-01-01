use {
    atc_protocol::TabId,
    atcd::{
        error::DaemonError,
        holder_ipc::encode_raw_frame,
        paths::AtcdPaths,
        terminal::{
            client::{HolderClient, HolderReader, HolderWriter},
            flow::{
                ClientInputFlow, HolderCommand, HolderEvent, HolderHello,
                MAX_PTY_INPUT_QUEUE_BYTES, TerminalWindowSize, encode_holder_command,
                encode_holder_command_parts, encode_holder_event_parts,
            },
            holder::{
                HolderShellCommand, PtyHolderLaunchSpec, spawn_pty_holder,
                terminate_session_process_groups,
            },
            ring_log::RingLog,
            stream::{DEFAULT_TERMINAL_TAB_TITLE, sanitize_replay_bytes},
        },
        transport::bind_private_unix_listener,
    },
    core::time::Duration,
    nix::{
        errno::Errno,
        sys::{
            signal::{Signal, kill, killpg},
            socket::{Shutdown as NixShutdown, shutdown as nix_shutdown},
        },
        unistd::{Pid, getpgid},
    },
    std::{
        collections::VecDeque,
        fs,
        os::fd::AsRawFd,
        path::{Path, PathBuf},
        time::Instant,
    },
    tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::UnixListener,
        sync::Barrier,
    },
};

const TEST_INPUT_CHUNK_LEN: usize = 4_096;

fn atcd_bin() -> &'static Path {
    Path::new(env!("CARGO_BIN_EXE_atcd"))
}

#[cfg(target_os = "linux")]
async fn wait_for_process_stopped(pid: Pid) {
    let stat_path = format!("/proc/{}/stat", pid.as_raw());
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        if let Ok(stat_text) = fs::read_to_string(&stat_path)
            && let Some(rparen) = stat_text.rfind(')')
            && stat_text[rparen + 1..]
                .split_whitespace()
                .next()
                .is_some_and(|s| s == "T" || s == "t")
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

#[cfg(not(target_os = "linux"))]
async fn wait_for_process_stopped(_pid: Pid) {
    tokio::time::sleep(Duration::from_millis(15)).await;
}

fn posix_cksum_crc32(data: &[u8]) -> u32 {
    fn byte_crc(val: u8) -> u32 {
        let mut c = u32::from(val) << 24;
        for _ in 0..8 {
            if (c & 0x8000_0000) != 0 {
                c = (c << 1) ^ 0x04C1_1DB7;
            } else {
                c <<= 1;
            }
        }
        c
    }

    let mut crc = 0_u32;
    for &b in data {
        let idx = ((crc >> 24) as u8) ^ b;
        crc = (crc << 8) ^ byte_crc(idx);
    }
    let mut n = data.len();
    while n > 0 {
        let b = (n & 0xFF) as u8;
        let idx = ((crc >> 24) as u8) ^ b;
        crc = (crc << 8) ^ byte_crc(idx);
        n >>= 8;
    }
    !crc
}

fn is_process_group_alive(pgid: Pid) -> bool {
    match killpg(pgid, None) {
        Ok(()) | Err(Errno::EPERM) => true,
        Err(Errno::ESRCH) | Err(_) => false,
    }
}

/// Flow-controlled async wrapper over split [`HolderReader`] / [`HolderWriter`] and
/// [`ClientInputFlow`], exercising multi-window pastes, `SIGSTOP` backpressure, and
/// `PtyInputClosed` delivery accounting cleanly under `tokio::select!`.
struct FlowControlledClient {
    reader: HolderReader,
    writer: HolderWriter,
    input_flow: ClientInputFlow,
    pending_events: VecDeque<HolderEvent>,
}

impl FlowControlledClient {
    async fn connect(socket_path: &Path) -> Result<(Self, HolderHello), DaemonError> {
        let (client, hello) = HolderClient::connect(socket_path).await?;
        let input_flow = ClientInputFlow::from_hello(&hello);
        let (reader, writer) = client.into_split();
        Ok((
            Self {
                reader,
                writer,
                input_flow,
                pending_events: VecDeque::new(),
            },
            hello,
        ))
    }

    fn available_input_window(&self) -> usize {
        self.input_flow.available_window()
    }

    fn is_pty_input_closed(&self) -> bool {
        self.input_flow.is_closed()
    }

    fn into_split(self) -> (HolderReader, HolderWriter) {
        (self.reader, self.writer)
    }

    fn observe_event(&mut self, event: HolderEvent) {
        self.input_flow.observe_event(&event);
        if !matches!(
            event,
            HolderEvent::InputConsumed { .. } | HolderEvent::PtyInputClosed { .. }
        ) {
            self.pending_events.push_back(event);
        }
    }

    async fn read_next_event(
        &mut self,
        timeout: Duration,
    ) -> Result<Option<HolderEvent>, DaemonError> {
        if let Some(evt) = self.pending_events.pop_front() {
            return Ok(Some(evt));
        }
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Err(DaemonError::Io {
                    context: "reading HolderEvent from pty-holder socket",
                    source: std::io::Error::from(std::io::ErrorKind::TimedOut),
                });
            }
            let event = tokio::time::timeout(deadline - now, self.reader.next_event())
                .await
                .map_err(|_| DaemonError::Io {
                    context: "reading HolderEvent from pty-holder socket",
                    source: std::io::Error::from(std::io::ErrorKind::TimedOut),
                })??;
            match event {
                Some(evt) => {
                    self.observe_event(evt);
                    if let Some(user_evt) = self.pending_events.pop_front() {
                        return Ok(Some(user_evt));
                    }
                },
                None => return Ok(None),
            }
        }
    }

    async fn wait_for_pty_input_closed(&mut self, timeout: Duration) -> Result<(), DaemonError> {
        let deadline = tokio::time::Instant::now() + timeout;
        while !self.input_flow.is_closed() {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Err(DaemonError::Io {
                    context: "waiting for HolderEvent::PtyInputClosed",
                    source: std::io::Error::from(std::io::ErrorKind::TimedOut),
                });
            }
            match tokio::time::timeout(deadline - now, self.reader.next_event())
                .await
                .map_err(|_| DaemonError::Io {
                    context: "waiting for HolderEvent::PtyInputClosed",
                    source: std::io::Error::from(std::io::ErrorKind::TimedOut),
                })?? {
                Some(evt) => self.observe_event(evt),
                None => break,
            }
        }
        Ok(())
    }

    async fn drain_until_eof(&mut self, timeout: Duration) -> Result<(), DaemonError> {
        let deadline = tokio::time::Instant::now() + timeout;
        while tokio::time::Instant::now() < deadline {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if self.read_next_event(remaining).await?.is_none() {
                return Ok(());
            }
        }
        Err(DaemonError::Io {
            context: "waiting for pty-holder EOF",
            source: std::io::Error::from(std::io::ErrorKind::TimedOut),
        })
    }

    async fn send_resize(&mut self, size: TerminalWindowSize) -> Result<(), DaemonError> {
        self.writer.send_resize(size).await
    }

    fn queue_resize(&mut self, size: TerminalWindowSize) -> Result<(), DaemonError> {
        self.writer.queue_command(&HolderCommand::Resize(size))
    }

    async fn send_shutdown(&mut self) -> Result<(), DaemonError> {
        self.writer.send_shutdown().await
    }

    fn try_send_input(&mut self, bytes: &[u8]) -> Result<usize, DaemonError> {
        self.try_send_input_from_offset(bytes, 0)
    }

    fn try_send_input_from_offset(
        &mut self,
        bytes: &[u8],
        prior_sent: usize,
    ) -> Result<usize, DaemonError> {
        let _ = self.writer.try_flush_pending()?;
        if let Some(latched) = self.input_flow.take_closed_undelivered() {
            if !bytes.is_empty() {
                return Err(DaemonError::PtyInputClosed {
                    accepted_bytes: prior_sent.saturating_sub(latched),
                    undelivered_bytes: latched.saturating_add(bytes.len()),
                });
            }
            return Ok(0);
        }
        if bytes.is_empty()
            || self.writer.has_pending_bytes()
            || self.input_flow.available_window() == 0
        {
            return Ok(0);
        }

        let mut sent = 0_usize;
        while sent < bytes.len()
            && !self.writer.has_pending_bytes()
            && self.input_flow.available_window() > 0
        {
            let req = bytes.len() - sent;
            let chunk_len = match self.input_flow.reserve_chunk(req, TEST_INPUT_CHUNK_LEN) {
                Ok(0) => break,
                Ok(n) => n,
                Err(latched) => {
                    let total_sent = prior_sent.saturating_add(sent);
                    return Err(DaemonError::PtyInputClosed {
                        accepted_bytes: total_sent.saturating_sub(latched),
                        undelivered_bytes: latched.saturating_add(req),
                    });
                },
            };
            self.writer.queue_command(&HolderCommand::Input(
                bytes[sent..sent + chunk_len].to_vec(),
            ))?;
            sent += chunk_len;
            if !self.writer.try_flush_pending()? {
                break;
            }
        }
        Ok(sent)
    }

    async fn send_input(&mut self, bytes: &[u8], timeout: Duration) -> Result<(), DaemonError> {
        self.send_input_from_offset(bytes, 0, timeout).await
    }

    async fn send_input_from_offset(
        &mut self,
        bytes: &[u8],
        prior_sent: usize,
        timeout: Duration,
    ) -> Result<(), DaemonError> {
        if bytes.is_empty() {
            return Ok(());
        }
        if let Some(latched) = self.input_flow.take_closed_undelivered() {
            return Err(DaemonError::PtyInputClosed {
                accepted_bytes: prior_sent.saturating_sub(latched),
                undelivered_bytes: latched.saturating_add(bytes.len()),
            });
        }

        let deadline = tokio::time::Instant::now() + timeout;
        let mut sent_local = 0_usize;

        loop {
            if !self.writer.has_pending_bytes() && sent_local < bytes.len() {
                let accepted = self.try_send_input_from_offset(
                    &bytes[sent_local..],
                    prior_sent.saturating_add(sent_local),
                )?;
                sent_local += accepted;
            }

            if sent_local == bytes.len() && !self.writer.has_pending_bytes() {
                return Ok(());
            }

            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Err(DaemonError::PtyInputBackpressure {
                    sent_bytes: sent_local,
                    remaining_bytes: bytes.len() - sent_local,
                    detail: "timed out sending PTY input under backpressure".to_owned(),
                });
            }
            let remaining_wait = deadline - now;
            let has_pending = self.writer.has_pending_bytes();

            let reader = &mut self.reader;
            let writer = &mut self.writer;

            enum Step {
                Read(Result<Option<HolderEvent>, DaemonError>),
                Flushed(Result<(), DaemonError>),
            }

            let step = tokio::time::timeout(remaining_wait, async {
                if has_pending {
                    tokio::select! {
                        evt = reader.next_event() => Step::Read(evt),
                        res = writer.flush_pending() => Step::Flushed(res),
                    }
                } else {
                    Step::Read(reader.next_event().await)
                }
            })
            .await;

            match step {
                Err(_) => {
                    return Err(DaemonError::PtyInputBackpressure {
                        sent_bytes: sent_local,
                        remaining_bytes: bytes.len() - sent_local,
                        detail: "timed out waiting for PTY input progress".to_owned(),
                    });
                },
                Ok(Step::Flushed(res)) => {
                    res?;
                },
                Ok(Step::Read(Ok(Some(evt)))) => {
                    self.observe_event(evt);
                    if let Some(latched) = self.input_flow.take_closed_undelivered() {
                        let total_sent = prior_sent.saturating_add(sent_local);
                        return Err(DaemonError::PtyInputClosed {
                            accepted_bytes: total_sent.saturating_sub(latched),
                            undelivered_bytes: latched.saturating_add(bytes.len() - sent_local),
                        });
                    }
                },
                Ok(Step::Read(Ok(None))) => {
                    return Err(DaemonError::PtyInputBackpressure {
                        sent_bytes: sent_local,
                        remaining_bytes: bytes.len() - sent_local,
                        detail: "pty-holder closed socket while waiting for PTY input progress"
                            .to_owned(),
                    });
                },
                Ok(Step::Read(Err(err))) => return Err(err),
            }
        }
    }
}

#[tokio::test]
async fn detached_pty_holder_survives_disconnect_drains_ringlog_scans_osc_resizes_and_reattaches()
-> Result<(), Box<dyn core::error::Error>> {
    let root = PathBuf::from(format!("/tmp/atc-iph1-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let ws_dir = root.join("ws");
    fs::create_dir_all(&ws_dir)?;

    let paths = AtcdPaths::from_roots(root.clone(), root.join("cfg"), root.join("st"));
    paths.ensure_state_dirs()?;

    let tab_id = TabId::from_bytes([0x01; 16]);
    let holder_sock = paths.holder_socket_path(tab_id);
    let scrollback_dir = paths.tab_scrollback_dir(tab_id);

    let spec = PtyHolderLaunchSpec {
        tab_id,
        workspace_dir: ws_dir,
        holder_socket_path: holder_sock.clone(),
        scrollback_dir: scrollback_dir.clone(),
        initial_size: TerminalWindowSize {
            cols: 90,
            rows: 30,
            pixel_w: 900,
            pixel_h: 600,
        },
        shell: HolderShellCommand::Custom {
            program: PathBuf::from("/bin/sh"),
            args: Vec::new(),
            attach_ctty: true,
        },
        max_segment_payload_len: 4096,
        shutdown_grace_ms: 500,
    };

    let spawned = spawn_pty_holder(atcd_bin(), &spec)?;
    let holder_pid = spawned.holder_pid;
    let mut holder_child = spawned.child;

    let (mut client1, hello1) = FlowControlledClient::connect(&holder_sock).await?;
    assert_eq!(hello1.tab_id, tab_id);
    assert_eq!(hello1.holder_pid, holder_pid.as_raw());
    assert_eq!(hello1.current_title, "Terminal");
    assert!(!hello1.pty_input_closed);

    // 1. Verify `/dev/tty`, initial `stty size` (`30 90`), and `OSC 2` title detection.
    client1
        .send_input(
            b"printf '\\033]2;Phase2-Shell\\007'; pwd; test -c /dev/tty && printf 'TTY_%s\\n' OK; stty size\n",
            Duration::from_secs(5),
        )
        .await?;

    let mut saw_title = false;
    let mut live_acc = String::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if let Some(evt) = client1.read_next_event(Duration::from_secs(5)).await? {
            match evt {
                HolderEvent::Output { data, .. } => {
                    live_acc.push_str(&String::from_utf8_lossy(&data));
                },
                HolderEvent::TitleChanged { title } if title == "Phase2-Shell" => {
                    saw_title = true;
                },
                _ => {},
            }
            if saw_title && live_acc.contains("TTY_OK") && live_acc.contains("30 90") {
                break;
            }
        }
    }
    assert!(saw_title);
    assert!(live_acc.contains("TTY_OK"));
    assert!(live_acc.contains("30 90"));

    // 2. Resize PTY to `50` rows x `140` cols and verify `TIOCGWINSZ` inside the shell.
    client1
        .send_resize(TerminalWindowSize {
            cols: 140,
            rows: 50,
            pixel_w: 1400,
            pixel_h: 1000,
        })
        .await?;
    client1
        .send_input(b"stty size\n", Duration::from_secs(5))
        .await?;
    while Instant::now() < deadline && !live_acc.contains("50 140") {
        if let Some(HolderEvent::Output { data, .. }) =
            client1.read_next_event(Duration::from_secs(5)).await?
        {
            live_acc.push_str(&String::from_utf8_lossy(&data));
        }
    }
    assert!(live_acc.contains("50 140"));

    // 3. Emit output + `OSC 0` title update while zero coordinator is connected.
    client1
        .send_input(
            b"sleep 0.15; printf '\\033]0;DetachedTitle\\007'; printf 'WHILE_%s\\n' DISCONNECTED_MARKER\n",
            Duration::from_secs(5),
        )
        .await?;
    drop(client1);

    let wait_deadline = Instant::now() + Duration::from_secs(5);
    let mut ring_has_marker = false;
    while Instant::now() < wait_deadline {
        let snap = RingLog::read_retained_from_dir(&scrollback_dir)?;
        if String::from_utf8_lossy(&snap.bytes).contains("WHILE_DISCONNECTED_MARKER") {
            ring_has_marker = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(ring_has_marker);

    // 4. Reconnect as `client2` and verify updated title, replay bytes, and live interactivity.
    let (mut client2, hello2) = FlowControlledClient::connect(&holder_sock).await?;
    assert_eq!(hello2.current_title, "DetachedTitle");
    assert_eq!(hello2.child_exit_code, None);

    let sanitized = sanitize_replay_bytes(
        &RingLog::read_retained_up_to(&scrollback_dir, Some(hello2.ring_end_offset))?.bytes,
        false,
    );
    assert!(String::from_utf8_lossy(&sanitized).contains("WHILE_DISCONNECTED_MARKER"));

    client2
        .send_input(
            b"printf 'AFTER_%s\\n' REATTACH_OK\n",
            Duration::from_secs(5),
        )
        .await?;
    let mut post_reattach = String::new();
    let reattach_deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < reattach_deadline && !post_reattach.contains("AFTER_REATTACH_OK") {
        if let Some(HolderEvent::Output { data, .. }) =
            client2.read_next_event(Duration::from_secs(5)).await?
        {
            post_reattach.push_str(&String::from_utf8_lossy(&data));
        }
    }
    assert!(post_reattach.contains("AFTER_REATTACH_OK"));

    client2.send_shutdown().await?;
    client2.drain_until_eof(Duration::from_secs(5)).await?;
    drop(client2);

    assert!(holder_child.wait()?.success());
    assert!(!holder_sock.exists());

    fs::remove_dir_all(&root)?;
    Ok(())
}

#[tokio::test]
async fn shutdown_escalates_across_shell_and_separate_foreground_job_process_groups()
-> Result<(), Box<dyn core::error::Error>> {
    let root = PathBuf::from(format!("/tmp/atc-iph2-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let ws_dir = root.join("ws");
    fs::create_dir_all(&ws_dir)?;

    let paths = AtcdPaths::from_roots(root.clone(), root.join("cfg"), root.join("st"));
    paths.ensure_state_dirs()?;

    // Part A: Same-group stubborn background child ignoring `SIGHUP` + `SIGTERM` respects grace timeout.
    let tab_a = TabId::from_bytes([0x02; 16]);
    let sock_a = paths.holder_socket_path(tab_a);
    let spec_a = PtyHolderLaunchSpec {
        tab_id: tab_a,
        workspace_dir: ws_dir.clone(),
        holder_socket_path: sock_a.clone(),
        scrollback_dir: paths.tab_scrollback_dir(tab_a),
        initial_size: TerminalWindowSize::default(),
        shell: HolderShellCommand::Custom {
            program: PathBuf::from("/bin/sh"),
            args: vec![
                "-c".to_owned(),
                "trap '' HUP TERM; (trap '' HUP TERM; while :; do sleep 1; done) & printf '\\nBG_PID=%s:READY\\n' \"$!\"; wait".to_owned(),
            ],
            attach_ctty: true,
        },
        max_segment_payload_len: 4096,
        shutdown_grace_ms: 200,
    };

    let mut holder_a = spawn_pty_holder(atcd_bin(), &spec_a)?.child;
    let (mut client_a, hello_a) = FlowControlledClient::connect(&sock_a).await?;
    let shell_pgid_a = Pid::from_raw(i32::try_from(hello_a.shell_pid)?);

    let mut out_a = String::new();
    let mut bg_pid: Option<Pid> = None;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && bg_pid.is_none() {
        if let Some(HolderEvent::Output { data, .. }) =
            client_a.read_next_event(Duration::from_secs(5)).await?
        {
            out_a.push_str(&String::from_utf8_lossy(&data));
            for line in out_a.lines() {
                if let Some(idx) = line.find("BG_PID=")
                    && let Some((digits, _)) = line[idx + "BG_PID=".len()..].split_once(":READY")
                    && !digits.is_empty()
                    && digits.chars().all(|ch| ch.is_ascii_digit())
                    && let Ok(parsed) = digits.parse::<i32>()
                {
                    bg_pid = Some(Pid::from_raw(parsed));
                }
            }
        }
    }
    let bg_pid = bg_pid.expect("stubborn background child PID should be printed");

    let started_a = Instant::now();
    client_a.send_shutdown().await?;
    client_a.drain_until_eof(Duration::from_secs(5)).await?;
    assert!(started_a.elapsed() >= Duration::from_millis(180));
    assert!(holder_a.wait()?.success());
    assert_eq!(kill(bg_pid, None), Err(Errno::ESRCH));
    assert_eq!(killpg(shell_pgid_a, None), Err(Errno::ESRCH));
    assert!(!sock_a.exists());

    // Part B: Job-control shell (`/bin/sh -m`) placing foreground job in `fg_pgid != shell_pgid`.
    let tab_b = TabId::from_bytes([0x03; 16]);
    let sock_b = paths.holder_socket_path(tab_b);
    let spec_b = PtyHolderLaunchSpec {
        tab_id: tab_b,
        workspace_dir: ws_dir,
        holder_socket_path: sock_b.clone(),
        scrollback_dir: paths.tab_scrollback_dir(tab_b),
        initial_size: TerminalWindowSize::default(),
        shell: HolderShellCommand::Custom {
            program: PathBuf::from("/bin/sh"),
            args: vec!["-m".to_owned()],
            attach_ctty: true,
        },
        max_segment_payload_len: 4096,
        shutdown_grace_ms: 200,
    };

    let mut holder_b = spawn_pty_holder(atcd_bin(), &spec_b)?.child;
    let (mut client_b, hello_b) = FlowControlledClient::connect(&sock_b).await?;
    let shell_pgid_b = Pid::from_raw(i32::try_from(hello_b.shell_pid)?);

    client_b
        .send_input(
            b"/bin/sh -c 'trap \"\" HUP TERM; printf \"\\nFG_JOB=%s:READY\\n\" \"$$\"; while :; do sleep 1; done'\n",
            Duration::from_secs(5),
        )
        .await?;

    let mut out_b = String::new();
    let mut fg_pid: Option<Pid> = None;
    let deadline_b = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline_b && fg_pid.is_none() {
        if let Some(HolderEvent::Output { data, .. }) =
            client_b.read_next_event(Duration::from_secs(5)).await?
        {
            out_b.push_str(&String::from_utf8_lossy(&data));
            for line in out_b.lines() {
                if let Some(idx) = line.find("FG_JOB=")
                    && let Some((digits, _)) = line[idx + "FG_JOB=".len()..].split_once(":READY")
                    && !digits.is_empty()
                    && digits.chars().all(|ch| ch.is_ascii_digit())
                    && let Ok(parsed) = digits.parse::<i32>()
                {
                    fg_pid = Some(Pid::from_raw(parsed));
                }
            }
        }
    }
    let fg_pid = fg_pid.expect("foreground job PID should be printed");
    let fg_pgid = getpgid(Some(fg_pid))?;
    assert_ne!(fg_pgid, shell_pgid_b);

    client_b.send_shutdown().await?;
    client_b.drain_until_eof(Duration::from_secs(5)).await?;
    assert!(holder_b.wait()?.success());
    assert_eq!(kill(fg_pid, None), Err(Errno::ESRCH));
    assert_eq!(killpg(fg_pgid, None), Err(Errno::ESRCH));
    assert!(!sock_b.exists());

    fs::remove_dir_all(&root)?;
    Ok(())
}

#[tokio::test]
async fn large_paste_during_temporary_stdin_pause_delivers_all_bytes_losslessly()
-> Result<(), Box<dyn core::error::Error>> {
    let root = PathBuf::from(format!("/tmp/atc-iph3-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let ws_dir = root.join("ws");
    fs::create_dir_all(&ws_dir)?;

    let paths = AtcdPaths::from_roots(root.clone(), root.join("cfg"), root.join("st"));
    paths.ensure_state_dirs()?;

    let tab_id = TabId::from_bytes([0x04; 16]);
    let holder_sock = paths.holder_socket_path(tab_id);

    let paste_len = 1_572_864_usize;
    let paste_payload: Vec<u8> = (0..paste_len)
        .map(|i| ((i.wrapping_mul(31).wrapping_add(i >> 7)) % 95) as u8 + 32)
        .collect();
    let expected_crc = posix_cksum_crc32(&paste_payload);

    let script = format!(
        "stty -icanon -echo min 1 time 0; printf '\\nPAUSE_READY\\n'; sleep 0.3; out=$(head -c {paste_len} | cksum); printf '\\nCKSUM=%s:DONE\\n' \"$out\""
    );
    let spec = PtyHolderLaunchSpec {
        tab_id,
        workspace_dir: ws_dir,
        holder_socket_path: holder_sock.clone(),
        scrollback_dir: paths.tab_scrollback_dir(tab_id),
        initial_size: TerminalWindowSize::default(),
        shell: HolderShellCommand::Custom {
            program: PathBuf::from("/bin/sh"),
            args: vec!["-c".to_owned(), script],
            attach_ctty: true,
        },
        max_segment_payload_len: 65_536,
        shutdown_grace_ms: 100,
    };

    let mut holder_child = spawn_pty_holder(atcd_bin(), &spec)?.child;
    let (mut client, hello) = FlowControlledClient::connect(&holder_sock).await?;
    assert_eq!(
        hello.input_queue_capacity as usize,
        MAX_PTY_INPUT_QUEUE_BYTES
    );
    assert_eq!(
        hello.input_queue_available as usize,
        MAX_PTY_INPUT_QUEUE_BYTES
    );

    let mut out = String::new();
    let ready_deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < ready_deadline && !out.contains("PAUSE_READY") {
        if let Some(HolderEvent::Output { data, .. }) =
            client.read_next_event(Duration::from_secs(5)).await?
        {
            out.push_str(&String::from_utf8_lossy(&data));
        }
    }
    assert!(out.contains("PAUSE_READY"));

    client
        .send_input(&paste_payload, Duration::from_secs(10))
        .await?;

    let mut observed_cksum: Option<(u32, usize)> = None;
    let finish_deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < finish_deadline && observed_cksum.is_none() {
        if let Some(HolderEvent::Output { data, .. }) =
            client.read_next_event(Duration::from_secs(10)).await?
        {
            out.push_str(&String::from_utf8_lossy(&data));
            for line in out.lines() {
                if let Some(idx) = line.find("CKSUM=")
                    && let Some((raw, _)) = line[idx + "CKSUM=".len()..].split_once(":DONE")
                {
                    let mut parts = raw.split_whitespace();
                    if let (Some(crc_s), Some(len_s)) = (parts.next(), parts.next())
                        && let (Ok(crc), Ok(len)) = (crc_s.parse::<u32>(), len_s.parse::<usize>())
                    {
                        observed_cksum = Some((crc, len));
                    }
                }
            }
        }
    }
    assert_eq!(observed_cksum, Some((expected_crc, paste_len)));

    client.send_shutdown().await?;
    client.drain_until_eof(Duration::from_secs(5)).await?;
    drop(client);
    assert!(holder_child.wait()?.success());

    fs::remove_dir_all(&root)?;
    Ok(())
}

#[tokio::test]
async fn backpressure_paused_holder_output_flood_and_credit_violations_keep_controls_responsive()
-> Result<(), Box<dyn core::error::Error>> {
    struct ResumeOnDrop(Pid);
    impl Drop for ResumeOnDrop {
        fn drop(&mut self) {
            let _ = kill(self.0, Signal::SIGCONT);
        }
    }

    let root = PathBuf::from(format!("/tmp/atc-iph4-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let ws_dir = root.join("ws");
    fs::create_dir_all(&ws_dir)?;

    let paths = AtcdPaths::from_roots(root.clone(), root.join("cfg"), root.join("st"));
    paths.ensure_state_dirs()?;

    // 1. Unread stdin + paused holder (`SIGSTOP`/`SIGCONT`): non-blocking paste never blocks,
    //    timed-out write preserves framing in `HolderWriter`, and `Resize` + `Shutdown` execute cleanly.
    let tab_1 = TabId::from_bytes([0x05; 16]);
    let sock_1 = paths.holder_socket_path(tab_1);
    let spec_1 = PtyHolderLaunchSpec {
        tab_id: tab_1,
        workspace_dir: ws_dir.clone(),
        holder_socket_path: sock_1.clone(),
        scrollback_dir: paths.tab_scrollback_dir(tab_1),
        initial_size: TerminalWindowSize::default(),
        shell: HolderShellCommand::Custom {
            program: PathBuf::from("/bin/sh"),
            args: vec![
                "-c".to_owned(),
                "stty -icanon -echo; printf 'READY_BACKPRESSURE\\n'; sleep 60".to_owned(),
            ],
            attach_ctty: true,
        },
        max_segment_payload_len: 4096,
        shutdown_grace_ms: 100,
    };

    let spawned_1 = spawn_pty_holder(atcd_bin(), &spec_1)?;
    let raw_pid_1 = Pid::from_raw(spawned_1.holder_pid.as_raw());
    let mut holder_1 = spawned_1.child;
    let (mut client_1, _) = FlowControlledClient::connect(&sock_1).await?;

    let mut out_1 = String::new();
    let deadline_1 = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline_1 && !out_1.contains("READY_BACKPRESSURE") {
        if let Some(HolderEvent::Output { data, .. }) =
            client_1.read_next_event(Duration::from_secs(5)).await?
        {
            out_1.push_str(&String::from_utf8_lossy(&data));
        }
    }
    assert!(out_1.contains("READY_BACKPRESSURE"));

    // Pause `pty-holder` (`SIGSTOP`) and wait until scheduler stops it before saturating send buffer.
    kill(raw_pid_1, Signal::SIGSTOP)?;
    let guard = ResumeOnDrop(raw_pid_1);
    wait_for_process_stopped(raw_pid_1).await;

    let started_nb = Instant::now();
    let chunk = vec![b'p'; 65_536];
    let mut nb_accepted = 0_usize;
    for _ in 0..24 {
        let n = client_1.try_send_input(&chunk)?;
        nb_accepted += n;
        if n == 0 {
            break;
        }
    }
    assert!(started_nb.elapsed() < Duration::from_millis(250));
    assert!(nb_accepted < MAX_PTY_INPUT_QUEUE_BYTES);
    assert_eq!(client_1.try_send_input(&chunk)?, 0);

    assert!(matches!(
        client_1.send_input(&chunk, Duration::from_millis(50)).await,
        Err(DaemonError::PtyInputBackpressure { .. })
    ));

    // Queue `Resize` behind the partial `Input` tail while holder is still paused, then resume (`SIGCONT`).
    client_1.queue_resize(TerminalWindowSize {
        cols: 110,
        rows: 36,
        pixel_w: 1100,
        pixel_h: 720,
    })?;
    kill(raw_pid_1, Signal::SIGCONT)?;
    drop(guard);

    // Saturate the remaining `1`-MiB holder input queue while `sleep 60` leaves stdin unread.
    let paste = vec![b'x'; 1_572_864];
    match client_1
        .send_input(&paste, Duration::from_millis(250))
        .await
    {
        Err(DaemonError::PtyInputBackpressure {
            sent_bytes,
            remaining_bytes,
            ..
        }) => {
            assert!(nb_accepted + sent_bytes >= MAX_PTY_INPUT_QUEUE_BYTES);
            assert_eq!(sent_bytes + remaining_bytes, paste.len());
        },
        other => panic!("expected PtyInputBackpressure, got {other:?}"),
    }
    assert_eq!(client_1.available_input_window(), 0);
    assert_eq!(client_1.try_send_input(&chunk)?, 0);

    // Raw peer violating the credit window is disconnected cleanly without wedging `pty-holder`.
    let (mut raw_reader, mut raw_writer) = client_1.into_split();
    let _ = raw_writer
        .send_command(&HolderCommand::Input(vec![b'z'; 4096]))
        .await;
    let mut hit_disconnect = false;
    let disc_deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < disc_deadline {
        match tokio::time::timeout(Duration::from_millis(500), raw_reader.next_event()).await {
            Ok(Ok(None)) | Ok(Err(_)) => {
                hit_disconnect = true;
                break;
            },
            Ok(Ok(Some(_))) => {},
            Err(_) => {},
        }
    }
    assert!(hit_disconnect);
    drop((raw_reader, raw_writer));

    // Reconnect a compliant coordinator: `HolderHello` advertises `input_queue_available == 0`,
    // and `Resize` + `Shutdown` execute immediately!
    let (mut client_1b, hello_1b) = FlowControlledClient::connect(&sock_1).await?;
    assert_eq!(hello_1b.input_queue_available, 0);
    client_1b
        .send_resize(TerminalWindowSize {
            cols: 120,
            rows: 40,
            pixel_w: 1200,
            pixel_h: 800,
        })
        .await?;
    client_1b.send_shutdown().await?;
    client_1b.drain_until_eof(Duration::from_secs(5)).await?;
    assert!(holder_1.wait()?.success());
    assert!(!sock_1.exists());

    // 2. Continuous PTY output flood never starves coordinator reattachment or shutdown.
    let tab_2 = TabId::from_bytes([0x06; 16]);
    let sock_2 = paths.holder_socket_path(tab_2);
    let spec_2 = PtyHolderLaunchSpec {
        tab_id: tab_2,
        workspace_dir: ws_dir,
        holder_socket_path: sock_2.clone(),
        scrollback_dir: paths.tab_scrollback_dir(tab_2),
        initial_size: TerminalWindowSize::default(),
        shell: HolderShellCommand::Custom {
            program: PathBuf::from("/bin/sh"),
            args: vec![
                "-c".to_owned(),
                "while :; do printf 'FLOOD_CHUNK_0123456789ABCDEF_0123456789ABCDEF\\n'; done"
                    .to_owned(),
            ],
            attach_ctty: true,
        },
        max_segment_payload_len: 65_536,
        shutdown_grace_ms: 100,
    };

    let mut holder_2 = spawn_pty_holder(atcd_bin(), &spec_2)?.child;
    let (mut flood_c1, _) = FlowControlledClient::connect(&sock_2).await?;
    let mut saw_flood = false;
    let flood_deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < flood_deadline && !saw_flood {
        if let Some(HolderEvent::Output { data, .. }) =
            flood_c1.read_next_event(Duration::from_secs(5)).await?
            && String::from_utf8_lossy(&data).contains("FLOOD_CHUNK")
        {
            saw_flood = true;
        }
    }
    assert!(saw_flood);
    drop(flood_c1);

    let (mut flood_c2, _) = FlowControlledClient::connect(&sock_2).await?;
    flood_c2.send_shutdown().await?;
    flood_c2.drain_until_eof(Duration::from_secs(5)).await?;
    assert!(holder_2.wait()?.success());
    assert!(!sock_2.exists());

    fs::remove_dir_all(&root)?;
    Ok(())
}

#[tokio::test]
async fn reconnect_after_child_closes_tty_streams_while_still_alive_rejects_input_immediately()
-> Result<(), Box<dyn core::error::Error>> {
    let root = PathBuf::from(format!("/tmp/atc-iph5-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let ws_dir = root.join("ws");
    fs::create_dir_all(&ws_dir)?;

    let paths = AtcdPaths::from_roots(root.clone(), root.join("cfg"), root.join("st"));
    paths.ensure_state_dirs()?;

    let tab_id = TabId::from_bytes([0x07; 16]);
    let holder_sock = paths.holder_socket_path(tab_id);

    let spec = PtyHolderLaunchSpec {
        tab_id,
        workspace_dir: ws_dir,
        holder_socket_path: holder_sock.clone(),
        scrollback_dir: paths.tab_scrollback_dir(tab_id),
        initial_size: TerminalWindowSize::default(),
        shell: HolderShellCommand::Custom {
            program: PathBuf::from("/bin/sh"),
            args: vec![
                "-c".to_owned(),
                "printf 'DETACH_TTY_NOW\\n'; exec </dev/null >/dev/null 2>/dev/null; sleep 60"
                    .to_owned(),
            ],
            // On macOS XNU, a live session leader's `s_ttyvp` controlling-terminal vnode reference
            // prevents `ptsclose` after redirecting fds 0/1/2 (and XNU rejects `TIOCNOTTY` on a
            // session leader with `EINVAL`), whereas Linux delivers subsidiary EOF immediately.
            attach_ctty: cfg!(not(target_os = "macos")),
        },
        max_segment_payload_len: 4096,
        shutdown_grace_ms: 100,
    };

    let mut holder_child = spawn_pty_holder(atcd_bin(), &spec)?.child;
    let (mut client1, _) = FlowControlledClient::connect(&holder_sock).await?;

    let mut out = String::new();
    let ready_deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < ready_deadline && !out.contains("DETACH_TTY_NOW") {
        if let Some(HolderEvent::Output { data, .. }) =
            client1.read_next_event(Duration::from_secs(5)).await?
        {
            out.push_str(&String::from_utf8_lossy(&data));
        }
    }
    assert!(out.contains("DETACH_TTY_NOW"));

    client1
        .wait_for_pty_input_closed(Duration::from_secs(5))
        .await?;
    assert!(client1.is_pty_input_closed());
    assert!(matches!(
        client1.send_input(b"x", Duration::from_millis(250)).await,
        Err(DaemonError::PtyInputClosed { .. })
    ));
    drop(client1);

    // Reconnect `client2` while `sleep 60` remains alive (`child_exit_code == None`).
    let (mut client2, hello2) = FlowControlledClient::connect(&holder_sock).await?;
    assert_eq!(hello2.child_exit_code, None);
    assert!(hello2.pty_input_closed);
    assert_eq!(hello2.input_queue_available, 0);
    assert!(client2.is_pty_input_closed());

    let started_reject = Instant::now();
    assert!(matches!(
        client2.try_send_input(b"hello"),
        Err(DaemonError::PtyInputClosed {
            accepted_bytes: 0,
            undelivered_bytes: 5,
        })
    ));
    assert!(matches!(
        client2.send_input(b"hello", Duration::from_secs(2)).await,
        Err(DaemonError::PtyInputClosed {
            accepted_bytes: 0,
            undelivered_bytes: 5,
        })
    ));
    assert!(started_reject.elapsed() < Duration::from_millis(250));

    client2.send_shutdown().await?;
    client2.drain_until_eof(Duration::from_secs(5)).await?;
    drop(client2);

    assert!(holder_child.wait()?.success());
    assert!(!holder_sock.exists());

    fs::remove_dir_all(&root)?;
    Ok(())
}

#[tokio::test]
async fn shutdown_from_disconnecting_client_succeeds_across_read_budgets_during_output_flood()
-> Result<(), Box<dyn core::error::Error>> {
    let root = PathBuf::from(format!("/tmp/atc-iph6-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let ws_dir = root.join("ws");
    fs::create_dir_all(&ws_dir)?;

    let paths = AtcdPaths::from_roots(root.clone(), root.join("cfg"), root.join("st"));
    paths.ensure_state_dirs()?;

    let tab_id = TabId::from_bytes([0x08; 16]);
    let holder_sock = paths.holder_socket_path(tab_id);

    let spec = PtyHolderLaunchSpec {
        tab_id,
        workspace_dir: ws_dir,
        holder_socket_path: holder_sock.clone(),
        scrollback_dir: paths.tab_scrollback_dir(tab_id),
        initial_size: TerminalWindowSize::default(),
        shell: HolderShellCommand::Custom {
            program: PathBuf::from("/bin/sh"),
            args: vec![
                "-c".to_owned(),
                "while :; do printf 'FLOOD_LINE_0123456789ABCDEF_0123456789ABCDEF\\n'; done"
                    .to_owned(),
            ],
            attach_ctty: true,
        },
        max_segment_payload_len: 65_536,
        shutdown_grace_ms: 100,
    };

    let mut holder_child = spawn_pty_holder(atcd_bin(), &spec)?.child;
    let (mut client, _) = FlowControlledClient::connect(&holder_sock).await?;

    let mut saw_flood = false;
    let ready_deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < ready_deadline && !saw_flood {
        if let Some(HolderEvent::Output { data, .. }) =
            client.read_next_event(Duration::from_secs(5)).await?
            && String::from_utf8_lossy(&data).contains("FLOOD_LINE")
        {
            saw_flood = true;
        }
    }
    assert!(saw_flood);

    // Split into raw halves, shut down the client's read half first (forcing immediate `EPIPE`
    // on holder writes), then transmit `120,000` `Resize` frames (`1,080,000` wire bytes >
    // `MAX_COORD_READ_CHUNKS_PER_TURN * 16 KiB` = `1,048,576` bytes) followed by `Shutdown`, and
    // drop the socket immediately without reading.
    let (reader, writer) = client.into_split();
    let (read_half, _unread_decoder) = reader.into_parts();
    let _ = nix_shutdown(read_half.as_ref().as_raw_fd(), NixShutdown::Read);
    drop(read_half);

    let (resize_tag, resize_payload) =
        encode_holder_command_parts(&HolderCommand::Resize(TerminalWindowSize::default()));
    let resize_frame = encode_raw_frame(resize_tag, &resize_payload)?;
    let shutdown_frame = encode_holder_command(&HolderCommand::Shutdown)?;

    let mut burst = Vec::with_capacity(resize_frame.len() * 120_000 + shutdown_frame.len());
    for _ in 0..120_000 {
        burst.extend_from_slice(&resize_frame);
    }
    burst.extend_from_slice(&shutdown_frame);

    let (mut write_half, pending_tail) = writer.into_parts();
    assert!(pending_tail.is_empty());
    write_half.write_all(&burst).await?;
    drop(write_half);

    let exit_deadline = Instant::now() + Duration::from_secs(10);
    let mut holder_exited = false;
    while Instant::now() < exit_deadline {
        if let Some(status) = holder_child.try_wait()? {
            assert!(status.success());
            holder_exited = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    if !holder_exited {
        let _ = holder_child.kill();
        let _ = holder_child.wait();
    }
    assert!(
        holder_exited,
        "pty-holder must drain multi-budget queued Shutdown even after write EPIPE"
    );
    assert!(!holder_sock.exists());

    fs::remove_dir_all(&root)?;
    Ok(())
}

#[tokio::test]
async fn shutdown_terminates_sighup_ignoring_background_process_group()
-> Result<(), Box<dyn core::error::Error>> {
    let root = PathBuf::from(format!("/tmp/atc-iph7-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let ws_dir = root.join("ws");
    fs::create_dir_all(&ws_dir)?;

    let paths = AtcdPaths::from_roots(root.clone(), root.join("cfg"), root.join("st"));
    paths.ensure_state_dirs()?;

    let tab_id = TabId::from_bytes([0x09; 16]);
    let holder_sock = paths.holder_socket_path(tab_id);

    let spec = PtyHolderLaunchSpec {
        tab_id,
        workspace_dir: ws_dir,
        holder_socket_path: holder_sock.clone(),
        scrollback_dir: paths.tab_scrollback_dir(tab_id),
        initial_size: TerminalWindowSize::default(),
        shell: HolderShellCommand::Custom {
            program: PathBuf::from("/bin/sh"),
            args: vec!["-m".to_owned()],
            attach_ctty: true,
        },
        max_segment_payload_len: 4096,
        shutdown_grace_ms: 150,
    };

    let mut holder_child = spawn_pty_holder(atcd_bin(), &spec)?.child;
    let (mut client, hello) = FlowControlledClient::connect(&holder_sock).await?;
    let shell_pgid = Pid::from_raw(i32::try_from(hello.shell_pid)?);

    client
        .send_input(
            b"/bin/sh -c 'trap \"\" HUP; printf \"\\nBG_JOB=%s:READY\\n\" \"$$\"; while :; do sleep 1; done' &\n",
            Duration::from_secs(5),
        )
        .await?;

    let mut output = String::new();
    let mut bg_pid: Option<Pid> = None;
    let ready_deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < ready_deadline && bg_pid.is_none() {
        if let Some(HolderEvent::Output { data, .. }) =
            client.read_next_event(Duration::from_secs(5)).await?
        {
            output.push_str(&String::from_utf8_lossy(&data));
            for line in output.lines() {
                if let Some(idx) = line.find("BG_JOB=")
                    && let Some((digits, _)) = line[idx + "BG_JOB=".len()..].split_once(":READY")
                    && !digits.is_empty()
                    && digits.chars().all(|ch| ch.is_ascii_digit())
                    && let Ok(parsed) = digits.parse::<i32>()
                {
                    bg_pid = Some(Pid::from_raw(parsed));
                }
            }
        }
    }
    let bg_pid = bg_pid.expect("background job PID should be printed");
    let bg_pgid = getpgid(Some(bg_pid))?;
    assert_ne!(bg_pgid, shell_pgid);
    assert!(is_process_group_alive(bg_pgid));

    client.send_shutdown().await?;
    client.drain_until_eof(Duration::from_secs(5)).await?;
    drop(client);

    assert!(holder_child.wait()?.success());
    assert_eq!(kill(bg_pid, None), Err(Errno::ESRCH));
    assert!(
        !is_process_group_alive(bg_pgid),
        "SIGHUP-ignoring background job process group in child session must be terminated"
    );

    fs::remove_dir_all(&root)?;
    Ok(())
}

#[tokio::test]
async fn send_input_reports_full_request_delivery_counts_when_pty_closes_after_first_window()
-> Result<(), Box<dyn core::error::Error>> {
    let root = PathBuf::from(format!("/tmp/atc-iph8-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let ws_dir = root.join("ws");
    fs::create_dir_all(&ws_dir)?;

    let paths = AtcdPaths::from_roots(root.clone(), root.join("cfg"), root.join("st"));
    paths.ensure_state_dirs()?;

    // 1. Deterministic framed-socket test verifying `prior_sent > 0` accounting when
    //    `PtyInputClosed` arrives after an earlier window succeeded.
    let mock_sock = paths.holders_dir.join("mock-flow.sock");
    let std_listener = bind_private_unix_listener(&mock_sock)?;
    std_listener.set_nonblocking(true)?;
    let listener = UnixListener::from_std(std_listener)?;

    let iter1_returned = std::sync::Arc::new(Barrier::new(2));
    let closure_written = std::sync::Arc::new(Barrier::new(2));

    let server_task = tokio::spawn({
        let iter1_returned = std::sync::Arc::clone(&iter1_returned);
        let closure_written = std::sync::Arc::clone(&closure_written);
        async move {
            let (mut peer, _) = listener.accept().await.map_err(|source| DaemonError::Io {
                context: "accepting mock holder peer",
                source,
            })?;
            let hello = HolderHello {
                tab_id: TabId::from_bytes([0x0b; 16]),
                holder_pid: 100,
                shell_pid: 101,
                ring_start_offset: 0,
                ring_end_offset: 0,
                current_title: DEFAULT_TERMINAL_TAB_TITLE.to_owned(),
                child_exit_code: None,
                pty_input_closed: false,
                input_queue_capacity: 8_192,
                input_queue_available: 4_096,
            };
            let (h_tag, h_payload) = encode_holder_event_parts(&HolderEvent::Hello(hello))?;
            peer.write_all(&encode_raw_frame(h_tag, &h_payload)?)
                .await
                .map_err(|source| DaemonError::Io {
                    context: "writing mock HolderHello",
                    source,
                })?;

            // Read iteration 1's 4,096-byte Input frame (5-byte header + 4,096-byte payload).
            let mut first_frame = vec![0_u8; 5 + 4_096];
            peer.read_exact(&mut first_frame)
                .await
                .map_err(|source| DaemonError::Io {
                    context: "reading iteration-1 Input frame",
                    source,
                })?;
            iter1_returned.wait().await;

            // Emit `PtyInputClosed { undelivered_bytes: 1_000 }`.
            let (c_tag, c_payload) = encode_holder_event_parts(&HolderEvent::PtyInputClosed {
                undelivered_bytes: 1_000,
            })?;
            peer.write_all(&encode_raw_frame(c_tag, &c_payload)?)
                .await
                .map_err(|source| DaemonError::Io {
                    context: "writing mock PtyInputClosed",
                    source,
                })?;
            closure_written.wait().await;
            Ok::<(), DaemonError>(())
        }
    });

    let (mut mock_client, _) = FlowControlledClient::connect(&mock_sock).await?;
    let full_req = vec![b'X'; 12_288];
    let first_sent = mock_client.try_send_input_from_offset(&full_req, 0)?;
    assert_eq!(first_sent, 4_096);
    iter1_returned.wait().await;
    closure_written.wait().await;

    match mock_client
        .send_input_from_offset(&full_req[first_sent..], first_sent, Duration::from_secs(5))
        .await
    {
        Err(DaemonError::PtyInputClosed {
            accepted_bytes,
            undelivered_bytes,
        }) => {
            assert_eq!(accepted_bytes, 3_096);
            assert_eq!(undelivered_bytes, 9_192);
            assert_eq!(accepted_bytes + undelivered_bytes, full_req.len());
        },
        other => panic!("expected PtyInputClosed with accepted=3096, got {other:?}"),
    }
    server_task.await??;
    let _ = fs::remove_file(&mock_sock);

    // 2. Live multi-process 3-MB paste test (`3,000,000` bytes > `1,100,000` consumed +
    //    `1,048,576` holder queue capacity) where the child consumes `1,100,000` bytes and
    //    then closes all TTY descriptors while `> 850,000` paste bytes still remain unsent.
    let tab_id = TabId::from_bytes([0x0a; 16]);
    let holder_sock = paths.holder_socket_path(tab_id);

    let spec = PtyHolderLaunchSpec {
        tab_id,
        workspace_dir: ws_dir,
        holder_socket_path: holder_sock.clone(),
        scrollback_dir: paths.tab_scrollback_dir(tab_id),
        initial_size: TerminalWindowSize::default(),
        shell: HolderShellCommand::Custom {
            program: PathBuf::from("/bin/sh"),
            args: vec![
                "-c".to_owned(),
                "stty -icanon -echo min 1 time 0; \
                 printf 'READY_PARTIAL_PASTE\\n'; \
                 head -c 1100000 >/dev/null; \
                 exec </dev/null >/dev/null 2>/dev/null; \
                 sleep 60"
                    .to_owned(),
            ],
            attach_ctty: cfg!(not(target_os = "macos")),
        },
        max_segment_payload_len: 65_536,
        shutdown_grace_ms: 100,
    };

    let mut holder_child = spawn_pty_holder(atcd_bin(), &spec)?.child;
    let (mut client, _) = FlowControlledClient::connect(&holder_sock).await?;

    let mut out = String::new();
    let ready_deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < ready_deadline && !out.contains("READY_PARTIAL_PASTE") {
        if let Some(HolderEvent::Output { data, .. }) =
            client.read_next_event(Duration::from_secs(5)).await?
        {
            out.push_str(&String::from_utf8_lossy(&data));
        }
    }
    assert!(out.contains("READY_PARTIAL_PASTE"));

    let total_paste_len = 3_000_000_usize;
    let paste = vec![b'A'; total_paste_len];
    match client.send_input(&paste, Duration::from_secs(10)).await {
        Err(DaemonError::PtyInputClosed {
            accepted_bytes,
            undelivered_bytes,
        }) => {
            assert!(
                accepted_bytes >= 1_100_000,
                "expected accepted_bytes ({accepted_bytes}) >= 1,100,000 consumed by child"
            );
            assert_eq!(
                accepted_bytes + undelivered_bytes,
                total_paste_len,
                "accepted_bytes ({accepted_bytes}) + undelivered_bytes ({undelivered_bytes}) must equal whole paste length ({total_paste_len})"
            );
        },
        other => {
            panic!("expected PtyInputClosed for 3-MB paste interrupted mid-way, got {other:?}")
        },
    }

    client.send_shutdown().await?;
    client.drain_until_eof(Duration::from_secs(5)).await?;
    drop(client);

    assert!(holder_child.wait()?.success());
    fs::remove_dir_all(&root)?;
    Ok(())
}

#[tokio::test]
async fn terminate_session_process_groups_kills_sighup_ignoring_jobs_after_holder_sigkill()
-> Result<(), Box<dyn core::error::Error>> {
    let root = PathBuf::from(format!("/tmp/atc-iph9-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let ws_dir = root.join("ws");
    fs::create_dir_all(&ws_dir)?;

    let paths = AtcdPaths::from_roots(root.clone(), root.join("cfg"), root.join("st"));
    paths.ensure_state_dirs()?;

    let tab_id = TabId::from_bytes([0x0c; 16]);
    let holder_sock = paths.holder_socket_path(tab_id);

    let spec = PtyHolderLaunchSpec {
        tab_id,
        workspace_dir: ws_dir,
        holder_socket_path: holder_sock.clone(),
        scrollback_dir: paths.tab_scrollback_dir(tab_id),
        initial_size: TerminalWindowSize::default(),
        shell: HolderShellCommand::Custom {
            program: PathBuf::from("/bin/sh"),
            args: vec!["-m".to_owned()],
            attach_ctty: true,
        },
        max_segment_payload_len: 4096,
        shutdown_grace_ms: 150,
    };

    let mut holder_child = spawn_pty_holder(atcd_bin(), &spec)?.child;
    let (mut client, hello) = FlowControlledClient::connect(&holder_sock).await?;
    let shell_sid = Pid::from_raw(i32::try_from(hello.shell_pid)?);

    // Spawn a SIGHUP-ignoring background job in its own PGID inside the shell session.
    client
        .send_input(
            b"/bin/sh -c 'trap \"\" HUP; printf \"\\nFALLBACK_BG=%s:READY\\n\" \"$$\"; while :; do sleep 1; done' &\n",
            Duration::from_secs(5),
        )
        .await?;

    let mut output = String::new();
    let mut bg_pid: Option<Pid> = None;
    let ready_deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < ready_deadline && bg_pid.is_none() {
        if let Some(HolderEvent::Output { data, .. }) =
            client.read_next_event(Duration::from_secs(5)).await?
        {
            output.push_str(&String::from_utf8_lossy(&data));
            for line in output.lines() {
                if let Some(idx) = line.find("FALLBACK_BG=")
                    && let Some((digits, _)) =
                        line[idx + "FALLBACK_BG=".len()..].split_once(":READY")
                    && !digits.is_empty()
                    && digits.chars().all(|ch| ch.is_ascii_digit())
                    && let Ok(parsed) = digits.parse::<i32>()
                {
                    bg_pid = Some(Pid::from_raw(parsed));
                }
            }
        }
    }
    let bg_pid = bg_pid.expect("background job PID should be printed");
    let bg_pgid = getpgid(Some(bg_pid))?;
    assert_ne!(bg_pgid, shell_sid);

    // Abruptly SIGKILL `pty-holder` (simulating forced teardown fallback in `atcd serve`),
    // leaving the SIGHUP-ignoring background job alive until `terminate_session_process_groups` sweeps it.
    holder_child.kill()?;
    let _ = holder_child.wait()?;
    drop(client);
    assert!(
        is_process_group_alive(bg_pgid),
        "SIGHUP-ignoring background job should still be alive after holder SIGKILL"
    );

    tokio::task::spawn_blocking(move || {
        terminate_session_process_groups(shell_sid, &[], Duration::from_millis(100));
    })
    .await?;

    assert_eq!(kill(bg_pid, None), Err(Errno::ESRCH));
    assert!(!is_process_group_alive(bg_pgid));
    assert!(!is_process_group_alive(shell_sid));

    fs::remove_dir_all(&root)?;
    Ok(())
}
