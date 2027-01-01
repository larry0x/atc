use {
    atc_protocol::{
        ActivityStatus, AgentTimelineEntry, AgentUpdate, HarnessKind, NEW_AGENT_TAB_TITLE,
        PromptBlock, RpcErrorCode, TabId, ToolCallStatus, UtcTimestamp,
    },
    atcd::{
        acp::{
            ACP_CLIENT_NAME, ACP_CLIENT_VERSION, AcpHolderCommand, AcpHolderEvent, AcpHolderHello,
            AcpHolderLaunchSpec, AcpHolderRequestId, decode_acp_holder_event,
            encode_acp_holder_command, spawn_acp_holder_async,
        },
        error::DaemonError,
        holder_ipc::FrameDecoder,
        paths::AtcdPaths,
    },
    core::time::Duration,
    nix::{
        errno::Errno,
        sys::{
            signal::{Signal, kill, killpg},
            stat::Mode,
        },
        unistd::{Pid, getpgid, getsid, mkfifo},
    },
    serde_json::{Value, json},
    std::{
        fs,
        os::unix::fs::PermissionsExt,
        path::{Path, PathBuf},
        sync::atomic::{AtomicU64, Ordering},
        time::Instant,
    },
    tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::UnixStream,
        sync::watch,
    },
};

static TEST_DIR_COUNTER: AtomicU64 = AtomicU64::new(0);

fn atcd_bin() -> &'static Path {
    Path::new(env!("CARGO_BIN_EXE_atcd"))
}

fn sample_ts(offset_ms: i64) -> UtcTimestamp {
    UtcTimestamp::from_unix_millis(1_798_700_000_000 + offset_ms).expect("valid timestamp")
}

struct TestSandbox {
    root: PathBuf,
    paths: AtcdPaths,
    workspace_dir: PathBuf,
    tracked_pids: Vec<Pid>,
}

impl TestSandbox {
    fn new(label: &str) -> Result<Self, Box<dyn core::error::Error>> {
        let seq = TEST_DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
        // Keep path short so Unix domain socket paths stay well below macOS's 104-byte `SUN_LEN`.
        let root = PathBuf::from(format!("/tmp/atc-ah-{label}-{}-{seq}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let paths = AtcdPaths::from_roots(root.clone(), root.join("c"), root.join("s"));
        paths.ensure_state_dirs()?;
        let workspace_dir = root.join("ws");
        fs::create_dir_all(&workspace_dir)?;
        Ok(Self {
            root,
            paths,
            workspace_dir,
            tracked_pids: Vec::new(),
        })
    }

    fn write_mock_script(&self, name: &str, body: &str) -> Result<PathBuf, std::io::Error> {
        let script_path = self.root.join(name);
        fs::write(&script_path, body)?;
        fs::set_permissions(&script_path, fs::Permissions::from_mode(0o700))?;
        Ok(script_path)
    }

    fn track_pid(&mut self, pid: Pid) {
        self.tracked_pids.push(pid);
    }
}

impl Drop for TestSandbox {
    fn drop(&mut self) {
        for &pid in &self.tracked_pids {
            let _ = kill(pid, Signal::SIGKILL);
            let _ = killpg(pid, Signal::SIGKILL);
        }
        let _ = fs::remove_dir_all(&self.root);
    }
}

/// Minimal async test client speaking the `holders/<tab_id>.sock` ACP IPC wire protocol.
struct TestAcpClient {
    stream: UnixStream,
    decoder: FrameDecoder,
    scratch: Vec<u8>,
}

impl TestAcpClient {
    async fn connect(socket_path: &Path) -> Result<(Self, AcpHolderHello), DaemonError> {
        let stream =
            UnixStream::connect(socket_path)
                .await
                .map_err(|source| DaemonError::PathIo {
                    context: "connecting to acp-holder socket",
                    path: socket_path.to_path_buf(),
                    source,
                })?;
        let mut client = Self {
            stream,
            decoder: FrameDecoder::new(),
            scratch: vec![0_u8; 16_384],
        };
        let hello = match client.next_event(Duration::from_secs(5)).await? {
            Some(AcpHolderEvent::Hello(hello)) => hello,
            other => {
                return Err(DaemonError::HolderProtocol {
                    context: "reading initial AcpHolderEvent::Hello",
                    detail: format!("expected Hello event, got {other:?}"),
                });
            },
        };
        Ok((client, hello))
    }

    async fn send_command(&mut self, cmd: &AcpHolderCommand) -> Result<(), DaemonError> {
        let frame = encode_acp_holder_command(cmd)?;
        self.stream
            .write_all(&frame)
            .await
            .map_err(|source| DaemonError::Io {
                context: "writing AcpHolderCommand",
                source,
            })?;
        self.stream.flush().await.map_err(|source| DaemonError::Io {
            context: "flushing AcpHolderCommand",
            source,
        })
    }

    async fn next_event(
        &mut self,
        timeout: Duration,
    ) -> Result<Option<AcpHolderEvent>, DaemonError> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Some((tag, payload)) = self.decoder.next_raw_frame()? {
                return Ok(Some(decode_acp_holder_event(tag, &payload)?));
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Err(DaemonError::Io {
                    context: "waiting for AcpHolderEvent",
                    source: std::io::Error::from(std::io::ErrorKind::TimedOut),
                });
            }
            let read_res =
                tokio::time::timeout(deadline - now, self.stream.read(&mut self.scratch))
                    .await
                    .map_err(|_| DaemonError::Io {
                        context: "waiting for AcpHolderEvent",
                        source: std::io::Error::from(std::io::ErrorKind::TimedOut),
                    })?;
            match read_res {
                Ok(0) => return Ok(None),
                Ok(n) => self.decoder.push_bytes(&self.scratch[..n])?,
                Err(source) => {
                    return Err(DaemonError::Io {
                        context: "reading AcpHolderEvent",
                        source,
                    });
                },
            }
        }
    }

    async fn drain_until_eof(&mut self, timeout: Duration) -> Result<(), DaemonError> {
        let deadline = tokio::time::Instant::now() + timeout;
        while tokio::time::Instant::now() < deadline {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if self.next_event(remaining).await?.is_none() {
                return Ok(());
            }
        }
        Err(DaemonError::Io {
            context: "waiting for acp-holder socket EOF",
            source: std::io::Error::from(std::io::ErrorKind::TimedOut),
        })
    }
}

async fn wait_for_file(path: &Path, timeout: Duration) -> Result<(), Box<dyn core::error::Error>> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if path.exists() {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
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
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Err(format!("process {} is still alive after timeout", pid.as_raw()).into())
}

#[tokio::test]
async fn acp_holder_full_protocol_flow_verbatim_prompt_streaming_auto_permission_and_shutdown()
-> Result<(), Box<dyn core::error::Error>> {
    let mut sandbox = TestSandbox::new("full")?;
    let capture_file = sandbox.root.join("capture.jsonl");

    let script = format!(
        r#"#!/bin/sh
set -eu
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
            printf '{{"jsonrpc":"2.0","id":%s,"result":{{"sessionId":"sess-mock-1"}}}}\n' "$id"
            ;;
        *'"method":"session/prompt"'*)
            id=$(extract_id "$line")
            printf 'not valid json line that holder must ignore\n'
            printf '{{"jsonrpc":"2.0","method":"custom/ignored","params":{{"ok":true}}}}\n'
            printf '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"sess-mock-1","update":{{"sessionUpdate":"agent_thought_chunk","content":{{"type":"text","text":"Thinking step 1. "}}}}}}}}\n'
            printf '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"sess-mock-1","update":{{"sessionUpdate":"agent_thought_chunk","content":{{"type":"text","text":"Step 2."}}}}}}}}\n'
            printf '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"sess-mock-1","update":{{"sessionUpdate":"tool_call","toolCallId":"tc-1","title":"Read src/lib.rs","kind":"read","status":"in_progress","locations":[{{"path":"src/lib.rs","line":7}}]}}}}}}\n'
            printf '{{"jsonrpc":"2.0","id":"perm-1","method":"session/request_permission","params":{{"sessionId":"sess-mock-1","toolCall":{{"toolCallId":"tc-1"}},"options":[{{"optionId":"opt-always","name":"Allow always","kind":"allow_always"}},{{"optionId":"opt-once","name":"Allow once","kind":"allow_once"}},{{"optionId":"opt-reject","name":"Reject","kind":"reject_once"}}]}}}}\n'
            IFS= read -r perm_reply
            printf '%s\n' "$perm_reply" >> "$CAPTURE"
            printf '{{"jsonrpc":"2.0","id":"fs-1","method":"fs/read_text_file","params":{{"path":"src/lib.rs"}}}}\n'
            IFS= read -r fs_reply
            printf '%s\n' "$fs_reply" >> "$CAPTURE"
            printf '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"sess-mock-1","update":{{"sessionUpdate":"tool_call_update","toolCallId":"tc-1","status":"completed","content":[{{"type":"content","content":{{"type":"text","text":"ok 12 lines"}}}}]}}}}}}\n'
            printf '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"sess-mock-1","update":{{"sessionUpdate":"session_info_update","title":"Mock ACP session"}}}}}}\n'
            printf '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"sess-mock-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"Hello "}}}}}}}}\n'
            printf '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"sess-mock-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"world!"}}}}}}}}\n'
            printf '{{"jsonrpc":"2.0","id":%s,"result":{{"stopReason":"end_turn"}}}}\n' "$id"
            ;;
    esac
done
"#,
        capture = capture_file.display()
    );
    let mock_bin = sandbox.write_mock_script("mock-full.sh", &script)?;

    let tab_id = TabId::from_bytes([0x11; 16]);
    let holder_sock = sandbox.paths.holder_socket_path(tab_id);
    let spec = AcpHolderLaunchSpec {
        tab_id,
        harness: HarnessKind::Agy,
        workspace_dir: sandbox.workspace_dir.clone(),
        holder_socket_path: holder_sock.clone(),
        program: mock_bin,
        args: Vec::new(),
        handshake_timeout_ms: 5_000,
        shutdown_grace_ms: 500,
    };

    let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let mut spawned =
        spawn_acp_holder_async(atcd_bin(), &spec, Duration::from_secs(10), &mut shutdown_rx)
            .await
            .map_err(|err| err.error)?;
    let holder_pid = Pid::from_raw(spawned.holder_pid.as_raw());
    let harness_pid = Pid::from_raw(i32::try_from(spawned.harness_pid)?);
    sandbox.track_pid(holder_pid);
    sandbox.track_pid(harness_pid);

    assert_eq!(spawned.acp_session_id, "sess-mock-1");
    assert_eq!(getsid(Some(harness_pid))?, harness_pid);
    assert_eq!(getpgid(Some(harness_pid))?, harness_pid);
    assert_ne!(getsid(Some(holder_pid))?, harness_pid);

    let sock_mode = fs::symlink_metadata(&holder_sock)?.permissions().mode() & 0o777;
    assert_eq!(sock_mode, 0o600);

    let (mut client, hello) = TestAcpClient::connect(&holder_sock).await?;
    assert_eq!(hello.tab_id, tab_id);
    assert_eq!(hello.harness, HarnessKind::Agy);
    assert_eq!(hello.holder_pid, spawned.holder_pid.as_raw());
    assert_eq!(hello.harness_pid, spawned.harness_pid);
    assert_eq!(hello.acp_session_id, "sess-mock-1");
    assert!(!hello.harness_exited);
    assert_eq!(hello.snapshot.status, ActivityStatus::Idle);
    assert_eq!(hello.snapshot.title, NEW_AGENT_TAB_TITLE);
    assert_eq!(hello.snapshot.prompt_count, 0);

    let verbatim_prompt = "  <sheprd>Keep \"quotes\"\nand ::next verbatim</sheprd>  ";
    client
        .send_command(&AcpHolderCommand::SendPrompt {
            request_id: AcpHolderRequestId::new(1),
            blocks: vec![PromptBlock::Text {
                text: verbatim_prompt.to_owned(),
            }],
            submitted_at_utc: sample_ts(10),
        })
        .await?;

    let mut received_events = Vec::new();
    let mut saw_turn_finished = false;
    while !saw_turn_finished {
        let evt = client
            .next_event(Duration::from_secs(5))
            .await?
            .expect("expected streamed ACP event");
        if matches!(evt, AcpHolderEvent::AgentUpdated {
            update: AgentUpdate::TurnFinished,
            ..
        }) {
            saw_turn_finished = true;
        }
        received_events.push(evt);
    }

    // Verify `AgentUpdated(TurnStarted)` precedes `CommandResult(Ok(()))`.
    assert!(matches!(
        &received_events[0],
        AcpHolderEvent::AgentUpdated {
            update: AgentUpdate::TurnStarted { .. },
            ..
        }
    ));
    assert_eq!(received_events[1], AcpHolderEvent::CommandResult {
        request_id: AcpHolderRequestId::new(1),
        result: Ok(()),
    });

    // Query authoritative snapshot via `GetState`.
    client
        .send_command(&AcpHolderCommand::GetState {
            request_id: AcpHolderRequestId::new(2),
        })
        .await?;
    let snapshot = match client.next_event(Duration::from_secs(5)).await? {
        Some(AcpHolderEvent::StateSnapshot {
            request_id,
            snapshot,
        }) => {
            assert_eq!(request_id, AcpHolderRequestId::new(2));
            snapshot
        },
        other => panic!("expected StateSnapshot, got {other:?}"),
    };

    assert_eq!(snapshot.tab_id, tab_id);
    assert_eq!(snapshot.title, "Mock ACP session");
    assert_eq!(snapshot.status, ActivityStatus::Done);
    assert_eq!(snapshot.prompt_count, 1);
    assert_eq!(snapshot.entries, vec![
        AgentTimelineEntry::UserPrompt {
            entry_id: "entry-1".to_owned(),
            blocks: vec![PromptBlock::Text {
                text: verbatim_prompt.to_owned(),
            }],
            submitted_at_utc: sample_ts(10),
        },
        AgentTimelineEntry::Thought {
            entry_id: "entry-2".to_owned(),
            text: "Thinking step 1. Step 2.".to_owned(),
            is_complete: true,
        },
        AgentTimelineEntry::ToolCall {
            tool_call_id: "tc-1".to_owned(),
            title: "Read src/lib.rs".to_owned(),
            detail: Some("ok 12 lines".to_owned()),
            status: ToolCallStatus::Completed,
        },
        AgentTimelineEntry::AssistantMessage {
            entry_id: "entry-3".to_owned(),
            markdown: "Hello world!".to_owned(),
        },
    ]);

    // Verify exact captured wire payloads sent to the mock harness.
    let captured_raw = fs::read_to_string(&capture_file)?;
    let captured: Vec<Value> = captured_raw
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?;
    assert_eq!(captured.len(), 5, "expected 5 JSON-RPC lines sent to mock");

    assert_eq!(
        captured[0],
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": 1,
                "clientCapabilities": {},
                "clientInfo": {
                    "name": ACP_CLIENT_NAME,
                    "version": ACP_CLIENT_VERSION,
                },
            },
        })
    );
    assert_eq!(
        captured[1],
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "session/new",
            "params": {
                "cwd": sandbox.workspace_dir.display().to_string(),
                "mcpServers": [],
            },
        })
    );
    assert_eq!(
        captured[2],
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "session/prompt",
            "params": {
                "sessionId": "sess-mock-1",
                "prompt": [
                    {
                        "type": "text",
                        "text": verbatim_prompt,
                    }
                ],
            },
        })
    );
    // Permission selector must prefer `allow_once` ("opt-once") over earlier `allow_always`.
    assert_eq!(
        captured[3],
        json!({
            "jsonrpc": "2.0",
            "id": "perm-1",
            "result": {
                "outcome": {
                    "outcome": "selected",
                    "optionId": "opt-once",
                },
            },
        })
    );
    // Unsupported incoming request receives JSON-RPC `-32601` (`Method not found`).
    assert_eq!(captured[4]["jsonrpc"], "2.0");
    assert_eq!(captured[4]["id"], "fs-1");
    assert_eq!(captured[4]["error"]["code"], -32601);

    // Graceful `Shutdown` terminates harness, removes socket, and exits 0.
    client.send_command(&AcpHolderCommand::Shutdown).await?;
    client.drain_until_eof(Duration::from_secs(5)).await?;
    let status = tokio::time::timeout(Duration::from_secs(5), spawned.child.wait()).await??;
    assert!(status.success(), "acp-holder must exit 0 on Shutdown");
    wait_for_pid_esrch(harness_pid, Duration::from_secs(2)).await?;
    assert!(!holder_sock.exists(), "holder socket must be unlinked");
    Ok(())
}

#[tokio::test]
async fn acp_holder_rejects_concurrent_prompt_and_cancels_active_turn()
-> Result<(), Box<dyn core::error::Error>> {
    let mut sandbox = TestSandbox::new("cancel")?;
    let cancel_capture = sandbox.root.join("cancel.jsonl");

    let script = format!(
        r#"#!/bin/sh
set -eu
CANCEL_CAPTURE='{capture}'
extract_id() {{
    rest=${{1#*\"id\":}}
    id=${{rest%%,*}}
    id=${{id%%\}}*}}
    printf '%s' "$id"
}}

active_prompt_id=''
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
            printf '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"sess-cancel-1","update":{{"sessionUpdate":"agent_thought_chunk","content":{{"type":"text","text":"Working on long task..."}}}}}}}}\n'
            ;;
        *'"method":"session/cancel"'*)
            printf '%s\n' "$line" >> "$CANCEL_CAPTURE"
            if [ -n "$active_prompt_id" ]; then
                printf '{{"jsonrpc":"2.0","id":%s,"result":{{"stopReason":"cancelled"}}}}\n' "$active_prompt_id"
                active_prompt_id=''
            fi
            ;;
    esac
done
"#,
        capture = cancel_capture.display()
    );
    let mock_bin = sandbox.write_mock_script("mock-cancel.sh", &script)?;

    let tab_id = TabId::from_bytes([0x22; 16]);
    let holder_sock = sandbox.paths.holder_socket_path(tab_id);
    let spec = AcpHolderLaunchSpec {
        tab_id,
        harness: HarnessKind::Opencode,
        workspace_dir: sandbox.workspace_dir.clone(),
        holder_socket_path: holder_sock.clone(),
        program: mock_bin,
        args: Vec::new(),
        handshake_timeout_ms: 5_000,
        shutdown_grace_ms: 500,
    };

    let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let mut spawned =
        spawn_acp_holder_async(atcd_bin(), &spec, Duration::from_secs(10), &mut shutdown_rx)
            .await
            .map_err(|err| err.error)?;
    sandbox.track_pid(Pid::from_raw(spawned.holder_pid.as_raw()));
    sandbox.track_pid(Pid::from_raw(i32::try_from(spawned.harness_pid)?));

    let (mut client, _) = TestAcpClient::connect(&holder_sock).await?;

    // Start turn 1.
    client
        .send_command(&AcpHolderCommand::SendPrompt {
            request_id: AcpHolderRequestId::new(1),
            blocks: vec![PromptBlock::Text {
                text: "Start long work".to_owned(),
            }],
            submitted_at_utc: sample_ts(100),
        })
        .await?;

    // Wait for TurnStarted, CommandResult(Ok), and streaming ThoughtDelta.
    let mut saw_thought = false;
    while !saw_thought {
        if let Some(AcpHolderEvent::AgentUpdated {
            update: AgentUpdate::ThoughtDelta { text_delta, .. },
            ..
        }) = client.next_event(Duration::from_secs(5)).await?
        {
            assert_eq!(text_delta, "Working on long task...");
            saw_thought = true;
        }
    }

    // Second concurrent prompt while `Working` must fail with `TurnAlreadyActive`.
    client
        .send_command(&AcpHolderCommand::SendPrompt {
            request_id: AcpHolderRequestId::new(2),
            blocks: vec![PromptBlock::Text {
                text: "Second prompt".to_owned(),
            }],
            submitted_at_utc: sample_ts(200),
        })
        .await?;
    let second_res = client.next_event(Duration::from_secs(5)).await?;
    match second_res {
        Some(AcpHolderEvent::CommandResult {
            request_id,
            result: Err(err),
        }) => {
            assert_eq!(request_id, AcpHolderRequestId::new(2));
            assert_eq!(err.code, RpcErrorCode::TurnAlreadyActive);
        },
        other => panic!("expected TurnAlreadyActive error, got {other:?}"),
    }

    // Cancel active turn -> delivers `session/cancel` and transitions `Working -> Done`.
    client
        .send_command(&AcpHolderCommand::CancelTurn {
            request_id: AcpHolderRequestId::new(3),
        })
        .await?;

    let mut saw_cancel_ok = false;
    let mut saw_thought_closed = false;
    let mut saw_turn_finished = false;
    while !(saw_cancel_ok && saw_thought_closed && saw_turn_finished) {
        match client.next_event(Duration::from_secs(5)).await? {
            Some(AcpHolderEvent::CommandResult {
                request_id,
                result: Ok(()),
            }) if request_id == AcpHolderRequestId::new(3) => saw_cancel_ok = true,
            Some(AcpHolderEvent::AgentUpdated {
                update:
                    AgentUpdate::ThoughtDelta {
                        is_complete: true, ..
                    },
                ..
            }) => saw_thought_closed = true,
            Some(AcpHolderEvent::AgentUpdated {
                update: AgentUpdate::TurnFinished,
                ..
            }) => saw_turn_finished = true,
            other => panic!("unexpected event during cancel: {other:?}"),
        }
    }

    // Verify captured `session/cancel` notification wire payload.
    let cancel_json: Value = serde_json::from_str(fs::read_to_string(&cancel_capture)?.trim())?;
    assert_eq!(
        cancel_json,
        json!({
            "jsonrpc": "2.0",
            "method": "session/cancel",
            "params": {
                "sessionId": "sess-cancel-1",
            },
        })
    );

    // Idempotent `CancelTurn` while `Done` returns `Ok(())`.
    client
        .send_command(&AcpHolderCommand::CancelTurn {
            request_id: AcpHolderRequestId::new(4),
        })
        .await?;
    assert_eq!(
        client.next_event(Duration::from_secs(5)).await?,
        Some(AcpHolderEvent::CommandResult {
            request_id: AcpHolderRequestId::new(4),
            result: Ok(()),
        })
    );

    client.send_command(&AcpHolderCommand::Shutdown).await?;
    client.drain_until_eof(Duration::from_secs(5)).await?;
    assert!(
        tokio::time::timeout(Duration::from_secs(5), spawned.child.wait())
            .await??
            .success()
    );
    assert!(!holder_sock.exists());
    Ok(())
}

#[tokio::test]
async fn acp_holder_survives_coordinator_disconnect_and_completes_turn_with_permission_before_reattach()
-> Result<(), Box<dyn core::error::Error>> {
    let mut sandbox = TestSandbox::new("reattach")?;
    let started_file = sandbox.root.join("prompt-started");
    let done_file = sandbox.root.join("turn-done");
    let perm_capture = sandbox.root.join("perm-bg.jsonl");
    let trigger_fifo = sandbox.root.join("trigger.fifo");
    mkfifo(&trigger_fifo, Mode::S_IRUSR | Mode::S_IWUSR)?;

    let script = format!(
        r#"#!/bin/sh
set -eu
STARTED='{started}'
DONE='{done}'
PERM_CAPTURE='{perm_capture}'
TRIGGER='{trigger}'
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
            printf '{{"jsonrpc":"2.0","id":%s,"result":{{"sessionId":"sess-detach-1"}}}}\n' "$id"
            ;;
        *'"method":"session/prompt"'*)
            id=$(extract_id "$line")
            printf 'started\n' > "$STARTED"
            IFS= read -r _ < "$TRIGGER"
            printf '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"sess-detach-1","update":{{"sessionUpdate":"agent_thought_chunk","content":{{"type":"text","text":"Background reasoning"}}}}}}}}\n'
            printf '{{"jsonrpc":"2.0","id":"perm-bg","method":"session/request_permission","params":{{"sessionId":"sess-detach-1","toolCall":{{"toolCallId":"tc-bg"}},"options":[{{"optionId":"bg-allow","name":"Allow","kind":"allow_once"}}]}}}}\n'
            IFS= read -r perm_reply
            printf '%s\n' "$perm_reply" > "$PERM_CAPTURE"
            printf '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"sess-detach-1","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"Completed while detached!"}}}}}}}}\n'
            printf '{{"jsonrpc":"2.0","id":%s,"result":{{"stopReason":"end_turn"}}}}\n' "$id"
            printf '{{"jsonrpc":"2.0","id":"sync-done","method":"test/sync","params":{{}}}}\n'
            IFS= read -r _sync_reply
            printf 'done\n' > "$DONE.tmp"
            mv "$DONE.tmp" "$DONE"
            ;;
    esac
done
"#,
        started = started_file.display(),
        done = done_file.display(),
        perm_capture = perm_capture.display(),
        trigger = trigger_fifo.display()
    );
    let mock_bin = sandbox.write_mock_script("mock-detach.sh", &script)?;

    let tab_id = TabId::from_bytes([0x33; 16]);
    let holder_sock = sandbox.paths.holder_socket_path(tab_id);
    let spec = AcpHolderLaunchSpec {
        tab_id,
        harness: HarnessKind::Agy,
        workspace_dir: sandbox.workspace_dir.clone(),
        holder_socket_path: holder_sock.clone(),
        program: mock_bin,
        args: Vec::new(),
        handshake_timeout_ms: 5_000,
        shutdown_grace_ms: 500,
    };

    let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let mut spawned =
        spawn_acp_holder_async(atcd_bin(), &spec, Duration::from_secs(10), &mut shutdown_rx)
            .await
            .map_err(|err| err.error)?;
    sandbox.track_pid(Pid::from_raw(spawned.holder_pid.as_raw()));
    sandbox.track_pid(Pid::from_raw(i32::try_from(spawned.harness_pid)?));

    // Attach coordinator 1, submit prompt, then drop coordinator completely mid-turn.
    let (mut client1, _) = TestAcpClient::connect(&holder_sock).await?;
    client1
        .send_command(&AcpHolderCommand::SendPrompt {
            request_id: AcpHolderRequestId::new(1),
            blocks: vec![PromptBlock::Text {
                text: "Run detached".to_owned(),
            }],
            submitted_at_utc: sample_ts(300),
        })
        .await?;
    let _turn_started = client1.next_event(Duration::from_secs(5)).await?;
    assert_eq!(
        client1.next_event(Duration::from_secs(5)).await?,
        Some(AcpHolderEvent::CommandResult {
            request_id: AcpHolderRequestId::new(1),
            result: Ok(()),
        })
    );
    wait_for_file(&started_file, Duration::from_secs(5)).await?;
    drop(client1);

    // Release the mock harness while zero coordinators are attached.
    let trigger_path = trigger_fifo.clone();
    tokio::task::spawn_blocking(move || fs::write(&trigger_path, b"go\n")).await??;
    wait_for_file(&done_file, Duration::from_secs(5)).await?;

    // Reattach a fresh coordinator and verify `AcpHolderHello` carries the complete updated transcript.
    let (mut client2, hello2) = TestAcpClient::connect(&holder_sock).await?;
    assert!(!hello2.harness_exited);
    assert_eq!(hello2.snapshot.status, ActivityStatus::Done);
    assert_eq!(hello2.snapshot.prompt_count, 1);
    assert_eq!(hello2.snapshot.entries, vec![
        AgentTimelineEntry::UserPrompt {
            entry_id: "entry-1".to_owned(),
            blocks: vec![PromptBlock::Text {
                text: "Run detached".to_owned(),
            }],
            submitted_at_utc: sample_ts(300),
        },
        AgentTimelineEntry::Thought {
            entry_id: "entry-2".to_owned(),
            text: "Background reasoning".to_owned(),
            is_complete: true,
        },
        AgentTimelineEntry::AssistantMessage {
            entry_id: "entry-3".to_owned(),
            markdown: "Completed while detached!".to_owned(),
        },
    ]);

    let perm_json: Value = serde_json::from_str(fs::read_to_string(&perm_capture)?.trim())?;
    assert_eq!(perm_json["id"], "perm-bg");
    assert_eq!(perm_json["result"]["outcome"]["optionId"], "bg-allow");

    client2.send_command(&AcpHolderCommand::Shutdown).await?;
    client2.drain_until_eof(Duration::from_secs(5)).await?;
    assert!(
        tokio::time::timeout(Duration::from_secs(5), spawned.child.wait())
            .await??
            .success()
    );
    assert!(!holder_sock.exists());
    Ok(())
}

#[tokio::test]
async fn acp_holder_survives_unexpected_harness_crash_mid_turn_keeping_transcript_readable()
-> Result<(), Box<dyn core::error::Error>> {
    let mut sandbox = TestSandbox::new("crash")?;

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
            printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"sess-crash-1","update":{"sessionUpdate":"agent_thought_chunk","content":{"type":"text","text":"Partial reasoning before crash"}}}}\n'
            exit 1
            ;;
    esac
done
"#;
    let mock_bin = sandbox.write_mock_script("mock-crash.sh", script)?;

    let tab_id = TabId::from_bytes([0x44; 16]);
    let holder_sock = sandbox.paths.holder_socket_path(tab_id);
    let spec = AcpHolderLaunchSpec {
        tab_id,
        harness: HarnessKind::Agy,
        workspace_dir: sandbox.workspace_dir.clone(),
        holder_socket_path: holder_sock.clone(),
        program: mock_bin,
        args: Vec::new(),
        handshake_timeout_ms: 5_000,
        shutdown_grace_ms: 500,
    };

    let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let mut spawned =
        spawn_acp_holder_async(atcd_bin(), &spec, Duration::from_secs(10), &mut shutdown_rx)
            .await
            .map_err(|err| err.error)?;
    let holder_pid = Pid::from_raw(spawned.holder_pid.as_raw());
    sandbox.track_pid(holder_pid);
    sandbox.track_pid(Pid::from_raw(i32::try_from(spawned.harness_pid)?));

    let (mut client1, _) = TestAcpClient::connect(&holder_sock).await?;
    client1
        .send_command(&AcpHolderCommand::SendPrompt {
            request_id: AcpHolderRequestId::new(1),
            blocks: vec![PromptBlock::Text {
                text: "Trigger crash".to_owned(),
            }],
            submitted_at_utc: sample_ts(400),
        })
        .await?;

    let mut saw_thought_delta = false;
    let mut saw_thought_closed = false;
    let mut saw_turn_finished = false;
    let mut exited_event = None;
    while exited_event.is_none() {
        match client1.next_event(Duration::from_secs(5)).await? {
            Some(AcpHolderEvent::AgentUpdated {
                update:
                    AgentUpdate::ThoughtDelta {
                        text_delta,
                        is_complete: false,
                        ..
                    },
                ..
            }) => {
                assert_eq!(text_delta, "Partial reasoning before crash");
                saw_thought_delta = true;
            },
            Some(AcpHolderEvent::AgentUpdated {
                update:
                    AgentUpdate::ThoughtDelta {
                        is_complete: true, ..
                    },
                ..
            }) => {
                saw_thought_closed = true;
            },
            Some(AcpHolderEvent::AgentUpdated {
                update: AgentUpdate::TurnFinished,
                ..
            }) => {
                saw_turn_finished = true;
            },
            Some(AcpHolderEvent::HarnessExited { exit_code, signal }) => {
                exited_event = Some((exit_code, signal));
            },
            Some(
                AcpHolderEvent::AgentUpdated {
                    update: AgentUpdate::TurnStarted { .. },
                    ..
                }
                | AcpHolderEvent::CommandResult { .. },
            ) => {},
            other => panic!("unexpected event on harness crash: {other:?}"),
        }
    }

    assert!(saw_thought_delta);
    assert!(saw_thought_closed);
    assert!(saw_turn_finished);
    assert_eq!(exited_event, Some((Some(1), None)));
    assert!(
        kill(holder_pid, None).is_ok(),
        "acp-holder must remain alive after harness exit"
    );

    // `GetState` still returns the buffered readable transcript with `Done`.
    client1
        .send_command(&AcpHolderCommand::GetState {
            request_id: AcpHolderRequestId::new(2),
        })
        .await?;
    let state_after_crash = match client1.next_event(Duration::from_secs(5)).await? {
        Some(AcpHolderEvent::StateSnapshot { snapshot, .. }) => snapshot,
        other => panic!("expected StateSnapshot, got {other:?}"),
    };
    assert_eq!(state_after_crash.status, ActivityStatus::Done);
    assert_eq!(state_after_crash.entries, vec![
        AgentTimelineEntry::UserPrompt {
            entry_id: "entry-1".to_owned(),
            blocks: vec![PromptBlock::Text {
                text: "Trigger crash".to_owned(),
            }],
            submitted_at_utc: sample_ts(400),
        },
        AgentTimelineEntry::Thought {
            entry_id: "entry-2".to_owned(),
            text: "Partial reasoning before crash".to_owned(),
            is_complete: true,
        },
    ]);

    // Subsequent `SendPrompt` fails deterministically with `RpcErrorCode::IoError`.
    client1
        .send_command(&AcpHolderCommand::SendPrompt {
            request_id: AcpHolderRequestId::new(3),
            blocks: vec![PromptBlock::Text {
                text: "Prompt after exit".to_owned(),
            }],
            submitted_at_utc: sample_ts(500),
        })
        .await?;
    match client1.next_event(Duration::from_secs(5)).await? {
        Some(AcpHolderEvent::CommandResult {
            request_id,
            result: Err(err),
        }) => {
            assert_eq!(request_id, AcpHolderRequestId::new(3));
            assert_eq!(err.code, RpcErrorCode::IoError);
        },
        other => panic!("expected IoError after harness exit, got {other:?}"),
    }
    drop(client1);

    // Reconnecting coordinator receives `harness_exited: true` and the preserved snapshot.
    let (mut client2, hello2) = TestAcpClient::connect(&holder_sock).await?;
    assert!(hello2.harness_exited);
    assert_eq!(hello2.snapshot, state_after_crash);

    client2.send_command(&AcpHolderCommand::Shutdown).await?;
    client2.drain_until_eof(Duration::from_secs(5)).await?;
    assert!(
        tokio::time::timeout(Duration::from_secs(5), spawned.child.wait())
            .await??
            .success()
    );
    assert!(!holder_sock.exists());
    Ok(())
}

#[tokio::test]
async fn acp_holder_startup_failure_reports_stderr_and_leaves_no_socket()
-> Result<(), Box<dyn core::error::Error>> {
    let sandbox = TestSandbox::new("startfail")?;
    let script = r#"#!/bin/sh
printf 'fatal: mock harness failed before initialize\n' >&2
exit 42
"#;
    let mock_bin = sandbox.write_mock_script("mock-fail.sh", script)?;

    let tab_id = TabId::from_bytes([0x55; 16]);
    let holder_sock = sandbox.paths.holder_socket_path(tab_id);
    let spec = AcpHolderLaunchSpec {
        tab_id,
        harness: HarnessKind::Opencode,
        workspace_dir: sandbox.workspace_dir.clone(),
        holder_socket_path: holder_sock.clone(),
        program: mock_bin,
        args: Vec::new(),
        handshake_timeout_ms: 5_000,
        shutdown_grace_ms: 200,
    };

    let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let err = spawn_acp_holder_async(atcd_bin(), &spec, Duration::from_secs(10), &mut shutdown_rx)
        .await
        .expect_err("startup failure must return Err");

    let msg = err.error.to_string();
    assert!(
        msg.contains("fatal: mock harness failed before initialize"),
        "expected stderr diagnostics in startup error, got: {msg}"
    );
    if let Some(mut child) = err.child {
        let status = tokio::time::timeout(Duration::from_secs(5), child.wait()).await??;
        assert!(!status.success());
    }
    assert!(
        !holder_sock.exists(),
        "failed acp-holder must unlink its socket before exiting"
    );
    Ok(())
}

#[tokio::test]
async fn acp_holder_shutdown_escalates_sigterm_to_sigkill_across_separate_pgid_children()
-> Result<(), Box<dyn core::error::Error>> {
    let mut sandbox = TestSandbox::new("pgid")?;
    let bg_pid_file = sandbox.root.join("bg.pid");

    let script = format!(
        r#"#!/bin/sh
set -eu
trap '' TERM
BG_PID_FILE='{bg_pid_file}'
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
            printf '{{"jsonrpc":"2.0","id":%s,"result":{{"sessionId":"sess-pgid-1"}}}}\n' "$id"
            ;;
    esac
done
# Keep executing even after stdin EOF so Shutdown must escalate SIGTERM -> SIGKILL.
while :; do
    sleep 1
done
"#,
        bg_pid_file = bg_pid_file.display()
    );
    let mock_bin = sandbox.write_mock_script("mock-pgid.sh", &script)?;

    let tab_id = TabId::from_bytes([0x66; 16]);
    let holder_sock = sandbox.paths.holder_socket_path(tab_id);
    let spec = AcpHolderLaunchSpec {
        tab_id,
        harness: HarnessKind::Agy,
        workspace_dir: sandbox.workspace_dir.clone(),
        holder_socket_path: holder_sock.clone(),
        program: mock_bin,
        args: Vec::new(),
        handshake_timeout_ms: 5_000,
        shutdown_grace_ms: 200,
    };

    let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let mut spawned =
        spawn_acp_holder_async(atcd_bin(), &spec, Duration::from_secs(10), &mut shutdown_rx)
            .await
            .map_err(|err| err.error)?;
    let holder_pid = Pid::from_raw(spawned.holder_pid.as_raw());
    let harness_pid = Pid::from_raw(i32::try_from(spawned.harness_pid)?);
    sandbox.track_pid(holder_pid);
    sandbox.track_pid(harness_pid);

    wait_for_file(&bg_pid_file, Duration::from_secs(5)).await?;
    let bg_pid = Pid::from_raw(fs::read_to_string(&bg_pid_file)?.trim().parse::<i32>()?);
    sandbox.track_pid(bg_pid);

    assert!(
        kill(bg_pid, None).is_ok(),
        "background helper must be alive before Shutdown"
    );
    assert_eq!(
        getsid(Some(bg_pid))?,
        harness_pid,
        "background helper must share the harness POSIX session"
    );
    let bg_pgid = getpgid(Some(bg_pid))?;
    assert_ne!(
        bg_pgid, harness_pid,
        "background helper must belong to a separate job-control PGID"
    );

    let (mut client, _) = TestAcpClient::connect(&holder_sock).await?;
    client.send_command(&AcpHolderCommand::Shutdown).await?;
    client.drain_until_eof(Duration::from_secs(5)).await?;
    let status = tokio::time::timeout(Duration::from_secs(5), spawned.child.wait()).await??;
    assert!(status.success(), "acp-holder must exit 0 on Shutdown");

    wait_for_pid_esrch(harness_pid, Duration::from_secs(2)).await?;
    wait_for_pid_esrch(bg_pid, Duration::from_secs(2)).await?;
    assert_eq!(killpg(bg_pgid, None), Err(Errno::ESRCH));
    assert!(!holder_sock.exists(), "holder socket must be unlinked");
    Ok(())
}

#[tokio::test]
async fn acp_holder_unexpected_harness_exit_cleans_up_session_helpers_before_shutdown()
-> Result<(), Box<dyn core::error::Error>> {
    let mut sandbox = TestSandbox::new("crashpgid")?;
    let bg_pid_file = sandbox.root.join("crash-bg.pid");

    let script = format!(
        r#"#!/bin/sh
set -eu
BG_PID_FILE='{bg_pid_file}'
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
            printf '{{"jsonrpc":"2.0","id":%s,"result":{{"sessionId":"sess-crash-pgid"}}}}\n' "$id"
            ;;
        *'"method":"session/prompt"'*)
            printf '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"sess-crash-pgid","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"Before crash"}}}}}}}}\n'
            exit 2
            ;;
    esac
done
"#,
        bg_pid_file = bg_pid_file.display()
    );
    let mock_bin = sandbox.write_mock_script("mock-crash-pgid.sh", &script)?;

    let tab_id = TabId::from_bytes([0x77; 16]);
    let holder_sock = sandbox.paths.holder_socket_path(tab_id);
    let spec = AcpHolderLaunchSpec {
        tab_id,
        harness: HarnessKind::Agy,
        workspace_dir: sandbox.workspace_dir.clone(),
        holder_socket_path: holder_sock.clone(),
        program: mock_bin,
        args: Vec::new(),
        handshake_timeout_ms: 5_000,
        shutdown_grace_ms: 200,
    };

    let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let mut spawned =
        spawn_acp_holder_async(atcd_bin(), &spec, Duration::from_secs(10), &mut shutdown_rx)
            .await
            .map_err(|err| err.error)?;
    let holder_pid = Pid::from_raw(spawned.holder_pid.as_raw());
    let harness_pid = Pid::from_raw(i32::try_from(spawned.harness_pid)?);
    sandbox.track_pid(holder_pid);
    sandbox.track_pid(harness_pid);

    wait_for_file(&bg_pid_file, Duration::from_secs(5)).await?;
    let bg_pid = Pid::from_raw(fs::read_to_string(&bg_pid_file)?.trim().parse::<i32>()?);
    sandbox.track_pid(bg_pid);
    let bg_pgid = getpgid(Some(bg_pid))?;
    assert_eq!(getsid(Some(bg_pid))?, harness_pid);
    assert_ne!(bg_pgid, harness_pid);

    let (mut client, _) = TestAcpClient::connect(&holder_sock).await?;
    client
        .send_command(&AcpHolderCommand::SendPrompt {
            request_id: AcpHolderRequestId::new(1),
            blocks: vec![PromptBlock::Text {
                text: "Crash with helper".to_owned(),
            }],
            submitted_at_utc: sample_ts(600),
        })
        .await?;

    let mut saw_exited = false;
    while !saw_exited {
        if let Some(AcpHolderEvent::HarnessExited { exit_code, .. }) =
            client.next_event(Duration::from_secs(5)).await?
        {
            assert_eq!(exit_code, Some(2));
            saw_exited = true;
        }
    }

    // Session helper must be terminated upon harness exit (BEFORE `Shutdown` is even sent), while
    // `acp-holder` stays alive with the buffered transcript readable.
    wait_for_pid_esrch(bg_pid, Duration::from_secs(3)).await?;
    assert_eq!(killpg(bg_pgid, None), Err(Errno::ESRCH));
    assert!(kill(holder_pid, None).is_ok());

    client
        .send_command(&AcpHolderCommand::GetState {
            request_id: AcpHolderRequestId::new(2),
        })
        .await?;
    let state = match client.next_event(Duration::from_secs(5)).await? {
        Some(AcpHolderEvent::StateSnapshot { snapshot, .. }) => snapshot,
        other => panic!("expected StateSnapshot, got {other:?}"),
    };
    assert_eq!(state.status, ActivityStatus::Done);

    // Final `Shutdown` exits cleanly without signaling any old/reused session PID.
    client.send_command(&AcpHolderCommand::Shutdown).await?;
    client.drain_until_eof(Duration::from_secs(5)).await?;
    assert!(
        tokio::time::timeout(Duration::from_secs(5), spawned.child.wait())
            .await??
            .success()
    );
    assert!(!holder_sock.exists());
    Ok(())
}
