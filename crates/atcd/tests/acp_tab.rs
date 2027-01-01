use {
    atc_protocol::{
        ActivityStatus, AgentTabMeta, AgentTimelineEntry, AgentUpdate, HarnessKind,
        NEW_AGENT_TAB_TITLE, PromptBlock, RequestId, RpcErrorCode, SeqNo, TabDetails, TabId,
        TabRecord, UtcTimestamp, WorkspaceId,
    },
    atcd::{
        acp::{
            AcpHolderEvent, AcpHolderLaunchSpec, AcpHolderRequestId, AcpSupervisorCmd,
            AcpSupervisorEvent, ActiveAgentTab, AgentStartupReattachOutcome,
            cleanup_agent_tab_artifacts, reattach_persisted_agent_tabs_in_parallel,
            spawn_acp_holder_async, spawn_acp_holder_supervisor, terminate_acp_holder_and_cleanup,
        },
        client_conn::ClientId,
        paths::AtcdPaths,
        store::{HolderPid, PersistedTab},
    },
    core::time::Duration,
    nix::{
        errno::Errno,
        sys::signal::{Signal, kill, killpg},
        unistd::{Pid, getpgid, getsid},
    },
    std::{
        fs,
        os::unix::fs::{PermissionsExt, symlink},
        path::{Path, PathBuf},
        sync::atomic::{AtomicU64, Ordering},
        time::Instant,
    },
    tokio::{
        sync::{mpsc, watch},
        task::JoinSet,
    },
};

static TEST_DIR_COUNTER: AtomicU64 = AtomicU64::new(0);

fn atcd_bin() -> &'static Path {
    Path::new(env!("CARGO_BIN_EXE_atcd"))
}

fn sample_ts(offset_ms: i64) -> UtcTimestamp {
    UtcTimestamp::from_unix_millis(1_798_950_000_000 + offset_ms).expect("valid timestamp")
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
        let root = PathBuf::from(format!("/tmp/atc-at-{label}-{}-{seq}", std::process::id()));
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
            let _ = kill(pid, Signal::SIGCONT);
            let _ = kill(pid, Signal::SIGKILL);
            let _ = killpg(pid, Signal::SIGKILL);
        }
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn persisted_agent_tab(
    workspace_id: WorkspaceId,
    tab_id: TabId,
    harness: HarnessKind,
    acp_session_id: Option<&str>,
    holder_pid: Option<HolderPid>,
) -> PersistedTab {
    let ts = sample_ts(0);
    PersistedTab {
        holder_pid,
        record: TabRecord {
            tab_id,
            workspace_id,
            title: NEW_AGENT_TAB_TITLE.to_owned(),
            details: TabDetails::Agent(AgentTabMeta {
                harness,
                acp_session_id: acp_session_id.map(str::to_owned),
                status: ActivityStatus::Idle,
                prompt_count: 0,
                status_updated_seq: SeqNo::ZERO,
                status_updated_at_utc: ts.clone(),
            }),
            created_at_utc: ts.clone(),
            updated_at_utc: ts,
        },
    }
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

fn simple_mock_acp_script(session_id: &str) -> String {
    format!(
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
            printf '{{"jsonrpc":"2.0","id":%s,"result":{{"sessionId":"{session_id}"}}}}\n' "$id"
            ;;
        *'"method":"session/prompt"'*)
            id=$(extract_id "$line")
            printf '{{"jsonrpc":"2.0","method":"session/update","params":{{"sessionId":"{session_id}","update":{{"sessionUpdate":"agent_message_chunk","content":{{"type":"text","text":"Reply after resume"}}}}}}}}\n'
            printf '{{"jsonrpc":"2.0","id":%s,"result":{{"stopReason":"end_turn"}}}}\n' "$id"
            ;;
    esac
done
"#
    )
}

fn sigterm_ignoring_helper_mock_script(session_id: &str, bg_pid_file: &Path) -> String {
    format!(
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
            printf '{{"jsonrpc":"2.0","id":%s,"result":{{"sessionId":"{session_id}"}}}}\n' "$id"
            ;;
    esac
done
# Keep executing after stdin EOF so teardown must escalate SIGTERM -> SIGKILL across session PGIDs.
while :; do
    sleep 1
done
"#,
        bg_pid_file = bg_pid_file.display()
    )
}

#[tokio::test]
async fn sigstop_paused_acp_holder_reattaches_as_deferred_fails_requests_and_recovers_on_sigcont()
-> Result<(), Box<dyn core::error::Error>> {
    let mut sandbox = TestSandbox::new("sigstop-rec")?;
    let mock_bin = sandbox.write_mock_script("mock-rec.sh", &simple_mock_acp_script("sess-rec"))?;

    let ws_id = WorkspaceId::from_bytes([0x10; 16]);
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
    let spawned =
        spawn_acp_holder_async(atcd_bin(), &spec, Duration::from_secs(10), &mut shutdown_rx)
            .await
            .map_err(|err| err.error)?;
    let holder_pid = Pid::from_raw(spawned.holder_pid.as_raw());
    let harness_pid = Pid::from_raw(i32::try_from(spawned.harness_pid)?);
    sandbox.track_pid(holder_pid);
    sandbox.track_pid(harness_pid);

    // Pause `acp-holder` with SIGSTOP and wait for Linux SMP scheduler state `'T'`/`'t'`.
    kill(holder_pid, Signal::SIGSTOP)?;
    assert!(
        wait_until_pid_stopped(spawned.holder_pid.as_raw(), Duration::from_secs(2)).await,
        "acp-holder failed to enter TASK_STOPPED"
    );

    // Parallel startup reattachment MUST classify the paused holder as `Deferred` (never `ConfirmedDead`).
    let persisted = persisted_agent_tab(
        ws_id,
        tab_id,
        HarnessKind::Agy,
        Some("sess-rec"),
        Some(spawned.holder_pid),
    );
    let outcomes = reattach_persisted_agent_tabs_in_parallel(
        &sandbox.paths,
        vec![persisted],
        Duration::from_millis(250),
    )
    .await;
    assert_eq!(outcomes.len(), 1);
    assert!(
        matches!(outcomes[0], AgentStartupReattachOutcome::Deferred { .. }),
        "SIGSTOP-paused acp-holder must be Deferred, not ConfirmedDead"
    );

    // Spawn disconnected supervisor; verify requests while paused immediately fail with `IoError`.
    let (evt_tx, mut evt_rx) = mpsc::channel(32);
    let mut supervisor_tasks = JoinSet::new();
    let sup_tx = spawn_acp_holder_supervisor(
        tab_id,
        holder_sock.clone(),
        Some(spawned.holder_pid),
        None,
        evt_tx,
        &mut supervisor_tasks,
    );

    let mut active = ActiveAgentTab::new_disconnected(
        tab_id,
        ws_id,
        HarnessKind::Agy,
        holder_sock.clone(),
        Some(spawned.holder_pid),
        Some("sess-rec".to_owned()),
        sup_tx.clone(),
    );
    assert!(!active.is_connected());
    assert_eq!(
        active
            .enqueue_get_state(ClientId::new(1), RequestId::new(1))
            .expect_err("disconnected ActiveAgentTab rejects GetState")
            .code,
        RpcErrorCode::IoError
    );

    // Directly sending commands to the disconnected supervisor must also fail immediately with `IoError`.
    sup_tx.send(AcpSupervisorCmd::GetState {
        request_id: AcpHolderRequestId::new(100),
    })?;
    sup_tx.send(AcpSupervisorCmd::SendPrompt {
        request_id: AcpHolderRequestId::new(101),
        blocks: vec![PromptBlock::Text {
            text: "while paused".to_owned(),
        }],
        submitted_at_utc: sample_ts(10),
    })?;

    for expected_req in [AcpHolderRequestId::new(100), AcpHolderRequestId::new(101)] {
        match tokio::time::timeout(Duration::from_secs(2), evt_rx.recv()).await? {
            Some(AcpSupervisorEvent::CommandFailed {
                tab_id: evt_tab,
                request_id,
                error,
            }) => {
                assert_eq!(evt_tab, tab_id);
                assert_eq!(request_id, expected_req);
                assert_eq!(error.code, RpcErrorCode::IoError);
            },
            other => panic!("expected CommandFailed(IoError) while paused, got {other:?}"),
        }
    }

    // Resume `acp-holder` with SIGCONT: supervisor reconnects and delivers `Reconnected { hello }`.
    kill(holder_pid, Signal::SIGCONT)?;
    let reconnected_hello =
        match tokio::time::timeout(Duration::from_secs(5), evt_rx.recv()).await? {
            Some(AcpSupervisorEvent::Reconnected {
                tab_id: evt_tab,
                hello,
            }) => {
                assert_eq!(evt_tab, tab_id);
                hello
            },
            other => panic!("expected Reconnected after SIGCONT, got {other:?}"),
        };
    let effects = active.ingest_reconnected_hello(&reconnected_hello);
    assert!(active.is_connected());
    assert_eq!(effects.harness_pid_changed, Some(spawned.harness_pid));

    // Send live prompt and GetState through `ActiveAgentTab` and correlate replies.
    let prompt_req = active
        .enqueue_send_prompt(
            ClientId::new(1),
            RequestId::new(2),
            vec![PromptBlock::Text {
                text: "Hello after SIGCONT".to_owned(),
            }],
            sample_ts(20),
        )
        .expect("enqueue_send_prompt succeeds after reconnect");

    let mut saw_prompt_ok = false;
    let mut saw_turn_finished = false;
    while !(saw_prompt_ok && saw_turn_finished) {
        match tokio::time::timeout(Duration::from_secs(5), evt_rx.recv()).await? {
            Some(AcpSupervisorEvent::HolderEvent {
                event:
                    AcpHolderEvent::CommandResult {
                        request_id,
                        result: Ok(()),
                    },
                ..
            }) if request_id == prompt_req => {
                let pending = active
                    .take_pending_request(request_id)
                    .expect("correlated SendPrompt request");
                assert_eq!(pending.client_id(), ClientId::new(1));
                assert_eq!(pending.request_id(), RequestId::new(2));
                saw_prompt_ok = true;
            },
            Some(AcpSupervisorEvent::HolderEvent {
                event:
                    AcpHolderEvent::AgentUpdated {
                        update: AgentUpdate::TurnFinished,
                        ..
                    },
                ..
            }) => {
                saw_turn_finished = true;
            },
            Some(AcpSupervisorEvent::HolderEvent {
                event: AcpHolderEvent::AgentUpdated { .. },
                ..
            }) => {},
            other => panic!("unexpected event during resumed prompt turn: {other:?}"),
        }
    }

    let state_req = active
        .enqueue_get_state(ClientId::new(1), RequestId::new(3))
        .expect("enqueue_get_state succeeds after reconnect");
    let snapshot = match tokio::time::timeout(Duration::from_secs(5), evt_rx.recv()).await? {
        Some(AcpSupervisorEvent::HolderEvent {
            event:
                AcpHolderEvent::StateSnapshot {
                    request_id,
                    snapshot,
                },
            ..
        }) if request_id == state_req => {
            let pending = active
                .take_pending_request(request_id)
                .expect("correlated GetState request");
            assert_eq!(pending.request_id(), RequestId::new(3));
            snapshot
        },
        other => panic!("expected StateSnapshot, got {other:?}"),
    };
    assert_eq!(snapshot.status, ActivityStatus::Done);
    assert_eq!(snapshot.prompt_count, 1);
    assert_eq!(snapshot.entries, vec![
        AgentTimelineEntry::UserPrompt {
            entry_id: "entry-1".to_owned(),
            blocks: vec![PromptBlock::Text {
                text: "Hello after SIGCONT".to_owned(),
            }],
            submitted_at_utc: sample_ts(20),
        },
        AgentTimelineEntry::AssistantMessage {
            entry_id: "entry-2".to_owned(),
            markdown: "Reply after resume".to_owned(),
        },
    ]);

    // Hand off and tear down cleanly via `into_close_plan` + `terminate_acp_holder_and_cleanup`.
    let (mut plan, remaining_pending) = active.into_close_plan();
    assert!(remaining_pending.is_empty());
    let handoff = tokio::time::timeout(Duration::from_secs(2), &mut plan.handoff_rx).await??;
    let handed_off = plan.apply_handoff(handoff);
    assert!(handed_off.is_some());

    terminate_acp_holder_and_cleanup(
        plan.tab_id,
        plan.holder_socket_path,
        plan.holder_pid,
        plan.harness_pid,
        plan.harness_exited,
        handed_off,
        Some(spawned.child),
        Duration::from_millis(500),
    )
    .await;

    while let Some(res) = supervisor_tasks.join_next().await {
        res?;
    }
    wait_for_pid_esrch(holder_pid, Duration::from_secs(2)).await?;
    wait_for_pid_esrch(harness_pid, Duration::from_secs(2)).await?;
    assert!(!holder_sock.exists());
    Ok(())
}

#[tokio::test]
async fn sigstop_paused_acp_holder_teardown_wakes_and_terminates_sigterm_ignoring_helper()
-> Result<(), Box<dyn core::error::Error>> {
    let mut sandbox = TestSandbox::new("sigstop-close")?;
    let bg_pid_file = sandbox.root.join("bg.pid");
    let mock_bin = sandbox.write_mock_script(
        "mock-sigstop-close.sh",
        &sigterm_ignoring_helper_mock_script("sess-paused-close", &bg_pid_file),
    )?;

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
        shutdown_grace_ms: 200,
    };

    let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let spawned =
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

    // Pause `acp-holder` with SIGSTOP and NEVER send SIGCONT from the test.
    kill(holder_pid, Signal::SIGSTOP)?;
    assert!(wait_until_pid_stopped(spawned.holder_pid.as_raw(), Duration::from_secs(2)).await);

    // `terminate_acp_holder_and_cleanup` must send SIGCONT before Shutdown, terminate both the
    // holder and the SIGTERM-ignoring separate-PGID background helper, and unlink the socket.
    terminate_acp_holder_and_cleanup(
        tab_id,
        holder_sock.clone(),
        Some(spawned.holder_pid),
        Some(spawned.harness_pid),
        false,
        None,
        Some(spawned.child),
        Duration::from_millis(200),
    )
    .await;

    wait_for_pid_esrch(holder_pid, Duration::from_secs(2)).await?;
    wait_for_pid_esrch(harness_pid, Duration::from_secs(2)).await?;
    wait_for_pid_esrch(bg_pid, Duration::from_secs(2)).await?;
    assert_eq!(killpg(bg_pgid, None), Err(Errno::ESRCH));
    assert!(!holder_sock.exists(), "holder socket must be unlinked");
    Ok(())
}

#[tokio::test]
async fn sigkill_dead_acp_holder_teardown_sweeps_harness_session_pgids_via_fallback()
-> Result<(), Box<dyn core::error::Error>> {
    let mut sandbox = TestSandbox::new("sigkill-fb")?;
    let bg_pid_file = sandbox.root.join("fb-bg.pid");
    let mock_bin = sandbox.write_mock_script(
        "mock-sigkill-fb.sh",
        &sigterm_ignoring_helper_mock_script("sess-sigkill-fb", &bg_pid_file),
    )?;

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

    // Abruptly kill `acp-holder` with SIGKILL while its harness and separate-PGID helper remain alive!
    kill(holder_pid, Signal::SIGKILL)?;
    let _ = tokio::time::timeout(Duration::from_secs(2), spawned.child.wait()).await??;
    wait_for_pid_esrch(holder_pid, Duration::from_secs(2)).await?;
    assert!(
        kill(harness_pid, None).is_ok(),
        "harness should still be alive after holder SIGKILL"
    );
    assert!(
        kill(bg_pid, None).is_ok(),
        "separate-PGID helper should still be alive after holder SIGKILL"
    );
    assert!(
        holder_sock.exists(),
        "SIGKILL leaves stale socket on disk until teardown cleans it"
    );

    // Fallback teardown must sweep `harness_pid`'s entire POSIX session and unlink the stale socket.
    terminate_acp_holder_and_cleanup(
        tab_id,
        holder_sock.clone(),
        Some(spawned.holder_pid),
        Some(spawned.harness_pid),
        false,
        None,
        None,
        Duration::from_millis(200),
    )
    .await;

    wait_for_pid_esrch(harness_pid, Duration::from_secs(2)).await?;
    wait_for_pid_esrch(bg_pid, Duration::from_secs(2)).await?;
    assert_eq!(killpg(bg_pgid, None), Err(Errno::ESRCH));
    assert!(!holder_sock.exists(), "stale socket must be unlinked");
    Ok(())
}

#[tokio::test]
async fn parallel_startup_reattachment_classifies_live_paused_and_confirmed_dead_holders()
-> Result<(), Box<dyn core::error::Error>> {
    let mut sandbox = TestSandbox::new("reattach-mix")?;
    let mock_live =
        sandbox.write_mock_script("mock-live.sh", &simple_mock_acp_script("sess-live"))?;
    let mock_dead =
        sandbox.write_mock_script("mock-dead.sh", &simple_mock_acp_script("sess-dead"))?;

    let ws_id = WorkspaceId::from_bytes([0x40; 16]);
    let tab_live = TabId::from_bytes([0x41; 16]);
    let paused_tab_ids = [
        TabId::from_bytes([0x42; 16]),
        TabId::from_bytes([0x46; 16]),
        TabId::from_bytes([0x47; 16]),
        TabId::from_bytes([0x48; 16]),
    ];
    let tab_dead_stale_sock = TabId::from_bytes([0x43; 16]);
    let tab_dead_missing_sock = TabId::from_bytes([0x44; 16]);

    let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);

    // 1. Live responsive holder.
    let live_spec = AcpHolderLaunchSpec {
        tab_id: tab_live,
        harness: HarnessKind::Agy,
        workspace_dir: sandbox.workspace_dir.clone(),
        holder_socket_path: sandbox.paths.holder_socket_path(tab_live),
        program: mock_live,
        args: Vec::new(),
        handshake_timeout_ms: 5_000,
        shutdown_grace_ms: 300,
    };
    let live_spawned = spawn_acp_holder_async(
        atcd_bin(),
        &live_spec,
        Duration::from_secs(10),
        &mut shutdown_rx,
    )
    .await
    .map_err(|err| err.error)?;
    sandbox.track_pid(Pid::from_raw(live_spawned.holder_pid.as_raw()));
    sandbox.track_pid(Pid::from_raw(i32::try_from(live_spawned.harness_pid)?));

    // 2. Four SIGSTOP-paused live holders so sequential reattachment (4 * 300ms = 1,200ms)
    //    would clearly exceed the parallel upper bound (< 900ms).
    let mut paused_spawned = Vec::with_capacity(paused_tab_ids.len());
    for (idx, &paused_tab_id) in paused_tab_ids.iter().enumerate() {
        let mock_paused = sandbox.write_mock_script(
            &format!("mock-paused-{idx}.sh"),
            &simple_mock_acp_script(&format!("sess-paused-{idx}")),
        )?;
        let paused_spec = AcpHolderLaunchSpec {
            tab_id: paused_tab_id,
            harness: HarnessKind::Opencode,
            workspace_dir: sandbox.workspace_dir.clone(),
            holder_socket_path: sandbox.paths.holder_socket_path(paused_tab_id),
            program: mock_paused,
            args: Vec::new(),
            handshake_timeout_ms: 5_000,
            shutdown_grace_ms: 300,
        };
        let spawned = spawn_acp_holder_async(
            atcd_bin(),
            &paused_spec,
            Duration::from_secs(10),
            &mut shutdown_rx,
        )
        .await
        .map_err(|err| err.error)?;
        let paused_hpid = Pid::from_raw(spawned.holder_pid.as_raw());
        sandbox.track_pid(paused_hpid);
        sandbox.track_pid(Pid::from_raw(i32::try_from(spawned.harness_pid)?));
        kill(paused_hpid, Signal::SIGSTOP)?;
        assert!(wait_until_pid_stopped(spawned.holder_pid.as_raw(), Duration::from_secs(2)).await);
        paused_spawned.push((paused_tab_id, spawned));
    }

    // 3. SIGKILLed holder leaving a stale unowned socket file (`ECONNREFUSED`).
    let dead_spec = AcpHolderLaunchSpec {
        tab_id: tab_dead_stale_sock,
        harness: HarnessKind::Agy,
        workspace_dir: sandbox.workspace_dir.clone(),
        holder_socket_path: sandbox.paths.holder_socket_path(tab_dead_stale_sock),
        program: mock_dead,
        args: Vec::new(),
        handshake_timeout_ms: 5_000,
        shutdown_grace_ms: 300,
    };
    let mut dead_spawned = spawn_acp_holder_async(
        atcd_bin(),
        &dead_spec,
        Duration::from_secs(10),
        &mut shutdown_rx,
    )
    .await
    .map_err(|err| err.error)?;
    let dead_hpid = Pid::from_raw(dead_spawned.holder_pid.as_raw());
    let dead_harness_pid = Pid::from_raw(i32::try_from(dead_spawned.harness_pid)?);
    sandbox.track_pid(dead_hpid);
    sandbox.track_pid(dead_harness_pid);
    kill(dead_hpid, Signal::SIGKILL)?;
    let _ = tokio::time::timeout(Duration::from_secs(2), dead_spawned.child.wait()).await??;
    let _ = killpg(dead_harness_pid, Signal::SIGKILL);
    wait_for_pid_esrch(dead_hpid, Duration::from_secs(2)).await?;
    assert!(
        sandbox
            .paths
            .holder_socket_path(tab_dead_stale_sock)
            .exists(),
        "SIGKILL leaves stale socket on disk"
    );

    let mut tabs = vec![persisted_agent_tab(
        ws_id,
        tab_live,
        HarnessKind::Agy,
        Some("sess-live"),
        Some(live_spawned.holder_pid),
    )];
    for (idx, (paused_tab_id, spawned)) in paused_spawned.iter().enumerate() {
        tabs.push(persisted_agent_tab(
            ws_id,
            *paused_tab_id,
            HarnessKind::Opencode,
            Some(&format!("sess-paused-{idx}")),
            Some(spawned.holder_pid),
        ));
    }
    tabs.push(persisted_agent_tab(
        ws_id,
        tab_dead_stale_sock,
        HarnessKind::Agy,
        Some("sess-dead"),
        Some(dead_spawned.holder_pid),
    ));
    tabs.push(persisted_agent_tab(
        ws_id,
        tab_dead_missing_sock,
        HarnessKind::Opencode,
        None,
        None,
    ));

    let shared_timeout = Duration::from_millis(300);
    let started = Instant::now();
    let outcomes =
        reattach_persisted_agent_tabs_in_parallel(&sandbox.paths, tabs, shared_timeout).await;
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_millis(900),
        "4 paused holders must share one 300 ms deadline rather than timing out sequentially (>= 1,200 ms); took {elapsed:?}"
    );
    assert_eq!(outcomes.len(), 7);

    let mut live_client = None;
    let mut deferred_ids = Vec::new();
    let mut confirmed_dead_ids = Vec::new();
    for outcome in outcomes {
        match outcome {
            AgentStartupReattachOutcome::Connected { tab, client, hello } => {
                assert_eq!(tab.record.tab_id, tab_live);
                assert_eq!(hello.acp_session_id, "sess-live");
                live_client = Some(client);
            },
            AgentStartupReattachOutcome::Deferred { tab } => {
                deferred_ids.push(tab.record.tab_id);
            },
            AgentStartupReattachOutcome::ConfirmedDead { tab } => {
                confirmed_dead_ids.push(tab.record.tab_id);
            },
        }
    }

    assert!(live_client.is_some(), "live holder must be Connected");
    assert_eq!(deferred_ids.len(), paused_tab_ids.len());
    for paused_tab_id in paused_tab_ids {
        assert!(deferred_ids.contains(&paused_tab_id));
    }
    assert_eq!(confirmed_dead_ids.len(), 2);
    assert!(confirmed_dead_ids.contains(&tab_dead_stale_sock));
    assert!(confirmed_dead_ids.contains(&tab_dead_missing_sock));

    // Verify `cleanup_agent_tab_artifacts` removes the stale socket and refuses symlinks.
    cleanup_agent_tab_artifacts(&sandbox.paths, tab_dead_stale_sock);
    assert!(
        !sandbox
            .paths
            .holder_socket_path(tab_dead_stale_sock)
            .exists()
    );

    let victim = sandbox.root.join("precious.txt");
    fs::write(&victim, b"keep-me")?;
    let symlink_tab = TabId::from_bytes([0x45; 16]);
    let symlink_sock = sandbox.paths.holder_socket_path(symlink_tab);
    symlink(&victim, &symlink_sock)?;
    cleanup_agent_tab_artifacts(&sandbox.paths, symlink_tab);
    assert!(
        fs::symlink_metadata(&symlink_sock)?
            .file_type()
            .is_symlink()
    );
    assert_eq!(fs::read(&victim)?, b"keep-me");

    // Cleanly tear down all surviving holders (live and SIGSTOP-paused).
    terminate_acp_holder_and_cleanup(
        tab_live,
        sandbox.paths.holder_socket_path(tab_live),
        Some(live_spawned.holder_pid),
        Some(live_spawned.harness_pid),
        false,
        live_client,
        Some(live_spawned.child),
        Duration::from_millis(300),
    )
    .await;
    assert!(!sandbox.paths.holder_socket_path(tab_live).exists());
    for (paused_tab_id, spawned) in paused_spawned {
        terminate_acp_holder_and_cleanup(
            paused_tab_id,
            sandbox.paths.holder_socket_path(paused_tab_id),
            Some(spawned.holder_pid),
            Some(spawned.harness_pid),
            false,
            None,
            Some(spawned.child),
            Duration::from_millis(300),
        )
        .await;
        assert!(!sandbox.paths.holder_socket_path(paused_tab_id).exists());
    }
    Ok(())
}

#[tokio::test]
async fn teardown_skips_session_fallback_when_harness_already_exited()
-> Result<(), Box<dyn core::error::Error>> {
    let mut sandbox = TestSandbox::new("pid-reuse")?;
    // Spawn an unrelated background process to stand in for a reused OS PID after `harness_exited`.
    let mut unrelated = tokio::process::Command::new("/bin/sh")
        .args(["-c", "while :; do sleep 1; done"])
        .process_group(0)
        .spawn()?;
    let unrelated_pid_u32 = unrelated.id().expect("spawned unrelated pid");
    let unrelated_pid = Pid::from_raw(i32::try_from(unrelated_pid_u32)?);
    sandbox.track_pid(unrelated_pid);

    let tab_id = TabId::from_bytes([0x55; 16]);
    let stale_sock = sandbox.paths.holder_socket_path(tab_id);
    fs::write(&stale_sock, b"stale")?;

    // With `harness_exited = true`, teardown must unlink the stale socket without signaling `unrelated_pid`.
    terminate_acp_holder_and_cleanup(
        tab_id,
        stale_sock.clone(),
        None,
        Some(unrelated_pid_u32),
        true,
        None,
        None,
        Duration::from_millis(200),
    )
    .await;

    assert!(!stale_sock.exists(), "stale socket must be unlinked");
    assert!(
        unrelated.try_wait()?.is_none(),
        "teardown must NOT signal harness_pid when harness_exited == true"
    );
    assert!(kill(unrelated_pid, None).is_ok());

    unrelated.kill().await?;
    Ok(())
}
