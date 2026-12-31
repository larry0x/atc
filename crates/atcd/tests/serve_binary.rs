mod common;

use {
    atc_protocol::{HarnessKind, HomeSubPath, RequestOp, ResponseBody},
    atcd::{
        boot_id::BootId, config::load_atcd_config, ring_log::RingLog, serve::ServeOptions,
        store::StateStore,
    },
    common::{RunningDaemon, TempTestRoot, TestClient, atcd_bin_path},
    core::time::Duration,
    nix::{
        sys::signal::{Signal, kill},
        unistd::Pid,
    },
    std::{
        collections::BTreeSet,
        fs,
        process::{Child, Command, Stdio},
        time::Instant,
    },
};

struct SubprocessDaemon(Child);

impl Drop for SubprocessDaemon {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn wait_for_socket_connectable(socket_path: &std::path::Path, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if std::os::unix::net::UnixStream::connect(socket_path).is_ok() {
            return;
        }
        std::thread::sleep(Duration::from_millis(15));
    }
    panic!(
        "timed out waiting for subprocess atcd.sock at '{}'",
        socket_path.display()
    );
}

#[test]
fn default_cli_mode_loads_atcd_toml_survives_sigkill_same_boot_and_purges_tabs_on_reboot() {
    let root = TempTestRoot::new("bin");
    fs::create_dir_all(&root.paths.config_dir).expect("create config_dir");
    fs::write(
        &root.paths.config_file,
        "machine_name = \"rig-binary-01\"\n\
         \n\
         [listen]\n\
         unix_socket = true\n\
         \n\
         [harnesses]\n\
         opencode = \"opencode\"\n",
    )
    .expect("write atcd.toml");

    let home_root = root.root.join("home");
    let xdg_cfg_root = root.root.join("cfg");
    let xdg_st_root = root.root.join("st");

    // 1. Launch `atcd` with ZERO CLI arguments (verifying default `AtcdCommand::Serve` mode!).
    let mut proc1 = SubprocessDaemon(
        Command::new(atcd_bin_path())
            .env("HOME", &home_root)
            .env("XDG_CONFIG_HOME", &xdg_cfg_root)
            .env("XDG_STATE_HOME", &xdg_st_root)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn bare `atcd` binary"),
    );
    wait_for_socket_connectable(&root.paths.unix_socket_path, Duration::from_secs(5));

    let mut c1 = TestClient::connect_unix(&root.paths.unix_socket_path);
    let (machine_name, host_boot_id) = c1.handshake();
    assert_eq!(machine_name.as_str(), "rig-binary-01");
    assert!(!host_boot_id.is_empty());

    let ResponseBody::Snapshot {
        snapshot: snap0, ..
    } = c1.request(RequestOp::GetSnapshot).expect("GetSnapshot")
    else {
        panic!("expected Snapshot");
    };
    assert_eq!(snap0.configured_harnesses, vec![HarnessKind::Opencode]);

    // Create two workspaces and two Terminal tabs (`tab_survive` and `tab_die`).
    let ResponseBody::Workspace(ws1) = c1
        .request(RequestOp::CreateWorkspace {
            sub_path: HomeSubPath::try_new("ws-keep-1").expect("subpath"),
        })
        .expect("CreateWorkspace 1")
    else {
        panic!("expected Workspace 1");
    };
    let ResponseBody::Workspace(ws2) = c1
        .request(RequestOp::CreateWorkspace {
            sub_path: HomeSubPath::try_new("ws-keep-2").expect("subpath"),
        })
        .expect("CreateWorkspace 2")
    else {
        panic!("expected Workspace 2");
    };

    let ResponseBody::Tab(tab_survive) = c1
        .request(RequestOp::CreateTerminalTab {
            workspace_id: ws1.workspace_id,
            cols: 90,
            rows: 30,
            pixel_w: 0,
            pixel_h: 0,
        })
        .expect("CreateTerminalTab survive")
    else {
        panic!("expected Tab survive");
    };
    let ResponseBody::Tab(tab_die) = c1
        .request(RequestOp::CreateTerminalTab {
            workspace_id: ws2.workspace_id,
            cols: 80,
            rows: 24,
            pixel_w: 0,
            pixel_h: 0,
        })
        .expect("CreateTerminalTab die")
    else {
        panic!("expected Tab die");
    };

    // Record `tab_survive`'s shell PID before crashing `atcd serve`, and arm an offline job gated
    // on `./release_offline_msg` inside `ws1` (`PWD`, NOT `$HOME`!).
    c1.send_terminal_input(
        tab_survive.tab_id,
        b"k=SH_PID; printf '\\n%s=%s:END\\n' \"$k\" \"$$\"; \
          (while [ ! -f ./release_offline_msg ]; do sleep 0.01; done; \
           printf '\\033[6n'; \
           ko=OFFLINE_OUT; printf '\\n%s=%s:END\\n' \"$ko\" \"survived\") &\n",
    );
    let shell_pid_before = c1.wait_for_marker(
        tab_survive.tab_id,
        "\nSH_PID=",
        ":END",
        Duration::from_secs(5),
    );
    drop(c1);

    // 2. Crash `atcd serve` abruptly via `SIGKILL` (`kill -9`)!
    proc1.0.kill().expect("SIGKILL atcd serve");
    let _ = proc1.0.wait();

    // Terminate `tab_die`'s `pty-holder` while `atcd serve` is offline so startup prunes `tab_die`.
    let die_holder_pid = {
        let store = StateStore::open(&root.paths.state_db_path).expect("open state.db");
        store
            .get_tab(tab_die.tab_id)
            .expect("query tab_die")
            .expect("tab_die row")
            .holder_pid
            .expect("tab_die holder_pid")
    };
    let _ = kill(Pid::from_raw(die_holder_pid.as_raw()), Signal::SIGKILL);
    let die_sock = root.paths.holder_socket_path(tab_die.tab_id);
    let die_wait_dl = Instant::now() + Duration::from_secs(5);
    while std::os::unix::net::UnixStream::connect(&die_sock).is_ok() {
        assert!(
            Instant::now() < die_wait_dl,
            "timed out waiting for killed holder socket to close"
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    // Trigger `tab_survive`'s background job while `atcd serve` is completely offline, and wait
    // until `RingLog` on disk contains `OFFLINE_OUT=survived:END`!
    let ws1_dir = home_root.join("ws-keep-1");
    fs::write(ws1_dir.join("release_offline_msg"), b"1\n").expect("write offline gate");
    let survive_scrollback = root.paths.tab_scrollback_dir(tab_survive.tab_id);
    let ring_wait_dl = Instant::now() + Duration::from_secs(5);
    loop {
        let retained =
            RingLog::read_retained_from_dir(&survive_scrollback).expect("read offline RingLog");
        if String::from_utf8_lossy(&retained.bytes).contains("\nOFFLINE_OUT=survived:END") {
            break;
        }
        assert!(
            Instant::now() < ring_wait_dl,
            "timed out waiting for offline pty-holder output in RingLog"
        );
        std::thread::sleep(Duration::from_millis(15));
    }

    // 3. Restart `atcd serve` on the same boot: cleans stale `atcd.sock`, prunes `tab_die`, and
    //    reattaches seamlessly to `tab_survive` with identical shell PID and sanitized offline replay!
    let mut proc2 = SubprocessDaemon(
        Command::new(atcd_bin_path())
            .arg("serve")
            .env("HOME", &home_root)
            .env("XDG_CONFIG_HOME", &xdg_cfg_root)
            .env("XDG_STATE_HOME", &xdg_st_root)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn `atcd serve` after SIGKILL"),
    );
    // Wait until the stale socket inode is replaced by a live connectable socket.
    wait_for_socket_connectable(&root.paths.unix_socket_path, Duration::from_secs(5));

    let mut c2 = TestClient::connect_unix(&root.paths.unix_socket_path);
    let _ = c2.handshake();
    let ResponseBody::Snapshot {
        snapshot: snap1, ..
    } = c2
        .request(RequestOp::GetSnapshot)
        .expect("GetSnapshot after restart")
    else {
        panic!("expected Snapshot");
    };

    let ws_ids: BTreeSet<_> = snap1.workspaces.iter().map(|w| w.workspace_id).collect();
    assert_eq!(ws_ids, BTreeSet::from([ws1.workspace_id, ws2.workspace_id]));
    assert_eq!(
        snap1.tabs.len(),
        1,
        "dead tab_die must be pruned on same-boot restart"
    );
    assert_eq!(snap1.tabs[0].tab_id, tab_survive.tab_id);
    assert!(!die_sock.exists(), "pruned holder socket must be unlinked");
    assert!(
        !root.paths.tab_scrollback_dir(tab_die.tab_id).exists(),
        "pruned tab scrollback must be deleted"
    );

    let _ = c2
        .request(RequestOp::AttachTerminalTab {
            tab_id: tab_survive.tab_id,
        })
        .expect("AttachTerminalTab after restart");
    assert_eq!(
        c2.wait_for_marker(
            tab_survive.tab_id,
            "\nOFFLINE_OUT=",
            ":END",
            Duration::from_secs(5)
        ),
        "survived"
    );
    assert!(
        !c2.terminal_bytes[&tab_survive.tab_id]
            .windows(4)
            .any(|w| w == b"\x1b[6n"),
        "offline `\x1b[6n` query must be stripped from replay"
    );

    c2.send_terminal_input(
        tab_survive.tab_id,
        b"k=SH_PID_AFTER; printf '\\n%s=%s:END\\n' \"$k\" \"$$\"\n",
    );
    let shell_pid_after = c2.wait_for_marker(
        tab_survive.tab_id,
        "\nSH_PID_AFTER=",
        ":END",
        Duration::from_secs(5),
    );
    assert_eq!(
        shell_pid_after, shell_pid_before,
        "child shell PID must remain uninterrupted across atcd serve SIGKILL and restart"
    );

    // Record `tab_survive`'s holder PID so we can terminate the detached holder cleanly after testing
    // simulated OS reboot (`NewBoot`) reconciliation.
    let survive_holder_pid = {
        let store = StateStore::open(&root.paths.state_db_path).expect("open state.db");
        store
            .get_tab(tab_survive.tab_id)
            .expect("query tab_survive")
            .expect("tab_survive row")
            .holder_pid
            .expect("tab_survive holder_pid")
    };

    drop(c2);
    proc2.0.kill().expect("stop proc2 before simulated reboot");
    let _ = proc2.0.wait();
    let _ = kill(Pid::from_raw(survive_holder_pid.as_raw()), Signal::SIGKILL);
    if let Ok(raw_shell_pid) = shell_pid_after.trim().parse::<i32>() {
        let _ = nix::sys::signal::killpg(Pid::from_raw(raw_shell_pid), Signal::SIGKILL);
    }
    let survive_sock = root.paths.holder_socket_path(tab_survive.tab_id);
    let survive_wait_dl = Instant::now() + Duration::from_secs(5);
    while std::os::unix::net::UnixStream::connect(&survive_sock).is_ok() {
        assert!(
            Instant::now() < survive_wait_dl,
            "timed out waiting for tab_survive holder to exit before simulated reboot"
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    // 4. Simulated OS reboot (`b_curr != b_stored`): purges all prior-boot tabs, `holders/`, and
    //    `scrollback/`, while restoring every persisted workspace as an empty workspace!
    let loaded_cfg = load_atcd_config(&root.paths.config_file).expect("load atcd.toml");
    let reboot_opts = ServeOptions::new(
        root.paths.clone(),
        loaded_cfg,
        BootId::try_new("simulated-reboot-uuid-2").expect("boot id"),
        atcd_bin_path(),
    );
    let mut rebooted_daemon = RunningDaemon::start(reboot_opts).expect("start rebooted daemon");
    let mut c3 = TestClient::connect_unix(&root.paths.unix_socket_path);
    let (_, reported_boot) = c3.handshake();
    assert_eq!(reported_boot, "simulated-reboot-uuid-2");

    let ResponseBody::Snapshot {
        snapshot: snap2, ..
    } = c3
        .request(RequestOp::GetSnapshot)
        .expect("GetSnapshot after reboot")
    else {
        panic!("expected Snapshot");
    };
    let restored_ws_ids: BTreeSet<_> = snap2.workspaces.iter().map(|w| w.workspace_id).collect();
    assert_eq!(
        restored_ws_ids,
        BTreeSet::from([ws1.workspace_id, ws2.workspace_id])
    );
    assert!(
        snap2.tabs.is_empty(),
        "OS reboot must restore persisted workspaces with zero open tabs"
    );
    assert_eq!(
        fs::read_dir(&root.paths.holders_dir)
            .expect("read holders_dir")
            .count(),
        0
    );
    assert_eq!(
        fs::read_dir(&root.paths.scrollback_dir)
            .expect("read scrollback_dir")
            .count(),
        0
    );

    drop(c3);
    rebooted_daemon.stop();
}
