use {
    atc_protocol::{
        BootId, ClientControl, DaemonEvent, FrameDecoder, HomeSubPath, MachineName,
        PROTOCOL_VERSION, RequestId, RequestOp, ResponseBody, SequencedSnapshot, ServerControl,
        ServerFrame, TreeEntry, TreeEntryKind, WorkspaceGitSummary, encode_client_control,
    },
    atcd::{
        config::{AtcdConfig, HarnessesConfig, ListenConfig},
        git_ops::{GitEnv, compute_workspace_git_summary, probe_git_context},
        paths::AtcdPaths,
        serve::{DaemonServer, ServeOptions},
        store::CanonicalWorkspacePath,
        tree_ops::read_workspace_tree,
    },
    core::time::Duration,
    std::{
        collections::BTreeMap,
        fs,
        os::unix::fs::symlink,
        path::{Path, PathBuf},
        process::Command,
        sync::atomic::{AtomicU64, Ordering},
    },
    tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::UnixStream,
        sync::oneshot,
    },
};

static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

fn make_test_root(label: &str) -> Result<PathBuf, Box<dyn core::error::Error>> {
    let id = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
    let root = PathBuf::from(format!("/tmp/atc-git-{label}-{}-{id}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root)?;
    Ok(root)
}

fn canonical_ws(path: &Path) -> Result<CanonicalWorkspacePath, Box<dyn core::error::Error>> {
    let canon = fs::canonicalize(path)?;
    let utf8 = canon.to_str().ok_or("utf8 workspace path")?;
    Ok(CanonicalWorkspacePath::try_new(utf8)?)
}

/// Runs a `git` setup command in tests with isolated configuration and stripped hook env vars.
fn run_git_setup(
    cwd: &Path,
    args: &[&str],
    git_env: &GitEnv,
) -> Result<String, Box<dyn core::error::Error>> {
    let mut cmd = Command::new("git");
    cmd.current_dir(cwd)
        .args(args)
        .env("GIT_OPTIONAL_LOCKS", "0")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("LC_ALL", "C")
        .env("GIT_AUTHOR_NAME", "ATC Test")
        .env("GIT_AUTHOR_EMAIL", "atc-test@example.com")
        .env("GIT_COMMITTER_NAME", "ATC Test")
        .env("GIT_COMMITTER_EMAIL", "atc-test@example.com");
    for var in [
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_INDEX_FILE",
        "GIT_COMMON_DIR",
        "GIT_OBJECT_DIRECTORY",
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
        "GIT_PREFIX",
    ] {
        cmd.env_remove(var);
    }
    if let Some(cfg) = &git_env.git_config_global {
        cmd.env("GIT_CONFIG_GLOBAL", cfg);
    }
    if let Some(xdg) = &git_env.xdg_config_home {
        cmd.env("XDG_CONFIG_HOME", xdg);
    }
    if let Some(home) = &git_env.home {
        cmd.env("HOME", home);
    }
    if git_env.disable_system_config {
        cmd.env("GIT_CONFIG_NOSYSTEM", "1");
    }

    let output = cmd.output()?;
    if !output.status.success() {
        return Err(format!(
            "git {:?} failed ({:?}): {}",
            args,
            output.status.code(),
            String::from_utf8_lossy(&output.stderr)
        )
        .into());
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

fn isolated_git_env(root: &Path) -> Result<GitEnv, Box<dyn core::error::Error>> {
    let cfg_dir = root.join("git-home-cfg");
    fs::create_dir_all(&cfg_dir)?;
    let global_cfg = cfg_dir.join("gitconfig");
    if !global_cfg.exists() {
        fs::write(&global_cfg, "")?;
    }
    Ok(GitEnv {
        git_config_global: Some(global_cfg),
        xdg_config_home: Some(cfg_dir.clone()),
        home: Some(cfg_dir),
        disable_system_config: true,
    })
}

fn entries_by_path(entries: &[TreeEntry]) -> BTreeMap<&str, (TreeEntryKind, bool)> {
    entries
        .iter()
        .map(|entry| (entry.rel_path.as_str(), (entry.kind, entry.is_gitignored)))
        .collect()
}

#[tokio::test]
async fn read_workspace_tree_marks_nested_local_exclude_and_global_gitignore_without_hiding()
-> Result<(), Box<dyn core::error::Error>> {
    let root = make_test_root("tree-ignore")?;
    let git_env = isolated_git_env(&root)?;

    // Configure an isolated global gitignore file via `core.excludesfile`.
    let global_ignore = root.join("global_gitignore");
    fs::write(&global_ignore, "*.globalignore\n")?;
    let global_cfg = git_env
        .git_config_global
        .as_ref()
        .ok_or("missing global gitconfig")?;
    fs::write(
        global_cfg,
        format!("[core]\n\texcludesfile = {}\n", global_ignore.display()),
    )?;

    // 1. Non-Git workspace returns all entries with `is_gitignored = false`.
    let plain_dir = root.join("plain");
    fs::create_dir_all(plain_dir.join("sub"))?;
    fs::write(plain_dir.join(".gitignore"), "*.log\n")?;
    fs::write(plain_dir.join("sub/run.log"), "plain log\n")?;
    let plain_ws = canonical_ws(&plain_dir)?;
    assert_eq!(
        probe_git_context(&plain_ws, &git_env, Duration::from_secs(5)).await?,
        None
    );
    assert_eq!(
        compute_workspace_git_summary(&plain_ws, &git_env, Duration::from_secs(5)).await,
        None
    );
    let plain_tree = read_workspace_tree(&plain_ws, &git_env, Duration::from_secs(5))
        .await
        .map_err(|err| format!("plain tree failed: {err:?}"))?;
    assert!(plain_tree.entries.iter().all(|e| !e.is_gitignored));

    // 2. Real Git repo testing root `.gitignore`, nested `.gitignore` negation, `.git/info/exclude`,
    //    global gitignore, tracked file override, `.git` omission, and symlink loop safety.
    let repo_dir = root.join("repo");
    fs::create_dir_all(repo_dir.join("sub"))?;
    fs::create_dir_all(repo_dir.join("build/assets"))?;
    fs::create_dir_all(repo_dir.join("dist/assets"))?;
    fs::create_dir_all(repo_dir.join("packages/api"))?;
    run_git_setup(&repo_dir, &["init", "-b", "main"], &git_env)?;

    fs::write(repo_dir.join(".gitignore"), "*.log\nbuild/\ndist/\n")?;
    fs::write(repo_dir.join("sub/.gitignore"), "local.tmp\n!keep.log\n")?;
    fs::write(repo_dir.join(".git/info/exclude"), "secret.env\n")?;

    fs::write(repo_dir.join("tracked.log"), "tracked despite *.log\n")?;
    fs::write(repo_dir.join("ignored.log"), "ignored log\n")?;
    fs::write(repo_dir.join("build/assets/bundle.js"), "console.log(0)\n")?;
    fs::write(repo_dir.join("dist/assets/app.js"), "console.log(1)\n")?;
    fs::write(repo_dir.join("dist/tracked_inside.txt"), "force tracked\n")?;
    fs::write(repo_dir.join("sub/local.tmp"), "tmp\n")?;
    fs::write(repo_dir.join("sub/keep.log"), "negated\n")?;
    fs::write(repo_dir.join("secret.env"), "TOKEN=1\n")?;
    fs::write(repo_dir.join("scratch.globalignore"), "global\n")?;
    fs::write(repo_dir.join("packages/api/mod.rs"), "pub fn ok() {}\n")?;
    fs::write(repo_dir.join("packages/api/debug.log"), "ignored subdir\n")?;
    symlink(&repo_dir, repo_dir.join("sub/self_loop"))?;

    // Track `tracked.log` and `dist/tracked_inside.txt` (force-added) so Git treats them as
    // tracked rather than ignored.
    run_git_setup(
        &repo_dir,
        &["add", "-f", "tracked.log", "dist/tracked_inside.txt"],
        &git_env,
    )?;
    run_git_setup(
        &repo_dir,
        &["add", ".gitignore", "packages/api/mod.rs"],
        &git_env,
    )?;
    run_git_setup(&repo_dir, &["commit", "-m", "initial"], &git_env)?;

    let repo_ws = canonical_ws(&repo_dir)?;
    let tree = read_workspace_tree(&repo_ws, &git_env, Duration::from_secs(5))
        .await
        .map_err(|err| format!("repo tree failed: {err:?}"))?;
    let map = entries_by_path(&tree.entries);

    // `.git` is completely omitted (while `.gitignore` remains visible).
    assert!(!map.contains_key(".git"));
    assert!(map.contains_key(".gitignore"));
    assert!(!tree.entries.iter().any(|e| {
        let s = e.rel_path.as_str();
        s == ".git" || s.starts_with(".git/")
    }));

    // Ignored entries are PRESENT (never hidden) and marked `is_gitignored = true`.
    assert_eq!(map.get("ignored.log"), Some(&(TreeEntryKind::File, true)));
    assert_eq!(map.get("build"), Some(&(TreeEntryKind::Directory, true)));
    assert_eq!(
        map.get("build/assets"),
        Some(&(TreeEntryKind::Directory, true))
    );
    assert_eq!(
        map.get("build/assets/bundle.js"),
        Some(&(TreeEntryKind::File, true))
    );
    assert_eq!(
        map.get("dist/assets"),
        Some(&(TreeEntryKind::Directory, true))
    );
    assert_eq!(
        map.get("dist/assets/app.js"),
        Some(&(TreeEntryKind::File, true))
    );
    assert_eq!(map.get("sub/local.tmp"), Some(&(TreeEntryKind::File, true)));
    assert_eq!(map.get("secret.env"), Some(&(TreeEntryKind::File, true)));
    assert_eq!(
        map.get("scratch.globalignore"),
        Some(&(TreeEntryKind::File, true))
    );

    // Tracked and non-ignored / negated entries (and directories containing force-tracked files)
    // are marked `is_gitignored = false`.
    assert_eq!(map.get("tracked.log"), Some(&(TreeEntryKind::File, false)));
    assert_eq!(map.get("dist"), Some(&(TreeEntryKind::Directory, false)));
    assert_eq!(
        map.get("dist/tracked_inside.txt"),
        Some(&(TreeEntryKind::File, false))
    );
    assert_eq!(map.get("sub/keep.log"), Some(&(TreeEntryKind::File, false)));
    assert_eq!(
        map.get("sub/self_loop"),
        Some(&(TreeEntryKind::Symlink, false))
    );
    assert_eq!(
        map.get("packages/api/mod.rs"),
        Some(&(TreeEntryKind::File, false))
    );

    // 3. Subdirectory workspace (`repo/packages/api`) resolves `show_prefix` and honors parent `.gitignore`.
    let sub_ws = canonical_ws(&repo_dir.join("packages/api"))?;
    let sub_ctx = probe_git_context(&sub_ws, &git_env, Duration::from_secs(5))
        .await?
        .ok_or("expected git context in subdir")?;
    assert_eq!(sub_ctx.show_prefix, "packages/api/");
    let sub_tree = read_workspace_tree(&sub_ws, &git_env, Duration::from_secs(5))
        .await
        .map_err(|err| format!("sub tree failed: {err:?}"))?;
    let sub_map = entries_by_path(&sub_tree.entries);
    assert_eq!(sub_map.get("mod.rs"), Some(&(TreeEntryKind::File, false)));
    assert_eq!(sub_map.get("debug.log"), Some(&(TreeEntryKind::File, true)));

    // 4. Linked Git worktree omits `.git` worktree file and honors `git_common_dir/info/exclude`.
    let wt_dir = root.join("wt-feature");
    run_git_setup(
        &repo_dir,
        &[
            "worktree",
            "add",
            "-b",
            "feat/wt",
            wt_dir.to_str().ok_or("utf8")?,
        ],
        &git_env,
    )?;
    fs::write(wt_dir.join("secret.env"), "WORKTREE_EXCLUDED=1\n")?;
    let wt_ws = canonical_ws(&wt_dir)?;
    let wt_ctx = probe_git_context(&wt_ws, &git_env, Duration::from_secs(5))
        .await?
        .ok_or("expected git context in worktree")?;
    assert_ne!(wt_ctx.git_dir, wt_ctx.git_common_dir);
    let wt_tree = read_workspace_tree(&wt_ws, &git_env, Duration::from_secs(5))
        .await
        .map_err(|err| format!("worktree tree failed: {err:?}"))?;
    let wt_map = entries_by_path(&wt_tree.entries);
    assert!(!wt_map.contains_key(".git"));
    assert_eq!(wt_map.get("secret.env"), Some(&(TreeEntryKind::File, true)));
    assert_eq!(
        wt_map.get("packages/api/mod.rs"),
        Some(&(TreeEntryKind::File, false))
    );

    fs::remove_dir_all(&root)?;
    Ok(())
}

#[tokio::test]
async fn workspace_git_summary_computes_offline_branch_and_ahead_behind_across_priorities()
-> Result<(), Box<dyn core::error::Error>> {
    let root = make_test_root("git-summary")?;
    let git_env = isolated_git_env(&root)?;
    let repo_dir = root.join("repo");
    fs::create_dir_all(&repo_dir)?;
    run_git_setup(&repo_dir, &["init", "-b", "main"], &git_env)?;
    let ws = canonical_ws(&repo_dir)?;

    // 1. Unborn branch: branch name present, ahead/behind None.
    assert_eq!(
        compute_workspace_git_summary(&ws, &git_env, Duration::from_secs(5)).await,
        Some(WorkspaceGitSummary {
            head_branch: Some("main".to_owned()),
            ahead_of_default: None,
            behind_default: None,
        })
    );

    // 2. Commit on `main`, diverge `feat/demo` (+2 ahead, -1 behind `refs/heads/main`).
    fs::write(repo_dir.join("a.txt"), "base\n")?;
    run_git_setup(&repo_dir, &["add", "a.txt"], &git_env)?;
    run_git_setup(&repo_dir, &["commit", "-m", "base"], &git_env)?;
    let base_oid = run_git_setup(&repo_dir, &["rev-parse", "HEAD"], &git_env)?;

    run_git_setup(&repo_dir, &["checkout", "-b", "feat/demo"], &git_env)?;
    fs::write(repo_dir.join("f1.txt"), "1\n")?;
    run_git_setup(&repo_dir, &["add", "f1.txt"], &git_env)?;
    run_git_setup(&repo_dir, &["commit", "-m", "feat 1"], &git_env)?;
    fs::write(repo_dir.join("f2.txt"), "2\n")?;
    run_git_setup(&repo_dir, &["add", "f2.txt"], &git_env)?;
    run_git_setup(&repo_dir, &["commit", "-m", "feat 2"], &git_env)?;

    run_git_setup(&repo_dir, &["checkout", "main"], &git_env)?;
    fs::write(repo_dir.join("m1.txt"), "main1\n")?;
    run_git_setup(&repo_dir, &["add", "m1.txt"], &git_env)?;
    run_git_setup(&repo_dir, &["commit", "-m", "main 1"], &git_env)?;

    run_git_setup(&repo_dir, &["checkout", "feat/demo"], &git_env)?;
    assert_eq!(
        compute_workspace_git_summary(&ws, &git_env, Duration::from_secs(5)).await,
        Some(WorkspaceGitSummary {
            head_branch: Some("feat/demo".to_owned()),
            ahead_of_default: Some(2),
            behind_default: Some(1),
        })
    );

    // 3. `refs/remotes/origin/main` (priority 2) takes precedence over `refs/heads/main` (priority 4).
    run_git_setup(
        &repo_dir,
        &["update-ref", "refs/remotes/origin/main", &base_oid],
        &git_env,
    )?;
    assert_eq!(
        compute_workspace_git_summary(&ws, &git_env, Duration::from_secs(5)).await,
        Some(WorkspaceGitSummary {
            head_branch: Some("feat/demo".to_owned()),
            ahead_of_default: Some(2),
            behind_default: Some(0),
        })
    );

    // 4. `refs/remotes/origin/HEAD` pointing to `refs/remotes/origin/develop` (priority 1) wins.
    let feat1_oid = run_git_setup(&repo_dir, &["rev-parse", "HEAD~1"], &git_env)?;
    run_git_setup(
        &repo_dir,
        &["update-ref", "refs/remotes/origin/develop", &feat1_oid],
        &git_env,
    )?;
    run_git_setup(
        &repo_dir,
        &[
            "symbolic-ref",
            "refs/remotes/origin/HEAD",
            "refs/remotes/origin/develop",
        ],
        &git_env,
    )?;
    assert_eq!(
        compute_workspace_git_summary(&ws, &git_env, Duration::from_secs(5)).await,
        Some(WorkspaceGitSummary {
            head_branch: Some("feat/demo".to_owned()),
            ahead_of_default: Some(1),
            behind_default: Some(0),
        })
    );

    // 5. Detached HEAD yields `head_branch: None` while retaining ahead/behind counts.
    run_git_setup(&repo_dir, &["checkout", "--detach", "HEAD"], &git_env)?;
    assert_eq!(
        compute_workspace_git_summary(&ws, &git_env, Duration::from_secs(5)).await,
        Some(WorkspaceGitSummary {
            head_branch: None,
            ahead_of_default: Some(1),
            behind_default: Some(0),
        })
    );

    fs::remove_dir_all(&root)?;
    Ok(())
}

async fn send_control(
    stream: &mut UnixStream,
    ctrl: &ClientControl,
) -> Result<(), Box<dyn core::error::Error>> {
    let mut wire = Vec::new();
    encode_client_control(ctrl, &mut wire)?;
    stream.write_all(&wire).await?;
    Ok(())
}

async fn next_control(
    stream: &mut UnixStream,
    decoder: &mut FrameDecoder,
) -> Result<ServerControl, Box<dyn core::error::Error>> {
    let mut buf = [0_u8; 8_192];
    loop {
        if let Some(frame) = decoder.decode_server_frame()? {
            match frame {
                ServerFrame::Control(ctrl) => return Ok(ctrl),
                ServerFrame::TerminalOutput { .. } => {
                    return Err("unexpected terminal output frame".into());
                },
            }
        }
        let n = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut buf)).await??;
        if n == 0 {
            return Err("unexpected EOF from daemon".into());
        }
        decoder.extend_from_slice(&buf[..n]);
    }
}

#[tokio::test]
async fn daemon_populates_git_summary_on_create_and_startup_and_serves_read_workspace_tree()
-> Result<(), Box<dyn core::error::Error>> {
    let root = make_test_root("daemon-git")?;
    let git_env = isolated_git_env(&root)?;
    let home = root.join("home");
    let repo_dir = home.join("myrepo");
    fs::create_dir_all(&repo_dir)?;

    run_git_setup(&repo_dir, &["init", "-b", "main"], &git_env)?;
    fs::write(repo_dir.join(".gitignore"), "*.tmp\n")?;
    fs::write(repo_dir.join("main.rs"), "fn main() {}\n")?;
    fs::write(repo_dir.join("cache.tmp"), "ignored\n")?;
    run_git_setup(&repo_dir, &["add", ".gitignore", "main.rs"], &git_env)?;
    run_git_setup(&repo_dir, &["commit", "-m", "init"], &git_env)?;
    run_git_setup(&repo_dir, &["checkout", "-b", "feat/ui"], &git_env)?;
    fs::write(repo_dir.join("ui.rs"), "pub fn ui() {}\n")?;
    run_git_setup(&repo_dir, &["add", "ui.rs"], &git_env)?;
    run_git_setup(&repo_dir, &["commit", "-m", "add ui"], &git_env)?;

    let paths = AtcdPaths::from_roots(home, root.join("cfg"), root.join("state"));
    let cfg = AtcdConfig {
        machine_name: MachineName::try_new("git-box")?,
        listen: ListenConfig {
            unix_socket: true,
            tcp: None,
        },
        harnesses: HarnessesConfig::default(),
    };
    let opts = ServeOptions {
        boot_id_override: Some(BootId::try_new("boot-git-1")?),
        git_env: git_env.clone(),
        ..ServeOptions::default()
    };

    // First daemon lifecycle: CreateWorkspace attaches live git_summary, ReadWorkspaceTree works.
    let server1 = DaemonServer::bind(paths.clone(), cfg.clone(), opts.clone())?;
    let sock_path = server1
        .bound_unix_socket_path()
        .expect("unix")
        .to_path_buf();
    let (tx1, rx1) = oneshot::channel::<()>();
    let task1 = tokio::spawn(async move {
        server1
            .run_until(async move {
                let _ = rx1.await;
            })
            .await
    });

    let mut stream = UnixStream::connect(&sock_path).await?;
    let mut dec = FrameDecoder::new();
    send_control(&mut stream, &ClientControl::Hello {
        protocol_version: PROTOCOL_VERSION,
        auth_token: None,
    })
    .await?;
    let _hello = next_control(&mut stream, &mut dec).await?;
    send_control(&mut stream, &ClientControl::Request {
        id: RequestId::new(1),
        op: RequestOp::GetSnapshot,
    })
    .await?;
    let _snap = next_control(&mut stream, &mut dec).await?;

    send_control(&mut stream, &ClientControl::Request {
        id: RequestId::new(2),
        op: RequestOp::CreateWorkspace {
            sub_path: HomeSubPath::try_new("myrepo")?,
        },
    })
    .await?;
    let expected_summary = Some(WorkspaceGitSummary {
        head_branch: Some("feat/ui".to_owned()),
        ahead_of_default: Some(1),
        behind_default: Some(0),
    });

    let mut ws_id = None;
    let mut saw_event = false;
    for _ in 0..2 {
        match next_control(&mut stream, &mut dec).await? {
            ServerControl::Event {
                event: DaemonEvent::WorkspaceUpserted { workspace },
                ..
            } => {
                assert_eq!(workspace.git_summary, expected_summary);
                saw_event = true;
            },
            ServerControl::Response {
                id,
                result: Ok(ResponseBody::Workspace(workspace)),
            } if id == RequestId::new(2) => {
                assert_eq!(workspace.git_summary, expected_summary);
                ws_id = Some(workspace.workspace_id);
            },
            other => {
                return Err(format!("unexpected message after CreateWorkspace: {other:?}").into());
            },
        }
    }
    assert!(saw_event);
    let ws_id = ws_id.ok_or("missing workspace_id")?;

    send_control(&mut stream, &ClientControl::Request {
        id: RequestId::new(3),
        op: RequestOp::ReadWorkspaceTree {
            workspace_id: ws_id,
        },
    })
    .await?;
    match next_control(&mut stream, &mut dec).await? {
        ServerControl::Response {
            id,
            result: Ok(ResponseBody::WorkspaceTree(tree)),
        } if id == RequestId::new(3) => {
            let map = entries_by_path(&tree.entries);
            assert!(!map.contains_key(".git"));
            assert_eq!(map.get("main.rs"), Some(&(TreeEntryKind::File, false)));
            assert_eq!(map.get("ui.rs"), Some(&(TreeEntryKind::File, false)));
            assert_eq!(map.get("cache.tmp"), Some(&(TreeEntryKind::File, true)));
        },
        other => return Err(format!("unexpected ReadWorkspaceTree response: {other:?}").into()),
    }

    drop(stream);
    let _ = tx1.send(());
    task1.await??;

    // Second daemon lifecycle (restart): startup populates git_summary before accepting clients.
    let server2 = DaemonServer::bind(paths, cfg, opts)?;
    let (tx2, rx2) = oneshot::channel::<()>();
    let task2 = tokio::spawn(async move {
        server2
            .run_until(async move {
                let _ = rx2.await;
            })
            .await
    });

    let mut stream2 = UnixStream::connect(&sock_path).await?;
    let mut dec2 = FrameDecoder::new();
    send_control(&mut stream2, &ClientControl::Hello {
        protocol_version: PROTOCOL_VERSION,
        auth_token: None,
    })
    .await?;
    let _hello2 = next_control(&mut stream2, &mut dec2).await?;
    send_control(&mut stream2, &ClientControl::Request {
        id: RequestId::new(1),
        op: RequestOp::GetSnapshot,
    })
    .await?;
    match next_control(&mut stream2, &mut dec2).await? {
        ServerControl::Response {
            id,
            result: Ok(ResponseBody::Snapshot { seq, snapshot }),
        } if id == RequestId::new(1) => {
            let sequenced = SequencedSnapshot::try_new(seq, snapshot)?;
            assert_eq!(sequenced.snapshot().workspaces.len(), 1);
            assert_eq!(
                sequenced.snapshot().workspaces[0].git_summary,
                expected_summary
            );
        },
        other => return Err(format!("unexpected startup Snapshot response: {other:?}").into()),
    }

    let _ = tx2.send(());
    task2.await??;
    fs::remove_dir_all(&root)?;
    Ok(())
}
