use {
    atc_protocol::{
        BootId, ClientControl, DaemonEvent, DiffLineKind, DiffSection, FrameDecoder,
        GitChangeEntry, GitChangeFlag, HomeSubPath, MAX_EDITABLE_FILE_LEN, MachineName,
        PROTOCOL_VERSION, RelFilePath, RequestId, RequestOp, ResponseBody, RpcErrorCode,
        SequencedSnapshot, ServerControl, ServerFrame, TreeEntry, TreeEntryKind,
        WorkspaceGitSummary, encode_client_control,
    },
    atcd::{
        config::{AtcdConfig, HarnessesConfig, ListenConfig},
        git::ops::{
            GitEnv, compute_workspace_git_summary, probe_git_context, read_git_changes,
            read_git_diff,
        },
        paths::AtcdPaths,
        serve::{DaemonServer, ServeOptions},
        store::CanonicalWorkspacePath,
        workspace::tree::read_workspace_tree,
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
        ..GitEnv::default()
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

#[tokio::test]
async fn read_git_changes_and_diff_cover_flags_renames_unborn_worktrees_subdirs_and_non_git()
-> Result<(), Box<dyn core::error::Error>> {
    let root = make_test_root("changes-diff")?;
    let git_env = GitEnv {
        disable_system_config: true,
        home: Some(root.join("fake_home")),
        xdg_config_home: Some(root.join("fake_xdg")),
        ..GitEnv::default()
    };
    let timeout = Duration::from_secs(5);

    // 1. Non-Git workspace: ReadGitChanges returns is_git_repo = false; ReadGitDiff returns IoError.
    let non_git = root.join("plain");
    fs::create_dir_all(&non_git)?;
    fs::write(non_git.join("hello.txt"), "hi\n")?;
    let non_git_ws = canonical_ws(&non_git)?;
    let plain_changes = read_git_changes(&non_git_ws, &git_env, timeout)
        .await
        .map_err(|err| format!("plain read_git_changes failed: {err:?}"))?;
    assert!(!plain_changes.is_git_repo);
    assert!(plain_changes.head_branch.is_none());
    assert!(plain_changes.staged.is_empty());
    assert!(plain_changes.unstaged.is_empty());
    let plain_diff_err = read_git_diff(
        &non_git_ws,
        DiffSection::Unstaged,
        &RelFilePath::try_new("hello.txt")?,
        &git_env,
        timeout,
    )
    .await
    .expect_err("non-Git ReadGitDiff must fail");
    assert_eq!(plain_diff_err.code, RpcErrorCode::IoError);

    // 2. Unborn branch: staged file diffs cleanly against /dev/null and untracked file normalizes to A.
    let repo = root.join("repo");
    fs::create_dir_all(&repo)?;
    run_git_setup(&repo, &["init", "-b", "main"], &git_env)?;
    fs::write(repo.join("init.rs"), "fn init() {}\n")?;
    fs::write(repo.join("scratch.txt"), "draft line\n")?;
    run_git_setup(&repo, &["add", "init.rs"], &git_env)?;
    let repo_ws = canonical_ws(&repo)?;

    let unborn_changes = read_git_changes(&repo_ws, &git_env, timeout)
        .await
        .map_err(|err| format!("unborn read_git_changes failed: {err:?}"))?;
    assert!(unborn_changes.is_git_repo);
    assert_eq!(unborn_changes.head_branch.as_deref(), Some("main"));
    assert_eq!(unborn_changes.staged, vec![GitChangeEntry {
        rel_path: RelFilePath::try_new("init.rs")?,
        orig_path: None,
        flag: GitChangeFlag::A,
    }]);
    assert_eq!(unborn_changes.unstaged, vec![GitChangeEntry {
        rel_path: RelFilePath::try_new("scratch.txt")?,
        orig_path: None,
        flag: GitChangeFlag::A,
    }]);

    let unborn_staged_diff = read_git_diff(
        &repo_ws,
        DiffSection::Staged,
        &RelFilePath::try_new("init.rs")?,
        &git_env,
        timeout,
    )
    .await
    .map_err(|err| format!("unborn staged diff failed: {err:?}"))?;
    assert_eq!(unborn_staged_diff.old_label, "/dev/null");
    assert_eq!(unborn_staged_diff.new_label, "b/init.rs");
    assert!(!unborn_staged_diff.is_binary);
    assert_eq!(unborn_staged_diff.hunks.len(), 1);
    assert_eq!(unborn_staged_diff.hunks[0].lines.len(), 1);
    assert_eq!(
        unborn_staged_diff.hunks[0].lines[0].kind,
        DiffLineKind::Addition
    );
    assert_eq!(unborn_staged_diff.hunks[0].lines[0].content, "fn init() {}");

    // 3. Committed repository with staged/unstaged M, A, D, R (and simultaneous MM).
    fs::remove_file(repo.join("scratch.txt"))?;
    let rename_body = (1..=10)
        .map(|i| format!("line {i} shared content for rename similarity\n"))
        .collect::<String>();
    fs::write(repo.join("keep.rs"), "const KEEP: u8 = 1;\n")?;
    fs::write(repo.join("mod_both.rs"), "v1\n")?;
    fs::write(repo.join("to_delete_staged.rs"), "staged delete\n")?;
    fs::write(repo.join("to_delete_wt.rs"), "wt delete\n")?;
    fs::write(repo.join("rename_src.rs"), &rename_body)?;
    run_git_setup(&repo, &["add", "-A"], &git_env)?;
    run_git_setup(&repo, &["commit", "-m", "initial"], &git_env)?;

    // Staged rename with 1-line edit.
    run_git_setup(&repo, &["mv", "rename_src.rs", "rename_dst.rs"], &git_env)?;
    let renamed_body = rename_body.replace(
        "line 5 shared content for rename similarity",
        "line 5 edited after rename",
    );
    fs::write(repo.join("rename_dst.rs"), &renamed_body)?;
    run_git_setup(&repo, &["add", "rename_dst.rs"], &git_env)?;

    // Simultaneous staged + unstaged modification (`MM`).
    fs::write(repo.join("mod_both.rs"), "v2\n")?;
    run_git_setup(&repo, &["add", "mod_both.rs"], &git_env)?;
    fs::write(repo.join("mod_both.rs"), "v3\n")?;

    // Staged addition, staged deletion, unstaged deletion, and untracked file.
    fs::write(repo.join("staged_new.rs"), "pub fn added() {}\n")?;
    run_git_setup(&repo, &["add", "staged_new.rs"], &git_env)?;
    run_git_setup(&repo, &["rm", "to_delete_staged.rs"], &git_env)?;
    fs::remove_file(repo.join("to_delete_wt.rs"))?;
    fs::write(repo.join("untracked.rs"), "untracked line\n")?;

    let changes = read_git_changes(&repo_ws, &git_env, timeout)
        .await
        .map_err(|err| format!("read_git_changes failed: {err:?}"))?;
    assert!(changes.is_git_repo);
    assert_eq!(changes.head_branch.as_deref(), Some("main"));
    assert_eq!(changes.staged, vec![
        GitChangeEntry {
            rel_path: RelFilePath::try_new("mod_both.rs")?,
            orig_path: None,
            flag: GitChangeFlag::M,
        },
        GitChangeEntry {
            rel_path: RelFilePath::try_new("rename_dst.rs")?,
            orig_path: Some(RelFilePath::try_new("rename_src.rs")?),
            flag: GitChangeFlag::R,
        },
        GitChangeEntry {
            rel_path: RelFilePath::try_new("staged_new.rs")?,
            orig_path: None,
            flag: GitChangeFlag::A,
        },
        GitChangeEntry {
            rel_path: RelFilePath::try_new("to_delete_staged.rs")?,
            orig_path: None,
            flag: GitChangeFlag::D,
        },
    ]);
    assert_eq!(changes.unstaged, vec![
        GitChangeEntry {
            rel_path: RelFilePath::try_new("mod_both.rs")?,
            orig_path: None,
            flag: GitChangeFlag::M,
        },
        GitChangeEntry {
            rel_path: RelFilePath::try_new("to_delete_wt.rs")?,
            orig_path: None,
            flag: GitChangeFlag::D,
        },
        GitChangeEntry {
            rel_path: RelFilePath::try_new("untracked.rs")?,
            orig_path: None,
            flag: GitChangeFlag::A,
        },
    ]);

    // Staged rename diff compares HEAD:<orig> to index:<new>.
    let rename_diff = read_git_diff(
        &repo_ws,
        DiffSection::Staged,
        &RelFilePath::try_new("rename_dst.rs")?,
        &git_env,
        timeout,
    )
    .await
    .map_err(|err| format!("staged rename diff failed: {err:?}"))?;
    assert_eq!(rename_diff.old_label, "a/rename_src.rs");
    assert_eq!(rename_diff.new_label, "b/rename_dst.rs");
    assert!(!rename_diff.is_binary);
    assert_eq!(rename_diff.hunks.len(), 1);
    assert!(rename_diff.hunks[0].lines.iter().any(|l| {
        l.kind == DiffLineKind::Deletion
            && l.content == "line 5 shared content for rename similarity"
    }));
    assert!(rename_diff.hunks[0].lines.iter().any(|l| {
        l.kind == DiffLineKind::Addition && l.content == "line 5 edited after rename"
    }));

    // Staged vs unstaged diffs on `mod_both.rs` are independent (`v1 -> v2` vs `v2 -> v3`).
    let staged_mm = read_git_diff(
        &repo_ws,
        DiffSection::Staged,
        &RelFilePath::try_new("mod_both.rs")?,
        &git_env,
        timeout,
    )
    .await
    .map_err(|err| format!("staged mm diff failed: {err:?}"))?;
    assert_eq!(staged_mm.old_label, "a/mod_both.rs");
    assert_eq!(staged_mm.new_label, "b/mod_both.rs");
    assert!(
        staged_mm.hunks[0]
            .lines
            .iter()
            .any(|l| l.kind == DiffLineKind::Deletion && l.content == "v1")
    );
    assert!(
        staged_mm.hunks[0]
            .lines
            .iter()
            .any(|l| l.kind == DiffLineKind::Addition && l.content == "v2")
    );

    let unstaged_mm = read_git_diff(
        &repo_ws,
        DiffSection::Unstaged,
        &RelFilePath::try_new("mod_both.rs")?,
        &git_env,
        timeout,
    )
    .await
    .map_err(|err| format!("unstaged mm diff failed: {err:?}"))?;
    assert!(
        unstaged_mm.hunks[0]
            .lines
            .iter()
            .any(|l| l.kind == DiffLineKind::Deletion && l.content == "v2")
    );
    assert!(
        unstaged_mm.hunks[0]
            .lines
            .iter()
            .any(|l| l.kind == DiffLineKind::Addition && l.content == "v3")
    );

    // Staged deletion, unstaged deletion, untracked addition, and unchanged file.
    let staged_del = read_git_diff(
        &repo_ws,
        DiffSection::Staged,
        &RelFilePath::try_new("to_delete_staged.rs")?,
        &git_env,
        timeout,
    )
    .await
    .map_err(|err| format!("staged del diff failed: {err:?}"))?;
    assert_eq!(staged_del.old_label, "a/to_delete_staged.rs");
    assert_eq!(staged_del.new_label, "/dev/null");
    assert_eq!(staged_del.hunks[0].lines[0].kind, DiffLineKind::Deletion);
    assert_eq!(staged_del.hunks[0].lines[0].content, "staged delete");

    let wt_del = read_git_diff(
        &repo_ws,
        DiffSection::Unstaged,
        &RelFilePath::try_new("to_delete_wt.rs")?,
        &git_env,
        timeout,
    )
    .await
    .map_err(|err| format!("wt del diff failed: {err:?}"))?;
    assert_eq!(wt_del.old_label, "a/to_delete_wt.rs");
    assert_eq!(wt_del.new_label, "/dev/null");
    assert_eq!(wt_del.hunks[0].lines[0].kind, DiffLineKind::Deletion);
    assert_eq!(wt_del.hunks[0].lines[0].content, "wt delete");

    let untracked_diff = read_git_diff(
        &repo_ws,
        DiffSection::Unstaged,
        &RelFilePath::try_new("untracked.rs")?,
        &git_env,
        timeout,
    )
    .await
    .map_err(|err| format!("untracked diff failed: {err:?}"))?;
    assert_eq!(untracked_diff.old_label, "/dev/null");
    assert_eq!(untracked_diff.new_label, "b/untracked.rs");
    assert_eq!(
        untracked_diff.hunks[0].lines[0].kind,
        DiffLineKind::Addition
    );
    assert_eq!(untracked_diff.hunks[0].lines[0].content, "untracked line");

    let unchanged_diff = read_git_diff(
        &repo_ws,
        DiffSection::Staged,
        &RelFilePath::try_new("keep.rs")?,
        &git_env,
        timeout,
    )
    .await
    .map_err(|err| format!("unchanged diff failed: {err:?}"))?;
    assert!(!unchanged_diff.is_binary);
    assert!(unchanged_diff.hunks.is_empty());

    // 4. Subdirectory workspace: strips `show_prefix`, excludes sibling directories, and handles
    //    outward staged renames as staged `D`.
    let sub_repo = root.join("subrepo");
    fs::create_dir_all(sub_repo.join("sub"))?;
    fs::create_dir_all(sub_repo.join("other"))?;
    run_git_setup(&sub_repo, &["init", "-b", "main"], &git_env)?;
    fs::write(sub_repo.join("sub/alpha.rs"), "before\n")?;
    fs::write(sub_repo.join("sub/move_out.rs"), "moving out\n")?;
    fs::write(sub_repo.join("other/outside.rs"), "outside\n")?;
    run_git_setup(&sub_repo, &["add", "-A"], &git_env)?;
    run_git_setup(&sub_repo, &["commit", "-m", "init subrepo"], &git_env)?;

    run_git_setup(
        &sub_repo,
        &["mv", "sub/move_out.rs", "other/moved.rs"],
        &git_env,
    )?;
    fs::write(sub_repo.join("sub/alpha.rs"), "after\n")?;
    fs::write(sub_repo.join("other/outside.rs"), "outside modified\n")?;

    let sub_ws = canonical_ws(&sub_repo.join("sub"))?;
    let sub_changes = read_git_changes(&sub_ws, &git_env, timeout)
        .await
        .map_err(|err| format!("sub read_git_changes failed: {err:?}"))?;
    assert_eq!(sub_changes.staged, vec![GitChangeEntry {
        rel_path: RelFilePath::try_new("move_out.rs")?,
        orig_path: None,
        flag: GitChangeFlag::D,
    }]);
    assert_eq!(sub_changes.unstaged, vec![GitChangeEntry {
        rel_path: RelFilePath::try_new("alpha.rs")?,
        orig_path: None,
        flag: GitChangeFlag::M,
    }]);

    let outward_del_diff = read_git_diff(
        &sub_ws,
        DiffSection::Staged,
        &RelFilePath::try_new("move_out.rs")?,
        &git_env,
        timeout,
    )
    .await
    .map_err(|err| format!("outward del diff failed: {err:?}"))?;
    assert_eq!(outward_del_diff.old_label, "a/move_out.rs");
    assert_eq!(outward_del_diff.new_label, "/dev/null");
    assert_eq!(outward_del_diff.hunks[0].lines[0].content, "moving out");

    let sub_unstaged_diff = read_git_diff(
        &sub_ws,
        DiffSection::Unstaged,
        &RelFilePath::try_new("alpha.rs")?,
        &git_env,
        timeout,
    )
    .await
    .map_err(|err| format!("sub unstaged diff failed: {err:?}"))?;
    assert_eq!(sub_unstaged_diff.old_label, "a/alpha.rs");
    assert_eq!(sub_unstaged_diff.new_label, "b/alpha.rs");
    assert!(
        sub_unstaged_diff.hunks[0]
            .lines
            .iter()
            .any(|l| l.kind == DiffLineKind::Addition && l.content == "after")
    );

    // 5. Linked Git worktree: `.git` is a file pointing to common dir.
    let wt_dir = root.join("linked_wt");
    run_git_setup(
        &sub_repo,
        &[
            "worktree",
            "add",
            "-b",
            "feat/wt",
            wt_dir.to_str().ok_or("wt utf8")?,
        ],
        &git_env,
    )?;
    fs::write(wt_dir.join("sub/alpha.rs"), "wt edit\n")?;
    let wt_ws = canonical_ws(&wt_dir)?;
    let wt_changes = read_git_changes(&wt_ws, &git_env, timeout)
        .await
        .map_err(|err| format!("wt read_git_changes failed: {err:?}"))?;
    assert!(wt_changes.is_git_repo);
    assert_eq!(wt_changes.head_branch.as_deref(), Some("feat/wt"));
    assert_eq!(wt_changes.unstaged, vec![GitChangeEntry {
        rel_path: RelFilePath::try_new("sub/alpha.rs")?,
        orig_path: None,
        flag: GitChangeFlag::M,
    }]);
    let wt_diff = read_git_diff(
        &wt_ws,
        DiffSection::Unstaged,
        &RelFilePath::try_new("sub/alpha.rs")?,
        &git_env,
        timeout,
    )
    .await
    .map_err(|err| format!("wt diff failed: {err:?}"))?;
    assert!(
        wt_diff.hunks[0]
            .lines
            .iter()
            .any(|l| l.kind == DiffLineKind::Addition && l.content == "wt edit")
    );

    fs::remove_dir_all(&root)?;
    Ok(())
}

#[tokio::test]
async fn read_git_diff_enforces_binary_size_guards_and_rejects_escaping_symlinks()
-> Result<(), Box<dyn core::error::Error>> {
    let root = make_test_root("diff-guards")?;
    let git_env = GitEnv {
        disable_system_config: true,
        home: Some(root.join("fake_home")),
        xdg_config_home: Some(root.join("fake_xdg")),
        ..GitEnv::default()
    };
    let timeout = Duration::from_secs(10);

    let outside = root.join("outside");
    let repo = root.join("repo");
    fs::create_dir_all(&outside)?;
    fs::create_dir_all(&repo)?;
    fs::write(outside.join("secret.txt"), "outside secret\n")?;

    run_git_setup(&repo, &["init", "-b", "main"], &git_env)?;

    // Build an exact `F_max` (`8,388,608`-byte) newline-delimited UTF-8 file (8,192 lines of
    // 1,023 ASCII bytes + '\n') so a single-line edit produces a tiny unified diff well under the
    // 16-MiB frame cap while hitting the exact 8-MiB side-length boundary.
    let line_len = 1_024usize;
    let line_count = usize::try_from(MAX_EDITABLE_FILE_LEN)? / line_len;
    let mut exact_old = Vec::with_capacity(usize::try_from(MAX_EDITABLE_FILE_LEN)?);
    let mut one_line = vec![b'a'; line_len - 1];
    one_line.push(b'\n');
    for _ in 0..line_count {
        exact_old.extend_from_slice(&one_line);
    }
    assert_eq!(u64::try_from(exact_old.len())?, MAX_EDITABLE_FILE_LEN);

    let mut exact_new = exact_old.clone();
    exact_new[0] = b'b';

    let mut over_max = exact_old.clone();
    over_max.push(b'x');
    assert_eq!(u64::try_from(over_max.len())?, MAX_EDITABLE_FILE_LEN + 1);

    fs::write(repo.join("exact_max.txt"), &exact_old)?;
    fs::write(repo.join("over_index.txt"), &over_max)?;
    fs::write(repo.join("over_wt.txt"), "small\n")?;
    fs::write(repo.join("nul_8191.txt"), "text\n")?;
    fs::write(repo.join("nul_8192.txt"), "text\n")?;
    fs::write(repo.join("bad_utf8.txt"), "text\n")?;
    run_git_setup(&repo, &["add", "-A"], &git_env)?;
    run_git_setup(&repo, &["commit", "-m", "baseline"], &git_env)?;

    // Modify working-tree files.
    fs::write(repo.join("exact_max.txt"), &exact_new)?;
    fs::write(repo.join("over_index.txt"), "small now\n")?;
    fs::write(repo.join("over_wt.txt"), &over_max)?;

    let mut nul_8191 = vec![b'a'; 8_192];
    nul_8191[8_191] = 0x00;
    fs::write(repo.join("nul_8191.txt"), &nul_8191)?;

    let mut nul_8192 = vec![b'a'; 8_193];
    nul_8192[8_192] = 0x00;
    fs::write(repo.join("nul_8192.txt"), &nul_8192)?;

    fs::write(repo.join("bad_utf8.txt"), [0xff, 0xfe, 0x80])?;

    symlink(outside.join("secret.txt"), repo.join("escape_file"))?;
    symlink(&outside, repo.join("escape_dir"))?;

    let repo_ws = canonical_ws(&repo)?;

    // 1. Exact `F_max` on both sides is diffed as text.
    let exact_diff = read_git_diff(
        &repo_ws,
        DiffSection::Unstaged,
        &RelFilePath::try_new("exact_max.txt")?,
        &git_env,
        timeout,
    )
    .await
    .map_err(|err| format!("exact_max diff failed: {err:?}"))?;
    assert!(!exact_diff.is_binary);
    assert_eq!(exact_diff.hunks.len(), 1);

    // 2. `F_max + 1` on Git index side (`cat-file -s` pre-check) -> binary with empty hunks.
    let over_index_diff = read_git_diff(
        &repo_ws,
        DiffSection::Unstaged,
        &RelFilePath::try_new("over_index.txt")?,
        &git_env,
        timeout,
    )
    .await
    .map_err(|err| format!("over_index diff failed: {err:?}"))?;
    assert!(over_index_diff.is_binary);
    assert!(over_index_diff.hunks.is_empty());

    // 3. `F_max + 1` on working-tree side (`fstat` pre-check) -> binary with empty hunks.
    let over_wt_diff = read_git_diff(
        &repo_ws,
        DiffSection::Unstaged,
        &RelFilePath::try_new("over_wt.txt")?,
        &git_env,
        timeout,
    )
    .await
    .map_err(|err| format!("over_wt diff failed: {err:?}"))?;
    assert!(over_wt_diff.is_binary);
    assert!(over_wt_diff.hunks.is_empty());

    // 4. NUL at byte 8,191 -> binary; NUL at byte 8,192 (valid UTF-8) -> text diff.
    let nul_inside = read_git_diff(
        &repo_ws,
        DiffSection::Unstaged,
        &RelFilePath::try_new("nul_8191.txt")?,
        &git_env,
        timeout,
    )
    .await
    .map_err(|err| format!("nul_8191 diff failed: {err:?}"))?;
    assert!(nul_inside.is_binary);
    assert!(nul_inside.hunks.is_empty());

    let nul_outside = read_git_diff(
        &repo_ws,
        DiffSection::Unstaged,
        &RelFilePath::try_new("nul_8192.txt")?,
        &git_env,
        timeout,
    )
    .await
    .map_err(|err| format!("nul_8192 diff failed: {err:?}"))?;
    assert!(!nul_outside.is_binary);
    assert_eq!(nul_outside.hunks.len(), 1);

    // 5. Invalid UTF-8 without NUL -> binary.
    let bad_utf8 = read_git_diff(
        &repo_ws,
        DiffSection::Unstaged,
        &RelFilePath::try_new("bad_utf8.txt")?,
        &git_env,
        timeout,
    )
    .await
    .map_err(|err| format!("bad_utf8 diff failed: {err:?}"))?;
    assert!(bad_utf8.is_binary);
    assert!(bad_utf8.hunks.is_empty());

    // 6. Escaping symlinks rejected with `InvalidPath` in both Unstaged and Staged sections.
    for section in [DiffSection::Unstaged, DiffSection::Staged] {
        for raw_path in ["escape_file", "escape_dir/secret.txt"] {
            let err = read_git_diff(
                &repo_ws,
                section,
                &RelFilePath::try_new(raw_path)?,
                &git_env,
                timeout,
            )
            .await
            .expect_err("escaping symlink must be rejected");
            assert_eq!(
                err.code,
                RpcErrorCode::InvalidPath,
                "expected InvalidPath for ({section:?}, {raw_path}), got {err:?}"
            );
        }
    }

    fs::remove_dir_all(&root)?;
    Ok(())
}

#[tokio::test]
async fn daemon_serves_read_git_changes_and_read_git_diff_end_to_end()
-> Result<(), Box<dyn core::error::Error>> {
    let root = make_test_root("daemon-git-diff")?;
    let home = root.join("home");
    let state_dir = root.join("state");
    let repo = home.join("app");
    fs::create_dir_all(&repo)?;
    fs::create_dir_all(&state_dir)?;

    let git_env = GitEnv {
        disable_system_config: true,
        home: Some(root.join("fake_home")),
        xdg_config_home: Some(root.join("fake_xdg")),
        ..GitEnv::default()
    };

    run_git_setup(&repo, &["init", "-b", "main"], &git_env)?;
    fs::write(repo.join("lib.rs"), "pub fn v() -> u8 { 1 }\n")?;
    run_git_setup(&repo, &["add", "-A"], &git_env)?;
    run_git_setup(&repo, &["commit", "-m", "initial"], &git_env)?;

    // Stage one edit and leave another edit unstaged.
    fs::write(repo.join("lib.rs"), "pub fn v() -> u8 { 2 }\n")?;
    run_git_setup(&repo, &["add", "lib.rs"], &git_env)?;
    fs::write(repo.join("lib.rs"), "pub fn v() -> u8 { 3 }\n")?;
    fs::write(repo.join("notes.md"), "# Notes\n")?;

    let paths = AtcdPaths::from_roots(home, root.join("cfg"), state_dir);
    let cfg = AtcdConfig {
        machine_name: MachineName::try_new("test-git-diff")?,
        listen: ListenConfig {
            unix_socket: true,
            tcp: None,
        },
        harnesses: HarnessesConfig::default(),
    };
    let opts = ServeOptions {
        boot_id_override: Some(BootId::try_new("boot-git-diff-1")?),
        git_env,
        ..ServeOptions::default()
    };

    let server = DaemonServer::bind(paths, cfg, opts)?;
    let sock_path = server.bound_unix_socket_path().expect("unix").to_path_buf();
    let (tx, rx) = oneshot::channel::<()>();
    let task = tokio::spawn(async move {
        server
            .run_until(async move {
                let _ = rx.await;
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
        id: RequestId::new(100),
        op: RequestOp::GetSnapshot,
    })
    .await?;
    let _snap = next_control(&mut stream, &mut dec).await?;

    send_control(&mut stream, &ClientControl::Request {
        id: RequestId::new(1),
        op: RequestOp::CreateWorkspace {
            sub_path: HomeSubPath::try_new("app")?,
        },
    })
    .await?;
    let mut ws_id = None;
    for _ in 0..2 {
        if let ServerControl::Response {
            id,
            result: Ok(ResponseBody::Workspace(ws)),
        } = next_control(&mut stream, &mut dec).await?
            && id == RequestId::new(1)
        {
            ws_id = Some(ws.workspace_id);
        }
    }
    let ws_id = ws_id.ok_or("missing workspace_id")?;

    // 1. ReadGitChanges over RPC wire.
    send_control(&mut stream, &ClientControl::Request {
        id: RequestId::new(2),
        op: RequestOp::ReadGitChanges {
            workspace_id: ws_id,
        },
    })
    .await?;
    match next_control(&mut stream, &mut dec).await? {
        ServerControl::Response {
            id,
            result: Ok(ResponseBody::GitChanges(changes)),
        } if id == RequestId::new(2) => {
            assert!(changes.is_git_repo);
            assert_eq!(changes.head_branch.as_deref(), Some("main"));
            assert_eq!(changes.staged, vec![GitChangeEntry {
                rel_path: RelFilePath::try_new("lib.rs")?,
                orig_path: None,
                flag: GitChangeFlag::M,
            }]);
            assert_eq!(changes.unstaged, vec![
                GitChangeEntry {
                    rel_path: RelFilePath::try_new("lib.rs")?,
                    orig_path: None,
                    flag: GitChangeFlag::M,
                },
                GitChangeEntry {
                    rel_path: RelFilePath::try_new("notes.md")?,
                    orig_path: None,
                    flag: GitChangeFlag::A,
                },
            ]);
        },
        other => return Err(format!("unexpected ReadGitChanges response: {other:?}").into()),
    }

    // 2. ReadGitDiff (Staged) over RPC wire (`1 -> 2`).
    send_control(&mut stream, &ClientControl::Request {
        id: RequestId::new(3),
        op: RequestOp::ReadGitDiff {
            workspace_id: ws_id,
            section: DiffSection::Staged,
            rel_path: RelFilePath::try_new("lib.rs")?,
        },
    })
    .await?;
    match next_control(&mut stream, &mut dec).await? {
        ServerControl::Response {
            id,
            result: Ok(ResponseBody::FileDiff(diff)),
        } if id == RequestId::new(3) => {
            assert_eq!(diff.old_label, "a/lib.rs");
            assert_eq!(diff.new_label, "b/lib.rs");
            assert!(!diff.is_binary);
            assert!(
                diff.hunks[0]
                    .lines
                    .iter()
                    .any(|l| l.kind == DiffLineKind::Addition && l.content.contains("{ 2 }"))
            );
        },
        other => return Err(format!("unexpected Staged ReadGitDiff response: {other:?}").into()),
    }

    // 3. ReadGitDiff (Unstaged) over RPC wire (`2 -> 3`).
    send_control(&mut stream, &ClientControl::Request {
        id: RequestId::new(4),
        op: RequestOp::ReadGitDiff {
            workspace_id: ws_id,
            section: DiffSection::Unstaged,
            rel_path: RelFilePath::try_new("lib.rs")?,
        },
    })
    .await?;
    match next_control(&mut stream, &mut dec).await? {
        ServerControl::Response {
            id,
            result: Ok(ResponseBody::FileDiff(diff)),
        } if id == RequestId::new(4) => {
            assert_eq!(diff.old_label, "a/lib.rs");
            assert_eq!(diff.new_label, "b/lib.rs");
            assert!(!diff.is_binary);
            assert!(
                diff.hunks[0]
                    .lines
                    .iter()
                    .any(|l| l.kind == DiffLineKind::Deletion && l.content.contains("{ 2 }"))
            );
            assert!(
                diff.hunks[0]
                    .lines
                    .iter()
                    .any(|l| l.kind == DiffLineKind::Addition && l.content.contains("{ 3 }"))
            );
        },
        other => return Err(format!("unexpected Unstaged ReadGitDiff response: {other:?}").into()),
    }

    drop(stream);
    let _ = tx.send(());
    task.await??;
    fs::remove_dir_all(&root)?;
    Ok(())
}

#[tokio::test]
async fn read_git_diff_handles_diff_relative_staged_renames_symlinks_and_df_replacements()
-> Result<(), Box<dyn core::error::Error>> {
    let root = make_test_root("diff-edge-cases")?;
    let git_env = GitEnv {
        disable_system_config: true,
        home: Some(root.join("fake_home")),
        xdg_config_home: Some(root.join("fake_xdg")),
        ..GitEnv::default()
    };
    let timeout = Duration::from_secs(5);

    let repo = root.join("repo");
    fs::create_dir_all(repo.join("sub/replaced_dir"))?;
    run_git_setup(&repo, &["init", "-b", "main"], &git_env)?;
    // Enable `diff.relative = true` to verify `--no-relative` preserves repo-relative paths for
    // staged renames inside subdirectory workspaces.
    run_git_setup(&repo, &["config", "diff.relative", "true"], &git_env)?;

    let rename_body = (1..=10)
        .map(|i| format!("sub line {i} shared text for rename detection\n"))
        .collect::<String>();
    fs::write(repo.join("sub/old_name.rs"), &rename_body)?;
    fs::write(repo.join("sub/old.txt"), "contents of old target\n")?;
    fs::write(repo.join("sub/new.txt"), "contents of new target\n")?;
    symlink("old.txt", repo.join("sub/tracked_link"))?;
    fs::write(repo.join("sub/file_to_dir"), "original file content\n")?;
    fs::write(
        repo.join("sub/replaced_dir/child.txt"),
        "child inside dir\n",
    )?;
    run_git_setup(&repo, &["add", "-A"], &git_env)?;
    run_git_setup(&repo, &["commit", "-m", "initial"], &git_env)?;

    // 1. Staged rename inside `sub/` with `diff.relative = true`.
    run_git_setup(
        &repo,
        &["mv", "sub/old_name.rs", "sub/new_name.rs"],
        &git_env,
    )?;
    let edited_rename = rename_body.replace(
        "sub line 4 shared text for rename detection",
        "sub line 4 edited in subdir",
    );
    fs::write(repo.join("sub/new_name.rs"), &edited_rename)?;
    run_git_setup(&repo, &["add", "sub/new_name.rs"], &git_env)?;

    // 2. Tracked contained symlink retargeted from `old.txt` -> `new.txt`.
    fs::remove_file(repo.join("sub/tracked_link"))?;
    symlink("new.txt", repo.join("sub/tracked_link"))?;

    // 3. Tracked file replaced by a directory (`file_to_dir/`) and tracked directory replaced by a
    //    regular file (`replaced_dir`).
    fs::remove_file(repo.join("sub/file_to_dir"))?;
    fs::create_dir_all(repo.join("sub/file_to_dir"))?;
    fs::write(repo.join("sub/file_to_dir/nested.txt"), "nested\n")?;

    fs::remove_dir_all(repo.join("sub/replaced_dir"))?;
    fs::write(repo.join("sub/replaced_dir"), "now a regular file\n")?;

    let sub_ws = canonical_ws(&repo.join("sub"))?;

    // Verify staged rename diff under `diff.relative = true` diffs against `old_name.rs` rather
    // than falling back to a full `/dev/null` addition.
    let sub_rename_diff = read_git_diff(
        &sub_ws,
        DiffSection::Staged,
        &RelFilePath::try_new("new_name.rs")?,
        &git_env,
        timeout,
    )
    .await
    .map_err(|err| format!("subdir staged rename diff failed: {err:?}"))?;
    assert_eq!(sub_rename_diff.old_label, "a/old_name.rs");
    assert_eq!(sub_rename_diff.new_label, "b/new_name.rs");
    assert!(!sub_rename_diff.is_binary);
    assert_eq!(sub_rename_diff.hunks.len(), 1);
    assert!(sub_rename_diff.hunks[0].lines.iter().any(|l| {
        l.kind == DiffLineKind::Deletion
            && l.content == "sub line 4 shared text for rename detection"
    }));
    assert!(sub_rename_diff.hunks[0].lines.iter().any(|l| {
        l.kind == DiffLineKind::Addition && l.content == "sub line 4 edited in subdir"
    }));

    // Verify tracked contained symlink diff compares link target text (`old.txt` vs `new.txt`),
    // NOT the file contents of `new.txt`.
    let link_diff = read_git_diff(
        &sub_ws,
        DiffSection::Unstaged,
        &RelFilePath::try_new("tracked_link")?,
        &git_env,
        timeout,
    )
    .await
    .map_err(|err| format!("symlink diff failed: {err:?}"))?;
    assert_eq!(link_diff.old_label, "a/tracked_link");
    assert_eq!(link_diff.new_label, "b/tracked_link");
    assert!(!link_diff.is_binary);
    assert_eq!(link_diff.hunks.len(), 1);
    assert!(
        link_diff.hunks[0]
            .lines
            .iter()
            .any(|l| l.kind == DiffLineKind::Deletion && l.content == "old.txt")
    );
    assert!(
        link_diff.hunks[0]
            .lines
            .iter()
            .any(|l| l.kind == DiffLineKind::Addition && l.content == "new.txt")
    );

    // Retarget to a dangling contained symlink: must compare target text (`old.txt` vs
    // `missing_inside.txt`), NOT report a false deletion (`/dev/null`).
    fs::remove_file(repo.join("sub/tracked_link"))?;
    symlink("missing_inside.txt", repo.join("sub/tracked_link"))?;
    let dangling_link_diff = read_git_diff(
        &sub_ws,
        DiffSection::Unstaged,
        &RelFilePath::try_new("tracked_link")?,
        &git_env,
        timeout,
    )
    .await
    .map_err(|err| format!("dangling symlink diff failed: {err:?}"))?;
    assert_eq!(dangling_link_diff.old_label, "a/tracked_link");
    assert_eq!(dangling_link_diff.new_label, "b/tracked_link");
    assert!(
        dangling_link_diff.hunks[0]
            .lines
            .iter()
            .any(|l| l.kind == DiffLineKind::Deletion && l.content == "old.txt")
    );
    assert!(
        dangling_link_diff.hunks[0]
            .lines
            .iter()
            .any(|l| l.kind == DiffLineKind::Addition && l.content == "missing_inside.txt")
    );

    // Verify tracked file replaced by directory opens as a deletion diff (`a/file_to_dir` -> `/dev/null`).
    let file_to_dir_diff = read_git_diff(
        &sub_ws,
        DiffSection::Unstaged,
        &RelFilePath::try_new("file_to_dir")?,
        &git_env,
        timeout,
    )
    .await
    .map_err(|err| format!("file_to_dir replacement diff failed: {err:?}"))?;
    assert_eq!(file_to_dir_diff.old_label, "a/file_to_dir");
    assert_eq!(file_to_dir_diff.new_label, "/dev/null");
    assert_eq!(file_to_dir_diff.hunks.len(), 1);
    assert_eq!(
        file_to_dir_diff.hunks[0].lines[0].kind,
        DiffLineKind::Deletion
    );
    assert_eq!(
        file_to_dir_diff.hunks[0].lines[0].content,
        "original file content"
    );

    // Verify tracked directory replaced by regular file opens its child as a deletion diff.
    let dir_to_file_diff = read_git_diff(
        &sub_ws,
        DiffSection::Unstaged,
        &RelFilePath::try_new("replaced_dir/child.txt")?,
        &git_env,
        timeout,
    )
    .await
    .map_err(|err| format!("dir_to_file replacement diff failed: {err:?}"))?;
    assert_eq!(dir_to_file_diff.old_label, "a/replaced_dir/child.txt");
    assert_eq!(dir_to_file_diff.new_label, "/dev/null");
    assert_eq!(dir_to_file_diff.hunks.len(), 1);
    assert_eq!(
        dir_to_file_diff.hunks[0].lines[0].kind,
        DiffLineKind::Deletion
    );
    assert_eq!(
        dir_to_file_diff.hunks[0].lines[0].content,
        "child inside dir"
    );

    fs::remove_dir_all(&root)?;
    Ok(())
}
