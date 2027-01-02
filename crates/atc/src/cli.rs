//! CLI argument parsing, read-only configuration resolution, background Tokio bridge lifecycle,
//! and GPUI desktop application launch for `atc`.

use {
    crate::{
        app::AtcWindow,
        bridge::{BridgeWorker, BridgeWorkerConfig},
        components::{AtcAssetSource, LayoutMetric, Theme},
        config::{AtcConfig, load_atc_config, parse_atc_config_toml},
        error::ClientError,
        paths::AtcPaths,
    },
    clap::Parser,
    core::time::Duration,
    gpui::{
        App, AppContext, Bounds, Pixels, SharedString, TitlebarOptions, WindowBounds,
        WindowDecorations, WindowOptions, point, size,
    },
    std::{
        path::PathBuf,
        process::ExitCode,
        sync::{Arc, Mutex, PoisonError},
    },
};

/// Grace period granted to the background Tokio bridge runtime upon GPUI exit.
const BRIDGE_RUNTIME_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);

/// Native GPUI desktop client for ATC (Agent Traffic Control).
#[derive(Clone, Debug, PartialEq, Eq, Parser)]
#[command(name = "atc", version, about)]
pub struct AtcCliArgs {
    /// Optional path to a read-only `config.toml` file overriding `$XDG_CONFIG_HOME/atc/config.toml`.
    #[arg(long, value_name = "PATH")]
    pub config: Option<PathBuf>,
}

/// Loads read-only [`AtcConfig`] from either an explicit `--config <PATH>` override or the
/// resolved XDG default path in `paths`, never creating or mutating files or directories.
///
/// - When `args.config` is `None`, delegates to [`load_atc_config`] (falling back to compiled
///   defaults when `$XDG_CONFIG_HOME/atc/config.toml` does not exist).
/// - When `args.config` is `Some(path)`, reads `path` read-only and returns [`ClientError::PathIo`]
///   if the explicitly requested configuration file cannot be read.
pub fn load_config_for_cli(args: &AtcCliArgs, paths: &AtcPaths) -> Result<AtcConfig, ClientError> {
    match args.config.as_deref() {
        Some(explicit_path) => {
            let contents =
                std::fs::read_to_string(explicit_path).map_err(|source| ClientError::PathIo {
                    context: "reading client configuration file",
                    path: explicit_path.to_path_buf(),
                    source,
                })?;
            parse_atc_config_toml(&contents, explicit_path, &paths.local_daemon_socket_path)
        },
        None => load_atc_config(paths),
    }
}

/// Constructs platform-appropriate GPUI [`WindowOptions`] for the main [`AtcWindow`].
///
/// - On macOS (`is_macos == true`): transparent titlebar with native AppKit traffic lights inset
///   at `(12px, 12px)` inside the `36px` `SidebarTopBar` and `window_decorations: None`.
/// - On Linux (`is_macos == false`): transparent titlebar with `WindowDecorations::Client` so
///   `SidebarTopBar` renders top-left client window controls consistently across X11 and Wayland.
pub fn main_window_options(bounds: Bounds<Pixels>, is_macos: bool) -> WindowOptions {
    let (traffic_light_position, window_decorations) = if is_macos {
        (
            Some(point(
                LayoutMetric::TrafficLightInset.px(),
                LayoutMetric::TrafficLightInset.px(),
            )),
            None,
        )
    } else {
        (None, Some(WindowDecorations::Client))
    };

    WindowOptions {
        window_bounds: Some(WindowBounds::Windowed(bounds)),
        window_min_size: Some(size(
            LayoutMetric::MainWindowMinW.px(),
            LayoutMetric::MainWindowMinH.px(),
        )),
        titlebar: Some(TitlebarOptions {
            title: Some(SharedString::new_static("ATC")),
            appears_transparent: true,
            traffic_light_position,
        }),
        app_owns_titlebar_drag: is_macos,
        window_decorations,
        app_id: Some("atc".to_owned()),
        ..WindowOptions::default()
    }
}

/// Executes the `atc` desktop application using already-parsed [`AtcCliArgs`].
pub fn run_with_args(args: &AtcCliArgs) -> Result<(), ClientError> {
    let paths = AtcPaths::from_env()?;
    let config = load_config_for_cli(args, &paths)?;

    let tokio_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .thread_name("atc-bridge")
        .build()
        .map_err(|source| ClientError::RuntimeInit { source })?;

    let (bridge_handle, bridge_channels) = {
        let _guard = tokio_rt.enter();
        BridgeWorker::spawn(&config.machines, BridgeWorkerConfig::default())
            .map_err(|source| ClientError::BridgeStart { source })?
    };

    let shutdown_handle = bridge_handle.clone();
    let quit_bridge = shutdown_handle.clone();
    let open_error: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let open_error_for_run = Arc::clone(&open_error);
    let initial_machines = config.machines.clone();
    let theme = Theme::from_appearance(&config.appearance);

    gpui::Application::with_platform(gpui_platform::current_platform(false))
        .with_assets(AtcAssetSource)
        .run(move |cx: &mut App| {
            cx.set_global(theme);
            cx.on_app_quit(move |_cx| {
                let bridge = quit_bridge.clone();
                async move {
                    bridge.shutdown().await;
                }
            })
            .detach();
            cx.on_window_closed(|cx, _window_id| {
                if cx.windows().is_empty() {
                    cx.quit();
                }
            })
            .detach();

            let bounds = Bounds::centered(
                None,
                size(
                    LayoutMetric::MainWindowW.px(),
                    LayoutMetric::MainWindowH.px(),
                ),
                cx,
            );
            let options = main_window_options(bounds, cfg!(target_os = "macos"));

            cx.activate(true);
            let open_task = cx.open_window(options, move |window, cx| {
                let entity = cx.new(|cx| {
                    AtcWindow::new(&initial_machines, bridge_handle, bridge_channels, cx)
                });
                let focus_handle = entity.read(cx).focus_handle().clone();
                window.focus(&focus_handle, cx);
                entity
            });
            cx.spawn(async move |cx| {
                if let Err(err) = open_task.await {
                    let reason = err.to_string();
                    tracing::error!("failed to open main window: {reason}");
                    if cfg!(target_os = "macos") {
                        eprintln!("atc error: failed to open main window: {reason}");
                    }
                    let mut slot = open_error_for_run
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    *slot = Some(reason);
                    drop(slot);
                    cx.update(|cx| cx.quit());
                }
            })
            .detach();
        });

    tokio_rt.block_on(shutdown_handle.shutdown());
    tokio_rt.shutdown_timeout(BRIDGE_RUNTIME_SHUTDOWN_TIMEOUT);

    let maybe_open_err = open_error
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take();
    if let Some(reason) = maybe_open_err {
        return Err(ClientError::WindowOpen { reason });
    }
    Ok(())
}

/// Parses process CLI arguments, runs the `atc` desktop application, reports any startup failure
/// to `stderr`, and returns an [`ExitCode`] so all destructors execute cleanly.
pub fn run_cli() -> ExitCode {
    let args = AtcCliArgs::parse();
    match run_with_args(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("atc error: {err}");
            ExitCode::FAILURE
        },
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::config::{DEFAULT_LOCAL_MACHINE_NAME, ThemeName},
        clap::CommandFactory,
        std::fs,
    };

    fn unique_temp_root(label: &str) -> Result<PathBuf, Box<dyn core::error::Error>> {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos();
        Ok(std::env::temp_dir().join(format!("atc-cli-{label}-{}-{nanos}", std::process::id())))
    }

    #[test]
    fn clap_args_validate_config_flag_help_and_reject_unknown_options() {
        AtcCliArgs::command().debug_assert();

        let bare = AtcCliArgs::try_parse_from(["atc"]).expect("bare `atc` must parse");
        assert_eq!(bare.config, None);

        let with_cfg = AtcCliArgs::try_parse_from(["atc", "--config", "/etc/atc/config.toml"])
            .expect("`atc --config` must parse");
        assert_eq!(with_cfg.config, Some(PathBuf::from("/etc/atc/config.toml")));

        let help_text = AtcCliArgs::command().render_help().to_string();
        assert!(help_text.contains("--config"));

        let help_err = AtcCliArgs::try_parse_from(["atc", "--help"]).expect_err("--help exits");
        assert_eq!(help_err.kind(), clap::error::ErrorKind::DisplayHelp);

        let version_err =
            AtcCliArgs::try_parse_from(["atc", "--version"]).expect_err("--version exits");
        assert_eq!(version_err.kind(), clap::error::ErrorKind::DisplayVersion);

        assert!(AtcCliArgs::try_parse_from(["atc", "--config"]).is_err());
        assert!(AtcCliArgs::try_parse_from(["atc", "--unknown-flag"]).is_err());
    }

    #[test]
    fn load_config_for_cli_resolves_default_xdg_and_explicit_override_read_only()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = unique_temp_root("resolve")?;
        let config_dir = root.join("xdg-config").join("atc");
        let state_dir = root.join("xdg-state").join("atc");
        let paths = AtcPaths::from_roots(root.clone(), config_dir.clone(), state_dir);

        // 1. Omitted `--config` with missing XDG file returns defaults and never creates directories.
        let default_args = AtcCliArgs { config: None };
        let loaded_default = load_config_for_cli(&default_args, &paths)?;
        assert_eq!(loaded_default.appearance.theme, ThemeName::Dimmed);
        assert_eq!(loaded_default.machines.len(), 1);
        assert_eq!(
            loaded_default.machines[0].name.as_str(),
            DEFAULT_LOCAL_MACHINE_NAME
        );
        assert!(!config_dir.exists());
        assert!(!root.exists());

        // 2. Omitted `--config` with existing XDG config file loads that file.
        fs::create_dir_all(&config_dir)?;
        fs::write(
            &paths.config_file,
            r#"
[appearance]
theme = "light"

[[machines]]
name = "xdg-host"
endpoint = "tcp://100.64.0.10:7640"
"#,
        )?;
        let loaded_xdg = load_config_for_cli(&default_args, &paths)?;
        assert_eq!(loaded_xdg.appearance.theme, ThemeName::Light);
        assert_eq!(loaded_xdg.machines[0].name.as_str(), "xdg-host");

        // 3. Explicit `--config` overrides the XDG file without modifying it.
        let override_path = root.join("custom-config.toml");
        fs::write(
            &override_path,
            r#"
[appearance]
theme = "dark"

[[machines]]
name = "override-host"
endpoint = "tcp://100.64.0.20:7640"
"#,
        )?;
        let override_args = AtcCliArgs {
            config: Some(override_path),
        };
        let loaded_override = load_config_for_cli(&override_args, &paths)?;
        assert_eq!(loaded_override.appearance.theme, ThemeName::Dark);
        assert_eq!(loaded_override.machines[0].name.as_str(), "override-host");

        // 4. Explicit `--config` pointing to a missing file fails cleanly without creating dirs.
        let missing_dir = root.join("never-created");
        let missing_args = AtcCliArgs {
            config: Some(missing_dir.join("missing.toml")),
        };
        assert!(matches!(
            load_config_for_cli(&missing_args, &paths),
            Err(ClientError::PathIo { .. })
        ));
        assert!(!missing_dir.exists());

        let _ = fs::remove_dir_all(&root);
        Ok(())
    }

    #[test]
    fn main_window_options_configure_macos_and_linux_chrome_deterministically() {
        let bounds = Bounds::new(
            point(
                LayoutMetric::TrafficLightInset.px(),
                LayoutMetric::TrafficLightInset.px(),
            ),
            size(
                LayoutMetric::MainWindowW.px(),
                LayoutMetric::MainWindowH.px(),
            ),
        );

        let mac = main_window_options(bounds, true);
        let mac_titlebar = mac.titlebar.expect("macOS titlebar options must be set");
        assert_eq!(mac_titlebar.title.as_deref(), Some("ATC"));
        assert!(mac_titlebar.appears_transparent);
        assert_eq!(
            mac_titlebar.traffic_light_position,
            Some(point(
                LayoutMetric::TrafficLightInset.px(),
                LayoutMetric::TrafficLightInset.px()
            ))
        );
        assert_eq!(mac.window_decorations, None);
        assert!(mac.app_owns_titlebar_drag);
        assert_eq!(
            mac.window_min_size,
            Some(size(
                LayoutMetric::MainWindowMinW.px(),
                LayoutMetric::MainWindowMinH.px()
            ))
        );

        let linux = main_window_options(bounds, false);
        let linux_titlebar = linux.titlebar.expect("Linux titlebar options must be set");
        assert_eq!(linux_titlebar.title.as_deref(), Some("ATC"));
        assert!(linux_titlebar.appears_transparent);
        assert_eq!(linux_titlebar.traffic_light_position, None);
        assert_eq!(linux.window_decorations, Some(WindowDecorations::Client));
        assert!(!linux.app_owns_titlebar_drag);
        assert_eq!(
            linux.window_min_size,
            Some(size(
                LayoutMetric::MainWindowMinW.px(),
                LayoutMetric::MainWindowMinH.px()
            ))
        );
    }
}
