//! Application state machines (`state`, `modal`, `composer`) and GPUI root window shell
//! (`window`) for `atc`.
//!
//! `state`, `modal`, and `composer` operate exclusively on plain values without GPUI window/element
//! dependencies, filesystem access, sockets, or asynchronous runtimes. Time-dependent methods
//! accept an explicit `now: Instant` so all transitions remain deterministic and testable.
//! `window` wires [`AppState`] to the multi-machine [`crate::bridge::BridgeHandle`] and renders
//! the GPUI desktop shell.

pub mod composer;
pub mod modal;
pub mod state;
pub mod window;

pub use {
    composer::{ComposerKeyOutcome, MultiLineTextState},
    modal::{
        NewTabModalState, NewTabOption, NewWorkspaceDropdown, NewWorkspaceModalState,
        PathSuggestionItem,
    },
    state::{
        AppState, AppUpdateEffects, MachineReplica, MachineReplicaPhase, OverlayState, TabKey,
        WorkspaceKey,
    },
    window::AtcWindow,
};

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            bridge::{BridgeUpdate, BridgeUpdateSeq, SequencedBridgeUpdate, ServerHelloMeta},
            components::banner::BannerKind,
            config::{MachineConfig, MachineEndpoint},
        },
        atc_protocol::{
            ActivityStatus, AgentTabMeta, BootId, DaemonSnapshot, ExactPathStatus, HarnessKind,
            HomeSubPath, MachineName, MatchedDirEntry, PROTOCOL_VERSION, SeqNo, TabDetails, TabId,
            TabRecord, UtcTimestamp, WorkspaceId, WorkspacePathMatches, WorkspaceRecord,
        },
        std::time::Instant,
    };

    fn machine(name: &str, endpoint: &str) -> Result<MachineConfig, Box<dyn core::error::Error>> {
        Ok(MachineConfig {
            name: MachineName::try_new(name)?,
            endpoint: MachineEndpoint::parse(endpoint)?,
        })
    }

    #[test]
    fn end_to_end_app_modal_and_composer_workflow() -> Result<(), Box<dyn core::error::Error>> {
        let host_a = MachineName::try_new("host-a")?;
        let host_b = MachineName::try_new("host-b")?;
        let mut app = AppState::from_machines(&[
            machine("host-a", "unix:///tmp/a.sock")?,
            machine("host-b", "tcp://100.64.0.2:7640")?,
        ]);
        let t0 = Instant::now();

        // Bring host-a online with one workspace and one idle Agent tab.
        let ws_id = WorkspaceId::from_bytes([1; 16]);
        let tab_id = TabId::from_bytes([10; 16]);
        let stamp = UtcTimestamp::from_unix_millis(1_798_600_000_000)?;
        let snapshot = DaemonSnapshot {
            configured_harnesses: vec![HarnessKind::Opencode, HarnessKind::Agy],
            workspaces: vec![WorkspaceRecord {
                workspace_id: ws_id,
                sub_path: HomeSubPath::try_new("workspace/atc")?,
                git_summary: None,
                created_at_utc: stamp.clone(),
                updated_at_utc: stamp.clone(),
            }],
            tabs: vec![TabRecord {
                tab_id,
                workspace_id: ws_id,
                title: "New agent".to_owned(),
                details: TabDetails::Agent(AgentTabMeta {
                    harness: HarnessKind::Agy,
                    acp_session_id: Some("sess-1".to_owned()),
                    status: ActivityStatus::Idle,
                    prompt_count: 0,
                    status_updated_seq: SeqNo::ZERO,
                    status_updated_at_utc: stamp.clone(),
                }),
                created_at_utc: stamp.clone(),
                updated_at_utc: stamp,
            }],
        };

        let effects = app.apply_bridge_update(
            &SequencedBridgeUpdate {
                seq: BridgeUpdateSeq::new(1),
                update: BridgeUpdate::BecameOnline {
                    machine: host_a.clone(),
                    hello: ServerHelloMeta {
                        protocol_version: PROTOCOL_VERSION,
                        server_machine_name: host_a.clone(),
                        boot_id: BootId::try_new("boot-a")?,
                    },
                    seq: SeqNo::new(1),
                    snapshot,
                    reboot_detected: false,
                },
            },
            t0,
        );
        assert_eq!(effects.reconnected_machines, vec![host_a.clone()]);
        assert!(effects.offline_machines.is_empty());
        assert_eq!(app.offline_or_connecting_machines(), vec![&host_b]);
        assert!(app.is_split_toggle_visible());

        // Open New Workspace modal -> preferred host is selected workspace's host-a.
        app.open_new_workspace_modal();
        let Some(OverlayState::NewWorkspace(modal)) = app.overlay_mut() else {
            return Err("expected NewWorkspace overlay".into());
        };
        assert_eq!(modal.selected_host(), Some(&host_a));
        modal.open_path_dropdown();
        let Some((req_host, seq, _)) = modal.begin_match_request() else {
            return Err("expected match request".into());
        };
        assert!(modal.apply_match_response(
            &req_host,
            seq,
            Ok(WorkspacePathMatches {
                normalized_sub_path: HomeSubPath::try_new("workspace")?,
                exact_status: ExactPathStatus::ExistingDirectory,
                matches: vec![MatchedDirEntry {
                    sub_path: HomeSubPath::try_new("workspace/atc")?,
                    already_opened: true,
                }],
            }),
        ));

        // First Escape closes only the dropdown; second Escape closes the modal.
        assert!(app.dismiss_topmost_overlay());
        assert!(matches!(app.overlay(), Some(OverlayState::NewWorkspace(_))));
        assert!(app.dismiss_topmost_overlay());
        assert!(app.overlay().is_none());

        // Open New Tab modal for the online workspace; harnesses are canonicalized [Agy, Opencode].
        let ws_key = WorkspaceKey {
            machine: host_a.clone(),
            workspace_id: ws_id,
        };
        assert!(app.open_new_tab_modal(ws_key));
        let Some(OverlayState::NewTab(tab_modal)) = app.overlay() else {
            return Err("expected NewTab overlay".into());
        };
        assert_eq!(tab_modal.options(), &[
            NewTabOption::Terminal,
            NewTabOption::Agent(HarnessKind::Agy),
            NewTabOption::Agent(HarnessKind::Opencode),
        ]);

        // Composer captures multi-line verbatim prompt without trimming user whitespace.
        let mut composer = MultiLineTextState::default();
        assert_eq!(
            composer.apply_keystroke("a", Some("  hello"), false, false, false),
            ComposerKeyOutcome::Edited
        );
        assert_eq!(
            composer.apply_keystroke("enter", None, true, false, false),
            ComposerKeyOutcome::Edited
        );
        assert_eq!(
            composer.apply_keystroke("b", Some("world  "), false, false, false),
            ComposerKeyOutcome::Edited
        );
        assert_eq!(
            composer.apply_keystroke("enter", None, false, false, false),
            ComposerKeyOutcome::Submit
        );
        assert_eq!(
            composer.take_for_submit(),
            Some("  hello\nworld  ".to_owned())
        );
        assert!(composer.is_empty());

        let banner_id = app.push_banner(BannerKind::Info, "Copied to clipboard", t0);
        assert!(app.dismiss_banner_if_id(banner_id));
        Ok(())
    }
}
