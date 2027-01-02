//! Interactive `New Workspace` and `New Tab` modal dialogs, pure state helpers,
//! and asynchronous RPC wiring for [`AtcWindow`].

use {
    crate::{
        app::{
            AppState, AppUpdateEffects, MachineReplica, NewTabOption, NewWorkspaceDropdown,
            NewWorkspaceModalState, OverlayState, TabKey, WorkspaceKey,
            window::{AtcWindow, MODAL_OVERLAY_PRIORITY, format_rpc_error_banner, styled_text},
        },
        bridge::BridgeCallError,
        components::{
            BannerKind, Button, ButtonTone, ColorToken, DropdownMenu, Elevation, FontRole,
            HostOptionRow, HostOptionState, IconButton, IconName, InputField, InputFieldState,
            LayoutMetric, PathSuggestionRow, RadioCard, Radius, SelectTrigger, SelectTriggerState,
            Space, Stroke, Theme, TypeScale, TypeWeight, format_harness_label,
        },
    },
    atc_protocol::{
        ExactPathStatus, MachineName, ProtocolError, RequestOp, ResponseBody, TabId,
        WorkspacePathMatches,
    },
    gpui::{
        Context, InteractiveElement, IntoElement, KeyDownEvent, MouseButton, MouseDownEvent,
        ParentElement, ScrollHandle, SharedString, StatefulInteractiveElement, Styled, Window,
        deferred, div,
    },
    std::{collections::BTreeMap, time::Duration},
};

/// Default initial PTY column count passed to `CreateTerminalTab` per Policy `4A`.
pub const DEFAULT_TERMINAL_COLS: u16 = 80;

/// Default initial PTY row count passed to `CreateTerminalTab` per Policy `4A`.
pub const DEFAULT_TERMINAL_ROWS: u16 = 24;

/// Debounce delay before dispatching `MatchWorkspacePaths` after path input edits.
const MATCH_PATHS_DEBOUNCE: Duration = Duration::from_millis(120);

/// Pending post-creation selection waiting for `Event::WorkspaceUpserted` or `Event::TabUpserted`
/// to reach [`AppState`] when the RPC reply arrives ahead of the broadcast event.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum PendingSelection {
    #[default]
    None,
    Workspace(WorkspaceKey),
    Tab {
        workspace: WorkspaceKey,
        tab_id: TabId,
    },
}

impl PendingSelection {
    /// Stores a pending workspace selection to apply once the workspace enters [`AppState`].
    pub fn set_workspace(&mut self, key: WorkspaceKey) {
        *self = Self::Workspace(key);
    }

    /// Stores a pending tab selection to apply once the tab enters [`AppState`].
    pub fn set_tab(&mut self, workspace: WorkspaceKey, tab_id: TabId) {
        *self = Self::Tab { workspace, tab_id };
    }

    /// Clears any waiting pending selection (for example when the user manually selects another
    /// workspace or tab).
    pub fn clear(&mut self) {
        *self = Self::None;
    }

    /// Attempts to apply the waiting selection against `state`, clearing `self` on success.
    pub fn try_apply(&mut self, state: &mut AppState) -> bool {
        let applied = match self {
            Self::None => false,
            Self::Workspace(key) => state.select_workspace(key.clone()),
            Self::Tab { workspace, tab_id } => state.select_tab(workspace.clone(), *tab_id),
        };
        if applied {
            *self = Self::None;
        }
        applied
    }

    /// Clears invalid pending targets after `effects` (target machine offline or target removed)
    /// and otherwise attempts to apply the pending selection against `state`.
    pub fn reconcile_after_effects(
        &mut self,
        state: &mut AppState,
        effects: &AppUpdateEffects,
    ) -> bool {
        let invalidated = match self {
            Self::None => false,
            Self::Workspace(key) => {
                effects.offline_machines.contains(&key.machine)
                    || effects.removed_workspaces.contains(key)
            },
            Self::Tab { workspace, tab_id } => {
                let tab_key = TabKey {
                    machine: workspace.machine.clone(),
                    tab_id: *tab_id,
                };
                effects.offline_machines.contains(&workspace.machine)
                    || effects.removed_workspaces.contains(workspace)
                    || effects.removed_tabs.contains(&tab_key)
            },
        };
        if invalidated {
            *self = Self::None;
            return false;
        }
        self.try_apply(state)
    }
}

/// Purges stale terminal attachment entries from `generations` after applying bridge update or
/// snapshot `effects`.
pub fn purge_terminal_generations<V>(
    generations: &mut BTreeMap<TabKey, V>,
    state: &AppState,
    effects: &AppUpdateEffects,
    pending: &PendingSelection,
) {
    for tab_key in &effects.removed_tabs {
        let _ = generations.remove(tab_key);
    }

    if !effects.offline_machines.is_empty() || !effects.reconnected_machines.is_empty() {
        generations.retain(|key, _| {
            !effects.offline_machines.contains(&key.machine)
                && !effects.reconnected_machines.contains(&key.machine)
        });
    }

    if !effects.removed_workspaces.is_empty() {
        generations.retain(|key, _| {
            let affected_machine = effects
                .removed_workspaces
                .iter()
                .any(|ws| ws.machine == key.machine);
            if !affected_machine {
                return true;
            }
            if let PendingSelection::Tab { workspace, tab_id } = pending
                && workspace.machine == key.machine
                && *tab_id == key.tab_id
                && !effects.removed_workspaces.contains(workspace)
            {
                return true;
            }
            state
                .machine(&key.machine)
                .and_then(MachineReplica::snapshot)
                .is_some_and(|snapshot| snapshot.tabs.iter().any(|tab| tab.tab_id == key.tab_id))
        });
    }
}

/// Advances per-machine connection session epochs for every machine that went offline or
/// reconnected in `effects` so stale in-flight `CreateTerminalTab` replies from prior connections
/// cannot populate [`AtcWindow`]'s attached-generation map.
pub fn advance_machine_session_epochs(
    epochs: &mut BTreeMap<MachineName, u64>,
    effects: &AppUpdateEffects,
) {
    for machine in &effects.offline_machines {
        let entry = epochs.entry(machine.clone()).or_insert(0);
        *entry = entry.wrapping_add(1);
    }
    for machine in &effects.reconnected_machines {
        if !effects.offline_machines.contains(machine) {
            let entry = epochs.entry(machine.clone()).or_insert(0);
            *entry = entry.wrapping_add(1);
        }
    }
}

/// Returns `true` strictly when `machine_online` holds and `current_epoch == captured_epoch`,
/// guaranteeing a `CreateTerminalTab` reply belongs to the currently active daemon connection.
pub const fn should_record_terminal_generation(
    current_epoch: u64,
    captured_epoch: u64,
    machine_online: bool,
) -> bool {
    machine_online && current_epoch == captured_epoch
}

/// Keyboard disposition when [`NewWorkspaceDropdown::Host`] is open while the folder input retains
/// keyboard focus.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum HostDropdownKeyOutcome {
    /// Close the open Host dropdown and consume the key without submitting the modal.
    CloseHostDropdown,
    /// Consume the key without switching to the Path dropdown or mutating the path input.
    ConsumeNoOp,
    /// Pass the key through to normal folder input editing.
    PassThroughToInput,
}

/// Classifies keys pressed while [`NewWorkspaceDropdown::Host`] is open in the `New Workspace`
/// modal (after `escape` and `is_submitting` have already been handled).
pub fn classify_host_dropdown_key(key: &str) -> HostDropdownKeyOutcome {
    match key {
        "enter" | "tab" => HostDropdownKeyOutcome::CloseHostDropdown,
        "up" | "down" => HostDropdownKeyOutcome::ConsumeNoOp,
        _ => HostDropdownKeyOutcome::PassThroughToInput,
    }
}

/// Returns `true` when clicking the folder input or pressing an arrow key should immediately
/// fetch (or retry after a transient completion error) `MatchWorkspacePaths`.
pub fn should_fetch_workspace_paths(modal: &NewWorkspaceModalState) -> bool {
    !modal.is_submitting()
        && modal.target_sub_path().is_ok()
        && (modal.latest_matches().is_none() || modal.match_error().is_some())
}

/// Applies a `MatchWorkspacePaths` response strictly when `current_generation == captured_generation`
/// and `(host, seq)` still match the active `New Workspace` modal.
pub fn apply_match_response_if_current(
    modal: &mut NewWorkspaceModalState,
    current_generation: u64,
    captured_generation: u64,
    host: &MachineName,
    seq: u64,
    result: Result<WorkspacePathMatches, String>,
) -> bool {
    if current_generation != captured_generation {
        return false;
    }
    modal.apply_match_response(host, seq, result)
}

/// Formats a concise inline validation or completion error caption for the `New Workspace` folder
/// input whenever [`NewWorkspaceModalState::has_path_error`] holds.
pub fn format_workspace_path_error(modal: &NewWorkspaceModalState) -> Option<String> {
    let norm = match modal.target_sub_path() {
        Ok(norm) => norm,
        Err(ProtocolError::InvalidHomeSubPath(reason)) => return Some(reason.to_string()),
        Err(err) => return Some(err.to_string()),
    };
    if let Some(err) = modal.match_error() {
        return Some(err.to_owned());
    }
    if modal.latest_matches().is_some_and(|matches| {
        matches.normalized_sub_path == norm
            && matches.exact_status == ExactPathStatus::NotADirectory
    }) {
        return Some(format!("{} is not a directory", norm.to_tilde_string()));
    }
    None
}

/// Resolves the visual [`InputFieldState`] for the `New Workspace` folder input.
pub const fn resolve_new_workspace_input_state(
    has_path_error: bool,
    open_dropdown: NewWorkspaceDropdown,
    has_suggestions: bool,
    is_focused: bool,
) -> InputFieldState {
    if has_path_error {
        InputFieldState::Error
    } else if matches!(open_dropdown, NewWorkspaceDropdown::Path) && has_suggestions {
        InputFieldState::DropdownOpen
    } else if is_focused {
        InputFieldState::Focused
    } else {
        InputFieldState::Default
    }
}

/// Resolves the visual [`SelectTriggerState`] for the `New Workspace` host selector.
pub const fn resolve_host_trigger_state(
    has_online_hosts: bool,
    open_dropdown: NewWorkspaceDropdown,
) -> SelectTriggerState {
    if !has_online_hosts {
        SelectTriggerState::Disabled
    } else if matches!(open_dropdown, NewWorkspaceDropdown::Host) {
        SelectTriggerState::Open
    } else {
        SelectTriggerState::Closed
    }
}

/// Cycles selection forward (`Down`) or backward (`Up`) across `options` with wrap-around.
pub fn cycle_new_tab_option(
    options: &[NewTabOption],
    selected: NewTabOption,
    forward: bool,
) -> Option<NewTabOption> {
    let len = options.len();
    if len == 0 {
        return None;
    }
    let next_idx = match options.iter().position(|&option| option == selected) {
        Some(idx) if forward => (idx + 1) % len,
        Some(idx) => (idx + len - 1) % len,
        None if forward => 0,
        None => len - 1,
    };
    options.get(next_idx).copied()
}

/// Maps a [`NewTabOption`] to its icon and human-readable label matching `design/atc.fig`.
pub const fn new_tab_option_visual(option: NewTabOption) -> (IconName, &'static str) {
    match option {
        NewTabOption::Terminal => (IconName::Terminal, "Terminal"),
        NewTabOption::Agent(harness) => (IconName::Agent, format_harness_label(harness)),
    }
}

impl AtcWindow {
    pub(super) fn open_new_workspace_modal(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.bump_overlay_generation();
        self.suppress_next_scrim_mouse_down = false;
        self.match_debounce_task = None;
        self.path_list_scroll = ScrollHandle::new();
        self.state.open_new_workspace_modal();
        window.focus(&self.path_input_focus, cx);
        self.dispatch_match_workspace_paths(cx);
        cx.notify();
    }

    pub(super) fn open_new_tab_modal(
        &mut self,
        workspace: WorkspaceKey,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.suppress_next_scrim_mouse_down = false;
        self.match_debounce_task = None;
        if self.state.open_new_tab_modal(workspace) {
            self.bump_overlay_generation();
            window.focus(&self.focus_handle, cx);
            cx.notify();
        }
    }

    pub(super) fn close_modal_and_restore_focus(
        &mut self,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.bump_overlay_generation();
        self.suppress_next_scrim_mouse_down = false;
        self.match_debounce_task = None;
        self.state.close_overlay();
        window.focus(&self.focus_handle, cx);
        cx.notify();
    }

    pub(super) fn dismiss_topmost_overlay_and_restore_focus(
        &mut self,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> bool {
        self.suppress_next_scrim_mouse_down = false;
        // If a New Workspace dropdown flag is set but has no visible menu (for example zero path
        // suggestions or zero online hosts), clear it first so a single Escape closes the modal.
        let has_online_hosts = !self.state.online_machines().is_empty();
        if let Some(OverlayState::NewWorkspace(modal)) = self.state.overlay_mut() {
            let dropdown_visible = match modal.open_dropdown() {
                NewWorkspaceDropdown::None => false,
                NewWorkspaceDropdown::Host => has_online_hosts && !modal.is_submitting(),
                NewWorkspaceDropdown::Path => {
                    !modal.is_submitting() && !modal.suggestion_rows().is_empty()
                },
            };
            if !dropdown_visible {
                modal.close_dropdown();
            }
        }
        if !self.state.dismiss_topmost_overlay() {
            return false;
        }
        if self.state.overlay().is_none() {
            self.bump_overlay_generation();
            self.match_debounce_task = None;
            window.focus(&self.focus_handle, cx);
        }
        cx.notify();
        true
    }

    pub(super) fn dispatch_match_workspace_paths(&mut self, cx: &mut Context<Self>) {
        let request = {
            let Some(OverlayState::NewWorkspace(modal)) = self.state.overlay_mut() else {
                return;
            };
            if modal.is_submitting() || modal.target_sub_path().is_err() {
                return;
            }
            modal.begin_match_request()
        };
        let Some((host, seq, raw_prefix)) = request else {
            return;
        };

        let modal_gen = self.overlay_generation;
        let bridge = self.bridge.clone();
        cx.spawn(async move |this, cx| {
            let reply = match bridge
                .call(&host, RequestOp::MatchWorkspacePaths {
                    sub_prefix: raw_prefix,
                })
                .await
            {
                Ok(ResponseBody::WorkspacePathMatches(matches)) => Ok(matches),
                Ok(other) => Err(format!("unexpected daemon response: {other:?}")),
                Err(BridgeCallError::Rpc(rpc_err)) => Err(rpc_err.message),
                Err(err) => Err(err.to_string()),
            };
            if this
                .update(cx, |window_state, cx| {
                    let current_gen = window_state.overlay_generation;
                    if let Some(OverlayState::NewWorkspace(modal)) =
                        window_state.state.overlay_mut()
                        && apply_match_response_if_current(
                            modal,
                            current_gen,
                            modal_gen,
                            &host,
                            seq,
                            reply,
                        )
                    {
                        window_state.path_list_scroll = ScrollHandle::new();
                        cx.notify();
                    }
                })
                .is_err()
            {
                // Window closed before MatchWorkspacePaths completed.
            }
        })
        .detach();
    }

    fn schedule_debounced_match_workspace_paths(&mut self, cx: &mut Context<Self>) {
        let modal_gen = self.overlay_generation;
        self.match_debounce_task = Some(cx.spawn(async move |this, cx| {
            cx.background_executor().timer(MATCH_PATHS_DEBOUNCE).await;
            if this
                .update(cx, |window_state, cx| {
                    window_state.match_debounce_task = None;
                    if window_state.overlay_generation == modal_gen {
                        window_state.dispatch_match_workspace_paths(cx);
                    }
                })
                .is_err()
            {
                // Window closed before debounce elapsed.
            }
        }));
    }

    fn submit_new_workspace(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let online_owned: Vec<MachineName> =
            self.state.online_machines().into_iter().cloned().collect();
        let online_refs: Vec<&MachineName> = online_owned.iter().collect();
        let submission = {
            let Some(OverlayState::NewWorkspace(modal)) = self.state.overlay_mut() else {
                return;
            };
            modal.begin_submit(&online_refs)
        };
        let Some((host, sub_path)) = submission else {
            return;
        };

        let modal_gen = self.overlay_generation;
        self.match_debounce_task = None;
        self.suppress_next_scrim_mouse_down = false;
        cx.notify();

        let bridge = self.bridge.clone();
        cx.spawn_in(window, async move |this, cx| {
            let result = bridge
                .call(&host, RequestOp::CreateWorkspace { sub_path })
                .await;
            if this
                .update_in(cx, |window_state, window, cx| match result {
                    Ok(ResponseBody::Workspace(record)) => {
                        if window_state.overlay_generation == modal_gen {
                            window_state.close_modal_and_restore_focus(window, cx);
                            let key = WorkspaceKey {
                                machine: host,
                                workspace_id: record.workspace_id,
                            };
                            if window_state.state.select_workspace(key.clone()) {
                                window_state.pending_selection.clear();
                            } else {
                                window_state.pending_selection.set_workspace(key);
                            }
                            cx.notify();
                        }
                    },
                    Ok(other) => {
                        if window_state.overlay_generation == modal_gen
                            && let Some(OverlayState::NewWorkspace(modal)) =
                                window_state.state.overlay_mut()
                        {
                            modal.finish_submit_error();
                        }
                        let msg = format!(
                            "Failed to create workspace: unexpected daemon response ({other:?})"
                        );
                        window_state.push_banner(BannerKind::Error, &msg, cx);
                    },
                    Err(err) => {
                        if window_state.overlay_generation == modal_gen
                            && let Some(OverlayState::NewWorkspace(modal)) =
                                window_state.state.overlay_mut()
                        {
                            modal.finish_submit_error();
                        }
                        let msg = format_rpc_error_banner("create workspace", &err);
                        window_state.push_banner(BannerKind::Error, &msg, cx);
                    },
                })
                .is_err()
            {
                // Window closed before CreateWorkspace completed.
            }
        })
        .detach();
    }

    fn submit_new_tab(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let host_online = match self.state.overlay() {
            Some(OverlayState::NewTab(modal)) => self
                .state
                .machine(&modal.workspace().machine)
                .is_some_and(MachineReplica::is_online),
            _ => return,
        };
        let submission = {
            let Some(OverlayState::NewTab(modal)) = self.state.overlay_mut() else {
                return;
            };
            modal.begin_submit(host_online)
        };
        let Some((workspace, option)) = submission else {
            return;
        };

        let modal_gen = self.overlay_generation;
        let session_epoch = self.machine_session_epoch(&workspace.machine);
        cx.notify();
        let bridge = self.bridge.clone();
        cx.spawn_in(window, async move |this, cx| match option {
            NewTabOption::Terminal => {
                let result = bridge
                    .create_terminal_tab(
                        &workspace.machine,
                        workspace.workspace_id,
                        DEFAULT_TERMINAL_COLS,
                        DEFAULT_TERMINAL_ROWS,
                        0,
                        0,
                    )
                    .await;
                if this
                    .update_in(cx, |window_state, window, cx| match result {
                        Ok(created) => {
                            let tab_id = created.tab.tab_id;
                            let machine_online = window_state
                                .state
                                .machine(&workspace.machine)
                                .is_some_and(MachineReplica::is_online);
                            if should_record_terminal_generation(
                                window_state.machine_session_epoch(&workspace.machine),
                                session_epoch,
                                machine_online,
                            ) {
                                let _ = window_state.attached_terminal_generations.insert(
                                    TabKey {
                                        machine: workspace.machine.clone(),
                                        tab_id,
                                    },
                                    created.generation,
                                );
                            }
                            if window_state.overlay_generation == modal_gen {
                                window_state.close_modal_and_restore_focus(window, cx);
                                if window_state.state.select_tab(workspace.clone(), tab_id) {
                                    window_state.pending_selection.clear();
                                } else {
                                    window_state.pending_selection.set_tab(workspace, tab_id);
                                }
                                cx.notify();
                            }
                        },
                        Err(err) => {
                            if window_state.overlay_generation == modal_gen
                                && let Some(OverlayState::NewTab(modal)) =
                                    window_state.state.overlay_mut()
                            {
                                modal.finish_submit_error();
                            }
                            let msg = format_rpc_error_banner("create tab", &err);
                            window_state.push_banner(BannerKind::Error, &msg, cx);
                        },
                    })
                    .is_err()
                {
                    // Window closed before CreateTerminalTab completed.
                }
            },
            NewTabOption::Agent(harness) => {
                let result = bridge
                    .call(&workspace.machine, RequestOp::CreateAgentTab {
                        workspace_id: workspace.workspace_id,
                        harness,
                    })
                    .await;
                if this
                    .update_in(cx, |window_state, window, cx| match result {
                        Ok(ResponseBody::Tab(tab)) => {
                            let tab_id = tab.tab_id;
                            if window_state.overlay_generation == modal_gen {
                                window_state.close_modal_and_restore_focus(window, cx);
                                if window_state.state.select_tab(workspace.clone(), tab_id) {
                                    window_state.pending_selection.clear();
                                } else {
                                    window_state.pending_selection.set_tab(workspace, tab_id);
                                }
                                cx.notify();
                            }
                        },
                        Ok(other) => {
                            if window_state.overlay_generation == modal_gen
                                && let Some(OverlayState::NewTab(modal)) =
                                    window_state.state.overlay_mut()
                            {
                                modal.finish_submit_error();
                            }
                            let msg = format!(
                                "Failed to create tab: unexpected daemon response ({other:?})"
                            );
                            window_state.push_banner(BannerKind::Error, &msg, cx);
                        },
                        Err(err) => {
                            if window_state.overlay_generation == modal_gen
                                && let Some(OverlayState::NewTab(modal)) =
                                    window_state.state.overlay_mut()
                            {
                                modal.finish_submit_error();
                            }
                            let msg = format_rpc_error_banner("create tab", &err);
                            window_state.push_banner(BannerKind::Error, &msg, cx);
                        },
                    })
                    .is_err()
                {
                    // Window closed before CreateAgentTab completed.
                }
            },
        })
        .detach();
    }

    fn handle_new_workspace_path_key_down(
        &mut self,
        event: &KeyDownEvent,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let key = event.keystroke.key.as_str();
        let key_char = event.keystroke.key_char.as_deref();
        let mods = &event.keystroke.modifiers;
        let has_platform_or_ctrl = mods.platform || mods.control;

        if key == "escape" {
            cx.stop_propagation();
            let _ = self.dismiss_topmost_overlay_and_restore_focus(window, cx);
            return;
        }

        let is_submitting = matches!(
            self.state.overlay(),
            Some(OverlayState::NewWorkspace(modal)) if modal.is_submitting()
        );
        if is_submitting {
            cx.stop_propagation();
            return;
        }

        let host_dropdown_open = matches!(
            self.state.overlay(),
            Some(OverlayState::NewWorkspace(modal))
                if modal.open_dropdown() == NewWorkspaceDropdown::Host
        );
        if host_dropdown_open {
            match classify_host_dropdown_key(key) {
                HostDropdownKeyOutcome::CloseHostDropdown => {
                    cx.stop_propagation();
                    if let Some(OverlayState::NewWorkspace(modal)) = self.state.overlay_mut() {
                        modal.close_dropdown();
                    }
                    cx.notify();
                    return;
                },
                HostDropdownKeyOutcome::ConsumeNoOp => {
                    cx.stop_propagation();
                    return;
                },
                HostDropdownKeyOutcome::PassThroughToInput => {},
            }
        }

        if key == "down" || key == "up" {
            cx.stop_propagation();
            let (highlighted, needs_fetch) = {
                let Some(OverlayState::NewWorkspace(modal)) = self.state.overlay_mut() else {
                    return;
                };
                if modal.open_dropdown() != NewWorkspaceDropdown::Path {
                    modal.open_path_dropdown();
                }
                let highlighted = if key == "down" {
                    modal.highlight_next()
                } else {
                    modal.highlight_prev()
                };
                let needs_fetch = should_fetch_workspace_paths(modal);
                (highlighted, needs_fetch)
            };
            if let Some(idx) = highlighted {
                self.path_list_scroll.scroll_to_item(idx);
            }
            if needs_fetch {
                self.match_debounce_task = None;
                self.dispatch_match_workspace_paths(cx);
            }
            cx.notify();
            return;
        }

        if key == "tab" {
            cx.stop_propagation();
            let applied = {
                let Some(OverlayState::NewWorkspace(modal)) = self.state.overlay_mut() else {
                    return;
                };
                if modal.open_dropdown() != NewWorkspaceDropdown::Path {
                    false
                } else if modal.apply_highlighted_suggestion() {
                    true
                } else {
                    let first_selectable = modal
                        .suggestion_rows()
                        .iter()
                        .position(|item| item.selectable);
                    first_selectable.is_some_and(|idx| modal.apply_suggestion_at(idx))
                }
            };
            if applied {
                self.match_debounce_task = None;
                self.dispatch_match_workspace_paths(cx);
                cx.notify();
            }
            return;
        }

        if key == "enter" {
            cx.stop_propagation();
            let applied_highlight = {
                let Some(OverlayState::NewWorkspace(modal)) = self.state.overlay_mut() else {
                    return;
                };
                if modal.open_dropdown() == NewWorkspaceDropdown::Path
                    && modal.highlighted_index().is_some()
                {
                    modal.apply_highlighted_suggestion()
                } else {
                    false
                }
            };
            if applied_highlight {
                self.match_debounce_task = None;
                self.dispatch_match_workspace_paths(cx);
                cx.notify();
            } else {
                self.submit_new_workspace(window, cx);
            }
            return;
        }

        if has_platform_or_ctrl && !mods.alt && key.eq_ignore_ascii_case("v") {
            cx.stop_propagation();
            if let Some(pasted) = cx.read_from_clipboard().and_then(|item| item.text()) {
                let text_changed = {
                    let Some(OverlayState::NewWorkspace(modal)) = self.state.overlay_mut() else {
                        return;
                    };
                    let before = modal.path_input().text().to_owned();
                    modal.edit_path(|input| input.insert_str(&pasted));
                    let changed = modal.path_input().text() != before;
                    if changed {
                        modal.open_path_dropdown();
                    }
                    changed
                };
                if text_changed {
                    self.schedule_debounced_match_workspace_paths(cx);
                    cx.notify();
                }
            }
            return;
        }

        let (handled, text_changed) = {
            let Some(OverlayState::NewWorkspace(modal)) = self.state.overlay_mut() else {
                return;
            };
            let before = modal.path_input().text().to_owned();
            let handled = modal.apply_path_keystroke(key, key_char, has_platform_or_ctrl);
            let changed = modal.path_input().text() != before;
            if changed {
                modal.open_path_dropdown();
            }
            (handled, changed)
        };
        if handled {
            cx.stop_propagation();
            if text_changed {
                self.schedule_debounced_match_workspace_paths(cx);
            }
            cx.notify();
        }
    }

    pub(super) fn handle_window_modal_key_down(
        &mut self,
        event: &KeyDownEvent,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> bool {
        let key = event.keystroke.key.as_str();
        if key == "escape" {
            return self.dismiss_topmost_overlay_and_restore_focus(window, cx);
        }

        match self.state.overlay() {
            Some(OverlayState::NewTab(modal)) => {
                let host_online = self
                    .state
                    .machine(&modal.workspace().machine)
                    .is_some_and(MachineReplica::is_online);
                match key {
                    "up" | "down" => {
                        if !modal.is_submitting() && host_online {
                            let forward = key == "down";
                            if let Some(OverlayState::NewTab(modal_mut)) = self.state.overlay_mut()
                                && let Some(next) = cycle_new_tab_option(
                                    modal_mut.options(),
                                    modal_mut.selected(),
                                    forward,
                                )
                            {
                                let _ = modal_mut.select(next);
                                cx.notify();
                            }
                        }
                        true
                    },
                    "enter" => {
                        self.submit_new_tab(window, cx);
                        true
                    },
                    _ => false,
                }
            },
            Some(OverlayState::NewWorkspace(modal)) => {
                if key == "enter" && modal.open_dropdown() == NewWorkspaceDropdown::None {
                    self.submit_new_workspace(window, cx);
                    true
                } else {
                    false
                }
            },
            Some(OverlayState::WorkspaceContextMenu { .. }) | None => false,
        }
    }

    pub(super) fn render_new_workspace_modal(
        &self,
        theme: &Theme,
        window: &Window,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let Some(OverlayState::NewWorkspace(modal)) = self.state.overlay() else {
            return deferred(div()).with_priority(MODAL_OVERLAY_PRIORITY);
        };

        let online_hosts = self.state.online_machines();
        let has_online_hosts = !online_hosts.is_empty();
        let submitting = modal.is_submitting();
        let can_submit = modal.can_submit(&online_hosts);
        let open_dropdown = modal.open_dropdown();
        let selected_host = modal.selected_host().cloned();

        let header = div()
            .w_full()
            .h(LayoutMetric::ControlH.px())
            .flex()
            .flex_row()
            .items_center()
            .justify_between()
            .child(
                styled_text(
                    div(),
                    theme,
                    FontRole::Ui,
                    TypeScale::Lg,
                    TypeWeight::Medium,
                )
                .text_color(theme.color(ColorToken::Ink))
                .child("New workspace"),
            )
            .child(
                IconButton::close("new-workspace-close").on_click(cx.listener(
                    |this, _event, window, cx| {
                        cx.stop_propagation();
                        this.close_modal_and_restore_focus(window, cx);
                    },
                )),
            );

        // Host picker field group.
        let host_label = selected_host.as_ref().map_or_else(
            || "No online hosts".to_owned(),
            |name| name.as_str().to_owned(),
        );
        let host_trigger_state =
            resolve_host_trigger_state(has_online_hosts && !submitting, open_dropdown);

        let mut host_trigger = SelectTrigger::new("new-workspace-host-trigger", host_label)
            .icon(Some(IconName::Server))
            .full_width(true)
            .state(host_trigger_state);

        if has_online_hosts && !submitting {
            host_trigger = host_trigger.on_click(cx.listener(|this, _event, _window, cx| {
                cx.stop_propagation();
                if let Some(OverlayState::NewWorkspace(modal)) = this.state.overlay_mut()
                    && !modal.is_submitting()
                {
                    modal.toggle_host_dropdown();
                    cx.notify();
                }
            }));
        }

        if has_online_hosts && !submitting && open_dropdown == NewWorkspaceDropdown::Host {
            let mut host_rows = div()
                .id("new-workspace-host-list")
                .w_full()
                .max_h(LayoutMetric::DropdownMaxH.px())
                .overflow_y_scroll()
                .flex()
                .flex_col();

            for (idx, machine) in self.state.machines().iter().enumerate() {
                let row_id = SharedString::from(format!("new-workspace-host-opt-{idx}"));
                let is_selected = selected_host.as_ref() == Some(&machine.name);
                let row_state = if !machine.is_online() {
                    HostOptionState::Offline
                } else if is_selected {
                    HostOptionState::Selected
                } else {
                    HostOptionState::Default
                };
                let mut row = HostOptionRow::new(
                    row_id,
                    machine.name.as_str().to_owned(),
                    machine.endpoint.to_string(),
                )
                .state(row_state);

                if machine.is_online() {
                    let machine_name = machine.name.clone();
                    row = row.on_select(cx.listener(move |this, _event, window, cx| {
                        cx.stop_propagation();
                        this.match_debounce_task = None;
                        if let Some(OverlayState::NewWorkspace(modal)) = this.state.overlay_mut() {
                            modal.select_host(machine_name.clone());
                        }
                        window.focus(&this.path_input_focus, cx);
                        this.dispatch_match_workspace_paths(cx);
                        cx.notify();
                    }));
                }
                host_rows = host_rows.child(row);
            }

            host_trigger = host_trigger.dropdown(
                DropdownMenu::joined()
                    .on_dismiss(cx.listener(|this, event: &MouseDownEvent, _window, cx| {
                        if let Some(OverlayState::NewWorkspace(modal)) = this.state.overlay_mut()
                            && modal.open_dropdown() == NewWorkspaceDropdown::Host
                        {
                            if event.button == MouseButton::Left {
                                this.suppress_next_scrim_mouse_down = true;
                            }
                            modal.close_dropdown();
                            cx.notify();
                        }
                    }))
                    .child(host_rows),
            );
        }

        let host_field_group = div()
            .w_full()
            .flex()
            .flex_col()
            .gap(Space::Space1.px())
            .child(
                styled_text(
                    div(),
                    theme,
                    FontRole::Ui,
                    TypeScale::Sm,
                    TypeWeight::Medium,
                )
                .text_color(theme.color(ColorToken::InkMuted))
                .child("Host"),
            )
            .child(host_trigger);

        // Folder ~/ wildcard completion field group.
        let suggestion_rows = modal.suggestion_rows();
        let show_path_dropdown =
            open_dropdown == NewWorkspaceDropdown::Path && !suggestion_rows.is_empty();
        let path_focused = self.path_input_focus.is_focused(window);
        let input_state = resolve_new_workspace_input_state(
            modal.has_path_error(),
            open_dropdown,
            !suggestion_rows.is_empty(),
            path_focused,
        );

        let mut folder_input = InputField::new(
            "new-workspace-path-input",
            modal.path_input().text().to_owned(),
        )
        .icon(IconName::Folder)
        .prefix("~/")
        .font_role(FontRole::Mono)
        .full_width(true)
        .state(input_state)
        .cursor_byte(modal.path_input().cursor_byte())
        .focus_handle(&self.path_input_focus)
        .on_click(cx.listener(|this, _event, window, cx| {
            cx.stop_propagation();
            window.focus(&this.path_input_focus, cx);
            let needs_fetch = {
                let Some(OverlayState::NewWorkspace(modal)) = this.state.overlay_mut() else {
                    return;
                };
                if modal.is_submitting() {
                    return;
                }
                modal.open_path_dropdown();
                should_fetch_workspace_paths(modal)
            };
            if needs_fetch {
                this.match_debounce_task = None;
                this.dispatch_match_workspace_paths(cx);
            }
            cx.notify();
        }))
        .on_key_down(cx.listener(|this, event: &KeyDownEvent, window, cx| {
            this.handle_new_workspace_path_key_down(event, window, cx);
        }));

        if show_path_dropdown && !submitting {
            let highlighted = modal.highlighted_index();
            let mut path_list = div()
                .id("new-workspace-path-list")
                .w_full()
                .max_h(LayoutMetric::DropdownMaxH.px())
                .overflow_y_scroll()
                .track_scroll(&self.path_list_scroll)
                .flex()
                .flex_col();

            for (idx, item) in suggestion_rows.into_iter().enumerate() {
                let row_id = SharedString::from(format!("new-workspace-path-opt-{idx}"));
                let mut row = PathSuggestionRow::new(row_id, item.display)
                    .kind(item.kind)
                    .highlighted(highlighted == Some(idx));
                if item.selectable {
                    row = row.on_select(cx.listener(move |this, _event, window, cx| {
                        cx.stop_propagation();
                        this.match_debounce_task = None;
                        let applied = {
                            let Some(OverlayState::NewWorkspace(modal)) = this.state.overlay_mut()
                            else {
                                return;
                            };
                            modal.apply_suggestion_at(idx)
                        };
                        window.focus(&this.path_input_focus, cx);
                        if applied {
                            this.dispatch_match_workspace_paths(cx);
                        }
                        cx.notify();
                    }));
                }
                path_list = path_list.child(row);
            }

            folder_input = folder_input.dropdown(
                DropdownMenu::joined()
                    .on_dismiss(cx.listener(|this, event: &MouseDownEvent, _window, cx| {
                        if let Some(OverlayState::NewWorkspace(modal)) = this.state.overlay_mut()
                            && modal.open_dropdown() == NewWorkspaceDropdown::Path
                        {
                            if event.button == MouseButton::Left {
                                this.suppress_next_scrim_mouse_down = true;
                            }
                            modal.close_dropdown();
                            cx.notify();
                        }
                    }))
                    .child(path_list),
            );
        }

        let mut folder_field_group = div()
            .w_full()
            .flex()
            .flex_col()
            .gap(Space::Space1.px())
            .child(
                styled_text(
                    div(),
                    theme,
                    FontRole::Ui,
                    TypeScale::Sm,
                    TypeWeight::Medium,
                )
                .text_color(theme.color(ColorToken::InkMuted))
                .child("Folder"),
            )
            .child(folder_input);

        if let Some(error_caption) = format_workspace_path_error(modal) {
            folder_field_group = folder_field_group.child(
                styled_text(
                    div(),
                    theme,
                    FontRole::Ui,
                    TypeScale::Sm,
                    TypeWeight::Regular,
                )
                .text_color(theme.color(ColorToken::Danger))
                .child(error_caption),
            );
        }

        let submit_button = Button::new(
            "new-workspace-submit",
            if submitting {
                "Creating workspace..."
            } else {
                "Create workspace"
            },
        )
        .tone(ButtonTone::Primary)
        .full_width(true)
        .disabled(!can_submit)
        .on_click(cx.listener(|this, _event, window, cx| {
            cx.stop_propagation();
            this.submit_new_workspace(window, cx);
        }));

        let card = div()
            .id("new-workspace-modal-card")
            .w(LayoutMetric::ModalW.px())
            .p(Space::Space4.px())
            .gap(Space::Space4.px())
            .rounded(Radius::Default.px())
            .border(Stroke::Thin.px())
            .border_color(theme.color(ColorToken::Border))
            .bg(theme.color(ColorToken::SurfaceRaised))
            .shadow(theme.elevation(Elevation::Floating))
            .flex()
            .flex_col()
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(|this, _event, _window, cx| {
                    this.suppress_next_scrim_mouse_down = false;
                    cx.stop_propagation();
                }),
            )
            .child(header)
            .child(host_field_group)
            .child(folder_field_group)
            .child(submit_button);

        let scrim = div()
            .id("new-workspace-modal-scrim")
            .absolute()
            .inset_0()
            .occlude()
            .bg(theme.scrim_backdrop())
            .flex()
            .items_center()
            .justify_center()
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(|this, _event, window, cx| {
                    if this.suppress_next_scrim_mouse_down {
                        this.suppress_next_scrim_mouse_down = false;
                        return;
                    }
                    this.close_modal_and_restore_focus(window, cx);
                }),
            )
            .child(card);

        deferred(scrim).with_priority(MODAL_OVERLAY_PRIORITY)
    }

    pub(super) fn render_new_tab_modal(
        &self,
        theme: &Theme,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let Some(OverlayState::NewTab(modal)) = self.state.overlay() else {
            return deferred(div()).with_priority(MODAL_OVERLAY_PRIORITY);
        };

        let host_online = self
            .state
            .machine(&modal.workspace().machine)
            .is_some_and(MachineReplica::is_online);
        let submitting = modal.is_submitting();
        let can_submit = modal.can_submit(host_online);
        let selected = modal.selected();

        let header = div()
            .w_full()
            .h(LayoutMetric::ControlH.px())
            .flex()
            .flex_row()
            .items_center()
            .justify_between()
            .child(
                styled_text(
                    div(),
                    theme,
                    FontRole::Ui,
                    TypeScale::Lg,
                    TypeWeight::Medium,
                )
                .text_color(theme.color(ColorToken::Ink))
                .child("New tab"),
            )
            .child(IconButton::close("new-tab-close").on_click(cx.listener(
                |this, _event, window, cx| {
                    cx.stop_propagation();
                    this.close_modal_and_restore_focus(window, cx);
                },
            )));

        let mut options_stack = div().w_full().flex().flex_col().gap(Space::Space2.px());

        for (idx, &option) in modal.options().iter().enumerate() {
            let (icon, label) = new_tab_option_visual(option);
            let card_id = SharedString::from(format!("new-tab-option-{idx}"));
            let radio_card = RadioCard::new(card_id, label)
                .icon(icon)
                .full_width(true)
                .selected(selected == option)
                .disabled(submitting || !host_online)
                .on_click(cx.listener(move |this, _event, _window, cx| {
                    cx.stop_propagation();
                    if let Some(OverlayState::NewTab(modal_mut)) = this.state.overlay_mut()
                        && !modal_mut.is_submitting()
                        && modal_mut.select(option)
                    {
                        cx.notify();
                    }
                }));
            options_stack = options_stack.child(radio_card);
        }

        let submit_button = Button::new(
            "new-tab-submit",
            if submitting {
                "Creating tab..."
            } else {
                "Create tab"
            },
        )
        .tone(ButtonTone::Primary)
        .full_width(true)
        .disabled(!can_submit)
        .on_click(cx.listener(|this, _event, window, cx| {
            cx.stop_propagation();
            this.submit_new_tab(window, cx);
        }));

        let card = div()
            .id("new-tab-modal-card")
            .w(LayoutMetric::RadioCardW.px())
            .p(Space::Space4.px())
            .gap(Space::Space4.px())
            .rounded(Radius::Default.px())
            .border(Stroke::Thin.px())
            .border_color(theme.color(ColorToken::Border))
            .bg(theme.color(ColorToken::SurfaceRaised))
            .shadow(theme.elevation(Elevation::Floating))
            .flex()
            .flex_col()
            .on_mouse_down(MouseButton::Left, |_event, _window, cx| {
                cx.stop_propagation();
            })
            .child(header)
            .child(options_stack)
            .child(submit_button);

        let scrim = div()
            .id("new-tab-modal-scrim")
            .absolute()
            .inset_0()
            .occlude()
            .bg(theme.scrim_backdrop())
            .flex()
            .items_center()
            .justify_center()
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(|this, _event, window, cx| {
                    this.close_modal_and_restore_focus(window, cx);
                }),
            )
            .child(card);

        deferred(scrim).with_priority(MODAL_OVERLAY_PRIORITY)
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            bridge::{BridgeUpdate, BridgeUpdateSeq, SequencedBridgeUpdate, ServerHelloMeta},
            config::{MachineConfig, MachineEndpoint},
        },
        atc_protocol::{
            BootId, DaemonEvent, DaemonSnapshot, HarnessKind, HomeSubPath, PROTOCOL_VERSION, SeqNo,
            TabDetails, TabRecord, UtcTimestamp, WorkspaceId, WorkspaceRecord,
        },
        std::time::Instant,
    };

    fn host(name: &str) -> Result<MachineName, ProtocolError> {
        MachineName::try_new(name)
    }

    fn sub(path: &str) -> Result<HomeSubPath, ProtocolError> {
        HomeSubPath::try_new(path)
    }

    fn machine_cfg(
        name: &str,
        endpoint: &str,
    ) -> Result<MachineConfig, Box<dyn core::error::Error>> {
        Ok(MachineConfig {
            name: MachineName::try_new(name)?,
            endpoint: MachineEndpoint::parse(endpoint)?,
        })
    }

    #[test]
    fn format_workspace_path_error_covers_invalid_prefix_rpc_error_not_a_dir_and_valid_states()
    -> Result<(), ProtocolError> {
        let a = host("host-a")?;
        let mut modal = NewWorkspaceModalState::new(Some(&a), &[&a]);

        // Empty input normalizes to `~` and has no error.
        assert!(!modal.has_path_error());
        assert_eq!(format_workspace_path_error(&modal), None);

        // Invalid lexical HomeSubPath prefixes surface concise validation reasons.
        modal.set_path_text("../escape");
        assert!(modal.has_path_error());
        let parent_err = format_workspace_path_error(&modal);
        assert!(
            parent_err.as_deref().is_some_and(|msg| msg.contains("..")),
            "expected parent traversal caption, got {parent_err:?}"
        );

        modal.set_path_text("/abs/path");
        assert!(modal.has_path_error());
        let leading_err = format_workspace_path_error(&modal);
        assert!(
            leading_err.as_deref().is_some_and(|msg| msg.contains('/')),
            "expected leading slash caption, got {leading_err:?}"
        );

        // Valid prefix with RPC match_error surfaces the daemon/transport error string.
        modal.set_path_text("workspace/atc");
        assert!(!modal.has_path_error());
        assert_eq!(format_workspace_path_error(&modal), None);
        let Some((_, seq1, _)) = modal.begin_match_request() else {
            panic!("expected match request 1");
        };
        assert!(modal.apply_match_response(&a, seq1, Err("permission denied".to_owned())));
        assert!(modal.has_path_error());
        assert_eq!(
            format_workspace_path_error(&modal).as_deref(),
            Some("permission denied")
        );

        // ExactPathStatus::NotADirectory surfaces a clear "~/... is not a directory" caption.
        let Some((_, seq2, _)) = modal.begin_match_request() else {
            panic!("expected match request 2");
        };
        assert!(modal.apply_match_response(
            &a,
            seq2,
            Ok(WorkspacePathMatches {
                normalized_sub_path: sub("workspace/atc")?,
                exact_status: ExactPathStatus::NotADirectory,
                matches: Vec::new(),
            }),
        ));
        assert!(modal.has_path_error());
        assert_eq!(
            format_workspace_path_error(&modal).as_deref(),
            Some("~/workspace/atc is not a directory")
        );

        // Valid NewFolder / ExistingDirectory / AlreadyOpened states return None.
        for status in [
            ExactPathStatus::NewFolder,
            ExactPathStatus::ExistingDirectory,
            ExactPathStatus::AlreadyOpened,
        ] {
            let Some((_, seq, _)) = modal.begin_match_request() else {
                panic!("expected match request");
            };
            assert!(modal.apply_match_response(
                &a,
                seq,
                Ok(WorkspacePathMatches {
                    normalized_sub_path: sub("workspace/atc")?,
                    exact_status: status,
                    matches: Vec::new(),
                }),
            ));
            assert!(!modal.has_path_error());
            assert_eq!(format_workspace_path_error(&modal), None);
        }
        Ok(())
    }

    #[test]
    fn resolve_new_workspace_input_state_and_host_trigger_state_follow_priority_rules() {
        // Error takes precedence over dropdown open and focus.
        assert_eq!(
            resolve_new_workspace_input_state(true, NewWorkspaceDropdown::Path, true, true),
            InputFieldState::Error
        );
        assert_eq!(
            resolve_new_workspace_input_state(true, NewWorkspaceDropdown::None, false, false),
            InputFieldState::Error
        );

        // Path dropdown open with suggestions resolves to DropdownOpen.
        assert_eq!(
            resolve_new_workspace_input_state(false, NewWorkspaceDropdown::Path, true, true),
            InputFieldState::DropdownOpen
        );
        assert_eq!(
            resolve_new_workspace_input_state(false, NewWorkspaceDropdown::Path, true, false),
            InputFieldState::DropdownOpen
        );

        // Path dropdown open with zero suggestions falls back to Focused or Default.
        assert_eq!(
            resolve_new_workspace_input_state(false, NewWorkspaceDropdown::Path, false, true),
            InputFieldState::Focused
        );
        assert_eq!(
            resolve_new_workspace_input_state(false, NewWorkspaceDropdown::Path, false, false),
            InputFieldState::Default
        );

        // Host dropdown open does not mark folder input as DropdownOpen.
        assert_eq!(
            resolve_new_workspace_input_state(false, NewWorkspaceDropdown::Host, true, false),
            InputFieldState::Default
        );
        assert_eq!(
            resolve_new_workspace_input_state(false, NewWorkspaceDropdown::None, false, true),
            InputFieldState::Focused
        );

        // Host trigger state disables when zero hosts are online regardless of dropdown enum.
        assert_eq!(
            resolve_host_trigger_state(false, NewWorkspaceDropdown::None),
            SelectTriggerState::Disabled
        );
        assert_eq!(
            resolve_host_trigger_state(false, NewWorkspaceDropdown::Host),
            SelectTriggerState::Disabled
        );
        assert_eq!(
            resolve_host_trigger_state(true, NewWorkspaceDropdown::Host),
            SelectTriggerState::Open
        );
        assert_eq!(
            resolve_host_trigger_state(true, NewWorkspaceDropdown::None),
            SelectTriggerState::Closed
        );
        assert_eq!(
            resolve_host_trigger_state(true, NewWorkspaceDropdown::Path),
            SelectTriggerState::Closed
        );
    }

    #[test]
    fn cycle_new_tab_option_wraps_forward_and_backward_across_one_two_and_three_options() {
        assert_eq!(
            cycle_new_tab_option(&[], NewTabOption::Terminal, true),
            None
        );

        // 1 option wraps onto itself.
        let one = [NewTabOption::Terminal];
        assert_eq!(
            cycle_new_tab_option(&one, NewTabOption::Terminal, true),
            Some(NewTabOption::Terminal)
        );
        assert_eq!(
            cycle_new_tab_option(&one, NewTabOption::Terminal, false),
            Some(NewTabOption::Terminal)
        );

        // 2 options toggle cleanly in both directions.
        let two = [
            NewTabOption::Terminal,
            NewTabOption::Agent(HarnessKind::Agy),
        ];
        assert_eq!(
            cycle_new_tab_option(&two, NewTabOption::Terminal, true),
            Some(NewTabOption::Agent(HarnessKind::Agy))
        );
        assert_eq!(
            cycle_new_tab_option(&two, NewTabOption::Agent(HarnessKind::Agy), true),
            Some(NewTabOption::Terminal)
        );
        assert_eq!(
            cycle_new_tab_option(&two, NewTabOption::Terminal, false),
            Some(NewTabOption::Agent(HarnessKind::Agy))
        );
        assert_eq!(
            cycle_new_tab_option(&two, NewTabOption::Agent(HarnessKind::Agy), false),
            Some(NewTabOption::Terminal)
        );

        // 3 options wrap full cycle forward and backward.
        let three = [
            NewTabOption::Terminal,
            NewTabOption::Agent(HarnessKind::Agy),
            NewTabOption::Agent(HarnessKind::Opencode),
        ];
        assert_eq!(
            cycle_new_tab_option(&three, NewTabOption::Terminal, true),
            Some(NewTabOption::Agent(HarnessKind::Agy))
        );
        assert_eq!(
            cycle_new_tab_option(&three, NewTabOption::Agent(HarnessKind::Agy), true),
            Some(NewTabOption::Agent(HarnessKind::Opencode))
        );
        assert_eq!(
            cycle_new_tab_option(&three, NewTabOption::Agent(HarnessKind::Opencode), true),
            Some(NewTabOption::Terminal)
        );
        assert_eq!(
            cycle_new_tab_option(&three, NewTabOption::Terminal, false),
            Some(NewTabOption::Agent(HarnessKind::Opencode))
        );
        assert_eq!(
            cycle_new_tab_option(&three, NewTabOption::Agent(HarnessKind::Opencode), false),
            Some(NewTabOption::Agent(HarnessKind::Agy))
        );
        assert_eq!(
            cycle_new_tab_option(&three, NewTabOption::Agent(HarnessKind::Agy), false),
            Some(NewTabOption::Terminal)
        );
    }

    #[test]
    fn new_tab_option_visual_maps_icons_and_spec_labels() {
        assert_eq!(
            new_tab_option_visual(NewTabOption::Terminal),
            (IconName::Terminal, "Terminal")
        );
        assert_eq!(
            new_tab_option_visual(NewTabOption::Agent(HarnessKind::Agy)),
            (IconName::Agent, "Antigravity")
        );
        assert_eq!(
            new_tab_option_visual(NewTabOption::Agent(HarnessKind::Opencode)),
            (IconName::Agent, "OpenCode")
        );
    }

    #[test]
    fn pending_selection_reconciles_deferred_events_manual_override_and_offline_machines()
    -> Result<(), Box<dyn core::error::Error>> {
        let host_a = host("host-a")?;
        let mut app = AppState::from_machines(&[machine_cfg("host-a", "unix:///tmp/a.sock")?]);
        let t0 = Instant::now();
        let stamp = UtcTimestamp::from_unix_millis(1_798_600_000_000)?;
        let ws1 = WorkspaceId::from_bytes([1; 16]);
        let ws2 = WorkspaceId::from_bytes([2; 16]);
        let tab1 = TabId::from_bytes([11; 16]);
        let tab2 = TabId::from_bytes([12; 16]);

        // Bring host-a online with ws1.
        let _ = app.apply_bridge_update(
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
                    snapshot: DaemonSnapshot {
                        configured_harnesses: Vec::new(),
                        workspaces: vec![WorkspaceRecord {
                            workspace_id: ws1,
                            sub_path: sub("ws1")?,
                            git_summary: None,
                            created_at_utc: stamp.clone(),
                            updated_at_utc: stamp.clone(),
                        }],
                        tabs: Vec::new(),
                    },
                    reboot_detected: false,
                },
            },
            t0,
        );
        let ws1_key = WorkspaceKey {
            machine: host_a.clone(),
            workspace_id: ws1,
        };
        let ws2_key = WorkspaceKey {
            machine: host_a.clone(),
            workspace_id: ws2,
        };
        assert_eq!(app.selected_workspace(), Some(&ws1_key));

        // 1. Deferred workspace selection applies once WorkspaceUpserted arrives.
        let mut pending = PendingSelection::default();
        pending.set_workspace(ws2_key.clone());
        assert!(!pending.try_apply(&mut app));
        assert_eq!(pending, PendingSelection::Workspace(ws2_key.clone()));

        let effects = app.apply_bridge_update(
            &SequencedBridgeUpdate {
                seq: BridgeUpdateSeq::new(2),
                update: BridgeUpdate::DaemonEventApplied {
                    machine: host_a.clone(),
                    seq: SeqNo::new(2),
                    event: DaemonEvent::WorkspaceUpserted {
                        workspace: WorkspaceRecord {
                            workspace_id: ws2,
                            sub_path: sub("ws2")?,
                            git_summary: None,
                            created_at_utc: stamp.clone(),
                            updated_at_utc: stamp.clone(),
                        },
                    },
                },
            },
            t0,
        );
        assert!(pending.reconcile_after_effects(&mut app, &effects));
        assert_eq!(pending, PendingSelection::None);
        assert_eq!(app.selected_workspace(), Some(&ws2_key));

        // 2. Manual user override clears pending tab selection so late events do not hijack focus.
        pending.set_tab(ws2_key.clone(), tab1);
        pending.clear();
        assert_eq!(pending, PendingSelection::None);

        let effects_tab1 = app.apply_bridge_update(
            &SequencedBridgeUpdate {
                seq: BridgeUpdateSeq::new(3),
                update: BridgeUpdate::DaemonEventApplied {
                    machine: host_a.clone(),
                    seq: SeqNo::new(3),
                    event: DaemonEvent::TabUpserted {
                        tab: TabRecord {
                            tab_id: tab1,
                            workspace_id: ws2,
                            title: "Terminal".to_owned(),
                            details: TabDetails::Terminal,
                            created_at_utc: stamp.clone(),
                            updated_at_utc: stamp.clone(),
                        },
                    },
                },
            },
            t0,
        );
        assert!(!pending.reconcile_after_effects(&mut app, &effects_tab1));

        // 3. Deferred tab selection applies when TabUpserted arrives.
        pending.set_tab(ws2_key.clone(), tab2);
        let effects_tab2 = app.apply_bridge_update(
            &SequencedBridgeUpdate {
                seq: BridgeUpdateSeq::new(4),
                update: BridgeUpdate::DaemonEventApplied {
                    machine: host_a.clone(),
                    seq: SeqNo::new(4),
                    event: DaemonEvent::TabUpserted {
                        tab: TabRecord {
                            tab_id: tab2,
                            workspace_id: ws2,
                            title: "Terminal".to_owned(),
                            details: TabDetails::Terminal,
                            created_at_utc: stamp.clone(),
                            updated_at_utc: stamp,
                        },
                    },
                },
            },
            t0,
        );
        assert!(pending.reconcile_after_effects(&mut app, &effects_tab2));
        assert_eq!(pending, PendingSelection::None);
        assert_eq!(app.active_tab_id(&ws2_key), Some(tab2));

        // 4. Target machine going offline clears pending selection.
        pending.set_workspace(ws1_key);
        let offline_effects = app.apply_bridge_update(
            &SequencedBridgeUpdate {
                seq: BridgeUpdateSeq::new(5),
                update: BridgeUpdate::WentOffline {
                    machine: host_a,
                    attempt: 1,
                    next_retry_at: t0 + Duration::from_secs(1),
                    reason: "eof".to_owned(),
                },
            },
            t0,
        );
        assert!(!pending.reconcile_after_effects(&mut app, &offline_effects));
        assert_eq!(pending, PendingSelection::None);
        Ok(())
    }

    #[test]
    fn purge_terminal_generations_cleans_removed_tabs_workspaces_offline_and_reconnected_machines()
    -> Result<(), Box<dyn core::error::Error>> {
        let host_a = host("host-a")?;
        let host_b = host("host-b")?;
        let mut app = AppState::from_machines(&[
            machine_cfg("host-a", "unix:///tmp/a.sock")?,
            machine_cfg("host-b", "tcp://100.64.0.2:7640")?,
        ]);
        let t0 = Instant::now();
        let stamp = UtcTimestamp::from_unix_millis(1_798_600_000_000)?;
        let ws_a1 = WorkspaceId::from_bytes([1; 16]);
        let ws_a2 = WorkspaceId::from_bytes([2; 16]);
        let tab_a1 = TabId::from_bytes([11; 16]);
        let tab_a2 = TabId::from_bytes([12; 16]);
        let tab_a2_pending = TabId::from_bytes([13; 16]);
        let tab_b1 = TabId::from_bytes([21; 16]);

        let _ = app.apply_bridge_update(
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
                    snapshot: DaemonSnapshot {
                        configured_harnesses: Vec::new(),
                        workspaces: vec![
                            WorkspaceRecord {
                                workspace_id: ws_a1,
                                sub_path: sub("ws-a1")?,
                                git_summary: None,
                                created_at_utc: stamp.clone(),
                                updated_at_utc: stamp.clone(),
                            },
                            WorkspaceRecord {
                                workspace_id: ws_a2,
                                sub_path: sub("ws-a2")?,
                                git_summary: None,
                                created_at_utc: stamp.clone(),
                                updated_at_utc: stamp.clone(),
                            },
                        ],
                        tabs: vec![TabRecord {
                            tab_id: tab_a2,
                            workspace_id: ws_a2,
                            title: "Terminal".to_owned(),
                            details: TabDetails::Terminal,
                            created_at_utc: stamp.clone(),
                            updated_at_utc: stamp.clone(),
                        }],
                    },
                    reboot_detected: false,
                },
            },
            t0,
        );

        let key_a1 = TabKey {
            machine: host_a.clone(),
            tab_id: tab_a1,
        };
        let key_a2 = TabKey {
            machine: host_a.clone(),
            tab_id: tab_a2,
        };
        let key_a2_pending = TabKey {
            machine: host_a.clone(),
            tab_id: tab_a2_pending,
        };
        let key_b1 = TabKey {
            machine: host_b.clone(),
            tab_id: tab_b1,
        };

        let mut gens: BTreeMap<TabKey, u64> = BTreeMap::from([
            (key_a1.clone(), 1),
            (key_a2.clone(), 2),
            (key_a2_pending.clone(), 3),
            (key_b1.clone(), 4),
        ]);
        let pending = PendingSelection::Tab {
            workspace: WorkspaceKey {
                machine: host_a.clone(),
                workspace_id: ws_a2,
            },
            tab_id: tab_a2_pending,
        };

        // 1. Removed workspace purges stale tab_a1 (absent from snapshot), retains live tab_a2,
        //    retains pending tab_a2_pending on unaffected ws_a2, and leaves host-b untouched.
        let effects_ws_removed = AppUpdateEffects {
            removed_workspaces: vec![WorkspaceKey {
                machine: host_a.clone(),
                workspace_id: ws_a1,
            }],
            ..AppUpdateEffects::default()
        };
        purge_terminal_generations(&mut gens, &app, &effects_ws_removed, &pending);
        assert!(!gens.contains_key(&key_a1));
        assert_eq!(gens.get(&key_a2), Some(&2));
        assert_eq!(gens.get(&key_a2_pending), Some(&3));
        assert_eq!(gens.get(&key_b1), Some(&4));

        // 2. Removed tab purges strictly that tab.
        let effects_tab_removed = AppUpdateEffects {
            removed_tabs: vec![key_a2.clone()],
            ..AppUpdateEffects::default()
        };
        purge_terminal_generations(&mut gens, &app, &effects_tab_removed, &pending);
        assert!(!gens.contains_key(&key_a2));
        assert_eq!(gens.get(&key_a2_pending), Some(&3));
        assert_eq!(gens.get(&key_b1), Some(&4));

        // 3. Reconnected machine purges all remaining entries for host-a while keeping host-b.
        let effects_reconnected = AppUpdateEffects {
            reconnected_machines: vec![host_a],
            ..AppUpdateEffects::default()
        };
        purge_terminal_generations(&mut gens, &app, &effects_reconnected, &pending);
        assert!(!gens.contains_key(&key_a2_pending));
        assert_eq!(gens.get(&key_b1), Some(&4));

        // 4. Offline machine purges host-b.
        let effects_offline = AppUpdateEffects {
            offline_machines: vec![host_b],
            ..AppUpdateEffects::default()
        };
        purge_terminal_generations(&mut gens, &app, &effects_offline, &PendingSelection::None);
        assert!(gens.is_empty());
        Ok(())
    }

    #[test]
    fn machine_session_epoch_guard_rejects_stale_terminal_generations_across_reconnects()
    -> Result<(), ProtocolError> {
        let host_a = host("host-a")?;
        let host_b = host("host-b")?;
        let mut epochs = BTreeMap::new();

        let captured_a = epochs.get(&host_a).copied().unwrap_or(0);
        assert!(should_record_terminal_generation(
            captured_a, captured_a, true
        ));
        assert!(!should_record_terminal_generation(
            captured_a, captured_a, false
        ));

        // Unrelated machine reconnecting does not invalidate host_a's captured epoch.
        advance_machine_session_epochs(&mut epochs, &AppUpdateEffects {
            reconnected_machines: vec![host_b],
            ..AppUpdateEffects::default()
        });
        assert!(should_record_terminal_generation(
            epochs.get(&host_a).copied().unwrap_or(0),
            captured_a,
            true
        ));

        // host_a going offline and reconnecting advances its epoch so a late CreateTerminalTab
        // reply from the prior connection is rejected even after host_a is online again.
        advance_machine_session_epochs(&mut epochs, &AppUpdateEffects {
            offline_machines: vec![host_a.clone()],
            ..AppUpdateEffects::default()
        });
        let after_offline = epochs.get(&host_a).copied().unwrap_or(0);
        assert_ne!(after_offline, captured_a);
        assert!(!should_record_terminal_generation(
            after_offline,
            captured_a,
            false
        ));

        advance_machine_session_epochs(&mut epochs, &AppUpdateEffects {
            reconnected_machines: vec![host_a.clone()],
            ..AppUpdateEffects::default()
        });
        let after_reconnect = epochs.get(&host_a).copied().unwrap_or(0);
        assert_ne!(after_reconnect, captured_a);
        assert_ne!(after_reconnect, after_offline);
        assert!(!should_record_terminal_generation(
            after_reconnect,
            captured_a,
            true
        ));
        // New RPCs started after reconnect capture the fresh epoch and are accepted.
        assert!(should_record_terminal_generation(
            after_reconnect,
            after_reconnect,
            true
        ));
        Ok(())
    }

    #[test]
    fn host_dropdown_key_classification_prevents_accidental_submit_or_path_switch() {
        assert_eq!(
            classify_host_dropdown_key("enter"),
            HostDropdownKeyOutcome::CloseHostDropdown
        );
        assert_eq!(
            classify_host_dropdown_key("tab"),
            HostDropdownKeyOutcome::CloseHostDropdown
        );
        assert_eq!(
            classify_host_dropdown_key("up"),
            HostDropdownKeyOutcome::ConsumeNoOp
        );
        assert_eq!(
            classify_host_dropdown_key("down"),
            HostDropdownKeyOutcome::ConsumeNoOp
        );
        assert_eq!(
            classify_host_dropdown_key("a"),
            HostDropdownKeyOutcome::PassThroughToInput
        );
        assert_eq!(
            classify_host_dropdown_key("backspace"),
            HostDropdownKeyOutcome::PassThroughToInput
        );
    }

    #[test]
    fn apply_match_response_if_current_rejects_stale_overlay_generation_even_with_matching_seq()
    -> Result<(), ProtocolError> {
        let a = host("host-a")?;
        // Simulate a newly opened New Workspace modal whose sequence counter restarted at 1
        // (matching the seq=1 carried by an in-flight response from a previously closed dialog).
        let mut new_modal = NewWorkspaceModalState::new(Some(&a), &[&a]);
        let Some((req_host, seq, _)) = new_modal.begin_match_request() else {
            panic!("expected match request");
        };
        assert_eq!(seq, 1);

        let stale_payload = WorkspacePathMatches {
            normalized_sub_path: sub("stale/path")?,
            exact_status: ExactPathStatus::NewFolder,
            matches: Vec::new(),
        };
        assert!(!apply_match_response_if_current(
            &mut new_modal,
            2,
            1,
            &req_host,
            seq,
            Ok(stale_payload),
        ));
        assert_eq!(new_modal.latest_matches(), None);
        assert_eq!(new_modal.match_error(), None);

        // Stale error from a closed dialog must also be ignored.
        assert!(!apply_match_response_if_current(
            &mut new_modal,
            2,
            1,
            &req_host,
            seq,
            Err("stale error".to_owned()),
        ));
        assert_eq!(new_modal.match_error(), None);

        // Matching overlay generation and (host, seq) applies cleanly.
        let fresh_payload = WorkspacePathMatches {
            normalized_sub_path: sub("fresh/path")?,
            exact_status: ExactPathStatus::ExistingDirectory,
            matches: Vec::new(),
        };
        assert!(apply_match_response_if_current(
            &mut new_modal,
            2,
            2,
            &req_host,
            seq,
            Ok(fresh_payload.clone()),
        ));
        assert_eq!(new_modal.latest_matches(), Some(&fresh_payload));
        Ok(())
    }

    #[test]
    fn should_fetch_workspace_paths_retries_transient_errors_and_respects_loaded_invalid_and_submitting_states()
    -> Result<(), ProtocolError> {
        let a = host("host-a")?;
        let mut modal = NewWorkspaceModalState::new(Some(&a), &[&a]);

        // Fresh modal with valid empty path (`~`) should fetch immediately.
        assert!(should_fetch_workspace_paths(&modal));

        // Transient completion error must remain retryable on click or arrow navigation.
        let Some((_, seq1, _)) = modal.begin_match_request() else {
            panic!("expected match request 1");
        };
        assert!(modal.apply_match_response(&a, seq1, Err("rpc timeout".to_owned())));
        assert!(should_fetch_workspace_paths(&modal));

        // Successful completion suppresses redundant refetch until edited or host switched.
        let Some((_, seq2, _)) = modal.begin_match_request() else {
            panic!("expected match request 2");
        };
        assert!(modal.apply_match_response(
            &a,
            seq2,
            Ok(WorkspacePathMatches {
                normalized_sub_path: sub("")?,
                exact_status: ExactPathStatus::ExistingDirectory,
                matches: Vec::new(),
            }),
        ));
        assert!(!should_fetch_workspace_paths(&modal));

        // Invalid lexical HomeSubPath does not trigger an unnecessary RPC.
        modal.set_path_text("../escape");
        assert!(!should_fetch_workspace_paths(&modal));
        modal.set_path_text("/absolute");
        assert!(!should_fetch_workspace_paths(&modal));

        // Valid edit resets matches and becomes fetchable again, until submission locks the modal.
        modal.set_path_text("workspace/atc");
        assert!(should_fetch_workspace_paths(&modal));
        assert!(modal.begin_submit(&[&a]).is_some());
        assert!(!should_fetch_workspace_paths(&modal));
        Ok(())
    }
}
