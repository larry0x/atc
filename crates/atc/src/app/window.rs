//! GPUI main desktop window shell (`AtcWindow`) wiring [`AppState`] to the multi-machine
//! [`BridgeHandle`], left-hand `Spaces`/`Agents` sidebar, split/merged session tab strip,
//! structural Phase 7 Code & Diff placeholders, workspace context menu, and single-slot passive
//! notification banner.

mod agent;
mod modals;
mod terminal;

use {
    crate::{
        agent::AgentTabStore,
        app::{AppState, AppUpdateEffects, OverlayState, TabKey, WorkspaceKey},
        bridge::{BridgeCallError, BridgeChannels, BridgeHandle, BridgeUpdate},
        components::{
            AgentRow, Banner, BannerKind, ColorToken, ComposerHitMap, DROPDOWN_OVERLAY_PRIORITY,
            DirectoryMode, FontRole, IconButton, LayoutMetric, ModeToggler, SidebarTopBar,
            SortButton, Space, SplitMode, Stroke, Tab, TabKind, TabStripOverflowFade, Theme,
            TypeScale, TypeWeight, WorkspaceCloseState, WorkspaceContextMenu, WorkspaceRow,
            WorkspaceRowState, clamp_popover_origin, client_window_resize_handles,
            handle_titlebar_mouse_down,
        },
        config::MachineConfig,
        terminal::{
            OutputIngestOutcome, TerminalInputQueue, TerminalMouseButton,
            TerminalScrollAccumulator, TerminalSessionStore, TerminalViewportMetrics,
        },
    },
    atc_protocol::{
        ActivityStatus, DaemonEvent, MachineName, RequestOp, TabDetails, TabRecord,
        WorkspaceGitSummary,
    },
    gpui::{
        Context, FocusHandle, InteractiveElement, IntoElement, KeyDownEvent, MouseButton,
        MouseDownEvent, ParentElement, Render, ScrollHandle, SharedString,
        StatefulInteractiveElement, Styled, Task, Window, WindowControlArea, deferred, div,
    },
    std::{
        cell::{Cell, RefCell},
        collections::BTreeMap,
        rc::Rc,
        time::Instant,
    },
};
pub use {
    agent::{
        AgentTextSelection, BlockHitTarget, OrderedBlockSelection, RenderedTextBlock,
        TextBlockRect, TextBlockSpan, build_plain_text_runs, build_styled_runs_from_markdown_spans,
        compute_block_highlight_ranges, extract_selected_blocks_text, extract_selected_slice,
        format_fresh_agent_placeholder, format_thought_preview, hit_test_blocks_for_point,
        is_agent_copy_shortcut, resolve_empty_timeline_placeholder,
        resolve_ordered_block_selection, resolve_sticky_bottom_after_scroll,
    },
    modals::{
        DEFAULT_TERMINAL_COLS, DEFAULT_TERMINAL_ROWS, HostDropdownKeyOutcome, PendingSelection,
        advance_machine_session_epochs, apply_match_response_if_current,
        classify_host_dropdown_key, cycle_new_tab_option, format_workspace_path_error,
        new_tab_option_visual, resolve_host_trigger_state, resolve_new_workspace_input_state,
        should_fetch_workspace_paths, should_record_terminal_generation,
    },
    terminal::{
        MacOsTerminalShortcut, classify_macos_bypass_shortcut, encode_alt_screen_scroll_bytes,
        terminal_selection_kind_for_click_count,
    },
};

/// Maximum consecutive inline snapshot-resync attempts for a single lag/mismatch trigger.
const MAX_INLINE_RESYNC_ATTEMPTS: usize = 3;

/// GPUI deferred overlay priority for modal dialogs over the backdrop scrim.
const MODAL_OVERLAY_PRIORITY: usize = 1;

/// GPUI deferred overlay priority for the floating passive notification [`Banner`].
const BANNER_OVERLAY_PRIORITY: usize = 3;

/// Resolves the Git branch subtitle rendered on [`WorkspaceRow`].
///
/// - Returns `None` when the workspace is not inside a Git working tree (`git_summary == None`) so
///   `WorkspaceRow` omits the branch row and collapses to its `34px` compact height.
/// - Returns `Some(branch)` when `head_branch` is present and non-empty, or `Some("HEAD")` for a
///   detached `HEAD` / unborn repository inside a Git working tree.
pub fn resolve_workspace_branch_label(git_summary: Option<&WorkspaceGitSummary>) -> Option<&str> {
    let summary = git_summary?;
    let branch = summary
        .head_branch
        .as_deref()
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .unwrap_or("HEAD");
    Some(branch)
}

/// Coerces the requested [`DirectoryMode`] to [`DirectoryMode::Code`] when the selected workspace
/// is not a Git repository per Section `5.4.4` of `docs/spec.md`.
pub const fn effective_directory_mode(
    requested: DirectoryMode,
    is_git_repo: bool,
) -> DirectoryMode {
    if is_git_repo {
        requested
    } else {
        DirectoryMode::Code
    }
}

/// Maps a persisted session [`TabRecord`] to its corresponding close RPC [`RequestOp`].
pub const fn close_tab_request_op(tab: &TabRecord) -> RequestOp {
    match &tab.details {
        TabDetails::Terminal => RequestOp::CloseTerminalTab { tab_id: tab.tab_id },
        TabDetails::Agent(_) => RequestOp::CloseAgentTab { tab_id: tab.tab_id },
    }
}

/// Maps a persisted session [`TabRecord`] to its visual [`TabKind`].
pub const fn tab_kind_for_record(tab: &TabRecord) -> TabKind {
    match &tab.details {
        TabDetails::Terminal => TabKind::Terminal,
        TabDetails::Agent(_) => TabKind::Agent,
    }
}

/// Returns the spec-defined empty-state copy when a selected workspace has zero open tabs.
pub const fn empty_tab_strip_message(split_mode: SplitMode) -> &'static str {
    match split_mode {
        SplitMode::Split => "No open tabs",
        SplitMode::Merged => "No open tabs or files",
    }
}

/// Formats an asynchronous RPC failure into a concise passive [`BannerKind::Error`] message.
pub fn format_rpc_error_banner(action: &str, err: &BridgeCallError) -> String {
    match err {
        BridgeCallError::Rpc(rpc_err) => format!("Failed to {action}: {}", rpc_err.message),
        other => format!("Failed to {action}: {other}"),
    }
}

/// Applies ATC's sealed typography role, scale, and weight to a GPUI [`Styled`] container.
pub(super) fn styled_text<E: Styled>(
    element: E,
    theme: &Theme,
    role: FontRole,
    scale: TypeScale,
    weight: TypeWeight,
) -> E {
    element
        .font_family(theme.typography().family(role))
        .text_size(scale.font_size())
        .line_height(scale.line_height())
        .font_weight(weight.font_weight())
}

/// Active session tab kind used to coordinate deferred focus handoffs across asynchronous state
/// updates.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ActiveSessionTab {
    Terminal(TabKey),
    Agent(TabKey),
}

/// Deferred focus target applied on the next render frame when an asynchronous bridge update
/// changes the active tab without direct `&mut Window` access.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PendingWindowFocus {
    Terminal,
    AgentComposer,
    Root,
}

/// Determines whether an asynchronous state update that changed the active session tab should
/// schedule a deferred focus handoff to the terminal surface, the Agent chat composer, or back
/// to the window root.
pub fn resolve_focus_transition_after_state_update(
    prev_active: Option<&ActiveSessionTab>,
    next_active: Option<&ActiveSessionTab>,
    has_overlay: bool,
) -> Option<PendingWindowFocus> {
    if has_overlay || prev_active == next_active {
        return None;
    }
    Some(match next_active {
        Some(ActiveSessionTab::Terminal(_)) => PendingWindowFocus::Terminal,
        Some(ActiveSessionTab::Agent(_)) => PendingWindowFocus::AgentComposer,
        None => PendingWindowFocus::Root,
    })
}

/// Root GPUI desktop window entity for `atc`.
pub struct AtcWindow {
    state: AppState,
    bridge: BridgeHandle,
    focus_handle: FocusHandle,
    path_input_focus: FocusHandle,
    terminal_focus: FocusHandle,
    composer_focus: FocusHandle,
    path_list_scroll: ScrollHandle,
    agent_timeline_scroll: ScrollHandle,
    directory_mode: DirectoryMode,
    overlay_generation: u64,
    match_debounce_task: Option<Task<()>>,
    suppress_next_scrim_mouse_down: bool,
    pending_selection: PendingSelection,
    pending_focus: Option<PendingWindowFocus>,
    machine_session_epochs: BTreeMap<MachineName, u64>,
    in_flight_terminal_creates: BTreeMap<WorkspaceKey, usize>,
    terminals: TerminalSessionStore,
    terminal_metrics: Rc<Cell<Option<TerminalViewportMetrics>>>,
    terminal_selecting: Option<TabKey>,
    terminal_reported_buttons: Vec<(TabKey, TerminalMouseButton)>,
    terminal_scroll: TerminalScrollAccumulator,
    pending_terminal_inputs: BTreeMap<TabKey, TerminalInputQueue>,
    terminal_input_tasks: BTreeMap<TabKey, Task<()>>,
    agents: AgentTabStore,
    last_active_agent_tab: Option<TabKey>,
    agent_text_blocks: Rc<RefCell<Vec<RenderedTextBlock>>>,
    agent_selection: Option<AgentTextSelection>,
    agent_selecting: bool,
    composer_hit_map: ComposerHitMap,
    composer_selecting: Option<TabKey>,
    _bridge_updates_task: Task<()>,
    _terminal_output_task: Task<()>,
}

impl AtcWindow {
    /// Constructs [`AtcWindow`] from configured `machines` and a spawned bridge pair, starting
    /// event-driven GPUI tasks to consume [`BridgeChannels::updates`] and live `0x02`
    /// [`BridgeChannels::terminal_output`] streams.
    pub fn new(
        machines: &[MachineConfig],
        bridge: BridgeHandle,
        channels: BridgeChannels,
        cx: &mut Context<Self>,
    ) -> Self {
        let state = AppState::from_machines(machines);
        let focus_handle = cx.focus_handle();
        let path_input_focus = cx.focus_handle();
        let terminal_focus = cx.focus_handle();
        let composer_focus = cx.focus_handle();

        let bridge_for_updates = bridge.clone();
        let bridge_updates_task = cx.spawn(async move |this, cx| {
            let mut updates_rx = channels.updates;
            while let Some(envelope) = updates_rx.recv().await {
                let needs_resync = match this.update(cx, |window_state, cx| {
                    let had_overlay = window_state.state.overlay().is_some();
                    let prev_modal_host = window_state.new_workspace_modal_host();
                    let prev_active_session = window_state.active_session_tab();
                    let is_fresh_envelope = envelope.seq > window_state.state.applied_update_seq();
                    let effects = window_state
                        .state
                        .apply_bridge_update(&envelope, Instant::now());
                    if is_fresh_envelope {
                        match &envelope.update {
                            BridgeUpdate::SnapshotResynced { machine, .. } => {
                                window_state.agents.invalidate_machine(machine);
                            },
                            BridgeUpdate::DaemonEventApplied {
                                machine,
                                seq,
                                event: DaemonEvent::AgentUpdated { tab_id, update, .. },
                            } if !effects.needs_snapshot_resync => {
                                let tab_key = TabKey {
                                    machine: machine.clone(),
                                    tab_id: *tab_id,
                                };
                                window_state.handle_agent_updated_event(&tab_key, *seq, update);
                            },
                            _ => {},
                        }
                    }
                    window_state.handle_state_effects(
                        had_overlay,
                        prev_modal_host,
                        prev_active_session,
                        &effects,
                        cx,
                    );
                    cx.notify();
                    effects.needs_snapshot_resync
                }) {
                    Ok(flag) => flag,
                    Err(_) => break,
                };

                if needs_resync {
                    for attempt in 0..MAX_INLINE_RESYNC_ATTEMPTS {
                        match bridge_for_updates.snapshot_view().await {
                            Ok(view) => {
                                match this.update(cx, |window_state, cx| {
                                    let had_overlay = window_state.state.overlay().is_some();
                                    let prev_modal_host = window_state.new_workspace_modal_host();
                                    let prev_active_session = window_state.active_session_tab();
                                    let effects = window_state.state.apply_view_snapshot(&view);
                                    window_state.handle_state_effects(
                                        had_overlay,
                                        prev_modal_host,
                                        prev_active_session,
                                        &effects,
                                        cx,
                                    );
                                    cx.notify();
                                    effects.needs_snapshot_resync
                                }) {
                                    Ok(false) => break,
                                    Ok(true) => {
                                        if attempt + 1 == MAX_INLINE_RESYNC_ATTEMPTS {
                                            tracing::warn!(
                                                "bridge snapshot resync remained stale after {MAX_INLINE_RESYNC_ATTEMPTS} attempts"
                                            );
                                        }
                                    },
                                    Err(_) => return,
                                }
                            },
                            Err(err) => {
                                tracing::warn!("bridge snapshot resync failed: {err}");
                                if this
                                    .update(cx, |window_state, cx| {
                                        let msg = format_rpc_error_banner("resync daemon state", &err);
                                        window_state.push_banner(BannerKind::Error, &msg, cx);
                                    })
                                    .is_err()
                                {
                                    return;
                                }
                                break;
                            },
                        }
                    }
                }
            }
        });

        let bridge_for_terminal = bridge.clone();
        let terminal_output_task = cx.spawn(async move |this, cx| {
            let mut terminal_rx = channels.terminal_output;
            while let Some(chunk) = terminal_rx.recv().await {
                let machine = chunk.machine.clone();
                let tab_id = chunk.tab_id;
                let tab_key = TabKey {
                    machine: machine.clone(),
                    tab_id,
                };
                let ack_target = match this.update(cx, |window_state, cx| {
                    let theme = cx.try_global::<Theme>().cloned().unwrap_or_default();
                    let outcome = window_state
                        .terminals
                        .ingest_output_chunk(chunk, theme.terminal());
                    if let OutputIngestOutcome::Fed {
                        pty_write,
                        consumed_offset,
                        generation,
                    } = outcome
                    {
                        if !pty_write.is_empty() {
                            window_state.send_terminal_pty_bytes(&tab_key, pty_write, cx);
                        }
                        cx.notify();
                        Some((consumed_offset, generation))
                    } else {
                        None
                    }
                }) {
                    Ok(target) => target,
                    Err(_) => break,
                };

                if let Some((consumed_offset, generation)) = ack_target
                    && let Err(err) = bridge_for_terminal
                        .record_terminal_consumed(
                            &machine,
                            tab_id,
                            generation,
                            consumed_offset,
                            false,
                        )
                        .await
                {
                    match err {
                        BridgeCallError::StaleTerminalAttachment { .. } => {},
                        other => {
                            tracing::debug!(
                                machine = %machine,
                                tab_id = %tab_id,
                                error = %other,
                                "failed to record terminal consumed offset"
                            );
                        },
                    }
                }
            }
        });

        Self {
            state,
            bridge,
            focus_handle,
            path_input_focus,
            terminal_focus,
            composer_focus,
            path_list_scroll: ScrollHandle::new(),
            agent_timeline_scroll: ScrollHandle::new(),
            directory_mode: DirectoryMode::Code,
            overlay_generation: 0,
            match_debounce_task: None,
            suppress_next_scrim_mouse_down: false,
            pending_selection: PendingSelection::None,
            pending_focus: None,
            machine_session_epochs: BTreeMap::new(),
            in_flight_terminal_creates: BTreeMap::new(),
            terminals: TerminalSessionStore::new(),
            terminal_metrics: Rc::new(Cell::new(None)),
            terminal_selecting: None,
            terminal_reported_buttons: Vec::new(),
            terminal_scroll: TerminalScrollAccumulator::new(),
            pending_terminal_inputs: BTreeMap::new(),
            terminal_input_tasks: BTreeMap::new(),
            agents: AgentTabStore::new(),
            last_active_agent_tab: None,
            agent_text_blocks: Rc::new(RefCell::new(Vec::new())),
            agent_selection: None,
            agent_selecting: false,
            composer_hit_map: ComposerHitMap::new(),
            composer_selecting: None,
            _bridge_updates_task: bridge_updates_task,
            _terminal_output_task: terminal_output_task,
        }
    }

    pub(super) fn bump_overlay_generation(&mut self) {
        self.overlay_generation = self.overlay_generation.wrapping_add(1);
    }

    pub(super) fn machine_session_epoch(&self, machine: &MachineName) -> u64 {
        self.machine_session_epochs
            .get(machine)
            .copied()
            .unwrap_or(0)
    }

    fn new_workspace_modal_host(&self) -> Option<MachineName> {
        match self.state.overlay() {
            Some(OverlayState::NewWorkspace(modal)) => modal.selected_host().cloned(),
            _ => None,
        }
    }

    fn handle_state_effects(
        &mut self,
        had_overlay: bool,
        prev_modal_host: Option<MachineName>,
        prev_active_session: Option<ActiveSessionTab>,
        effects: &AppUpdateEffects,
        cx: &mut Context<Self>,
    ) {
        advance_machine_session_epochs(&mut self.machine_session_epochs, effects);
        self.terminals.reconcile_effects(effects, &self.state);
        self.agents.reconcile_effects(effects, &self.state);
        self.purge_terminal_inputs(effects);
        let _ = self
            .pending_selection
            .reconcile_after_effects(&mut self.state, effects);

        let prev_active_terminal = match &prev_active_session {
            Some(ActiveSessionTab::Terminal(key)) => Some(key.clone()),
            _ => None,
        };
        let next_active_session = self.active_session_tab();
        let next_active_terminal = match &next_active_session {
            Some(ActiveSessionTab::Terminal(key)) => Some(key.clone()),
            _ => None,
        };
        if self.terminal_selecting != next_active_terminal {
            self.terminal_selecting = None;
        }
        if next_active_terminal != prev_active_terminal {
            self.terminal_reported_buttons
                .retain(|(key, _)| Some(key) == next_active_terminal.as_ref());
            self.terminal_scroll.reset();
        }
        self.sync_active_agent_view_state();
        self.ensure_active_terminal_attached(false, cx);
        self.ensure_active_agent_loaded(false, cx);
        if let Some(target) = resolve_focus_transition_after_state_update(
            prev_active_session.as_ref(),
            next_active_session.as_ref(),
            self.state.overlay().is_some(),
        ) {
            self.pending_focus = Some(target);
        }

        let next_modal_host = self.new_workspace_modal_host();
        if next_modal_host.is_some() && next_modal_host != prev_modal_host {
            self.match_debounce_task = None;
            self.dispatch_match_workspace_paths(cx);
        }
        if self.state.overlay().is_none() {
            if had_overlay {
                self.bump_overlay_generation();
            }
            self.match_debounce_task = None;
            self.suppress_next_scrim_mouse_down = false;
        }
    }

    /// Returns the root window [`FocusHandle`].
    pub const fn focus_handle(&self) -> &FocusHandle {
        &self.focus_handle
    }

    fn push_banner(&mut self, kind: BannerKind, text: &str, cx: &mut Context<Self>) {
        let id = self.state.push_banner(kind, text, Instant::now());
        let delay = kind.auto_dismiss_duration();
        cx.notify();

        cx.spawn(async move |this, cx| {
            cx.background_executor().timer(delay).await;
            if this
                .update(cx, |window_state, cx| {
                    if window_state.state.dismiss_banner_if_id(id) {
                        cx.notify();
                    }
                })
                .is_err()
            {
                // Window closed before passive banner timer elapsed.
            }
        })
        .detach();
    }

    fn request_close_tab(&mut self, machine: MachineName, op: RequestOp, cx: &mut Context<Self>) {
        let bridge = self.bridge.clone();
        cx.spawn(async move |this, cx| {
            if let Err(err) = bridge.call(&machine, op).await {
                let msg = format_rpc_error_banner("close tab", &err);
                if this
                    .update(cx, |window_state, cx| {
                        window_state.push_banner(BannerKind::Error, &msg, cx);
                    })
                    .is_err()
                {
                    // Window closed before RPC completed.
                }
            }
        })
        .detach();
    }

    fn request_close_workspace(&mut self, workspace: WorkspaceKey, cx: &mut Context<Self>) {
        self.bump_overlay_generation();
        self.state.close_overlay();
        cx.notify();

        let bridge = self.bridge.clone();
        cx.spawn(async move |this, cx| {
            let op = RequestOp::CloseWorkspace {
                workspace_id: workspace.workspace_id,
            };
            if let Err(err) = bridge.call(&workspace.machine, op).await {
                let msg = format_rpc_error_banner("close workspace", &err);
                if this
                    .update(cx, |window_state, cx| {
                        window_state.push_banner(BannerKind::Error, &msg, cx);
                    })
                    .is_err()
                {
                    // Window closed before RPC completed.
                }
            }
        })
        .detach();
    }

    fn selected_workspace_is_git_repo(&self, key: &WorkspaceKey) -> bool {
        self.state
            .machine(&key.machine)
            .and_then(|replica| replica.snapshot())
            .and_then(|snapshot| {
                snapshot
                    .workspaces
                    .iter()
                    .find(|ws| ws.workspace_id == key.workspace_id)
            })
            .is_some_and(|ws| ws.git_summary.is_some())
    }

    fn render_sidebar(&self, theme: &Theme, cx: &mut Context<Self>) -> impl IntoElement {
        let top_bar = SidebarTopBar::new("sidebar-top-bar", self.state.split_mode())
            .split_toggle_visible(self.state.is_split_toggle_visible())
            .on_toggle_split(cx.listener(|this, _event, _window, cx| {
                this.state.toggle_split_mode();
                cx.notify();
            }));

        // Spaces section header + scrollable flat multi-machine list.
        let spaces_header = div()
            .w_full()
            .px(Space::Space2.px())
            .pt(Space::Space2.px())
            .pb(Space::Space1.px())
            .flex()
            .flex_row()
            .items_center()
            .justify_between()
            .child(
                styled_text(
                    div(),
                    theme,
                    FontRole::Ui,
                    TypeScale::Sm,
                    TypeWeight::Semibold,
                )
                .pl(Space::Space1.px())
                .text_color(theme.color(ColorToken::InkMuted))
                .child("Spaces"),
            )
            .child(
                div()
                    .flex()
                    .flex_row()
                    .items_center()
                    .gap(Space::Space1.px())
                    .child(
                        SortButton::for_workspaces("spaces-sort", self.state.spaces_sort())
                            .on_click(cx.listener(|this, _event, _window, cx| {
                                this.state.cycle_spaces_sort();
                                cx.notify();
                            })),
                    )
                    .child(
                        IconButton::plus("spaces-new-workspace").on_click(cx.listener(
                            |this, _event, window, cx| {
                                this.open_new_workspace_modal(window, cx);
                            },
                        )),
                    ),
            );

        let mut spaces_list = div()
            .id("spaces-scroll-list")
            .flex_1()
            .w_full()
            .min_h(Space::Zero.px())
            .overflow_y_scroll()
            .px(Space::Space2.px())
            .pb(Space::Space2.px())
            .flex()
            .flex_col()
            .gap(Space::Space1.px());

        for item in self.state.sorted_workspaces() {
            let ws_key = WorkspaceKey {
                machine: item.machine_name.clone(),
                workspace_id: item.workspace.workspace_id,
            };
            let selected = self.state.selected_workspace() == Some(&ws_key);
            let status = self
                .state
                .workspace_activity_status(&ws_key)
                .unwrap_or(ActivityStatus::Idle);
            let title = AppState::workspace_display_title(&item.workspace.sub_path).to_owned();
            let row_id = SharedString::from(format!(
                "ws-row-{}-{}",
                item.machine_name, item.workspace.workspace_id
            ));
            let ws_for_click = ws_key.clone();
            let ws_for_ctx = ws_key;

            let mut row = WorkspaceRow::new(row_id, item.machine_name.as_str().to_owned(), title)
                .full_width(true)
                .status(status)
                .state(if selected {
                    WorkspaceRowState::Selected
                } else {
                    WorkspaceRowState::Default
                })
                .on_click(cx.listener(move |this, _event, window, cx| {
                    this.pending_selection.clear();
                    this.state.select_workspace(ws_for_click.clone());
                    this.on_active_tab_changed(Some(window), false, cx);
                    cx.notify();
                }))
                .on_secondary_click(cx.listener(
                    move |this, event: &MouseDownEvent, _window, cx| {
                        if this.state.open_workspace_context_menu(
                            ws_for_ctx.clone(),
                            f32::from(event.position.x),
                            f32::from(event.position.y),
                        ) {
                            this.bump_overlay_generation();
                            cx.notify();
                        }
                    },
                ));

            if let Some(branch) =
                resolve_workspace_branch_label(item.workspace.git_summary.as_ref())
            {
                let ahead = item
                    .workspace
                    .git_summary
                    .as_ref()
                    .and_then(|summary| summary.ahead_of_default);
                let behind = item
                    .workspace
                    .git_summary
                    .as_ref()
                    .and_then(|summary| summary.behind_default);
                row = row.branch(branch.to_owned()).ahead_behind(ahead, behind);
            }

            spaces_list = spaces_list.child(row);
        }

        for machine_name in self.state.offline_or_connecting_machines() {
            let row_id = SharedString::from(format!("offline-machine-{machine_name}"));
            spaces_list = spaces_list.child(
                WorkspaceRow::new(row_id, machine_name.as_str().to_owned(), "(offline)")
                    .full_width(true)
                    .state(WorkspaceRowState::Offline),
            );
        }

        let spaces_section = div()
            .flex_1()
            .w_full()
            .min_h(Space::Zero.px())
            .overflow_hidden()
            .flex()
            .flex_col()
            .child(spaces_header)
            .child(spaces_list);

        // Agents section header + scrollable flat list across all online workspaces.
        let agents_header = div()
            .w_full()
            .px(Space::Space2.px())
            .pt(Space::Space2.px())
            .pb(Space::Space1.px())
            .flex()
            .flex_row()
            .items_center()
            .justify_between()
            .child(
                styled_text(
                    div(),
                    theme,
                    FontRole::Ui,
                    TypeScale::Sm,
                    TypeWeight::Semibold,
                )
                .pl(Space::Space1.px())
                .text_color(theme.color(ColorToken::InkMuted))
                .child("Agents"),
            )
            .child(
                SortButton::for_agents("agents-sort", self.state.agents_sort()).on_click(
                    cx.listener(|this, _event, _window, cx| {
                        this.state.cycle_agents_sort();
                        cx.notify();
                    }),
                ),
            );

        let mut agents_list = div()
            .id("agents-scroll-list")
            .flex_1()
            .w_full()
            .min_h(Space::Zero.px())
            .overflow_y_scroll()
            .px(Space::Space2.px())
            .pb(Space::Space2.px())
            .flex()
            .flex_col()
            .gap(Space::Space1.px());

        for item in self.state.sorted_agents() {
            let TabDetails::Agent(meta) = &item.tab.details else {
                continue;
            };
            let ws_key = WorkspaceKey {
                machine: item.machine_name.clone(),
                workspace_id: item.tab.workspace_id,
            };
            let selected = self.state.selected_workspace() == Some(&ws_key)
                && self.state.active_tab_id(&ws_key) == Some(item.tab.tab_id);
            let ws_label = AppState::workspace_display_title(item.workspace_sub_path).to_owned();
            let row_id = SharedString::from(format!(
                "agent-row-{}-{}",
                item.machine_name, item.tab.tab_id
            ));
            let machine_for_click = item.machine_name.clone();
            let tab_id = item.tab.tab_id;

            agents_list = agents_list.child(
                AgentRow::new(row_id, ws_label, item.tab.title.clone(), meta.harness)
                    .full_width(true)
                    .status(meta.status)
                    .selected(selected)
                    .on_click(cx.listener(move |this, _event, window, cx| {
                        this.pending_selection.clear();
                        this.state.focus_agent(&machine_for_click, tab_id);
                        this.on_active_tab_changed(Some(window), false, cx);
                        cx.notify();
                    })),
            );
        }

        let agents_section = div()
            .w_full()
            .h(LayoutMetric::AgentsSectionH.px())
            .flex_shrink_0()
            .border_t(Stroke::Thin.px())
            .border_color(theme.color(ColorToken::Border))
            .overflow_hidden()
            .flex()
            .flex_col()
            .child(agents_header)
            .child(agents_list);

        div()
            .w(LayoutMetric::SidebarW.px())
            .h_full()
            .flex_shrink_0()
            .bg(theme.color(ColorToken::Chrome))
            .border_r(Stroke::Thin.px())
            .border_color(theme.color(ColorToken::Border))
            .flex()
            .flex_col()
            .child(top_bar)
            .child(spaces_section)
            .child(agents_section)
    }

    fn render_tab_strip(
        &self,
        theme: &Theme,
        selected_ws: &WorkspaceKey,
        cx: &mut Context<Self>,
    ) -> impl IntoElement + use<> {
        let tabs = self.state.workspace_tabs(selected_ws);
        let active_tab_id = self.state.active_tab_id(selected_ws);
        let has_tabs = !tabs.is_empty();

        let mut scroll_row = div()
            .id("tab-strip-scroll")
            .w_full()
            .h_full()
            .overflow_x_scroll()
            .pr(LayoutMetric::TabStripFadeW.px())
            .flex()
            .flex_row()
            .items_center()
            .gap(Space::Space1.px());

        for tab in tabs {
            let tab_id = tab.tab_id;
            let kind = tab_kind_for_record(tab);
            let is_selected = active_tab_id == Some(tab_id);
            let id_prefix = SharedString::from(format!("tab-{}-{}", selected_ws.machine, tab_id));
            let ws_for_select = selected_ws.clone();
            let machine_for_close = selected_ws.machine.clone();
            let close_op = close_tab_request_op(tab);

            let display_title = if matches!(tab.details, TabDetails::Terminal) {
                let tab_key = TabKey {
                    machine: selected_ws.machine.clone(),
                    tab_id,
                };
                self.terminals
                    .display_title(&tab_key, &tab.title)
                    .to_owned()
            } else {
                tab.title.clone()
            };

            let tab_el = Tab::new(id_prefix, kind, display_title)
                .selected(is_selected)
                .on_select(cx.listener(move |this, _event, window, cx| {
                    this.pending_selection.clear();
                    this.state.select_tab(ws_for_select.clone(), tab_id);
                    this.on_active_tab_changed(Some(window), true, cx);
                    cx.notify();
                }))
                .on_close(cx.listener(move |this, _event, _window, cx| {
                    this.request_close_tab(machine_for_close.clone(), close_op.clone(), cx);
                }));

            scroll_row = scroll_row.child(
                div()
                    .flex_shrink_0()
                    .on_mouse_down(MouseButton::Left, |_event, _window, cx| {
                        cx.stop_propagation();
                    })
                    .child(tab_el),
            );
        }

        let mut tabs_viewport = div()
            .relative()
            .flex_1()
            .min_w(Space::Zero.px())
            .h_full()
            .overflow_hidden()
            .child(scroll_row);

        if has_tabs {
            tabs_viewport = tabs_viewport.child(TabStripOverflowFade::new());
        }

        let ws_for_new_tab = selected_ws.clone();
        let add_button = div()
            .flex_shrink_0()
            .on_mouse_down(MouseButton::Left, |_event, _window, cx| {
                cx.stop_propagation();
            })
            .child(IconButton::plus("tab-strip-new-tab").on_click(cx.listener(
                move |this, _event, window, cx| {
                    this.open_new_tab_modal(ws_for_new_tab.clone(), window, cx);
                },
            )));

        div()
            .w_full()
            .h(LayoutMetric::HeaderH.px())
            .flex_shrink_0()
            .px(Space::Space2.px())
            .gap(Space::Space1.px())
            .bg(theme.color(ColorToken::Chrome))
            .border_b(Stroke::Thin.px())
            .border_color(theme.color(ColorToken::Border))
            .window_control_area(WindowControlArea::Drag)
            .on_mouse_down(MouseButton::Left, |event, window, _cx| {
                handle_titlebar_mouse_down(event, window);
            })
            .flex()
            .flex_row()
            .items_center()
            .child(tabs_viewport)
            .child(add_button)
    }

    fn render_session_body(
        &self,
        theme: &Theme,
        selected_ws: &WorkspaceKey,
        window: &Window,
        cx: &mut Context<Self>,
    ) -> impl IntoElement + use<> {
        let Some(active_tab) = self.state.active_tab() else {
            return div()
                .flex_1()
                .w_full()
                .min_h(Space::Zero.px())
                .bg(theme.color(ColorToken::Canvas))
                .flex()
                .items_center()
                .justify_center()
                .child(
                    styled_text(
                        div(),
                        theme,
                        FontRole::Ui,
                        TypeScale::Md,
                        TypeWeight::Regular,
                    )
                    .text_color(theme.color(ColorToken::InkSubtle))
                    .child(empty_tab_strip_message(self.state.split_mode())),
                )
                .into_any_element();
        };

        match &active_tab.details {
            TabDetails::Terminal => self
                .render_terminal_surface(theme, selected_ws, active_tab, window, cx)
                .into_any_element(),
            TabDetails::Agent(_) => self
                .render_agent_surface(theme, selected_ws, active_tab, window, cx)
                .into_any_element(),
        }
    }

    fn render_main_area(
        &self,
        theme: &Theme,
        window: &Window,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let Some(selected_ws) = self.state.selected_workspace().cloned() else {
            let top_bar = div()
                .w_full()
                .h(LayoutMetric::HeaderH.px())
                .flex_shrink_0()
                .bg(theme.color(ColorToken::Chrome))
                .border_b(Stroke::Thin.px())
                .border_color(theme.color(ColorToken::Border))
                .window_control_area(WindowControlArea::Drag)
                .on_mouse_down(MouseButton::Left, |event, window, _cx| {
                    handle_titlebar_mouse_down(event, window);
                });

            return div()
                .flex_1()
                .min_w(Space::Zero.px())
                .h_full()
                .overflow_hidden()
                .flex()
                .flex_col()
                .child(top_bar)
                .child(
                    div()
                        .flex_1()
                        .w_full()
                        .bg(theme.color(ColorToken::Canvas))
                        .flex()
                        .items_center()
                        .justify_center()
                        .child(
                            styled_text(
                                div(),
                                theme,
                                FontRole::Ui,
                                TypeScale::Md,
                                TypeWeight::Regular,
                            )
                            .text_color(theme.color(ColorToken::InkSubtle))
                            .child("No open workspaces"),
                        ),
                );
        };

        let is_git_repo = self.selected_workspace_is_git_repo(&selected_ws);
        let effective_mode = effective_directory_mode(self.directory_mode, is_git_repo);
        let tab_strip = self.render_tab_strip(theme, &selected_ws, cx);
        let session_body = self.render_session_body(theme, &selected_ws, window, cx);

        match self.state.split_mode() {
            SplitMode::Split => {
                let left_half = div()
                    .flex_1()
                    .min_w(Space::Zero.px())
                    .h_full()
                    .border_r(Stroke::Thin.px())
                    .border_color(theme.color(ColorToken::Border))
                    .overflow_hidden()
                    .flex()
                    .flex_col()
                    .child(tab_strip)
                    .child(session_body);

                let mode_toggler = ModeToggler::new("split-mode-toggler", effective_mode)
                    .diff_disabled(!is_git_repo)
                    .on_change(cx.listener(|this, mode: &DirectoryMode, _window, cx| {
                        this.directory_mode = *mode;
                        cx.notify();
                    }));

                let right_top_bar = div()
                    .w_full()
                    .h(LayoutMetric::HeaderH.px())
                    .flex_shrink_0()
                    .bg(theme.color(ColorToken::Chrome))
                    .border_b(Stroke::Thin.px())
                    .border_color(theme.color(ColorToken::Border))
                    .window_control_area(WindowControlArea::Drag)
                    .on_mouse_down(MouseButton::Left, |event, window, _cx| {
                        handle_titlebar_mouse_down(event, window);
                    })
                    .flex()
                    .flex_row()
                    .items_center()
                    .justify_end()
                    .child(
                        div()
                            .w(LayoutMetric::FileTreeW.px())
                            .h_full()
                            .flex_shrink_0()
                            .border_l(Stroke::Thin.px())
                            .border_color(theme.color(ColorToken::Border))
                            .px(Space::Space2.px())
                            .flex()
                            .items_center()
                            .justify_center()
                            .on_mouse_down(MouseButton::Left, |_event, _window, cx| {
                                cx.stop_propagation();
                            })
                            .child(mode_toggler),
                    );

                // TODO(Phase 7): Replace right-half placeholder with the Code editor and Git diff pane.
                let right_half = div()
                    .flex_1()
                    .min_w(Space::Zero.px())
                    .h_full()
                    .overflow_hidden()
                    .flex()
                    .flex_col()
                    .child(right_top_bar)
                    .child(
                        div()
                            .flex_1()
                            .w_full()
                            .bg(theme.color(ColorToken::Canvas))
                            .flex()
                            .items_center()
                            .justify_center()
                            .child(
                                styled_text(
                                    div(),
                                    theme,
                                    FontRole::Ui,
                                    TypeScale::Md,
                                    TypeWeight::Regular,
                                )
                                .text_color(theme.color(ColorToken::InkSubtle))
                                .child("Code & Diff pane — coming in Phase 7"),
                            ),
                    );

                div()
                    .flex_1()
                    .min_w(Space::Zero.px())
                    .h_full()
                    .overflow_hidden()
                    .flex()
                    .flex_row()
                    .child(left_half)
                    .child(right_half)
            },

            SplitMode::Merged => {
                let center_pane = div()
                    .flex_1()
                    .min_w(Space::Zero.px())
                    .h_full()
                    .border_r(Stroke::Thin.px())
                    .border_color(theme.color(ColorToken::Border))
                    .overflow_hidden()
                    .flex()
                    .flex_col()
                    .child(tab_strip)
                    .child(session_body);

                let mode_toggler = ModeToggler::new("merged-mode-toggler", effective_mode)
                    .diff_disabled(!is_git_repo)
                    .on_change(cx.listener(|this, mode: &DirectoryMode, _window, cx| {
                        this.directory_mode = *mode;
                        cx.notify();
                    }));

                let right_header = div()
                    .w_full()
                    .h(LayoutMetric::HeaderH.px())
                    .flex_shrink_0()
                    .px(Space::Space2.px())
                    .bg(theme.color(ColorToken::Chrome))
                    .border_b(Stroke::Thin.px())
                    .border_color(theme.color(ColorToken::Border))
                    .flex()
                    .items_center()
                    .justify_center()
                    .child(mode_toggler);

                let column_placeholder = match effective_mode {
                    DirectoryMode::Code => "File tree — coming in Phase 7",
                    DirectoryMode::Diff => "Git changes — coming in Phase 7",
                };

                // TODO(Phase 7): Replace 240px directory-column placeholder with live file tree / Git changes.
                let directory_column = div()
                    .w(LayoutMetric::FileTreeW.px())
                    .h_full()
                    .flex_shrink_0()
                    .bg(theme.color(ColorToken::Surface))
                    .overflow_hidden()
                    .flex()
                    .flex_col()
                    .child(right_header)
                    .child(
                        div()
                            .flex_1()
                            .w_full()
                            .p(Space::Space3.px())
                            .flex()
                            .items_center()
                            .justify_center()
                            .child(
                                styled_text(
                                    div(),
                                    theme,
                                    FontRole::Ui,
                                    TypeScale::Sm,
                                    TypeWeight::Regular,
                                )
                                .text_color(theme.color(ColorToken::InkSubtle))
                                .child(column_placeholder),
                            ),
                    );

                div()
                    .flex_1()
                    .min_w(Space::Zero.px())
                    .h_full()
                    .overflow_hidden()
                    .flex()
                    .flex_row()
                    .child(center_pane)
                    .child(directory_column)
            },
        }
    }
}

impl Render for AtcWindow {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        if let Some(target) = self.pending_focus.take()
            && self.state.overlay().is_none()
        {
            match target {
                PendingWindowFocus::Terminal if self.active_terminal_tab_key().is_some() => {
                    window.focus(&self.terminal_focus, cx);
                },
                PendingWindowFocus::AgentComposer if self.active_agent_tab_key().is_some() => {
                    window.focus(&self.composer_focus, cx);
                },
                PendingWindowFocus::Root if self.active_session_tab().is_none() => {
                    window.focus(&self.focus_handle, cx);
                },
                _ => {},
            }
        }
        let theme = cx.try_global::<Theme>().cloned().unwrap_or_default();

        let mut root = div()
            .relative()
            .size_full()
            .overflow_hidden()
            .track_focus(&self.focus_handle)
            .on_key_down(cx.listener(|this, event: &KeyDownEvent, window, cx| {
                if this.handle_window_modal_key_down(event, window, cx)
                    || (this.state.overlay().is_none()
                        && this.handle_agent_root_copy_shortcut(event, cx))
                {
                    cx.stop_propagation();
                }
            }))
            .bg(theme.color(ColorToken::Canvas))
            .text_color(theme.color(ColorToken::Ink))
            .flex()
            .flex_row()
            .child(self.render_sidebar(&theme, cx))
            .child(self.render_main_area(&theme, window, cx))
            .children(client_window_resize_handles(window));

        match self.state.overlay() {
            Some(OverlayState::WorkspaceContextMenu {
                workspace,
                anchor_x,
                anchor_y,
            }) => {
                let viewport = window.viewport_size();
                let origin = clamp_popover_origin(
                    *anchor_x,
                    *anchor_y,
                    LayoutMetric::ContextMenuW,
                    LayoutMetric::ContextMenuEstH,
                    f32::from(viewport.width),
                    f32::from(viewport.height),
                );
                let close_state = WorkspaceCloseState::from_open_tabs(
                    self.state.workspace_open_tab_count(workspace),
                );
                let ws_for_close = workspace.clone();

                let menu = WorkspaceContextMenu::new("workspace-context-menu", close_state)
                    .on_close_workspace(cx.listener(move |this, _event, _window, cx| {
                        this.request_close_workspace(ws_for_close.clone(), cx);
                    }));

                let popover = div()
                    .absolute()
                    .left(origin.x)
                    .top(origin.y)
                    .occlude()
                    .on_mouse_down_out(cx.listener(|this, _event, _window, cx| {
                        this.bump_overlay_generation();
                        this.state.close_overlay();
                        cx.notify();
                    }))
                    .child(menu);

                root = root.child(deferred(popover).with_priority(DROPDOWN_OVERLAY_PRIORITY));
            },
            Some(OverlayState::NewWorkspace(_)) => {
                root = root.child(self.render_new_workspace_modal(&theme, window, cx));
            },
            Some(OverlayState::NewTab(_)) => {
                root = root.child(self.render_new_tab_modal(&theme, cx));
            },
            None => {},
        }

        if let Some(active_banner) = self.state.active_banner() {
            let banner = Banner::from_message("atc-passive-banner", active_banner).on_dismiss(
                cx.listener(|this, _event, _window, cx| {
                    this.state.dismiss_banner();
                    cx.notify();
                }),
            );
            let banner_overlay = div()
                .absolute()
                .bottom(Space::Space4.px())
                .left(Space::Zero.px())
                .right(Space::Zero.px())
                .flex()
                .justify_center()
                .child(div().occlude().child(banner));
            root = root.child(deferred(banner_overlay).with_priority(BANNER_OVERLAY_PRIORITY));
        }

        root
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        atc_protocol::{
            AgentTabMeta, HarnessKind, RpcError, RpcErrorCode, SeqNo, TabId, UtcTimestamp,
            WorkspaceId,
        },
    };

    fn sample_tab(details: TabDetails) -> Result<TabRecord, atc_protocol::ProtocolError> {
        let stamp = UtcTimestamp::from_unix_millis(1_798_600_000_000)?;
        Ok(TabRecord {
            tab_id: TabId::from_bytes([42; 16]),
            workspace_id: WorkspaceId::from_bytes([7; 16]),
            title: "Sample".to_owned(),
            details,
            created_at_utc: stamp.clone(),
            updated_at_utc: stamp,
        })
    }

    #[test]
    fn workspace_branch_label_handles_non_git_detached_head_and_named_branches() {
        assert_eq!(resolve_workspace_branch_label(None), None);

        let detached = WorkspaceGitSummary {
            head_branch: None,
            ahead_of_default: Some(1),
            behind_default: Some(0),
        };
        assert_eq!(
            resolve_workspace_branch_label(Some(&detached)),
            Some("HEAD")
        );

        let blank_branch = WorkspaceGitSummary {
            head_branch: Some("   ".to_owned()),
            ahead_of_default: None,
            behind_default: None,
        };
        assert_eq!(
            resolve_workspace_branch_label(Some(&blank_branch)),
            Some("HEAD")
        );

        let main_branch = WorkspaceGitSummary {
            head_branch: Some("main".to_owned()),
            ahead_of_default: Some(2),
            behind_default: Some(1),
        };
        assert_eq!(
            resolve_workspace_branch_label(Some(&main_branch)),
            Some("main")
        );
    }

    #[test]
    fn directory_mode_coerces_non_git_workspaces_to_code() {
        assert_eq!(
            effective_directory_mode(DirectoryMode::Code, true),
            DirectoryMode::Code
        );
        assert_eq!(
            effective_directory_mode(DirectoryMode::Diff, true),
            DirectoryMode::Diff
        );
        assert_eq!(
            effective_directory_mode(DirectoryMode::Code, false),
            DirectoryMode::Code
        );
        assert_eq!(
            effective_directory_mode(DirectoryMode::Diff, false),
            DirectoryMode::Code
        );
    }

    #[test]
    fn close_tab_request_op_and_tab_kind_dispatch_terminal_and_agent_tabs()
    -> Result<(), atc_protocol::ProtocolError> {
        let term = sample_tab(TabDetails::Terminal)?;
        assert_eq!(close_tab_request_op(&term), RequestOp::CloseTerminalTab {
            tab_id: term.tab_id,
        });
        assert_eq!(tab_kind_for_record(&term), TabKind::Terminal);

        let stamp = UtcTimestamp::from_unix_millis(1_798_600_000_000)?;
        let agent = sample_tab(TabDetails::Agent(AgentTabMeta {
            harness: HarnessKind::Agy,
            acp_session_id: Some("sess-1".to_owned()),
            status: ActivityStatus::Idle,
            prompt_count: 0,
            status_updated_seq: SeqNo::ZERO,
            status_updated_at_utc: stamp,
        }))?;
        assert_eq!(close_tab_request_op(&agent), RequestOp::CloseAgentTab {
            tab_id: agent.tab_id,
        });
        assert_eq!(tab_kind_for_record(&agent), TabKind::Agent);
        Ok(())
    }

    #[test]
    fn deferred_overlay_priorities_enforce_strict_z_order() {
        const {
            assert!(MODAL_OVERLAY_PRIORITY > 0);
            assert!(MODAL_OVERLAY_PRIORITY < DROPDOWN_OVERLAY_PRIORITY);
            assert!(DROPDOWN_OVERLAY_PRIORITY < BANNER_OVERLAY_PRIORITY);
        };
    }

    #[test]
    fn empty_tab_strip_messages_and_rpc_error_formatting_match_spec() {
        assert_eq!(empty_tab_strip_message(SplitMode::Split), "No open tabs");
        assert_eq!(
            empty_tab_strip_message(SplitMode::Merged),
            "No open tabs or files"
        );

        let rpc_msg = format_rpc_error_banner(
            "close workspace",
            &BridgeCallError::Rpc(RpcError {
                code: RpcErrorCode::WorkspaceHasOpenTabs,
                message: "workspace has 2 open tabs".to_owned(),
                open_tabs: Some(2),
            }),
        );
        assert_eq!(
            rpc_msg,
            "Failed to close workspace: workspace has 2 open tabs"
        );

        let stopped_msg = format_rpc_error_banner("close tab", &BridgeCallError::WorkerStopped);
        assert_eq!(
            stopped_msg,
            "Failed to close tab: bridge worker has stopped"
        );
    }

    #[test]
    fn focus_transition_after_state_update_handles_terminal_agent_root_unchanged_and_overlays()
    -> Result<(), atc_protocol::ProtocolError> {
        let host = MachineName::try_new("host-a")?;
        let term_a = ActiveSessionTab::Terminal(TabKey {
            machine: host.clone(),
            tab_id: TabId::from_bytes([1; 16]),
        });
        let term_b = ActiveSessionTab::Terminal(TabKey {
            machine: host.clone(),
            tab_id: TabId::from_bytes([2; 16]),
        });
        let agent_a = ActiveSessionTab::Agent(TabKey {
            machine: host.clone(),
            tab_id: TabId::from_bytes([3; 16]),
        });
        let agent_b = ActiveSessionTab::Agent(TabKey {
            machine: host,
            tab_id: TabId::from_bytes([4; 16]),
        });

        // Startup / initial online snapshot selecting a Terminal or Agent tab.
        assert_eq!(
            resolve_focus_transition_after_state_update(None, Some(&term_a), false),
            Some(PendingWindowFocus::Terminal)
        );
        assert_eq!(
            resolve_focus_transition_after_state_update(None, Some(&agent_a), false),
            Some(PendingWindowFocus::AgentComposer)
        );

        // Switching across tabs of the same or different kinds.
        assert_eq!(
            resolve_focus_transition_after_state_update(Some(&term_a), Some(&term_b), false),
            Some(PendingWindowFocus::Terminal)
        );
        assert_eq!(
            resolve_focus_transition_after_state_update(Some(&term_a), Some(&agent_a), false),
            Some(PendingWindowFocus::AgentComposer)
        );
        assert_eq!(
            resolve_focus_transition_after_state_update(Some(&agent_a), Some(&agent_b), false),
            Some(PendingWindowFocus::AgentComposer)
        );
        assert_eq!(
            resolve_focus_transition_after_state_update(Some(&agent_a), Some(&term_a), false),
            Some(PendingWindowFocus::Terminal)
        );

        // Leaving an active tab for an empty workspace restores Root focus.
        assert_eq!(
            resolve_focus_transition_after_state_update(Some(&term_a), None, false),
            Some(PendingWindowFocus::Root)
        );
        assert_eq!(
            resolve_focus_transition_after_state_update(Some(&agent_a), None, false),
            Some(PendingWindowFocus::Root)
        );

        // Unchanged active session state does not schedule redundant focus changes.
        assert_eq!(
            resolve_focus_transition_after_state_update(Some(&term_a), Some(&term_a), false),
            None
        );
        assert_eq!(
            resolve_focus_transition_after_state_update(Some(&agent_a), Some(&agent_a), false),
            None
        );
        assert_eq!(
            resolve_focus_transition_after_state_update(None, None, false),
            None
        );

        // Open overlays suppress focus hijacking for all transitions.
        assert_eq!(
            resolve_focus_transition_after_state_update(None, Some(&term_a), true),
            None
        );
        assert_eq!(
            resolve_focus_transition_after_state_update(None, Some(&agent_a), true),
            None
        );
        assert_eq!(
            resolve_focus_transition_after_state_update(Some(&term_a), Some(&agent_a), true),
            None
        );
        assert_eq!(
            resolve_focus_transition_after_state_update(Some(&agent_a), None, true),
            None
        );
        Ok(())
    }
}
