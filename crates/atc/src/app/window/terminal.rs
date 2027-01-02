//! Live GPUI terminal integration for [`AtcWindow`]: Policy 4A lazy attach, `CreateTerminalTab`
//! generation binding, bounds-driven `ResizeTerminalTab`, Section `5.4.4` focused keyboard &
//! bracketed-paste routing, mouse reporting & auto-copy selection, scrollback, and attach-failure
//! retry UI.

use {
    crate::{
        app::{
            AppUpdateEffects, MachineReplica, TabKey, WorkspaceKey,
            window::{
                ActiveSessionTab, AtcWindow, PendingWindowFocus, format_rpc_error_banner,
                should_record_terminal_generation, styled_text,
            },
        },
        bridge::{BridgeCallError, TerminalAttachmentGeneration},
        components::{
            BannerKind, Button, ButtonTone, ColorToken, Elevation, FontRole, Radius, Space, Stroke,
            Theme, TypeScale, TypeWeight,
        },
        terminal::{
            TerminalCanvasElement, TerminalFeedSummary, TerminalGridSize, TerminalKeyAction,
            TerminalKeyInput, TerminalModeSnapshot, TerminalMouseButton, TerminalMouseEvent,
            TerminalMouseEventKind, TerminalMouseModifiers, TerminalMouseReporting,
            TerminalPlatform, TerminalRenderSnapshot, TerminalSelectionKind, TerminalSelectionSide,
            TerminalViewportMetrics, TerminalWindowSize, encode_bracketed_paste, encode_key_input,
            encode_mouse_event, input_queue_retry_delay, viewport_point_to_cell,
        },
    },
    atc_protocol::{RequestOp, TabDetails, TabRecord},
    gpui::{
        ClipboardItem, Context, InteractiveElement, IntoElement, KeyDownEvent, Modifiers,
        MouseButton, MouseDownEvent, MouseMoveEvent, MouseUpEvent, ParentElement, Pixels, Point,
        ScrollDelta, ScrollEvent, Styled, Window, div,
    },
};

/// Upper bound on synthetic wheel or alt-screen arrow sequences emitted from one scroll event.
const MAX_WHEEL_EVENTS_PER_SCROLL: u32 = 16;

/// macOS `Cmd+C` / `Cmd+V` shortcuts intercepted inside a focused terminal surface while letting
/// all other `Cmd+*` shortcuts propagate untouched to application/window handlers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum MacOsTerminalShortcut {
    Copy,
    Paste,
}

/// Classifies a macOS `BypassToApp` keystroke (`Cmd+*`) to determine whether it is plain `Cmd+C`
/// or `Cmd+V` (without `Shift`, `Alt`, or `Control`).
pub fn classify_macos_bypass_shortcut(input: &TerminalKeyInput) -> Option<MacOsTerminalShortcut> {
    if input.shift || input.alt || input.control {
        return None;
    }
    if input.key.eq_ignore_ascii_case("c") {
        Some(MacOsTerminalShortcut::Copy)
    } else if input.key.eq_ignore_ascii_case("v") {
        Some(MacOsTerminalShortcut::Paste)
    } else {
        None
    }
}

/// Maps GPUI's `MouseDownEvent::click_count` to terminal selection granularity.
pub const fn terminal_selection_kind_for_click_count(click_count: usize) -> TerminalSelectionKind {
    match click_count {
        0 | 1 => TerminalSelectionKind::Simple,
        2 => TerminalSelectionKind::Semantic,
        _ => TerminalSelectionKind::Lines,
    }
}

/// Encodes vertical scroll lines into Up/Down cursor-key escape sequences for alternate-screen
/// terminal applications (`less`, `man`, `vim`) when mouse reporting is inactive.
pub fn encode_alt_screen_scroll_bytes(lines: i32, app_cursor: bool) -> Vec<u8> {
    if lines == 0 {
        return Vec::new();
    }
    let seq: &[u8] = match (lines > 0, app_cursor) {
        (true, true) => b"\x1bOA",
        (true, false) => b"\x1b[A",
        (false, true) => b"\x1bOB",
        (false, false) => b"\x1b[B",
    };
    let repeat = lines.unsigned_abs().min(MAX_WHEEL_EVENTS_PER_SCROLL) as usize;
    let mut out = Vec::with_capacity(seq.len() * repeat);
    for _ in 0..repeat {
        out.extend_from_slice(seq);
    }
    out
}

const fn gpui_mouse_button(button: MouseButton) -> Option<TerminalMouseButton> {
    match button {
        MouseButton::Left => Some(TerminalMouseButton::Left),
        MouseButton::Middle => Some(TerminalMouseButton::Middle),
        MouseButton::Right => Some(TerminalMouseButton::Right),
        MouseButton::Navigate(_) => None,
    }
}

const fn gpui_mouse_modifiers(modifiers: Modifiers) -> TerminalMouseModifiers {
    TerminalMouseModifiers {
        shift: modifiers.shift,
        alt: modifiers.alt,
        control: modifiers.control,
    }
}

impl AtcWindow {
    /// Returns the currently active session tab (Terminal or Agent), if any.
    pub(super) fn active_session_tab(&self) -> Option<ActiveSessionTab> {
        let ws = self.state.selected_workspace()?;
        let tab = self.state.active_tab()?;
        let key = TabKey {
            machine: ws.machine.clone(),
            tab_id: tab.tab_id,
        };
        Some(match &tab.details {
            TabDetails::Terminal => ActiveSessionTab::Terminal(key),
            TabDetails::Agent(_) => ActiveSessionTab::Agent(key),
        })
    }

    /// Returns the [`TabKey`] of the active session tab if it is a `Terminal` tab.
    pub(super) fn active_terminal_tab_key(&self) -> Option<TabKey> {
        let ws = self.state.selected_workspace()?;
        let tab = self.state.active_tab()?;
        matches!(tab.details, TabDetails::Terminal).then(|| TabKey {
            machine: ws.machine.clone(),
            tab_id: tab.tab_id,
        })
    }

    /// Restores keyboard focus to the active terminal surface or Agent chat composer when no
    /// overlay is open, or back to the window root otherwise.
    pub(super) fn restore_default_focus(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.pending_focus = None;
        if self.state.overlay().is_none() {
            match self.active_session_tab() {
                Some(ActiveSessionTab::Terminal(_)) => {
                    window.focus(&self.terminal_focus, cx);
                    return;
                },
                Some(ActiveSessionTab::Agent(_)) => {
                    window.focus(&self.composer_focus, cx);
                    return;
                },
                None => {},
            }
        }
        window.focus(&self.focus_handle, cx);
    }

    /// Reconciles active-tab transitions (lazy Policy 4A terminal attach, Agent transcript load,
    /// selection/mouse-button/scroll reset, and terminal/composer/root focus handoff when no
    /// overlay is open).
    pub(super) fn on_active_tab_changed(
        &mut self,
        window: Option<&mut Window>,
        allow_retry_failed: bool,
        cx: &mut Context<Self>,
    ) {
        let active_session = self.active_session_tab();
        let active_terminal = match &active_session {
            Some(ActiveSessionTab::Terminal(key)) => Some(key.clone()),
            _ => None,
        };
        if self.terminal_selecting != active_terminal {
            self.terminal_selecting = None;
        }
        self.terminal_reported_buttons
            .retain(|(key, _)| Some(key) == active_terminal.as_ref());
        self.terminal_scroll.reset();
        self.sync_active_agent_view_state();
        self.ensure_active_terminal_attached(allow_retry_failed, cx);
        self.ensure_active_agent_loaded(allow_retry_failed, cx);

        if self.state.overlay().is_none() {
            match active_session {
                Some(ActiveSessionTab::Terminal(_)) => {
                    if let Some(window) = window {
                        window.focus(&self.terminal_focus, cx);
                        self.pending_focus = None;
                    } else {
                        self.pending_focus = Some(PendingWindowFocus::Terminal);
                    }
                },
                Some(ActiveSessionTab::Agent(_)) => {
                    if let Some(window) = window {
                        window.focus(&self.composer_focus, cx);
                        self.pending_focus = None;
                    } else {
                        self.pending_focus = Some(PendingWindowFocus::AgentComposer);
                    }
                },
                None => {
                    if let Some(window) = window {
                        self.pending_focus = None;
                        window.focus(&self.focus_handle, cx);
                    } else {
                        self.pending_focus = Some(PendingWindowFocus::Root);
                    }
                },
            }
        }
    }

    /// Immediately binds a freshly created Terminal tab returned by `CreateTerminalTab`, draining
    /// any early `0x02` frames buffered prior to RPC completion and synchronizing viewport size.
    pub(super) fn register_created_terminal_tab(
        &mut self,
        tab_key: TabKey,
        generation: TerminalAttachmentGeneration,
        initial_size: TerminalWindowSize,
        cx: &mut Context<Self>,
    ) {
        let theme = cx.try_global::<Theme>().cloned().unwrap_or_default();
        let summary = self.terminals.register_created_tab(
            tab_key.clone(),
            generation,
            initial_size,
            theme.terminal(),
        );
        self.dispatch_terminal_feed_summary(&tab_key, summary, cx);
        self.maybe_resize_terminal(&tab_key, cx);
    }

    /// Decrements the in-flight `CreateTerminalTab` counter for `workspace`.
    pub(super) fn finish_in_flight_terminal_create(&mut self, workspace: &WorkspaceKey) {
        if let Some(count) = self.in_flight_terminal_creates.get_mut(workspace) {
            if *count <= 1 {
                let _ = self.in_flight_terminal_creates.remove(workspace);
            } else {
                *count -= 1;
            }
        }
    }

    /// Lazily dispatches `AttachTerminalTab` for the active Terminal tab per Policy 4A.
    ///
    /// When `allow_retry_failed` is `false`, tabs in `Failed` state wait for an explicit user
    /// `Retry` click or tab re-selection so unrelated background daemon events never spin-retry.
    pub(super) fn ensure_active_terminal_attached(
        &mut self,
        allow_retry_failed: bool,
        cx: &mut Context<Self>,
    ) {
        let Some(selected_ws) = self.state.selected_workspace().cloned() else {
            return;
        };
        let Some(tab_key) = self.active_terminal_tab_key() else {
            return;
        };
        let is_online = self
            .state
            .machine(&tab_key.machine)
            .is_some_and(MachineReplica::is_online);
        if !is_online {
            return;
        }
        // Avoid racing a premature `AttachTerminalTab` ahead of an in-flight `CreateTerminalTab`
        // whose `Event::TabUpserted` arrived before `Response(Tab)`.
        if self.in_flight_terminal_creates.contains_key(&selected_ws)
            && self.terminals.session(&tab_key).is_none()
        {
            return;
        }
        if !allow_retry_failed
            && self
                .terminals
                .session(&tab_key)
                .is_some_and(|session| session.attachment().failure_reason().is_some())
        {
            return;
        }

        let Some(attempt) = self.terminals.ensure_viewed(&tab_key) else {
            self.maybe_resize_terminal(&tab_key, cx);
            return;
        };

        let session_epoch = self.machine_session_epoch(&tab_key.machine);
        let bridge = self.bridge.clone();
        let tab_key_for_task = tab_key.clone();
        cx.spawn(async move |this, cx| {
            let result = bridge
                .attach_terminal_tab(&tab_key_for_task.machine, tab_key_for_task.tab_id)
                .await;
            if this
                .update(cx, |window_state, cx| match result {
                    Ok(attached) => {
                        let machine_online = window_state
                            .state
                            .machine(&tab_key_for_task.machine)
                            .is_some_and(MachineReplica::is_online);
                        if !should_record_terminal_generation(
                            window_state.machine_session_epoch(&tab_key_for_task.machine),
                            session_epoch,
                            machine_online,
                        ) {
                            return;
                        }
                        let theme = cx.try_global::<Theme>().cloned().unwrap_or_default();
                        if let Some(summary) = window_state.terminals.complete_attach(
                            &tab_key_for_task,
                            attempt,
                            attached.generation,
                            theme.terminal(),
                        ) {
                            window_state.dispatch_terminal_feed_summary(
                                &tab_key_for_task,
                                summary,
                                cx,
                            );
                            window_state.maybe_resize_terminal(&tab_key_for_task, cx);
                            cx.notify();
                        }
                    },
                    Err(err) => {
                        let msg = format_rpc_error_banner("attach terminal", &err);
                        if window_state.terminals.fail_attach(
                            &tab_key_for_task,
                            attempt,
                            msg.clone(),
                        ) {
                            window_state.push_banner(BannerKind::Error, &msg, cx);
                        }
                    },
                })
                .is_err()
            {
                // Window closed before AttachTerminalTab completed.
            }
        })
        .detach();
    }

    fn dispatch_terminal_feed_summary(
        &mut self,
        tab_key: &TabKey,
        summary: TerminalFeedSummary,
        cx: &mut Context<Self>,
    ) {
        if !summary.pty_write.is_empty() {
            self.send_terminal_pty_bytes(tab_key, summary.pty_write, cx);
        }
        let Some(consumed_offset) = summary.consumed_offset else {
            return;
        };
        let bridge = self.bridge.clone();
        let machine = tab_key.machine.clone();
        let tab_id = tab_key.tab_id;
        cx.spawn(async move |_this, _cx| {
            if let Err(err) = bridge
                .record_terminal_consumed(
                    &machine,
                    tab_id,
                    summary.generation,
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
                            "failed to record buffered terminal consumed offset"
                        );
                    },
                }
            }
        })
        .detach();
    }

    fn handle_terminal_viewport_resize(
        &mut self,
        tab_key: TabKey,
        metrics: TerminalViewportMetrics,
        cx: &mut Context<Self>,
    ) {
        if let Some(session) = self.terminals.session_mut(&tab_key)
            && session.engine().grid_size() != metrics.grid_size
        {
            session.engine_mut().resize(metrics.grid_size);
            cx.notify();
        }
        self.dispatch_resize_if_needed(&tab_key, metrics, cx);
    }

    fn maybe_resize_terminal(&mut self, tab_key: &TabKey, cx: &mut Context<Self>) {
        if let Some(metrics) = self.terminal_metrics.get() {
            self.handle_terminal_viewport_resize(tab_key.clone(), metrics, cx);
        }
    }

    fn dispatch_resize_if_needed(
        &mut self,
        tab_key: &TabKey,
        metrics: TerminalViewportMetrics,
        cx: &mut Context<Self>,
    ) {
        let is_online = self
            .state
            .machine(&tab_key.machine)
            .is_some_and(MachineReplica::is_online);
        if !is_online {
            return;
        }
        let Some(session) = self.terminals.session_mut(tab_key) else {
            return;
        };
        let window_size =
            TerminalWindowSize::new(metrics.grid_size, metrics.pixel_w, metrics.pixel_h);
        if !session.attachment().needs_resize(window_size) {
            return;
        }
        session.attachment_mut().record_resize_sent(window_size);

        let bridge = self.bridge.clone();
        let machine = tab_key.machine.clone();
        let op = RequestOp::ResizeTerminalTab {
            tab_id: tab_key.tab_id,
            cols: metrics.grid_size.cols,
            rows: metrics.grid_size.rows,
            pixel_w: metrics.pixel_w,
            pixel_h: metrics.pixel_h,
        };
        cx.spawn(async move |_this, _cx| {
            if let Err(err) = bridge.call(&machine, op).await {
                tracing::debug!(
                    machine = %machine,
                    error = %err,
                    "failed to resize terminal tab"
                );
            }
        })
        .detach();
    }

    /// Cancels in-flight input drain tasks and clears queued `0x03` bytes for tabs removed or
    /// belonging to offline/reconnected machines.
    pub(super) fn purge_terminal_inputs(&mut self, effects: &AppUpdateEffects) {
        for tab_key in &effects.removed_tabs {
            let _ = self.pending_terminal_inputs.remove(tab_key);
            let _ = self.terminal_input_tasks.remove(tab_key);
        }

        if !effects.offline_machines.is_empty() || !effects.reconnected_machines.is_empty() {
            let affected = |key: &TabKey| {
                effects.offline_machines.contains(&key.machine)
                    || effects.reconnected_machines.contains(&key.machine)
            };
            self.pending_terminal_inputs.retain(|key, _| !affected(key));
            self.terminal_input_tasks.retain(|key, _| !affected(key));
        }

        if !effects.removed_workspaces.is_empty() {
            let retain_for_removed_ws = |key: &TabKey| {
                let affected_machine = effects
                    .removed_workspaces
                    .iter()
                    .any(|ws| ws.machine == key.machine);
                if !affected_machine {
                    return true;
                }
                self.state
                    .machine(&key.machine)
                    .and_then(MachineReplica::snapshot)
                    .is_some_and(|snapshot| {
                        snapshot.tabs.iter().any(|tab| tab.tab_id == key.tab_id)
                    })
            };
            self.pending_terminal_inputs
                .retain(|key, _| retain_for_removed_ws(key));
            self.terminal_input_tasks
                .retain(|key, _| retain_for_removed_ws(key));
        }
    }

    pub(super) fn send_terminal_pty_bytes(
        &mut self,
        tab_key: &TabKey,
        bytes: Vec<u8>,
        cx: &mut Context<Self>,
    ) -> bool {
        if bytes.is_empty() {
            return false;
        }
        let is_online = self
            .state
            .machine(&tab_key.machine)
            .is_some_and(MachineReplica::is_online);
        if !is_online {
            return false;
        }
        let queue = self
            .pending_terminal_inputs
            .entry(tab_key.clone())
            .or_default();
        if let Err(err) = queue.enqueue(&bytes) {
            tracing::warn!(
                machine = %tab_key.machine,
                tab_id = %tab_key.tab_id,
                queued_bytes = queue.total_bytes(),
                payload_bytes = bytes.len(),
                error = ?err,
                "terminal input rejected by bounded queue"
            );
            self.push_banner(BannerKind::Error, err.banner_message(), cx);
            return false;
        }
        self.ensure_terminal_input_drain_task(tab_key, cx);
        true
    }

    fn ensure_terminal_input_drain_task(&mut self, tab_key: &TabKey, cx: &mut Context<Self>) {
        if self.terminal_input_tasks.contains_key(tab_key) {
            return;
        }
        let bridge = self.bridge.clone();
        let tab_key_for_task = tab_key.clone();
        let task = cx.spawn(async move |this, cx| {
            let mut retry_attempt: u32 = 0;
            loop {
                let next_chunk = match this.update(cx, |window_state, _cx| {
                    let is_online = window_state
                        .state
                        .machine(&tab_key_for_task.machine)
                        .is_some_and(MachineReplica::is_online);
                    if !is_online {
                        let _ = window_state
                            .pending_terminal_inputs
                            .remove(&tab_key_for_task);
                        let _ = window_state.terminal_input_tasks.remove(&tab_key_for_task);
                        return None;
                    }
                    let front = window_state
                        .pending_terminal_inputs
                        .get(&tab_key_for_task)
                        .and_then(|queue| queue.peek_front().map(ToOwned::to_owned));
                    if front.is_none() {
                        let _ = window_state
                            .pending_terminal_inputs
                            .remove(&tab_key_for_task);
                        let _ = window_state.terminal_input_tasks.remove(&tab_key_for_task);
                    }
                    front
                }) {
                    Ok(Some(bytes)) => bytes,
                    Ok(None) | Err(_) => break,
                };

                match bridge
                    .send_terminal_input(
                        &tab_key_for_task.machine,
                        tab_key_for_task.tab_id,
                        next_chunk,
                    )
                    .await
                {
                    Ok(()) => {
                        retry_attempt = 0;
                        let has_more = this
                            .update(cx, |window_state, _cx| {
                                if let Some(queue) = window_state
                                    .pending_terminal_inputs
                                    .get_mut(&tab_key_for_task)
                                {
                                    let _ = queue.pop_front();
                                    if !queue.is_empty() {
                                        return true;
                                    }
                                }
                                let _ = window_state
                                    .pending_terminal_inputs
                                    .remove(&tab_key_for_task);
                                let _ = window_state.terminal_input_tasks.remove(&tab_key_for_task);
                                false
                            })
                            .unwrap_or_default();
                        if !has_more {
                            break;
                        }
                    },
                    Err(BridgeCallError::TerminalInputQueueFull { .. }) => {
                        let delay = input_queue_retry_delay(retry_attempt);
                        retry_attempt = retry_attempt.saturating_add(1);
                        cx.background_executor().timer(delay).await;
                    },
                    Err(err) => {
                        tracing::debug!(
                            machine = %tab_key_for_task.machine,
                            tab_id = %tab_key_for_task.tab_id,
                            error = %err,
                            "stopping terminal input drain after bridge error"
                        );
                        if this
                            .update(cx, |window_state, _cx| {
                                let _ = window_state
                                    .pending_terminal_inputs
                                    .remove(&tab_key_for_task);
                                let _ = window_state.terminal_input_tasks.remove(&tab_key_for_task);
                            })
                            .is_err()
                        {
                            // Window closed while draining terminal input.
                        }
                        break;
                    },
                }
            }
        });
        let _ = self.terminal_input_tasks.insert(tab_key.clone(), task);
    }

    fn copy_terminal_selection(&mut self, tab_key: &TabKey, cx: &mut Context<Self>) -> bool {
        let text = self
            .terminals
            .session(tab_key)
            .and_then(|session| session.engine().selection_to_string())
            .filter(|text| !text.is_empty());
        let Some(text) = text else {
            return false;
        };
        cx.write_to_clipboard(ClipboardItem::new_string(text));
        self.push_banner(BannerKind::Info, "Copied to clipboard", cx);
        true
    }

    fn paste_clipboard_to_terminal(
        &mut self,
        tab_key: &TabKey,
        bracketed_paste: bool,
        cx: &mut Context<Self>,
    ) {
        let Some(text) = cx.read_from_clipboard().and_then(|item| item.text()) else {
            return;
        };
        if text.is_empty() {
            return;
        }
        let payload = encode_bracketed_paste(&text, bracketed_paste);
        if self.send_terminal_pty_bytes(tab_key, payload, cx) {
            if let Some(session) = self.terminals.session_mut(tab_key) {
                session.engine_mut().scroll_to_bottom();
                session.engine_mut().clear_selection();
            }
            cx.notify();
        }
    }

    fn terminal_cell_from_window_point(
        &self,
        position: Point<Pixels>,
    ) -> Option<(usize, usize, TerminalSelectionSide)> {
        let metrics = self.terminal_metrics.get()?;
        let local_x = f32::from(position.x - metrics.bounds.origin.x);
        let local_y = f32::from(position.y - metrics.bounds.origin.y);
        Some(viewport_point_to_cell(
            local_x,
            local_y,
            f32::from(metrics.pad),
            f32::from(metrics.pad),
            f32::from(metrics.cell_w),
            f32::from(metrics.cell_h),
            metrics.grid_size,
        ))
    }

    fn handle_terminal_key_down(
        &mut self,
        tab_key: &TabKey,
        event: &KeyDownEvent,
        _window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.state.overlay().is_some() {
            return;
        }

        let input = TerminalKeyInput {
            key: event.keystroke.key.clone(),
            key_char: event.keystroke.key_char.clone(),
            control: event.keystroke.modifiers.control,
            alt: event.keystroke.modifiers.alt,
            shift: event.keystroke.modifiers.shift,
            platform: event.keystroke.modifiers.platform,
        };
        let modes = self
            .terminals
            .session(tab_key)
            .map_or_else(TerminalModeSnapshot::default, |session| {
                session.engine().mode_flags()
            });

        match encode_key_input(&input, TerminalPlatform::current(), modes) {
            TerminalKeyAction::BypassToApp => match classify_macos_bypass_shortcut(&input) {
                Some(MacOsTerminalShortcut::Copy) => {
                    if self.copy_terminal_selection(tab_key, cx) {
                        cx.stop_propagation();
                    }
                },
                Some(MacOsTerminalShortcut::Paste) => {
                    self.paste_clipboard_to_terminal(tab_key, modes.bracketed_paste, cx);
                    cx.stop_propagation();
                },
                None => {},
            },
            TerminalKeyAction::CopySelection => {
                let _ = self.copy_terminal_selection(tab_key, cx);
                cx.stop_propagation();
            },
            TerminalKeyAction::PasteClipboard => {
                self.paste_clipboard_to_terminal(tab_key, modes.bracketed_paste, cx);
                cx.stop_propagation();
            },
            TerminalKeyAction::SendPty(bytes) => {
                if self.send_terminal_pty_bytes(tab_key, bytes, cx) {
                    if let Some(session) = self.terminals.session_mut(tab_key) {
                        session.engine_mut().scroll_to_bottom();
                        session.engine_mut().clear_selection();
                    }
                    cx.notify();
                }
                cx.stop_propagation();
            },
            TerminalKeyAction::Ignore => {
                cx.stop_propagation();
            },
        }
    }

    fn handle_terminal_mouse_down(
        &mut self,
        tab_key: &TabKey,
        event: &MouseDownEvent,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.state.overlay().is_none() {
            window.focus(&self.terminal_focus, cx);
        }

        let Some((row, col, side)) = self.terminal_cell_from_window_point(event.position) else {
            return;
        };
        let modes = self
            .terminals
            .session(tab_key)
            .map_or_else(TerminalModeSnapshot::default, |session| {
                session.engine().mode_flags()
            });

        if modes.mouse_mode != TerminalMouseReporting::None && !event.modifiers.shift {
            if let Some(button) = gpui_mouse_button(event.button)
                && let Some(bytes) = encode_mouse_event(
                    TerminalMouseEvent {
                        col,
                        row,
                        kind: TerminalMouseEventKind::Press(button),
                        modifiers: gpui_mouse_modifiers(event.modifiers),
                    },
                    modes,
                )
            {
                if !self
                    .terminal_reported_buttons
                    .iter()
                    .any(|(key, reported)| key == tab_key && *reported == button)
                {
                    self.terminal_reported_buttons
                        .push((tab_key.clone(), button));
                }
                self.send_terminal_pty_bytes(tab_key, bytes, cx);
            }
            return;
        }

        if event.button == MouseButton::Left {
            let kind = terminal_selection_kind_for_click_count(event.click_count);
            if let Some(session) = self.terminals.session_mut(tab_key) {
                session.engine_mut().start_selection(row, col, side, kind);
            }
            self.terminal_selecting = Some(tab_key.clone());
            cx.notify();
        }
    }

    fn handle_terminal_mouse_move(
        &mut self,
        tab_key: &TabKey,
        event: &MouseMoveEvent,
        _window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let Some((row, col, side)) = self.terminal_cell_from_window_point(event.position) else {
            return;
        };

        if self.terminal_selecting.as_ref() == Some(tab_key) {
            if let Some(session) = self.terminals.session_mut(tab_key) {
                session.engine_mut().update_selection(row, col, side);
                cx.notify();
            }
            return;
        }

        let modes = self
            .terminals
            .session(tab_key)
            .map_or_else(TerminalModeSnapshot::default, |session| {
                session.engine().mode_flags()
            });
        let button = event.pressed_button.and_then(gpui_mouse_button);
        let button_reported = button.is_some_and(|btn| {
            self.terminal_reported_buttons
                .iter()
                .any(|(key, reported)| key == tab_key && *reported == btn)
        });
        if modes.mouse_mode != TerminalMouseReporting::None
            && (button_reported || !event.modifiers.shift)
            && let Some(bytes) = encode_mouse_event(
                TerminalMouseEvent {
                    col,
                    row,
                    kind: TerminalMouseEventKind::Motion { button },
                    modifiers: gpui_mouse_modifiers(event.modifiers),
                },
                modes,
            )
        {
            self.send_terminal_pty_bytes(tab_key, bytes, cx);
        }
    }

    fn handle_terminal_mouse_up(
        &mut self,
        tab_key: &TabKey,
        event: &MouseUpEvent,
        _window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if event.button == MouseButton::Left && self.terminal_selecting.as_ref() == Some(tab_key) {
            self.terminal_selecting = None;
            if let Some((row, col, side)) = self.terminal_cell_from_window_point(event.position)
                && let Some(session) = self.terminals.session_mut(tab_key)
            {
                session.engine_mut().update_selection(row, col, side);
            }
            let _ = self.copy_terminal_selection(tab_key, cx);
            cx.notify();
            return;
        }

        let Some(button) = gpui_mouse_button(event.button) else {
            return;
        };
        let was_reported = if let Some(pos) = self
            .terminal_reported_buttons
            .iter()
            .position(|(key, reported)| key == tab_key && *reported == button)
        {
            let _ = self.terminal_reported_buttons.swap_remove(pos);
            true
        } else {
            false
        };

        let modes = self
            .terminals
            .session(tab_key)
            .map_or_else(TerminalModeSnapshot::default, |session| {
                session.engine().mode_flags()
            });
        if modes.mouse_mode != TerminalMouseReporting::None
            && (was_reported || !event.modifiers.shift)
            && let Some((row, col, _)) = self.terminal_cell_from_window_point(event.position)
            && let Some(bytes) = encode_mouse_event(
                TerminalMouseEvent {
                    col,
                    row,
                    kind: TerminalMouseEventKind::Release(button),
                    modifiers: gpui_mouse_modifiers(event.modifiers),
                },
                modes,
            )
        {
            self.send_terminal_pty_bytes(tab_key, bytes, cx);
        }
    }

    fn handle_terminal_scroll(
        &mut self,
        tab_key: &TabKey,
        event: &ScrollEvent,
        _window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let Some(metrics) = self.terminal_metrics.get() else {
            return;
        };
        let (delta_y, is_lines) = match event.delta {
            ScrollDelta::Lines(delta) => (delta.y, true),
            ScrollDelta::Pixels(delta) => (f32::from(delta.y), false),
        };
        let lines = self
            .terminal_scroll
            .accumulate(delta_y, f32::from(metrics.cell_h), is_lines);
        if lines == 0 {
            return;
        }

        let modes = self
            .terminals
            .session(tab_key)
            .map_or_else(TerminalModeSnapshot::default, |session| {
                session.engine().mode_flags()
            });

        if modes.mouse_mode != TerminalMouseReporting::None && !event.modifiers.shift {
            if let Some((row, col, _)) = self.terminal_cell_from_window_point(event.position) {
                let button = if lines > 0 {
                    TerminalMouseButton::WheelUp
                } else {
                    TerminalMouseButton::WheelDown
                };
                if let Some(single) = encode_mouse_event(
                    TerminalMouseEvent {
                        col,
                        row,
                        kind: TerminalMouseEventKind::Press(button),
                        modifiers: gpui_mouse_modifiers(event.modifiers),
                    },
                    modes,
                ) {
                    let repeat = lines.unsigned_abs().min(MAX_WHEEL_EVENTS_PER_SCROLL) as usize;
                    let mut payload = Vec::with_capacity(single.len() * repeat);
                    for _ in 0..repeat {
                        payload.extend_from_slice(&single);
                    }
                    self.send_terminal_pty_bytes(tab_key, payload, cx);
                }
            }
        } else if modes.alt_screen {
            let payload = encode_alt_screen_scroll_bytes(lines, modes.app_cursor);
            self.send_terminal_pty_bytes(tab_key, payload, cx);
        } else if let Some(session) = self.terminals.session_mut(tab_key) {
            session.engine_mut().scroll_display(lines);
            cx.notify();
        }
        cx.stop_propagation();
    }

    pub(super) fn render_terminal_surface(
        &self,
        theme: &Theme,
        selected_ws: &WorkspaceKey,
        active_tab: &TabRecord,
        window: &Window,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let tab_key = TabKey {
            machine: selected_ws.machine.clone(),
            tab_id: active_tab.tab_id,
        };
        let focused = self.terminal_focus.is_focused(window) && self.state.overlay().is_none();

        let (snapshot, mouse_reporting_active, attach_error) =
            if let Some(session) = self.terminals.session(&tab_key) {
                (
                    session
                        .engine()
                        .extract_render_snapshot(theme.terminal(), focused),
                    session.engine().mode_flags().mouse_mode != TerminalMouseReporting::None,
                    session.attachment().failure_reason().map(str::to_owned),
                )
            } else {
                let fallback_size = self
                    .terminal_metrics
                    .get()
                    .map_or_else(TerminalGridSize::default, |m| m.grid_size);
                (
                    TerminalRenderSnapshot {
                        size: fallback_size,
                        background: theme.terminal().background(),
                        bg_runs: Vec::new(),
                        text_rows: Vec::new(),
                        cursor: None,
                    },
                    false,
                    None,
                )
            };

        let entity_for_resize = cx.entity().downgrade();
        let tab_key_for_resize = tab_key.clone();
        let canvas = TerminalCanvasElement::new(
            snapshot,
            theme.typography().mono_family(),
            focused,
            mouse_reporting_active,
            self.terminal_metrics.clone(),
        )
        .on_resize(move |metrics, _window, cx| {
            if entity_for_resize
                .update(cx, |this, cx| {
                    this.handle_terminal_viewport_resize(tab_key_for_resize, metrics, cx);
                })
                .is_err()
            {
                // Window dropped before deferred resize ran.
            }
        });

        let key_for_keys = tab_key.clone();
        let key_for_left_down = tab_key.clone();
        let key_for_middle_down = tab_key.clone();
        let key_for_right_down = tab_key.clone();
        let key_for_move = tab_key.clone();
        let key_for_left_up = tab_key.clone();
        let key_for_left_up_out = tab_key.clone();
        let key_for_middle_up = tab_key.clone();
        let key_for_middle_up_out = tab_key.clone();
        let key_for_right_up = tab_key.clone();
        let key_for_right_up_out = tab_key.clone();
        let key_for_scroll = tab_key;

        let mut surface = div()
            .relative()
            .flex_1()
            .w_full()
            .min_h(Space::Zero.px())
            .overflow_hidden()
            .bg(theme.terminal().background_hsla())
            .track_focus(&self.terminal_focus)
            .on_key_down(cx.listener(move |this, event: &KeyDownEvent, window, cx| {
                this.handle_terminal_key_down(&key_for_keys, event, window, cx);
            }))
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(move |this, event: &MouseDownEvent, window, cx| {
                    this.handle_terminal_mouse_down(&key_for_left_down, event, window, cx);
                }),
            )
            .on_mouse_down(
                MouseButton::Middle,
                cx.listener(move |this, event: &MouseDownEvent, window, cx| {
                    this.handle_terminal_mouse_down(&key_for_middle_down, event, window, cx);
                }),
            )
            .on_mouse_down(
                MouseButton::Right,
                cx.listener(move |this, event: &MouseDownEvent, window, cx| {
                    this.handle_terminal_mouse_down(&key_for_right_down, event, window, cx);
                }),
            )
            .on_mouse_move(
                cx.listener(move |this, event: &MouseMoveEvent, window, cx| {
                    this.handle_terminal_mouse_move(&key_for_move, event, window, cx);
                }),
            )
            .on_mouse_up(
                MouseButton::Left,
                cx.listener(move |this, event: &MouseUpEvent, window, cx| {
                    this.handle_terminal_mouse_up(&key_for_left_up, event, window, cx);
                }),
            )
            .on_mouse_up_out(
                MouseButton::Left,
                cx.listener(move |this, event: &MouseUpEvent, window, cx| {
                    this.handle_terminal_mouse_up(&key_for_left_up_out, event, window, cx);
                }),
            )
            .on_mouse_up(
                MouseButton::Middle,
                cx.listener(move |this, event: &MouseUpEvent, window, cx| {
                    this.handle_terminal_mouse_up(&key_for_middle_up, event, window, cx);
                }),
            )
            .on_mouse_up_out(
                MouseButton::Middle,
                cx.listener(move |this, event: &MouseUpEvent, window, cx| {
                    this.handle_terminal_mouse_up(&key_for_middle_up_out, event, window, cx);
                }),
            )
            .on_mouse_up(
                MouseButton::Right,
                cx.listener(move |this, event: &MouseUpEvent, window, cx| {
                    this.handle_terminal_mouse_up(&key_for_right_up, event, window, cx);
                }),
            )
            .on_mouse_up_out(
                MouseButton::Right,
                cx.listener(move |this, event: &MouseUpEvent, window, cx| {
                    this.handle_terminal_mouse_up(&key_for_right_up_out, event, window, cx);
                }),
            )
            .on_scroll(cx.listener(move |this, event: &ScrollEvent, window, cx| {
                this.handle_terminal_scroll(&key_for_scroll, event, window, cx);
            }))
            .child(canvas);

        if let Some(reason) = attach_error {
            let error_bar = div()
                .absolute()
                .top(Space::Space2.px())
                .left(Space::Space2.px())
                .right(Space::Space2.px())
                .px(Space::Space3.px())
                .py(Space::Space2.px())
                .gap(Space::Space3.px())
                .rounded(Radius::Default.px())
                .border(Stroke::Thin.px())
                .border_color(theme.color(ColorToken::Danger))
                .bg(theme.color(ColorToken::DangerSoft))
                .shadow(theme.elevation(Elevation::Floating))
                .flex()
                .flex_row()
                .items_center()
                .justify_between()
                .on_mouse_down(MouseButton::Left, |_event, _window, cx| {
                    cx.stop_propagation();
                })
                .child(
                    styled_text(
                        div(),
                        theme,
                        FontRole::Ui,
                        TypeScale::Sm,
                        TypeWeight::Medium,
                    )
                    .flex_1()
                    .min_w(Space::Zero.px())
                    .text_color(theme.color(ColorToken::Danger))
                    .child(reason),
                )
                .child(
                    Button::new("terminal-attach-retry", "Retry")
                        .tone(ButtonTone::Secondary)
                        .on_click(cx.listener(|this, _event, window, cx| {
                            this.on_active_tab_changed(Some(window), true, cx);
                            cx.notify();
                        })),
                );
            surface = surface.child(error_bar);
        }

        surface
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn macos_bypass_shortcut_classifies_plain_cmd_c_and_cmd_v_only() {
        let base = TerminalKeyInput {
            key: "c".to_owned(),
            key_char: None,
            control: false,
            alt: false,
            shift: false,
            platform: true,
        };
        assert_eq!(
            classify_macos_bypass_shortcut(&base),
            Some(MacOsTerminalShortcut::Copy)
        );
        assert_eq!(
            classify_macos_bypass_shortcut(&TerminalKeyInput {
                key: "V".to_owned(),
                ..base.clone()
            }),
            Some(MacOsTerminalShortcut::Paste)
        );

        // Adding shift, alt, or control lets macOS Cmd chords propagate untouched.
        assert_eq!(
            classify_macos_bypass_shortcut(&TerminalKeyInput {
                shift: true,
                ..base.clone()
            }),
            None
        );
        assert_eq!(
            classify_macos_bypass_shortcut(&TerminalKeyInput {
                alt: true,
                ..base.clone()
            }),
            None
        );
        assert_eq!(
            classify_macos_bypass_shortcut(&TerminalKeyInput {
                control: true,
                ..base.clone()
            }),
            None
        );
        assert_eq!(
            classify_macos_bypass_shortcut(&TerminalKeyInput {
                key: "w".to_owned(),
                ..base
            }),
            None
        );
    }

    #[test]
    fn selection_kind_maps_click_counts_and_alt_screen_scroll_encodes_and_caps_cursor_keys() {
        assert_eq!(
            terminal_selection_kind_for_click_count(0),
            TerminalSelectionKind::Simple
        );
        assert_eq!(
            terminal_selection_kind_for_click_count(1),
            TerminalSelectionKind::Simple
        );
        assert_eq!(
            terminal_selection_kind_for_click_count(2),
            TerminalSelectionKind::Semantic
        );
        assert_eq!(
            terminal_selection_kind_for_click_count(3),
            TerminalSelectionKind::Lines
        );
        assert_eq!(
            terminal_selection_kind_for_click_count(5),
            TerminalSelectionKind::Lines
        );

        assert!(encode_alt_screen_scroll_bytes(0, false).is_empty());
        assert_eq!(encode_alt_screen_scroll_bytes(2, false), b"\x1b[A\x1b[A");
        assert_eq!(encode_alt_screen_scroll_bytes(2, true), b"\x1bOA\x1bOA");
        assert_eq!(
            encode_alt_screen_scroll_bytes(-3, false),
            b"\x1b[B\x1b[B\x1b[B"
        );
        assert_eq!(encode_alt_screen_scroll_bytes(-1, true), b"\x1bOB");

        // Large scroll flings cap cleanly at MAX_WHEEL_EVENTS_PER_SCROLL.
        let capped = encode_alt_screen_scroll_bytes(1_000, true);
        assert_eq!(capped.len(), 3 * MAX_WHEEL_EVENTS_PER_SCROLL as usize);
    }
}
