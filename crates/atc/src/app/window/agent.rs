//! Live GPUI Agent chat timeline view, shared Markdown block/inline renderer, text selection
//! with auto-copy on highlight, sticky-bottom streaming auto-scroll, and multi-line composer
//! keyboard/RPC wiring for [`AtcWindow`].

use {
    crate::{
        agent::{
            AgentEntryKey, AgentEventOutcome, AgentLoadAttemptId, AgentLoadCompletion,
            AgentTabLoadPhase, MarkdownAlignment, MarkdownBlock, MarkdownDocument, MarkdownSpan,
            parse_markdown, project_agent_turns, prompt_blocks_to_markdown,
        },
        app::{
            ComposerKeyOutcome, MachineReplica, MultiLineTextState, TabKey, WorkspaceKey,
            window::{AtcWindow, format_rpc_error_banner, styled_text},
        },
        components::{
            ActivityStatusIndicator, BannerKind, Button, ButtonTone, ChatComposer, ColorToken,
            Elevation, FontRole, IconName, IconSize, LayoutMetric, Radius, Space, Stroke, Theme,
            ToolCallRow, TypeScale, TypeWeight, clamp_cursor_to_char_boundary,
            format_harness_label, format_line_count_label, render_icon, render_icon_sized,
            split_tool_output_lines,
        },
    },
    atc_protocol::{
        ActivityStatus, AgentTimelineEntry, AgentUpdate, HarnessKind, PromptBlock, RequestOp,
        SeqNo, TabDetails, TabRecord,
    },
    core::ops::Range,
    gpui::{
        AnyElement, ClipboardItem, Context, Font, FontFeatures, FontStyle, FontWeight,
        InteractiveElement, IntoElement, KeyDownEvent, MouseButton, MouseDownEvent, MouseMoveEvent,
        MouseUpEvent, ParentElement, Pixels, Point, ScrollDelta, ScrollEvent, SharedString,
        StatefulInteractiveElement, StrikethroughStyle, Styled, StyledText, TextRun,
        UnderlineStyle, Window, div,
    },
};

/// Maximum automatic reload retries when `complete_load` returns
/// [`AgentLoadCompletion::NeedsReload`] (for example due to pending-buffer overflow).
const MAX_AGENT_LOAD_RETRIES: usize = 3;

/// Distance in pixels from the bottom edge within which scrolling down re-enables sticky-bottom
/// auto-scroll.
const STICKY_BOTTOM_TOLERANCE_PX: f32 = 8.0;

/// Active text highlight selection within one rendered selectable block of an Agent tab timeline.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentTextSelection {
    pub tab_key: TabKey,
    pub block_id: SharedString,
    pub anchor_byte: usize,
    pub head_byte: usize,
}

impl AgentTextSelection {
    /// Returns the normalized non-empty byte range (`start < end`) of this selection, if any.
    pub fn range(&self) -> Option<Range<usize>> {
        let start = self.anchor_byte.min(self.head_byte);
        let end = self.anchor_byte.max(self.head_byte);
        (start < end).then_some(start..end)
    }
}

/// Formats the centered empty-session placeholder matching `design/atc.fig` Frame `12` and
/// `docs/roadmap.md`.
pub fn format_fresh_agent_placeholder(harness: HarnessKind) -> String {
    format!(
        "Send a prompt to start this {} session",
        format_harness_label(harness)
    )
}

/// Collapses multi-line thought text into a concise single-line preview for collapsed `Thought`
/// timeline rows.
pub fn format_thought_preview(text: &str) -> String {
    let mut out = String::new();
    for word in text.split_whitespace() {
        if !out.is_empty() {
            out.push(' ');
        }
        out.push_str(word);
    }
    if out.is_empty() {
        "Thinking…".to_owned()
    } else {
        out
    }
}

/// Extracts a valid UTF-8 selected text slice from `text` bounded by `anchor` and `head`,
/// clamping both endpoints to character boundaries and returning `None` when empty.
pub fn extract_selected_slice(text: &str, anchor: usize, head: usize) -> Option<&str> {
    let a = clamp_cursor_to_char_boundary(text, anchor);
    let h = clamp_cursor_to_char_boundary(text, head);
    let start = a.min(h);
    let end = a.max(h);
    (start < end).then(|| text.get(start..end)).flatten()
}

/// Returns `true` when the keystroke is the platform clipboard copy shortcut (`Cmd+C` on macOS,
/// `Ctrl+C` on Linux) without extra modifiers.
pub fn is_agent_copy_shortcut(
    key: &str,
    shift: bool,
    alt: bool,
    ctrl: bool,
    platform: bool,
    is_macos: bool,
) -> bool {
    if shift || alt || !key.eq_ignore_ascii_case("c") {
        return false;
    }
    if is_macos {
        platform && !ctrl
    } else {
        ctrl && !platform
    }
}

/// Determines whether a scroll gesture on the Agent timeline should update `sticky_bottom`.
///
/// In GPUI `0.3.0`, `div`'s built-in scroll listener runs before bubble-phase `.on_scroll`
/// callbacks and has already updated `offset_y_px` (unclamped). Positive `delta_y_px` scrolls
/// upward toward earlier messages and clamped `offset_y_px` lies in `[-max_offset_y_px, 0.0]`.
pub fn resolve_sticky_bottom_after_scroll(
    delta_y_px: f32,
    offset_y_px: f32,
    max_offset_y_px: f32,
) -> Option<bool> {
    if !delta_y_px.is_finite() || !offset_y_px.is_finite() || !max_offset_y_px.is_finite() {
        return None;
    }
    let max_y = max_offset_y_px.max(0.0);
    if max_y <= 0.0 {
        return None;
    }
    if delta_y_px > 0.0 {
        return Some(false);
    }
    if delta_y_px < 0.0 {
        let clamped_offset_y = offset_y_px.clamp(-max_y, 0.0);
        if (-clamped_offset_y) + STICKY_BOTTOM_TOLERANCE_PX >= max_y {
            return Some(true);
        }
    }
    None
}

/// Resolves whether a spinner and which placeholder message to display when an Agent tab has no
/// rendered timeline entries yet (`loaded_snapshot` is `None` or empty).
pub fn resolve_empty_timeline_placeholder(
    phase: &AgentTabLoadPhase,
    prompt_count: u64,
    host_online: bool,
    harness: HarnessKind,
) -> (bool, String) {
    if prompt_count > 0 {
        if !host_online {
            return (false, "Host offline — conversation unavailable".to_owned());
        }
        if matches!(phase, AgentTabLoadPhase::Failed { .. }) {
            return (false, "Unable to load conversation".to_owned());
        }
        if matches!(
            phase,
            AgentTabLoadPhase::Loading { .. } | AgentTabLoadPhase::Unloaded
        ) {
            return (true, "Loading conversation…".to_owned());
        }
    }
    (false, format_fresh_agent_placeholder(harness))
}

/// Concatenates `spans` into one UTF-8 string and builds exact-length GPUI [`TextRun`] entries
/// applying bold, italic, strikethrough, inline code, link styling, and an optional overlaid
/// [`ColorToken::Selection`] highlight range split safely on UTF-8 character boundaries.
pub fn build_styled_runs_from_markdown_spans(
    spans: &[MarkdownSpan],
    theme: &Theme,
    base_weight: TypeWeight,
    base_color: ColorToken,
    selection: Option<Range<usize>>,
) -> (String, Vec<TextRun>) {
    let total_len: usize = spans.iter().map(|span| span.text.len()).sum();
    let mut full_text = String::with_capacity(total_len);
    for span in spans {
        full_text.push_str(&span.text);
    }

    let clamped_selection = selection.and_then(|sel| {
        let start = clamp_cursor_to_char_boundary(&full_text, sel.start);
        let end = clamp_cursor_to_char_boundary(&full_text, sel.end);
        (start < end).then_some(start..end)
    });

    let selection_bg = theme.color(ColorToken::Selection);
    let mut runs = Vec::with_capacity(spans.len().saturating_add(2));
    let mut offset = 0usize;

    for span in spans {
        if span.text.is_empty() {
            continue;
        }
        let span_start = offset;
        let span_end = offset + span.text.len();
        offset = span_end;

        let role = if span.style.code {
            FontRole::Mono
        } else {
            FontRole::Ui
        };
        let font = Font {
            family: theme.typography().family(role),
            features: FontFeatures::default(),
            fallbacks: None,
            weight: if span.style.bold {
                FontWeight::BOLD
            } else {
                base_weight.font_weight()
            },
            style: if span.style.italic {
                FontStyle::Italic
            } else {
                FontStyle::Normal
            },
        };
        let color = if span.style.link_url.is_some() {
            theme.color(ColorToken::Accent)
        } else if span.style.code {
            theme.color(ColorToken::CodeInlineInk)
        } else {
            theme.color(base_color)
        };
        let base_bg = span
            .style
            .code
            .then(|| theme.color(ColorToken::CodeInlineBg));
        let underline = span.style.link_url.is_some().then(|| UnderlineStyle {
            thickness: Stroke::Thin.px(),
            color: Some(color),
            wavy: false,
        });
        let strikethrough = span.style.strikethrough.then(|| StrikethroughStyle {
            thickness: Stroke::Thin.px(),
            color: Some(color),
        });

        push_maybe_selected_runs(
            &mut runs,
            span_start..span_end,
            clamped_selection.as_ref(),
            &font,
            color,
            base_bg,
            selection_bg,
            underline,
            strikethrough,
        );
    }

    (full_text, runs)
}

/// Builds GPUI [`TextRun`] entries for a uniform-style selectable text block (`CodeBlock` line,
/// `ToolCall` output line, or expanded `Thought` text) with optional [`ColorToken::Selection`]
/// highlight splitting.
pub fn build_plain_text_runs(
    text: &str,
    theme: &Theme,
    role: FontRole,
    weight: TypeWeight,
    italic: bool,
    color_token: ColorToken,
    selection: Option<Range<usize>>,
) -> Vec<TextRun> {
    if text.is_empty() {
        return Vec::new();
    }
    let clamped_selection = selection.and_then(|sel| {
        let start = clamp_cursor_to_char_boundary(text, sel.start);
        let end = clamp_cursor_to_char_boundary(text, sel.end);
        (start < end).then_some(start..end)
    });
    let font = Font {
        family: theme.typography().family(role),
        features: FontFeatures::default(),
        fallbacks: None,
        weight: weight.font_weight(),
        style: if italic {
            FontStyle::Italic
        } else {
            FontStyle::Normal
        },
    };
    let color = theme.color(color_token);
    let selection_bg = theme.color(ColorToken::Selection);
    let mut runs = Vec::with_capacity(3);
    push_maybe_selected_runs(
        &mut runs,
        0..text.len(),
        clamped_selection.as_ref(),
        &font,
        color,
        None,
        selection_bg,
        None,
        None,
    );
    runs
}

fn push_maybe_selected_runs(
    runs: &mut Vec<TextRun>,
    span_range: Range<usize>,
    selection: Option<&Range<usize>>,
    font: &Font,
    color: gpui::Hsla,
    base_bg: Option<gpui::Hsla>,
    selection_bg: gpui::Hsla,
    underline: Option<UnderlineStyle>,
    strikethrough: Option<StrikethroughStyle>,
) {
    let make_run = |len: usize, bg: Option<gpui::Hsla>| TextRun {
        len,
        font: font.clone(),
        color,
        background_color: bg,
        underline,
        strikethrough,
    };

    let Some(sel) = selection else {
        runs.push(make_run(span_range.end - span_range.start, base_bg));
        return;
    };

    let overlap_start = span_range.start.max(sel.start);
    let overlap_end = span_range.end.min(sel.end);
    if overlap_start >= overlap_end {
        runs.push(make_run(span_range.end - span_range.start, base_bg));
        return;
    }

    if overlap_start > span_range.start {
        runs.push(make_run(overlap_start - span_range.start, base_bg));
    }
    runs.push(make_run(overlap_end - overlap_start, Some(selection_bg)));
    if span_range.end > overlap_end {
        runs.push(make_run(span_range.end - overlap_end, base_bg));
    }
}

impl AtcWindow {
    /// Returns the [`TabKey`] of the active session tab if it is an `Agent` tab.
    pub(super) fn active_agent_tab_key(&self) -> Option<TabKey> {
        let ws = self.state.selected_workspace()?;
        let tab = self.state.active_tab()?;
        matches!(tab.details, TabDetails::Agent(_)).then(|| TabKey {
            machine: ws.machine.clone(),
            tab_id: tab.tab_id,
        })
    }

    /// Returns the effective [`ActivityStatus`] for `tab_key`, preferring the live
    /// [`crate::agent::AgentTabStore`] snapshot and falling back to [`crate::app::AppState`].
    fn effective_agent_status(&self, tab_key: &TabKey) -> Option<ActivityStatus> {
        if let Some(snapshot) = self.agents.snapshot(tab_key) {
            return Some(snapshot.status);
        }
        self.state
            .machine(&tab_key.machine)
            .and_then(MachineReplica::snapshot)
            .and_then(|snap| snap.tabs.iter().find(|tab| tab.tab_id == tab_key.tab_id))
            .and_then(|tab| match &tab.details {
                TabDetails::Agent(meta) => Some(meta.status),
                TabDetails::Terminal => None,
            })
    }

    /// Routes one live `DaemonEvent::AgentUpdated` delta into [`Self::agents`] and maintains
    /// sticky-bottom scrolling when the updated tab is currently viewed.
    pub(super) fn handle_agent_updated_event(
        &mut self,
        tab_key: &TabKey,
        seq: SeqNo,
        update: &AgentUpdate,
    ) {
        match self.agents.apply_agent_event(tab_key, seq, update) {
            AgentEventOutcome::Applied => {
                if self.active_agent_tab_key().as_ref() == Some(tab_key)
                    && self.agents.sticky_bottom(tab_key)
                {
                    self.agent_timeline_scroll.scroll_to_bottom();
                }
            },
            AgentEventOutcome::NeedsReload
            | AgentEventOutcome::Buffered
            | AgentEventOutcome::IgnoredDuplicate
            | AgentEventOutcome::IgnoredUnloaded => {},
        }
    }

    /// Resets transient selection and scroll-handle state whenever the active Agent tab changes.
    pub(super) fn sync_active_agent_view_state(&mut self) {
        let active_agent = self.active_agent_tab_key();
        if active_agent != self.last_active_agent_tab {
            self.last_active_agent_tab = active_agent.clone();
            self.agent_selection = None;
            self.agent_selecting = false;
            self.agent_text_layouts.borrow_mut().clear();
            self.agent_timeline_scroll = gpui::ScrollHandle::new();
            if let Some(tab_key) = active_agent
                && self.agents.sticky_bottom(&tab_key)
            {
                self.agent_timeline_scroll.scroll_to_bottom();
            }
        }
    }

    /// Ensures the currently active `Agent` tab's transcript has been loaded via
    /// `BridgeHandle::get_agent_tab_state`.
    pub(super) fn ensure_active_agent_loaded(
        &mut self,
        retry_failed: bool,
        cx: &mut Context<Self>,
    ) {
        let Some(tab_key) = self.active_agent_tab_key() else {
            return;
        };
        let is_online = self
            .state
            .machine(&tab_key.machine)
            .is_some_and(MachineReplica::is_online);
        if !is_online {
            return;
        }
        let Some(attempt) = self.agents.ensure_viewed(&tab_key, retry_failed) else {
            return;
        };
        self.spawn_agent_load_task(tab_key, attempt, MAX_AGENT_LOAD_RETRIES, cx);
    }

    fn spawn_agent_load_task(
        &mut self,
        tab_key: TabKey,
        attempt: AgentLoadAttemptId,
        remaining_retries: usize,
        cx: &mut Context<Self>,
    ) {
        let bridge = self.bridge.clone();
        cx.spawn(async move |this, cx| {
            let result = bridge
                .get_agent_tab_state(&tab_key.machine, tab_key.tab_id)
                .await;
            if this
                .update(cx, |window_state, cx| match result {
                    Ok(sequenced_state) => {
                        match window_state
                            .agents
                            .complete_load(&tab_key, attempt, sequenced_state)
                        {
                            AgentLoadCompletion::Loaded => {
                                if window_state.active_agent_tab_key().as_ref() == Some(&tab_key)
                                    && window_state.agents.sticky_bottom(&tab_key)
                                {
                                    window_state.agent_timeline_scroll.scroll_to_bottom();
                                }
                                cx.notify();
                            },
                            AgentLoadCompletion::NeedsReload => {
                                let is_active =
                                    window_state.active_agent_tab_key().as_ref() == Some(&tab_key);
                                let is_online = window_state
                                    .state
                                    .machine(&tab_key.machine)
                                    .is_some_and(MachineReplica::is_online);
                                if !is_active || !is_online {
                                    cx.notify();
                                } else if remaining_retries > 0 {
                                    if let Some(next_attempt) =
                                        window_state.agents.ensure_viewed(&tab_key, false)
                                    {
                                        window_state.spawn_agent_load_task(
                                            tab_key,
                                            next_attempt,
                                            remaining_retries - 1,
                                            cx,
                                        );
                                    }
                                } else {
                                    let msg = "Failed to synchronize agent transcript after multiple attempts";
                                    if let Some(next_attempt) =
                                        window_state.agents.ensure_viewed(&tab_key, false)
                                    {
                                        let _ = window_state.agents.fail_load(
                                            &tab_key,
                                            next_attempt,
                                            msg,
                                        );
                                    }
                                    window_state.push_banner(BannerKind::Error, msg, cx);
                                }
                            },
                            AgentLoadCompletion::IgnoredStale => {},
                        }
                    },
                    Err(err) => {
                        let msg = format_rpc_error_banner("load agent conversation", &err);
                        if window_state.agents.fail_load(&tab_key, attempt, msg.clone()) {
                            window_state.push_banner(BannerKind::Error, &msg, cx);
                        }
                    },
                })
                .is_err()
            {
                // Window closed before GetAgentTabState completed.
            }
        })
        .detach();
    }

    fn submit_agent_prompt(&mut self, tab_key: &TabKey, cx: &mut Context<Self>) {
        let is_online = self
            .state
            .machine(&tab_key.machine)
            .is_some_and(MachineReplica::is_online);
        if !is_online || self.agents.submitting_prompt(tab_key) {
            return;
        }
        if matches!(
            self.effective_agent_status(tab_key),
            Some(ActivityStatus::Working) | None
        ) {
            return;
        }
        let Some(text) = self
            .agents
            .composer_draft(tab_key)
            .filter(|draft| !draft.is_blank())
            .map(|draft| draft.text().to_owned())
        else {
            return;
        };

        self.agents.set_submitting_prompt(tab_key, true);
        let session_epoch = self.machine_session_epoch(&tab_key.machine);
        let bridge = self.bridge.clone();
        let tab_key_for_task = tab_key.clone();
        cx.notify();

        cx.spawn(async move |this, cx| {
            let op = RequestOp::SendAgentPrompt {
                tab_id: tab_key_for_task.tab_id,
                blocks: vec![PromptBlock::Text { text }],
            };
            let result = bridge.call(&tab_key_for_task.machine, op).await;
            if this
                .update(cx, |window_state, cx| {
                    if window_state.machine_session_epoch(&tab_key_for_task.machine)
                        != session_epoch
                    {
                        return;
                    }
                    if let Some(session) = window_state.agents.session_mut(&tab_key_for_task) {
                        session.set_submitting_prompt(false);
                    }
                    match result {
                        Ok(_) => {
                            if let Some(session) =
                                window_state.agents.session_mut(&tab_key_for_task)
                            {
                                session.composer_draft_mut().clear();
                                session.set_sticky_bottom(true);
                            }
                            if window_state.active_agent_tab_key().as_ref()
                                == Some(&tab_key_for_task)
                            {
                                window_state.agent_timeline_scroll.scroll_to_bottom();
                            }
                            cx.notify();
                        },
                        Err(err) => {
                            // Preserve `composer_draft` verbatim on error so the user never loses
                            // their prompt text.
                            let msg = format_rpc_error_banner("send prompt", &err);
                            window_state.push_banner(BannerKind::Error, &msg, cx);
                        },
                    }
                })
                .is_err()
            {
                // Window closed before SendAgentPrompt completed.
            }
        })
        .detach();
    }

    fn cancel_agent_turn(&mut self, tab_key: &TabKey, cx: &mut Context<Self>) {
        let is_online = self
            .state
            .machine(&tab_key.machine)
            .is_some_and(MachineReplica::is_online);
        if !is_online || self.agents.cancelling_turn(tab_key) {
            return;
        }
        if self.effective_agent_status(tab_key) != Some(ActivityStatus::Working) {
            return;
        }

        self.agents.set_cancelling_turn(tab_key, true);
        let session_epoch = self.machine_session_epoch(&tab_key.machine);
        let bridge = self.bridge.clone();
        let tab_key_for_task = tab_key.clone();
        cx.notify();

        cx.spawn(async move |this, cx| {
            let op = RequestOp::CancelAgentTurn {
                tab_id: tab_key_for_task.tab_id,
            };
            let result = bridge.call(&tab_key_for_task.machine, op).await;
            if this
                .update(cx, |window_state, cx| {
                    if window_state.machine_session_epoch(&tab_key_for_task.machine)
                        != session_epoch
                    {
                        return;
                    }
                    if let Some(session) = window_state.agents.session_mut(&tab_key_for_task) {
                        session.set_cancelling_turn(false);
                    }
                    match result {
                        Ok(_) => cx.notify(),
                        Err(err) => {
                            let msg = format_rpc_error_banner("cancel turn", &err);
                            window_state.push_banner(BannerKind::Error, &msg, cx);
                        },
                    }
                })
                .is_err()
            {
                // Window closed before CancelAgentTurn completed.
            }
        })
        .detach();
    }

    fn handle_composer_key_down(
        &mut self,
        tab_key: &TabKey,
        event: &KeyDownEvent,
        _window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.state.overlay().is_some() {
            return;
        }

        let key = event.keystroke.key.as_str();
        let key_char = event.keystroke.key_char.as_deref();
        let mods = &event.keystroke.modifiers;

        if key == "escape" {
            return;
        }

        if self.agents.submitting_prompt(tab_key) {
            // Avoid mutating the pending draft while `SendAgentPrompt` is in flight so a
            // completion clear cannot discard freshly typed characters.
            if !mods.platform && !mods.control {
                cx.stop_propagation();
            }
            return;
        }

        let outcome = self.agents.composer_draft_mut(tab_key).apply_keystroke(
            key,
            key_char,
            mods.shift,
            mods.control,
            mods.platform,
        );

        match outcome {
            ComposerKeyOutcome::Edited
            | ComposerKeyOutcome::CursorMoved
            | ComposerKeyOutcome::SelectAll => {
                cx.stop_propagation();
                cx.notify();
            },
            ComposerKeyOutcome::Submit => {
                cx.stop_propagation();
                self.submit_agent_prompt(tab_key, cx);
            },
            ComposerKeyOutcome::Copy => {
                let composer_selected = self
                    .agents
                    .composer_draft(tab_key)
                    .and_then(|draft| draft.selected_text().map(str::to_owned));
                if let Some(selected) = composer_selected {
                    cx.write_to_clipboard(ClipboardItem::new_string(selected));
                    self.push_banner(BannerKind::Info, "Copied to clipboard", cx);
                    cx.stop_propagation();
                } else if self.copy_agent_timeline_selection(tab_key, cx) {
                    cx.stop_propagation();
                }
            },
            ComposerKeyOutcome::Cut => {
                if let Some(cut) = self.agents.composer_draft_mut(tab_key).take_selected_text() {
                    cx.write_to_clipboard(ClipboardItem::new_string(cut));
                    self.push_banner(BannerKind::Info, "Copied to clipboard", cx);
                    cx.notify();
                }
                cx.stop_propagation();
            },
            ComposerKeyOutcome::Paste => {
                if let Some(pasted) = cx.read_from_clipboard().and_then(|item| item.text()) {
                    self.agents.composer_draft_mut(tab_key).insert_str(&pasted);
                    cx.notify();
                }
                cx.stop_propagation();
            },
            ComposerKeyOutcome::Ignored => {},
        }
    }

    /// Handles `Cmd+C` (macOS) / `Ctrl+C` (Linux) when the window root receives a copy shortcut
    /// while an Agent tab has an active timeline selection.
    pub(super) fn handle_agent_root_copy_shortcut(
        &mut self,
        event: &KeyDownEvent,
        cx: &mut Context<Self>,
    ) -> bool {
        let mods = &event.keystroke.modifiers;
        if !is_agent_copy_shortcut(
            event.keystroke.key.as_str(),
            mods.shift,
            mods.alt,
            mods.control,
            mods.platform,
            cfg!(target_os = "macos"),
        ) {
            return false;
        }
        let Some(tab_key) = self.active_agent_tab_key() else {
            return false;
        };
        self.copy_agent_timeline_selection(&tab_key, cx)
    }

    fn copy_agent_timeline_selection(&mut self, tab_key: &TabKey, cx: &mut Context<Self>) -> bool {
        let selected_text = {
            let Some(sel) = self
                .agent_selection
                .as_ref()
                .filter(|sel| sel.tab_key == *tab_key)
            else {
                return false;
            };
            let layouts = self.agent_text_layouts.borrow();
            let Some((text, _)) = layouts.get(&sel.block_id) else {
                return false;
            };
            extract_selected_slice(text, sel.anchor_byte, sel.head_byte).map(str::to_owned)
        };
        let Some(text) = selected_text else {
            return false;
        };
        cx.write_to_clipboard(ClipboardItem::new_string(text));
        self.push_banner(BannerKind::Info, "Copied to clipboard", cx);
        true
    }

    fn lookup_block_byte_index(
        &self,
        block_id: &SharedString,
        position: Point<Pixels>,
    ) -> Option<usize> {
        let layouts = self.agent_text_layouts.borrow();
        let (text, layout) = layouts.get(block_id)?;
        let raw_idx = match layout.index_for_position(position) {
            Ok(idx) | Err(idx) => idx,
        };
        Some(clamp_cursor_to_char_boundary(text, raw_idx))
    }

    fn begin_agent_text_selection(
        &mut self,
        tab_key: &TabKey,
        block_id: &SharedString,
        position: Point<Pixels>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.state.overlay().is_none() {
            window.focus(&self.focus_handle, cx);
        }
        let Some(byte_idx) = self.lookup_block_byte_index(block_id, position) else {
            return;
        };
        self.agent_selection = Some(AgentTextSelection {
            tab_key: tab_key.clone(),
            block_id: block_id.clone(),
            anchor_byte: byte_idx,
            head_byte: byte_idx,
        });
        self.agent_selecting = true;
        cx.notify();
    }

    fn update_agent_text_selection(
        &mut self,
        tab_key: &TabKey,
        position: Point<Pixels>,
        cx: &mut Context<Self>,
    ) {
        if !self.agent_selecting {
            return;
        }
        let block_id = match self.agent_selection.as_ref() {
            Some(sel) if sel.tab_key == *tab_key => sel.block_id.clone(),
            _ => {
                self.agent_selecting = false;
                return;
            },
        };
        let Some(byte_idx) = self.lookup_block_byte_index(&block_id, position) else {
            return;
        };
        if let Some(sel) = self.agent_selection.as_mut()
            && sel.head_byte != byte_idx
        {
            sel.head_byte = byte_idx;
            cx.notify();
        }
    }

    fn finish_agent_text_selection(
        &mut self,
        tab_key: &TabKey,
        position: Point<Pixels>,
        cx: &mut Context<Self>,
    ) {
        if !self.agent_selecting {
            return;
        }
        self.agent_selecting = false;
        let block_id = match self.agent_selection.as_ref() {
            Some(sel) if sel.tab_key == *tab_key => sel.block_id.clone(),
            _ => return,
        };
        if let Some(byte_idx) = self.lookup_block_byte_index(&block_id, position)
            && let Some(sel) = self.agent_selection.as_mut()
        {
            sel.head_byte = byte_idx;
        }
        let _ = self.copy_agent_timeline_selection(tab_key, cx);
        cx.notify();
    }

    fn handle_agent_timeline_scroll(
        &mut self,
        tab_key: &TabKey,
        event: &ScrollEvent,
        _window: &mut Window,
        _cx: &mut Context<Self>,
    ) {
        let line_height_px = f32::from(TypeScale::Md.relaxed_line_height());
        let delta_y_px = match event.delta {
            ScrollDelta::Lines(delta) => delta.y * line_height_px,
            ScrollDelta::Pixels(delta) => f32::from(delta.y),
        };
        let offset_y_px = f32::from(self.agent_timeline_scroll.offset().y);
        let max_offset_y_px = f32::from(self.agent_timeline_scroll.max_offset().y);

        if let Some(next_sticky) =
            resolve_sticky_bottom_after_scroll(delta_y_px, offset_y_px, max_offset_y_px)
        {
            self.agents.set_sticky_bottom(tab_key, next_sticky);
        }
    }

    fn active_selection_for_block(
        &self,
        tab_key: &TabKey,
        block_id: &SharedString,
    ) -> Option<Range<usize>> {
        self.agent_selection
            .as_ref()
            .filter(|sel| sel.tab_key == *tab_key && sel.block_id == *block_id)
            .and_then(AgentTextSelection::range)
    }

    fn render_selectable_text_block(
        &self,
        tab_key: &TabKey,
        block_id: SharedString,
        text: String,
        runs: Vec<TextRun>,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        if text.is_empty() {
            return div().into_any_element();
        }
        let styled = StyledText::new(text.clone()).with_runs(runs);
        let layout = styled.layout().clone();
        let _ = self
            .agent_text_layouts
            .borrow_mut()
            .insert(block_id.clone(), (text, layout));

        let key_for_down = tab_key.clone();
        let id_for_down = block_id;

        div()
            .w_full()
            .min_w(Space::Zero.px())
            .cursor_text()
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(move |this, event: &MouseDownEvent, window, cx| {
                    this.begin_agent_text_selection(
                        &key_for_down,
                        &id_for_down,
                        event.position,
                        window,
                        cx,
                    );
                    cx.stop_propagation();
                }),
            )
            .child(styled)
            .into_any_element()
    }

    fn render_markdown_document(
        &self,
        theme: &Theme,
        tab_key: &TabKey,
        id_prefix: &str,
        doc: &MarkdownDocument,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        self.render_markdown_blocks(theme, tab_key, id_prefix, &doc.blocks, cx)
    }

    fn render_markdown_blocks(
        &self,
        theme: &Theme,
        tab_key: &TabKey,
        id_prefix: &str,
        blocks: &[MarkdownBlock],
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let mut container = div()
            .w_full()
            .min_w(Space::Zero.px())
            .flex()
            .flex_col()
            .gap(Space::Space2.px());

        for (idx, block) in blocks.iter().enumerate() {
            let block_prefix = format!("{id_prefix}-b{idx}");
            container = container.child(self.render_markdown_block(
                theme,
                tab_key,
                &block_prefix,
                block,
                cx,
            ));
        }

        container.into_any_element()
    }

    fn render_markdown_block(
        &self,
        theme: &Theme,
        tab_key: &TabKey,
        block_prefix: &str,
        block: &MarkdownBlock,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        match block {
            MarkdownBlock::Paragraph(spans) => {
                let block_id = SharedString::from(format!("{block_prefix}-p"));
                let selection = self.active_selection_for_block(tab_key, &block_id);
                let (text, runs) = build_styled_runs_from_markdown_spans(
                    spans,
                    theme,
                    TypeWeight::Regular,
                    ColorToken::Ink,
                    selection,
                );
                div()
                    .w_full()
                    .font_family(theme.typography().family(FontRole::Ui))
                    .text_size(TypeScale::Md.font_size())
                    .line_height(TypeScale::Md.relaxed_line_height())
                    .text_color(theme.color(ColorToken::Ink))
                    .child(self.render_selectable_text_block(tab_key, block_id, text, runs, cx))
                    .into_any_element()
            },

            MarkdownBlock::Heading { level, spans } => {
                let scale = if *level <= 2 {
                    TypeScale::Lg
                } else {
                    TypeScale::Md
                };
                let block_id = SharedString::from(format!("{block_prefix}-h{level}"));
                let selection = self.active_selection_for_block(tab_key, &block_id);
                let (text, runs) = build_styled_runs_from_markdown_spans(
                    spans,
                    theme,
                    TypeWeight::Semibold,
                    ColorToken::Ink,
                    selection,
                );
                div()
                    .w_full()
                    .pt(Space::Space1.px())
                    .font_family(theme.typography().family(FontRole::Ui))
                    .text_size(scale.font_size())
                    .line_height(scale.relaxed_line_height())
                    .font_weight(TypeWeight::Semibold.font_weight())
                    .text_color(theme.color(ColorToken::Ink))
                    .child(self.render_selectable_text_block(tab_key, block_id, text, runs, cx))
                    .into_any_element()
            },

            MarkdownBlock::BlockQuote(inner) => div()
                .w_full()
                .flex()
                .flex_row()
                .rounded(Radius::Default.px())
                .overflow_hidden()
                .bg(theme.color(ColorToken::Surface))
                .child(
                    div()
                        .w(LayoutMetric::BlockQuoteBarW.px())
                        .flex_shrink_0()
                        .bg(theme.color(ColorToken::Accent)),
                )
                .child(
                    div()
                        .flex_1()
                        .min_w(Space::Zero.px())
                        .px(Space::Space3.px())
                        .py(Space::Space2.px())
                        .child(self.render_markdown_blocks(
                            theme,
                            tab_key,
                            &format!("{block_prefix}-bq"),
                            inner,
                            cx,
                        )),
                )
                .into_any_element(),

            MarkdownBlock::List {
                ordered_start,
                items,
            } => {
                let mut list = div()
                    .w_full()
                    .pl(Space::Space2.px())
                    .flex()
                    .flex_col()
                    .gap(Space::Space1.px());

                for (item_idx, item) in items.iter().enumerate() {
                    let marker = match item.checked {
                        Some(true) => styled_text(
                            div(),
                            theme,
                            FontRole::Mono,
                            TypeScale::Sm,
                            TypeWeight::Medium,
                        )
                        .line_height(TypeScale::Md.relaxed_line_height())
                        .text_color(theme.color(ColorToken::Success))
                        .child("[x]"),
                        Some(false) => styled_text(
                            div(),
                            theme,
                            FontRole::Mono,
                            TypeScale::Sm,
                            TypeWeight::Medium,
                        )
                        .line_height(TypeScale::Md.relaxed_line_height())
                        .text_color(theme.color(ColorToken::InkSubtle))
                        .child("[ ]"),
                        None => {
                            let label = match ordered_start {
                                Some(start) => {
                                    format!("{}.", start.saturating_add(item_idx as u64))
                                },
                                None => "•".to_owned(),
                            };
                            styled_text(
                                div(),
                                theme,
                                FontRole::Ui,
                                TypeScale::Md,
                                TypeWeight::Regular,
                            )
                            .line_height(TypeScale::Md.relaxed_line_height())
                            .text_color(theme.color(ColorToken::InkMuted))
                            .child(label)
                        },
                    };

                    let row = div()
                        .w_full()
                        .flex()
                        .flex_row()
                        .items_start()
                        .gap(Space::Space2.px())
                        .child(marker.flex_shrink_0())
                        .child(div().flex_1().min_w(Space::Zero.px()).child(
                            self.render_markdown_blocks(
                                theme,
                                tab_key,
                                &format!("{block_prefix}-li{item_idx}"),
                                &item.blocks,
                                cx,
                            ),
                        ));
                    list = list.child(row);
                }

                list.into_any_element()
            },

            MarkdownBlock::CodeBlock { language, lines } => {
                let header_label = language.as_deref().unwrap_or("code").to_owned();
                let header = styled_text(
                    div(),
                    theme,
                    FontRole::Mono,
                    TypeScale::Sm,
                    TypeWeight::Regular,
                )
                .w_full()
                .px(Space::Space3.px())
                .py(Space::Space1.px())
                .bg(theme.color(ColorToken::Chrome))
                .border_b(Stroke::Thin.px())
                .border_color(theme.color(ColorToken::Border))
                .text_color(theme.color(ColorToken::InkMuted))
                .flex()
                .flex_row()
                .items_center()
                .justify_between()
                .child(header_label)
                .child(format_line_count_label(lines.len()));

                let line_refs: Vec<&str> = lines.iter().map(String::as_str).collect();
                let body = self.render_numbered_selectable_code_rows(
                    theme,
                    tab_key,
                    &format!("{block_prefix}-code"),
                    &line_refs,
                    cx,
                );

                div()
                    .w_full()
                    .rounded(Radius::Default.px())
                    .border(Stroke::Thin.px())
                    .border_color(theme.color(ColorToken::Border))
                    .bg(theme.color(ColorToken::Canvas))
                    .overflow_hidden()
                    .flex()
                    .flex_col()
                    .child(header)
                    .child(body)
                    .into_any_element()
            },

            MarkdownBlock::Table {
                alignments,
                header,
                rows,
            } => {
                let mut table = div()
                    .w_full()
                    .rounded(Radius::Default.px())
                    .border(Stroke::Thin.px())
                    .border_color(theme.color(ColorToken::Border))
                    .bg(theme.color(ColorToken::Canvas))
                    .overflow_hidden()
                    .flex()
                    .flex_col();

                if !header.is_empty() {
                    let mut header_row = div()
                        .w_full()
                        .bg(theme.color(ColorToken::Chrome))
                        .border_b(Stroke::Thin.px())
                        .border_color(theme.color(ColorToken::Border))
                        .flex()
                        .flex_row();

                    for (col_idx, cell_spans) in header.iter().enumerate() {
                        let block_id = SharedString::from(format!("{block_prefix}-th-{col_idx}"));
                        let selection = self.active_selection_for_block(tab_key, &block_id);
                        let (text, runs) = build_styled_runs_from_markdown_spans(
                            cell_spans,
                            theme,
                            TypeWeight::Semibold,
                            ColorToken::Ink,
                            selection,
                        );
                        let alignment = alignments
                            .get(col_idx)
                            .copied()
                            .unwrap_or(MarkdownAlignment::None);
                        let mut cell = styled_text(
                            div(),
                            theme,
                            FontRole::Ui,
                            TypeScale::Sm,
                            TypeWeight::Semibold,
                        )
                        .flex_1()
                        .min_w(Space::Zero.px())
                        .px(Space::Space2.px())
                        .py(Space::Space1.px())
                        .text_color(theme.color(ColorToken::Ink))
                        .flex()
                        .flex_row()
                        .items_center();

                        cell = apply_table_alignment(cell, alignment);
                        if col_idx > 0 {
                            cell = cell
                                .border_l(Stroke::Thin.px())
                                .border_color(theme.color(ColorToken::Border));
                        }
                        cell = cell.child(
                            self.render_selectable_text_block(tab_key, block_id, text, runs, cx),
                        );
                        header_row = header_row.child(cell);
                    }
                    table = table.child(header_row);
                }

                for (row_idx, row_cells) in rows.iter().enumerate() {
                    let row_bg = if row_idx % 2 == 0 {
                        ColorToken::Canvas
                    } else {
                        ColorToken::Surface
                    };
                    let mut body_row = div().w_full().bg(theme.color(row_bg)).flex().flex_row();

                    if row_idx > 0 {
                        body_row = body_row
                            .border_t(Stroke::Thin.px())
                            .border_color(theme.color(ColorToken::Border));
                    }

                    for (col_idx, cell_spans) in row_cells.iter().enumerate() {
                        let block_id =
                            SharedString::from(format!("{block_prefix}-td-{row_idx}-{col_idx}"));
                        let selection = self.active_selection_for_block(tab_key, &block_id);
                        let (text, runs) = build_styled_runs_from_markdown_spans(
                            cell_spans,
                            theme,
                            TypeWeight::Regular,
                            ColorToken::Ink,
                            selection,
                        );
                        let alignment = alignments
                            .get(col_idx)
                            .copied()
                            .unwrap_or(MarkdownAlignment::None);
                        let mut cell = styled_text(
                            div(),
                            theme,
                            FontRole::Ui,
                            TypeScale::Sm,
                            TypeWeight::Regular,
                        )
                        .flex_1()
                        .min_w(Space::Zero.px())
                        .px(Space::Space2.px())
                        .py(Space::Space1.px())
                        .text_color(theme.color(ColorToken::Ink))
                        .flex()
                        .flex_row()
                        .items_center();

                        cell = apply_table_alignment(cell, alignment);
                        if col_idx > 0 {
                            cell = cell
                                .border_l(Stroke::Thin.px())
                                .border_color(theme.color(ColorToken::Border));
                        }
                        cell = cell.child(
                            self.render_selectable_text_block(tab_key, block_id, text, runs, cx),
                        );
                        body_row = body_row.child(cell);
                    }
                    table = table.child(body_row);
                }

                table.into_any_element()
            },

            MarkdownBlock::ThematicBreak => div()
                .w_full()
                .py(Space::Space2.px())
                .child(
                    div()
                        .w_full()
                        .h(Stroke::Thin.px())
                        .bg(theme.color(ColorToken::Border)),
                )
                .into_any_element(),
        }
    }

    fn render_numbered_selectable_code_rows(
        &self,
        theme: &Theme,
        tab_key: &TabKey,
        id_prefix: &str,
        lines: &[&str],
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let mut rows = div().w_full().flex().flex_col();
        let line_height = TypeScale::Md.relaxed_line_height();

        for (idx, line) in lines.iter().enumerate() {
            let row_bg = if idx % 2 == 0 {
                ColorToken::Canvas
            } else {
                ColorToken::Surface
            };
            let block_id = SharedString::from(format!("{id_prefix}-l{idx}"));
            let selection = self.active_selection_for_block(tab_key, &block_id);
            let line_content: AnyElement = if line.is_empty() {
                div().w_full().h(line_height).into_any_element()
            } else {
                let runs = build_plain_text_runs(
                    line,
                    theme,
                    FontRole::Mono,
                    TypeWeight::Regular,
                    false,
                    ColorToken::Ink,
                    selection,
                );
                div()
                    .w_full()
                    .font_family(theme.typography().family(FontRole::Mono))
                    .text_size(TypeScale::Md.font_size())
                    .line_height(line_height)
                    .text_color(theme.color(ColorToken::Ink))
                    .child(self.render_selectable_text_block(
                        tab_key,
                        block_id,
                        (*line).to_owned(),
                        runs,
                        cx,
                    ))
                    .into_any_element()
            };

            let row = div()
                .w_full()
                .bg(theme.color(row_bg))
                .px(Space::Space2.px())
                .gap(Space::Space2.px())
                .flex()
                .flex_row()
                .items_start()
                .child(
                    styled_text(
                        div(),
                        theme,
                        FontRole::Mono,
                        TypeScale::Sm,
                        TypeWeight::Regular,
                    )
                    .w(LayoutMetric::CodeLineNoW.px())
                    .flex_shrink_0()
                    .flex()
                    .justify_end()
                    .line_height(line_height)
                    .text_color(theme.color(ColorToken::InkSubtle))
                    .child((idx + 1).to_string()),
                )
                .child(div().flex_1().min_w(Space::Zero.px()).child(line_content));

            rows = rows.child(row);
        }

        rows.into_any_element()
    }

    fn render_spine_user_row(
        &self,
        theme: &Theme,
        tab_key: &TabKey,
        turn_idx: usize,
        blocks: &[PromptBlock],
        has_following_agent: bool,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let mut spine_col = div()
            .w(LayoutMetric::SpineGutterW.px())
            .flex_shrink_0()
            .flex()
            .flex_col()
            .items_center()
            .child(
                div()
                    .size(LayoutMetric::SpineGutterW.px())
                    .flex_shrink_0()
                    .rounded(Radius::Full.px())
                    .bg(theme.color(ColorToken::Surface))
                    .border(Stroke::Thin.px())
                    .border_color(theme.color(ColorToken::Border))
                    .flex()
                    .items_center()
                    .justify_center()
                    .child(render_icon(
                        IconName::User,
                        theme.color(ColorToken::InkMuted),
                    )),
            );

        if has_following_agent {
            spine_col = spine_col.child(
                div()
                    .flex_1()
                    .w(Stroke::Thin.px())
                    .bg(theme.color(ColorToken::Border)),
            );
        }

        let prompt_md = prompt_blocks_to_markdown(blocks);
        let doc = parse_markdown(&prompt_md);

        div()
            .w_full()
            .flex()
            .flex_row()
            .gap(Space::Space3.px())
            .child(spine_col)
            .child(
                div()
                    .flex_1()
                    .min_w(Space::Zero.px())
                    .pt(Space::Space1.px())
                    .pb(Space::Space3.px())
                    .child(self.render_markdown_document(
                        theme,
                        tab_key,
                        &format!("t{turn_idx}-prompt"),
                        &doc,
                        cx,
                    )),
            )
            .into_any_element()
    }

    fn render_spine_agent_header(
        &self,
        theme: &Theme,
        harness: HarnessKind,
        has_steps: bool,
        show_working_spinner: bool,
    ) -> AnyElement {
        let mut spine_col = div()
            .w(LayoutMetric::SpineGutterW.px())
            .flex_shrink_0()
            .flex()
            .flex_col()
            .items_center()
            .child(
                div()
                    .size(LayoutMetric::SpineGutterW.px())
                    .flex_shrink_0()
                    .rounded(Radius::Full.px())
                    .bg(theme.color(ColorToken::AccentSoft))
                    .border(Stroke::Thin.px())
                    .border_color(theme.color(ColorToken::Accent))
                    .flex()
                    .items_center()
                    .justify_center()
                    .child(render_icon(
                        IconName::Agent,
                        theme.color(ColorToken::Accent),
                    )),
            );

        if has_steps {
            spine_col = spine_col.child(
                div()
                    .flex_1()
                    .w(Stroke::Thin.px())
                    .bg(theme.color(ColorToken::Border)),
            );
        }

        let mut header_label = div()
            .min_h(LayoutMetric::SpineGutterW.px())
            .flex()
            .flex_row()
            .items_center()
            .gap(Space::Space2.px())
            .child(
                styled_text(
                    div(),
                    theme,
                    FontRole::Ui,
                    TypeScale::Md,
                    TypeWeight::Medium,
                )
                .text_color(theme.color(ColorToken::Ink))
                .child(format_harness_label(harness)),
            );

        if show_working_spinner {
            header_label =
                header_label.child(ActivityStatusIndicator::new(ActivityStatus::Working));
        }

        div()
            .w_full()
            .flex()
            .flex_row()
            .gap(Space::Space3.px())
            .child(spine_col)
            .child(
                div()
                    .flex_1()
                    .min_w(Space::Zero.px())
                    .pb(if has_steps {
                        Space::Space2.px()
                    } else {
                        Space::Space1.px()
                    })
                    .child(header_label),
            )
            .into_any_element()
    }

    fn render_spine_step_row(
        &self,
        theme: &Theme,
        tab_key: &TabKey,
        turn_idx: usize,
        step_idx: usize,
        entry: &AgentTimelineEntry,
        is_last_step: bool,
        is_active_working_turn: bool,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let ring_color = if is_last_step && is_active_working_turn {
            ColorToken::Accent
        } else {
            ColorToken::Border
        };

        let mut spine_col = div()
            .w(LayoutMetric::SpineGutterW.px())
            .flex_shrink_0()
            .flex()
            .flex_col()
            .items_center()
            .child(
                div()
                    .h(Space::Space2.px())
                    .w(Stroke::Thin.px())
                    .flex_shrink_0()
                    .bg(theme.color(ColorToken::Border)),
            )
            .child(
                div()
                    .size(LayoutMetric::SpineRingSize.px())
                    .flex_shrink_0()
                    .rounded(Radius::Full.px())
                    .bg(theme.color(ColorToken::Canvas))
                    .border(Stroke::Thin.px())
                    .border_color(theme.color(ring_color)),
            );

        if !is_last_step {
            spine_col = spine_col.child(
                div()
                    .flex_1()
                    .w(Stroke::Thin.px())
                    .bg(theme.color(ColorToken::Border)),
            );
        }

        let step_body = match entry {
            AgentTimelineEntry::Thought { entry_id, text, .. } => {
                let entry_key = AgentEntryKey::thought(entry_id.clone());
                let expanded = self.agents.is_entry_expanded(tab_key, &entry_key);
                let toggle_id = SharedString::from(format!("thought-{turn_idx}-{step_idx}"));
                let key_for_toggle = tab_key.clone();
                let entry_for_toggle = entry_key;
                let hover_bg = theme.color(ColorToken::Hover);

                if expanded {
                    let block_id =
                        SharedString::from(format!("t{turn_idx}-s{step_idx}-thought-body"));
                    let selection = self.active_selection_for_block(tab_key, &block_id);
                    let display_text = if text.is_empty() {
                        "Thinking…".to_owned()
                    } else {
                        text.clone()
                    };
                    let runs = build_plain_text_runs(
                        &display_text,
                        theme,
                        FontRole::Ui,
                        TypeWeight::Regular,
                        true,
                        ColorToken::InkMuted,
                        selection,
                    );

                    let toggle_btn = div()
                        .id(toggle_id)
                        .pt(Space::Space1.px())
                        .px(Space::Space1.px())
                        .rounded(Radius::Default.px())
                        .flex_shrink_0()
                        .cursor_pointer()
                        .hover(move |s| s.bg(hover_bg))
                        .on_click(cx.listener(move |this, _event, _window, cx| {
                            let _ = this
                                .agents
                                .toggle_entry_expanded(&key_for_toggle, &entry_for_toggle);
                            this.agent_selection = None;
                            this.agent_selecting = false;
                            cx.notify();
                        }))
                        .child(render_icon_sized(
                            IconName::ChevronDown,
                            IconSize::Sm,
                            theme.color(ColorToken::InkSubtle),
                        ));

                    div()
                        .w_full()
                        .py(Space::Space1.px())
                        .gap(Space::Space1.px())
                        .flex()
                        .flex_row()
                        .items_start()
                        .child(toggle_btn)
                        .child(
                            div()
                                .flex_1()
                                .min_w(Space::Zero.px())
                                .font_family(theme.typography().family(FontRole::Ui))
                                .text_size(TypeScale::Sm.font_size())
                                .line_height(TypeScale::Sm.relaxed_line_height())
                                .text_color(theme.color(ColorToken::InkMuted))
                                .italic()
                                .child(self.render_selectable_text_block(
                                    tab_key,
                                    block_id,
                                    display_text,
                                    runs,
                                    cx,
                                )),
                        )
                        .into_any_element()
                } else {
                    let preview = format_thought_preview(text);
                    div()
                        .id(toggle_id)
                        .w_full()
                        .py(Space::Space1.px())
                        .px(Space::Space1.px())
                        .gap(Space::Space2.px())
                        .rounded(Radius::Default.px())
                        .flex()
                        .flex_row()
                        .items_center()
                        .cursor_pointer()
                        .hover(move |s| s.bg(hover_bg))
                        .on_click(cx.listener(move |this, _event, _window, cx| {
                            let _ = this
                                .agents
                                .toggle_entry_expanded(&key_for_toggle, &entry_for_toggle);
                            cx.notify();
                        }))
                        .child(render_icon_sized(
                            IconName::ChevronRight,
                            IconSize::Sm,
                            theme.color(ColorToken::InkSubtle),
                        ))
                        .child(
                            styled_text(
                                div(),
                                theme,
                                FontRole::Ui,
                                TypeScale::Sm,
                                TypeWeight::Regular,
                            )
                            .flex_1()
                            .min_w(Space::Zero.px())
                            .truncate()
                            .italic()
                            .text_color(theme.color(ColorToken::InkMuted))
                            .child(preview),
                        )
                        .into_any_element()
                }
            },

            AgentTimelineEntry::ToolCall {
                tool_call_id,
                title,
                detail,
                status,
            } => {
                let entry_key = AgentEntryKey::tool_call(tool_call_id.clone());
                let expanded = self.agents.is_entry_expanded(tab_key, &entry_key);
                let row_id = SharedString::from(format!("tool-{turn_idx}-{step_idx}"));
                let key_for_toggle = tab_key.clone();
                let entry_for_toggle = entry_key;

                let mut row = ToolCallRow::new(row_id, title.clone(), *status)
                    .detail(detail.clone())
                    .expanded(expanded)
                    .on_toggle(cx.listener(move |this, _event, _window, cx| {
                        let _ = this
                            .agents
                            .toggle_entry_expanded(&key_for_toggle, &entry_for_toggle);
                        this.agent_selection = None;
                        this.agent_selecting = false;
                        cx.notify();
                    }));

                if expanded
                    && let Some(detail_text) = detail.as_deref()
                    && !detail_text.is_empty()
                {
                    let lines = split_tool_output_lines(detail_text);
                    let selectable_rows = self.render_numbered_selectable_code_rows(
                        theme,
                        tab_key,
                        &format!("t{turn_idx}-s{step_idx}-tool"),
                        &lines,
                        cx,
                    );
                    row = row.detail_content(selectable_rows);
                }

                row.into_any_element()
            },

            AgentTimelineEntry::AssistantMessage { markdown, .. } => {
                let doc = parse_markdown(markdown);
                self.render_markdown_document(
                    theme,
                    tab_key,
                    &format!("t{turn_idx}-s{step_idx}-msg"),
                    &doc,
                    cx,
                )
            },

            AgentTimelineEntry::UserPrompt { blocks, .. } => {
                let doc = parse_markdown(&prompt_blocks_to_markdown(blocks));
                self.render_markdown_document(
                    theme,
                    tab_key,
                    &format!("t{turn_idx}-s{step_idx}-prompt"),
                    &doc,
                    cx,
                )
            },
        };

        div()
            .w_full()
            .flex()
            .flex_row()
            .gap(Space::Space3.px())
            .child(spine_col)
            .child(
                div()
                    .flex_1()
                    .min_w(Space::Zero.px())
                    .pb(if is_last_step {
                        Space::Space1.px()
                    } else {
                        Space::Space3.px()
                    })
                    .child(step_body),
            )
            .into_any_element()
    }

    fn render_work_completed_rule(theme: &Theme) -> AnyElement {
        div()
            .w_full()
            .py(Space::Space3.px())
            .gap(Space::Space3.px())
            .flex()
            .flex_row()
            .items_center()
            .child(
                div()
                    .flex_1()
                    .h(Stroke::Thin.px())
                    .bg(theme.color(ColorToken::Border)),
            )
            .child(
                styled_text(
                    div(),
                    theme,
                    FontRole::Mono,
                    TypeScale::Sm,
                    TypeWeight::Regular,
                )
                .flex_shrink_0()
                .text_color(theme.color(ColorToken::InkMuted))
                .child("Work completed"),
            )
            .child(
                div()
                    .flex_1()
                    .h(Stroke::Thin.px())
                    .bg(theme.color(ColorToken::Border)),
            )
            .into_any_element()
    }

    /// Renders the complete GPUI Agent chat surface (timeline, optional load-failure retry bar,
    /// fresh `Idle` placeholder, and bottom `ChatComposer`).
    pub(super) fn render_agent_surface(
        &self,
        theme: &Theme,
        selected_ws: &WorkspaceKey,
        active_tab: &TabRecord,
        window: &Window,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        // Clear previous frame's TextLayout handles before populating this frame's selectable blocks.
        self.agent_text_layouts.borrow_mut().clear();

        let TabDetails::Agent(agent_meta) = &active_tab.details else {
            return div().flex_1().w_full().into_any_element();
        };

        let tab_key = TabKey {
            machine: selected_ws.machine.clone(),
            tab_id: active_tab.tab_id,
        };
        let phase = self.agents.phase(&tab_key);
        let loaded_snapshot = self.agents.snapshot(&tab_key);
        let effective_status = loaded_snapshot.map_or(agent_meta.status, |snap| snap.status);
        let effective_prompt_count =
            loaded_snapshot.map_or(agent_meta.prompt_count, |snap| snap.prompt_count);
        let host_online = self
            .state
            .machine(&tab_key.machine)
            .is_some_and(MachineReplica::is_online);

        let timeline_body: AnyElement = match loaded_snapshot {
            Some(snapshot) if !snapshot.entries.is_empty() => {
                let turns = project_agent_turns(snapshot);
                let mut timeline = div()
                    .id("agent-timeline-scroll")
                    .flex_1()
                    .w_full()
                    .min_h(Space::Zero.px())
                    .overflow_y_scroll()
                    .track_scroll(&self.agent_timeline_scroll)
                    .px(Space::Space6.px())
                    .py(Space::Space4.px())
                    .flex()
                    .flex_col()
                    .on_scroll(cx.listener({
                        let key_for_scroll = tab_key.clone();
                        move |this, event: &ScrollEvent, window, cx| {
                            this.handle_agent_timeline_scroll(&key_for_scroll, event, window, cx);
                        }
                    }));

                for (turn_idx, turn) in turns.iter().enumerate() {
                    let is_active_working_turn =
                        turn_idx + 1 == turns.len() && effective_status == ActivityStatus::Working;
                    let show_agent_header = !turn.steps.is_empty() || is_active_working_turn;

                    let mut turn_col = div().w_full().flex().flex_col();

                    if let Some(AgentTimelineEntry::UserPrompt { blocks, .. }) = turn.prompt {
                        turn_col = turn_col.child(self.render_spine_user_row(
                            theme,
                            &tab_key,
                            turn_idx,
                            blocks,
                            show_agent_header,
                            cx,
                        ));
                    }

                    if show_agent_header {
                        turn_col = turn_col.child(self.render_spine_agent_header(
                            theme,
                            agent_meta.harness,
                            !turn.steps.is_empty(),
                            is_active_working_turn && turn.steps.is_empty(),
                        ));
                    }

                    for (step_idx, step) in turn.steps.iter().enumerate() {
                        let is_last_step = step_idx + 1 == turn.steps.len();
                        turn_col = turn_col.child(self.render_spine_step_row(
                            theme,
                            &tab_key,
                            turn_idx,
                            step_idx,
                            step,
                            is_last_step,
                            is_active_working_turn,
                            cx,
                        ));
                    }

                    if turn.show_work_completed_rule {
                        turn_col = turn_col.child(Self::render_work_completed_rule(theme));
                    } else if turn_idx + 1 < turns.len() {
                        turn_col = turn_col.pb(Space::Space4.px());
                    }

                    timeline = timeline.child(turn_col);
                }

                timeline.into_any_element()
            },
            _ => {
                let (show_spinner, placeholder_text) = resolve_empty_timeline_placeholder(
                    &phase,
                    effective_prompt_count,
                    host_online,
                    agent_meta.harness,
                );
                let mut empty_view = div()
                    .flex_1()
                    .w_full()
                    .min_h(Space::Zero.px())
                    .px(Space::Space6.px())
                    .flex()
                    .flex_row()
                    .items_center()
                    .justify_center()
                    .gap(Space::Space2.px());
                if show_spinner {
                    empty_view =
                        empty_view.child(ActivityStatusIndicator::new(ActivityStatus::Working));
                }
                empty_view
                    .child(
                        styled_text(
                            div(),
                            theme,
                            FontRole::Ui,
                            TypeScale::Md,
                            TypeWeight::Regular,
                        )
                        .text_color(theme.color(ColorToken::InkSubtle))
                        .child(placeholder_text),
                    )
                    .into_any_element()
            },
        };

        let default_draft = MultiLineTextState::default();
        let draft = self
            .agents
            .composer_draft(&tab_key)
            .unwrap_or(&default_draft);
        let composer_focused =
            self.composer_focus.is_focused(window) && self.state.overlay().is_none();
        let action_disabled = !host_online
            || (effective_status == ActivityStatus::Working
                && self.agents.cancelling_turn(&tab_key))
            || (effective_status != ActivityStatus::Working
                && self.agents.submitting_prompt(&tab_key));

        let key_for_send = tab_key.clone();
        let key_for_cancel = tab_key.clone();
        let key_for_keys = tab_key.clone();

        let composer = ChatComposer::new(
            SharedString::from(format!("agent-composer-{}", active_tab.tab_id)),
            agent_meta.harness,
            effective_status,
            draft,
        )
        .focused(composer_focused)
        .action_disabled(action_disabled)
        .focus_handle(&self.composer_focus)
        .on_send(cx.listener(move |this, _event, _window, cx| {
            this.submit_agent_prompt(&key_for_send, cx);
        }))
        .on_cancel(cx.listener(move |this, _event, _window, cx| {
            this.cancel_agent_turn(&key_for_cancel, cx);
        }))
        .on_key_down(cx.listener(move |this, event: &KeyDownEvent, window, cx| {
            this.handle_composer_key_down(&key_for_keys, event, window, cx);
        }));

        let composer_dock = div()
            .w_full()
            .flex_shrink_0()
            .px(Space::Space4.px())
            .pb(Space::Space4.px())
            .pt(Space::Space2.px())
            .child(composer);

        let key_for_move = tab_key.clone();
        let key_for_up = tab_key.clone();
        let key_for_up_out = tab_key;

        let mut surface = div()
            .relative()
            .flex_1()
            .w_full()
            .min_h(Space::Zero.px())
            .overflow_hidden()
            .bg(theme.color(ColorToken::Canvas))
            .flex()
            .flex_col()
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(|this, _event, window, cx| {
                    if this.state.overlay().is_none() {
                        window.focus(&this.focus_handle, cx);
                    }
                    if this.agent_selection.take().is_some() {
                        this.agent_selecting = false;
                        cx.notify();
                    }
                }),
            )
            .on_mouse_move(
                cx.listener(move |this, event: &MouseMoveEvent, _window, cx| {
                    this.update_agent_text_selection(&key_for_move, event.position, cx);
                }),
            )
            .on_mouse_up(
                MouseButton::Left,
                cx.listener(move |this, event: &MouseUpEvent, _window, cx| {
                    this.finish_agent_text_selection(&key_for_up, event.position, cx);
                }),
            )
            .on_mouse_up_out(
                MouseButton::Left,
                cx.listener(move |this, event: &MouseUpEvent, _window, cx| {
                    this.finish_agent_text_selection(&key_for_up_out, event.position, cx);
                }),
            )
            .child(timeline_body)
            .child(composer_dock);

        if let AgentTabLoadPhase::Failed { reason } = phase {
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
                    Button::new("agent-load-retry", "Retry")
                        .tone(ButtonTone::Secondary)
                        .on_click(cx.listener(|this, _event, _window, cx| {
                            this.ensure_active_agent_loaded(true, cx);
                            cx.notify();
                        })),
                );
            surface = surface.child(error_bar);
        }

        surface.into_any_element()
    }
}

fn apply_table_alignment<E: Styled>(el: E, alignment: MarkdownAlignment) -> E {
    match alignment {
        MarkdownAlignment::None | MarkdownAlignment::Left => el.justify_start().text_left(),
        MarkdownAlignment::Center => el.justify_center().text_center(),
        MarkdownAlignment::Right => el.justify_end().text_right(),
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::agent::MarkdownInlineStyle,
        atc_protocol::{MachineName, TabId},
    };

    #[test]
    fn fresh_agent_placeholder_matches_spec_for_both_harnesses() {
        assert_eq!(
            format_fresh_agent_placeholder(HarnessKind::Agy),
            "Send a prompt to start this Antigravity session"
        );
        assert_eq!(
            format_fresh_agent_placeholder(HarnessKind::Opencode),
            "Send a prompt to start this OpenCode session"
        );
    }

    #[test]
    fn styled_runs_from_markdown_spans_preserve_exact_bytes_styles_and_utf8_selection_splits() {
        let theme = Theme::default();
        let spans = vec![
            MarkdownSpan {
                text: "Hello ".to_owned(),
                style: MarkdownInlineStyle::default(),
            },
            MarkdownSpan {
                text: "🦀bold".to_owned(),
                style: MarkdownInlineStyle {
                    bold: true,
                    ..MarkdownInlineStyle::default()
                },
            },
            MarkdownSpan {
                text: " ".to_owned(),
                style: MarkdownInlineStyle::default(),
            },
            MarkdownSpan {
                text: "code()".to_owned(),
                style: MarkdownInlineStyle {
                    code: true,
                    ..MarkdownInlineStyle::default()
                },
            },
            MarkdownSpan {
                text: " ".to_owned(),
                style: MarkdownInlineStyle::default(),
            },
            MarkdownSpan {
                text: "italic-strike".to_owned(),
                style: MarkdownInlineStyle {
                    italic: true,
                    strikethrough: true,
                    ..MarkdownInlineStyle::default()
                },
            },
            MarkdownSpan {
                text: " ".to_owned(),
                style: MarkdownInlineStyle::default(),
            },
            MarkdownSpan {
                text: "link".to_owned(),
                style: MarkdownInlineStyle {
                    link_url: Some("https://example.com".to_owned()),
                    ..MarkdownInlineStyle::default()
                },
            },
        ];

        // 1. No selection: one run per span with exact byte lengths and semantic styles.
        let (text, runs) = build_styled_runs_from_markdown_spans(
            &spans,
            &theme,
            TypeWeight::Regular,
            ColorToken::Ink,
            None,
        );
        assert_eq!(text, "Hello 🦀bold code() italic-strike link");
        assert_eq!(runs.len(), spans.len());
        assert_eq!(runs.iter().map(|r| r.len).sum::<usize>(), text.len());

        // Bold run.
        assert_eq!(runs[1].font.weight, FontWeight::BOLD);
        assert_eq!(runs[1].font.style, FontStyle::Normal);
        assert_eq!(runs[1].color, theme.color(ColorToken::Ink));
        assert_eq!(runs[1].background_color, None);

        // Inline code run.
        assert_eq!(runs[3].font.family, theme.typography().mono_family());
        assert_eq!(runs[3].color, theme.color(ColorToken::CodeInlineInk));
        assert_eq!(
            runs[3].background_color,
            Some(theme.color(ColorToken::CodeInlineBg))
        );

        // Italic + strikethrough run.
        assert_eq!(runs[5].font.style, FontStyle::Italic);
        assert!(runs[5].strikethrough.is_some());

        // Link run.
        assert_eq!(runs[7].color, theme.color(ColorToken::Accent));
        assert!(runs[7].underline.is_some());

        // 2. Selection crossing a multi-byte UTF-8 boundary and spanning multiple runs:
        //    Pass an interior byte offset inside '🦀' (bytes 6..10) -> must clamp cleanly without
        //    panicking and split across `Hello `, `🦀bold`, ` `, and `code()`.
        let (text_sel, runs_sel) = build_styled_runs_from_markdown_spans(
            &spans,
            &theme,
            TypeWeight::Regular,
            ColorToken::Ink,
            Some(8..18),
        );
        assert_eq!(text_sel, text);
        assert_eq!(
            runs_sel.iter().map(|r| r.len).sum::<usize>(),
            text_sel.len()
        );
        assert!(runs_sel.iter().all(|r| r.len > 0));

        // Verify exact selection highlight coverage corresponds to clamped range 6..18.
        let mut cursor = 0usize;
        let sel_color = theme.color(ColorToken::Selection);
        for run in &runs_sel {
            let range = cursor..(cursor + run.len);
            assert!(text_sel.is_char_boundary(range.start));
            assert!(text_sel.is_char_boundary(range.end));
            if range.start >= 6 && range.end <= 18 {
                assert_eq!(run.background_color, Some(sel_color));
            } else {
                assert_ne!(run.background_color, Some(sel_color));
            }
            cursor = range.end;
        }
        assert_eq!(cursor, text_sel.len());
    }

    #[test]
    fn plain_text_runs_and_extract_selected_slice_handle_utf8_boundaries_safely() {
        let theme = Theme::default();
        let sample = "fn 🦀_test() {}";

        // Interior byte inside 4-byte emoji clamps cleanly.
        let runs = build_plain_text_runs(
            sample,
            &theme,
            FontRole::Mono,
            TypeWeight::Regular,
            false,
            ColorToken::Ink,
            Some(5..10),
        );
        assert_eq!(runs.iter().map(|r| r.len).sum::<usize>(), sample.len());
        assert!(runs.iter().all(|r| r.len > 0));

        assert_eq!(extract_selected_slice(sample, 10, 5), Some("🦀_te"));
        assert_eq!(extract_selected_slice(sample, 3, 3), None);
        assert_eq!(extract_selected_slice(sample, 0, 999), Some(sample));
        assert!(
            build_plain_text_runs(
                "",
                &theme,
                FontRole::Mono,
                TypeWeight::Regular,
                false,
                ColorToken::Ink,
                Some(0..4),
            )
            .is_empty()
        );
    }

    #[test]
    fn thought_preview_copy_shortcut_and_sticky_bottom_scroll_behave_per_spec()
    -> Result<(), atc_protocol::ProtocolError> {
        assert_eq!(format_thought_preview("   \n\t "), "Thinking…");
        assert_eq!(
            format_thought_preview("  First line\n\n  second\tline  "),
            "First line second line"
        );

        // macOS Cmd+C vs Linux Ctrl+C.
        assert!(is_agent_copy_shortcut("c", false, false, false, true, true));
        assert!(is_agent_copy_shortcut("C", false, false, false, true, true));
        assert!(!is_agent_copy_shortcut(
            "c", false, false, true, false, true
        ));
        assert!(!is_agent_copy_shortcut("c", true, false, false, true, true));

        assert!(is_agent_copy_shortcut(
            "c", false, false, true, false, false
        ));
        assert!(!is_agent_copy_shortcut(
            "c", false, false, false, true, false
        ));
        assert!(!is_agent_copy_shortcut(
            "v", false, false, true, false, false
        ));

        // Sticky-bottom scroll transitions (GPUI already applied delta_y to offset_y_px).
        assert_eq!(
            resolve_sticky_bottom_after_scroll(12.0, -500.0, 500.0),
            Some(false)
        );
        assert_eq!(
            resolve_sticky_bottom_after_scroll(-20.0, -200.0, 500.0),
            None
        );
        // Must NOT double-count delta_y (-475 is still 25px away from -500).
        assert_eq!(
            resolve_sticky_bottom_after_scroll(-30.0, -475.0, 500.0),
            None
        );
        // Within 8px tolerance of bottom re-enables sticky_bottom.
        assert_eq!(
            resolve_sticky_bottom_after_scroll(-30.0, -495.0, 500.0),
            Some(true)
        );
        // Unclamped overshoot past -max_y clamps cleanly and re-enables sticky_bottom.
        assert_eq!(
            resolve_sticky_bottom_after_scroll(-30.0, -525.0, 500.0),
            Some(true)
        );
        assert_eq!(resolve_sticky_bottom_after_scroll(10.0, 0.0, 0.0), None);

        // Empty-timeline placeholder resolution across Idle, Loading, Offline, and Failed states.
        assert_eq!(
            resolve_empty_timeline_placeholder(
                &AgentTabLoadPhase::Unloaded,
                0,
                true,
                HarnessKind::Agy
            ),
            (
                false,
                "Send a prompt to start this Antigravity session".to_owned()
            )
        );
        assert_eq!(
            resolve_empty_timeline_placeholder(
                &AgentTabLoadPhase::Unloaded,
                2,
                false,
                HarnessKind::Agy
            ),
            (false, "Host offline — conversation unavailable".to_owned())
        );
        assert_eq!(
            resolve_empty_timeline_placeholder(
                &AgentTabLoadPhase::Failed {
                    reason: "boom".to_owned()
                },
                2,
                true,
                HarnessKind::Opencode,
            ),
            (false, "Unable to load conversation".to_owned())
        );
        assert_eq!(
            resolve_empty_timeline_placeholder(
                &AgentTabLoadPhase::Unloaded,
                2,
                true,
                HarnessKind::Agy
            ),
            (true, "Loading conversation…".to_owned())
        );

        let sel = AgentTextSelection {
            tab_key: TabKey {
                machine: MachineName::try_new("box-a")?,
                tab_id: TabId::from_bytes([1; 16]),
            },
            block_id: SharedString::new_static("b0"),
            anchor_byte: 12,
            head_byte: 4,
        };
        assert_eq!(sel.range(), Some(4..12));
        Ok(())
    }
}
