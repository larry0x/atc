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
        AnyElement, Bounds, ClipboardItem, Context, Font, FontFeatures, FontStyle, FontWeight,
        InteractiveElement, IntoElement, KeyDownEvent, MouseButton, MouseDownEvent, MouseMoveEvent,
        MouseUpEvent, ParentElement, Pixels, Point, ScrollDelta, ScrollEvent, SharedString,
        StatefulInteractiveElement, StrikethroughStyle, Styled, StyledText, TextLayout, TextRun,
        UnderlineStyle, Window, canvas, div,
    },
    std::{
        cell::Cell,
        collections::{HashMap, HashSet},
        rc::Rc,
    },
};

/// Maximum automatic reload retries when `complete_load` returns
/// [`AgentLoadCompletion::NeedsReload`] (for example due to pending-buffer overflow).
const MAX_AGENT_LOAD_RETRIES: usize = 3;

/// Distance in pixels from the bottom edge within which scrolling down re-enables sticky-bottom
/// auto-scroll.
const STICKY_BOTTOM_TOLERANCE_PX: f32 = 8.0;

/// Selection scope identifier shared by all non-nested main timeline blocks (prompts, assistant
/// paragraphs, headings, blockquotes, lists, fenced code blocks, tables, and expanded thoughts).
const TIMELINE_SELECTION_SCOPE: &str = "timeline";

/// Active text highlight selection spanning one or more rendered blocks within one selection scope
/// of an Agent tab timeline.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentTextSelection {
    pub tab_key: TabKey,
    pub scope_id: SharedString,
    pub anchor_block_id: SharedString,
    pub anchor_byte: usize,
    pub head_block_id: SharedString,
    pub head_byte: usize,
}

/// One rendered selectable text block tracked in top-to-bottom paint order for hit-testing and
/// multi-line / multi-block selection extraction.
pub struct RenderedTextBlock {
    pub block_id: SharedString,
    pub scope_id: SharedString,
    pub text: String,
    pub bounds: Rc<Cell<Option<Bounds<Pixels>>>>,
    pub layout: Option<TextLayout>,
}

/// Pure metadata slice for one selectable text block used by multi-block selection helpers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TextBlockSpan<'a> {
    pub block_id: &'a str,
    pub scope_id: &'a str,
    pub text: &'a str,
}

/// Normalized ordered selection endpoints across [`TextBlockSpan`] indices.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OrderedBlockSelection {
    pub start_idx: usize,
    pub start_byte: usize,
    pub end_idx: usize,
    pub end_byte: usize,
}

/// Pure hit-test geometry for one prepainted selectable text block.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TextBlockRect {
    pub index: usize,
    pub top: f32,
    pub bottom: f32,
    pub left: f32,
    pub right: f32,
}

/// Target block and clamping rule returned by [`hit_test_blocks_for_point`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BlockHitTarget {
    /// Pointer lies within `[top, bottom]` of `index`; resolve exact byte offset via layout.
    Inside(usize),
    /// Pointer lies above `index`; clamp byte offset to `0`.
    ClampStart(usize),
    /// Pointer lies below `index`; clamp byte offset to `text.len()`.
    ClampEnd(usize),
}

/// Per-frame precomputed selection highlights for all spanned blocks inside the active Agent tab.
struct ActiveBlockHighlights {
    ranges: HashMap<SharedString, Range<usize>>,
    selected_empty_blocks: HashSet<SharedString>,
}

impl ActiveBlockHighlights {
    fn empty() -> Self {
        Self {
            ranges: HashMap::new(),
            selected_empty_blocks: HashSet::new(),
        }
    }

    fn range_for(&self, block_id: &SharedString) -> Option<Range<usize>> {
        self.ranges.get(block_id).cloned()
    }

    fn is_empty_block_selected(&self, block_id: &SharedString) -> bool {
        self.selected_empty_blocks.contains(block_id)
    }
}

/// Resolves normalized, UTF-8-clamped ordered endpoints `(start_idx, start_byte)..=(end_idx, end_byte)`
/// for `selection` across `blocks`, handling both forward and upward/backward drags and returning
/// `None` when either endpoint is missing or the selection is zero-length.
pub fn resolve_ordered_block_selection(
    selection: &AgentTextSelection,
    blocks: &[TextBlockSpan<'_>],
) -> Option<OrderedBlockSelection> {
    let scope = selection.scope_id.as_ref();
    let anchor_idx = blocks
        .iter()
        .position(|b| b.scope_id == scope && b.block_id == selection.anchor_block_id.as_ref())?;
    let head_idx = blocks
        .iter()
        .position(|b| b.scope_id == scope && b.block_id == selection.head_block_id.as_ref())?;

    let anchor_byte = clamp_cursor_to_char_boundary(blocks[anchor_idx].text, selection.anchor_byte);
    let head_byte = clamp_cursor_to_char_boundary(blocks[head_idx].text, selection.head_byte);

    if anchor_idx < head_idx {
        Some(OrderedBlockSelection {
            start_idx: anchor_idx,
            start_byte: anchor_byte,
            end_idx: head_idx,
            end_byte: head_byte,
        })
    } else if anchor_idx > head_idx {
        Some(OrderedBlockSelection {
            start_idx: head_idx,
            start_byte: head_byte,
            end_idx: anchor_idx,
            end_byte: anchor_byte,
        })
    } else {
        let start_byte = anchor_byte.min(head_byte);
        let end_byte = anchor_byte.max(head_byte);
        (start_byte < end_byte).then_some(OrderedBlockSelection {
            start_idx: anchor_idx,
            start_byte,
            end_idx: anchor_idx,
            end_byte,
        })
    }
}

/// Computes per-block highlight byte ranges and selected empty-line ids across all blocks spanned
/// by `selection` within `selection.scope_id`.
pub fn compute_block_highlight_ranges(
    selection: &AgentTextSelection,
    blocks: &[TextBlockSpan<'_>],
) -> (HashMap<SharedString, Range<usize>>, HashSet<SharedString>) {
    let mut ranges = HashMap::new();
    let mut selected_empty = HashSet::new();

    let Some(ordered) = resolve_ordered_block_selection(selection, blocks) else {
        return (ranges, selected_empty);
    };

    let scope = selection.scope_id.as_ref();
    for (idx, block) in blocks
        .iter()
        .enumerate()
        .skip(ordered.start_idx)
        .take(ordered.end_idx - ordered.start_idx + 1)
    {
        if block.scope_id != scope {
            continue;
        }
        let key = SharedString::from(block.block_id.to_owned());
        if block.text.is_empty() {
            if ordered.start_idx < ordered.end_idx && idx < ordered.end_idx {
                let _ = selected_empty.insert(key);
            }
            continue;
        }
        let start = if idx == ordered.start_idx {
            ordered.start_byte
        } else {
            0
        };
        let end = if idx == ordered.end_idx {
            ordered.end_byte
        } else {
            block.text.len()
        };
        if start < end {
            let _ = ranges.insert(key, start..end);
        }
    }

    (ranges, selected_empty)
}

/// Extracts the full selected text across all spanned blocks in `selection.scope_id`, joining
/// consecutive blocks with `'\n'` and preserving empty intermediate lines (`""` -> `"\n\n"`).
pub fn extract_selected_blocks_text(
    selection: &AgentTextSelection,
    blocks: &[TextBlockSpan<'_>],
) -> Option<String> {
    let ordered = resolve_ordered_block_selection(selection, blocks)?;
    let scope = selection.scope_id.as_ref();

    if ordered.start_idx == ordered.end_idx {
        let block = blocks.get(ordered.start_idx)?;
        return block
            .text
            .get(ordered.start_byte..ordered.end_byte)
            .filter(|slice| !slice.is_empty())
            .map(str::to_owned);
    }

    let mut out = String::new();
    let mut emitted_any = false;
    for (idx, block) in blocks
        .iter()
        .enumerate()
        .skip(ordered.start_idx)
        .take(ordered.end_idx - ordered.start_idx + 1)
    {
        if block.scope_id != scope {
            continue;
        }
        if emitted_any {
            out.push('\n');
        }
        emitted_any = true;
        let slice = if idx == ordered.start_idx {
            block.text.get(ordered.start_byte..).unwrap_or("")
        } else if idx == ordered.end_idx {
            block.text.get(..ordered.end_byte).unwrap_or("")
        } else {
            block.text
        };
        out.push_str(slice);
    }

    (!out.is_empty()).then_some(out)
}

/// Hit-tests `(x, y)` against prepainted [`TextBlockRect`] geometries within one selection scope:
/// - Inside `[top, bottom]` (breaking horizontal ties for table rows by nearest `x`) -> `Inside`.
/// - Above the topmost block -> `ClampStart` on the first topmost block.
/// - Below the bottommost block -> `ClampEnd` on the last bottommost block.
/// - Inside an inter-block vertical gap -> `ClampEnd` on the block above or `ClampStart` on the
///   block below, whichever edge is vertically closer.
pub fn hit_test_blocks_for_point(
    x: f32,
    y: f32,
    rects: &[TextBlockRect],
) -> Option<BlockHitTarget> {
    if rects.is_empty() || !x.is_finite() || !y.is_finite() {
        return None;
    }

    // 1. Check blocks whose vertical span contains `y` (handles multi-column table rows cleanly).
    let mut best_inside: Option<(f32, usize)> = None;
    for rect in rects {
        if y >= rect.top && y <= rect.bottom {
            let horiz_dist = if x < rect.left {
                rect.left - x
            } else if x > rect.right {
                x - rect.right
            } else {
                0.0
            };
            if best_inside.is_none_or(|(best_dist, _)| horiz_dist < best_dist) {
                best_inside = Some((horiz_dist, rect.index));
            }
        }
    }
    if let Some((_, idx)) = best_inside {
        return Some(BlockHitTarget::Inside(idx));
    }

    // 2. Find closest block strictly above `y` (max `bottom < y`) and closest strictly below `y`
    //    (min `top > y`).
    let mut above: Option<(f32, usize)> = None;
    let mut below: Option<(f32, usize)> = None;
    for rect in rects {
        if rect.bottom < y {
            let dist = y - rect.bottom;
            // For equal distances (e.g. cells on the same row above), prefer the rightmost/last
            // block in paint order so clamping to end reaches the end of that row.
            if above.is_none_or(|(best_dist, _)| dist <= best_dist) {
                above = Some((dist, rect.index));
            }
        } else if rect.top > y {
            let dist = rect.top - y;
            // For equal distances (e.g. cells on the same row below), prefer the leftmost/first
            // block in paint order so clamping to start lands at the start of that row.
            if below.is_none_or(|(best_dist, _)| dist < best_dist) {
                below = Some((dist, rect.index));
            }
        }
    }

    match (above, below) {
        (None, Some((_, below_idx))) => Some(BlockHitTarget::ClampStart(below_idx)),
        (Some((_, above_idx)), None) => Some(BlockHitTarget::ClampEnd(above_idx)),
        (Some((dist_above, above_idx)), Some((dist_below, below_idx))) => {
            if dist_above <= dist_below {
                Some(BlockHitTarget::ClampEnd(above_idx))
            } else {
                Some(BlockHitTarget::ClampStart(below_idx))
            }
        },
        (None, None) => None,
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
            self.agent_text_blocks.borrow_mut().clear();
            self.composer_selecting = None;
            self.composer_hit_map.clear();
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

        self.composer_selecting = None;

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
            let blocks = self.agent_text_blocks.borrow();
            let spans: Vec<TextBlockSpan<'_>> = blocks
                .iter()
                .map(|b| TextBlockSpan {
                    block_id: b.block_id.as_ref(),
                    scope_id: b.scope_id.as_ref(),
                    text: b.text.as_str(),
                })
                .collect();
            extract_selected_blocks_text(sel, &spans)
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
        scope_id: &SharedString,
        block_id: &SharedString,
        position: Point<Pixels>,
    ) -> Option<usize> {
        let blocks = self.agent_text_blocks.borrow();
        let block = blocks
            .iter()
            .find(|b| b.scope_id == *scope_id && b.block_id == *block_id)?;
        // Never invoke `TextLayout::index_for_position` unless GPUI prepainted this block.
        let _ = block.bounds.get()?;
        let Some(layout) = block.layout.as_ref() else {
            return Some(0);
        };
        let raw_idx = match layout.index_for_position(position) {
            Ok(idx) | Err(idx) => idx,
        };
        Some(clamp_cursor_to_char_boundary(&block.text, raw_idx))
    }

    fn resolve_scope_position(
        &self,
        scope_id: &SharedString,
        position: Point<Pixels>,
    ) -> Option<(SharedString, usize)> {
        let blocks = self.agent_text_blocks.borrow();
        let mut rects = Vec::new();
        for (index, block) in blocks.iter().enumerate() {
            if block.scope_id != *scope_id {
                continue;
            }
            if let Some(bounds) = block.bounds.get() {
                rects.push(TextBlockRect {
                    index,
                    top: f32::from(bounds.top()),
                    bottom: f32::from(bounds.bottom()),
                    left: f32::from(bounds.left()),
                    right: f32::from(bounds.right()),
                });
            }
        }

        let target =
            hit_test_blocks_for_point(f32::from(position.x), f32::from(position.y), &rects)?;
        match target {
            BlockHitTarget::Inside(idx) => {
                let block = blocks.get(idx)?;
                let byte_idx = match block.layout.as_ref() {
                    Some(layout) => {
                        let raw_idx = match layout.index_for_position(position) {
                            Ok(i) | Err(i) => i,
                        };
                        clamp_cursor_to_char_boundary(&block.text, raw_idx)
                    },
                    None => 0,
                };
                Some((block.block_id.clone(), byte_idx))
            },
            BlockHitTarget::ClampStart(idx) => {
                let block = blocks.get(idx)?;
                Some((block.block_id.clone(), 0))
            },
            BlockHitTarget::ClampEnd(idx) => {
                let block = blocks.get(idx)?;
                Some((block.block_id.clone(), block.text.len()))
            },
        }
    }

    fn begin_composer_selection(
        &mut self,
        tab_key: &TabKey,
        event: &MouseDownEvent,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.state.overlay().is_none() {
            window.focus(&self.composer_focus, cx);
        }
        self.agent_selection = None;
        self.agent_selecting = false;

        if self.agents.submitting_prompt(tab_key) {
            cx.notify();
            return;
        }

        if let Some(byte_offset) = self.composer_hit_map.hit_test(event.position) {
            let _ = self
                .agents
                .composer_draft_mut(tab_key)
                .set_cursor_byte(byte_offset, event.modifiers.shift);
        }
        self.composer_selecting = Some(tab_key.clone());
        cx.notify();
    }

    fn update_composer_selection(
        &mut self,
        tab_key: &TabKey,
        position: Point<Pixels>,
        cx: &mut Context<Self>,
    ) {
        if self.composer_selecting.as_ref() != Some(tab_key) {
            return;
        }
        if self.agents.submitting_prompt(tab_key) {
            self.composer_selecting = None;
            return;
        }
        if let Some(byte_offset) = self.composer_hit_map.hit_test(position)
            && self
                .agents
                .composer_draft_mut(tab_key)
                .set_cursor_byte(byte_offset, true)
        {
            cx.notify();
        }
    }

    fn finish_composer_selection(
        &mut self,
        tab_key: &TabKey,
        position: Point<Pixels>,
        cx: &mut Context<Self>,
    ) {
        if self.composer_selecting.as_ref() != Some(tab_key) {
            return;
        }
        self.composer_selecting = None;
        if !self.agents.submitting_prompt(tab_key)
            && let Some(byte_offset) = self.composer_hit_map.hit_test(position)
        {
            let _ = self
                .agents
                .composer_draft_mut(tab_key)
                .set_cursor_byte(byte_offset, true);
        }
        cx.notify();
    }

    fn begin_agent_text_selection(
        &mut self,
        tab_key: &TabKey,
        scope_id: &SharedString,
        block_id: &SharedString,
        position: Point<Pixels>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.state.overlay().is_none() {
            window.focus(&self.focus_handle, cx);
        }
        let Some(byte_idx) = self.lookup_block_byte_index(scope_id, block_id, position) else {
            return;
        };
        self.agent_selection = Some(AgentTextSelection {
            tab_key: tab_key.clone(),
            scope_id: scope_id.clone(),
            anchor_block_id: block_id.clone(),
            anchor_byte: byte_idx,
            head_block_id: block_id.clone(),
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
        let scope_id = match self.agent_selection.as_ref() {
            Some(sel) if sel.tab_key == *tab_key => sel.scope_id.clone(),
            _ => {
                self.agent_selecting = false;
                return;
            },
        };
        let Some((head_block_id, head_byte)) = self.resolve_scope_position(&scope_id, position)
        else {
            return;
        };
        if let Some(sel) = self.agent_selection.as_mut()
            && (sel.head_block_id != head_block_id || sel.head_byte != head_byte)
        {
            sel.head_block_id = head_block_id;
            sel.head_byte = head_byte;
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
        let scope_id = match self.agent_selection.as_ref() {
            Some(sel) if sel.tab_key == *tab_key => sel.scope_id.clone(),
            _ => return,
        };
        if let Some((head_block_id, head_byte)) = self.resolve_scope_position(&scope_id, position)
            && let Some(sel) = self.agent_selection.as_mut()
        {
            sel.head_block_id = head_block_id;
            sel.head_byte = head_byte;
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

    fn render_selectable_text_block(
        &self,
        tab_key: &TabKey,
        scope_id: SharedString,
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
        let bounds_cell = Rc::new(Cell::new(None));
        let bounds_for_canvas = bounds_cell.clone();

        self.agent_text_blocks.borrow_mut().push(RenderedTextBlock {
            block_id: block_id.clone(),
            scope_id: scope_id.clone(),
            text,
            bounds: bounds_cell,
            layout: Some(layout),
        });

        let bounds_tracker = canvas(
            move |bounds, _window, _cx| {
                bounds_for_canvas.set(Some(bounds));
            },
            |_bounds, (), _window, _cx| {},
        )
        .absolute()
        .inset(Space::Zero.px());

        let key_for_down = tab_key.clone();
        let scope_for_down = scope_id;
        let id_for_down = block_id;

        div()
            .relative()
            .w_full()
            .min_w(Space::Zero.px())
            .cursor_text()
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(move |this, event: &MouseDownEvent, window, cx| {
                    this.begin_agent_text_selection(
                        &key_for_down,
                        &scope_for_down,
                        &id_for_down,
                        event.position,
                        window,
                        cx,
                    );
                    cx.stop_propagation();
                }),
            )
            .child(styled)
            .child(bounds_tracker)
            .into_any_element()
    }

    fn render_empty_selectable_line(
        &self,
        tab_key: &TabKey,
        scope_id: SharedString,
        block_id: SharedString,
        line_height: Pixels,
        is_selected: bool,
        theme: &Theme,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let bounds_cell = Rc::new(Cell::new(None));
        let bounds_for_canvas = bounds_cell.clone();

        self.agent_text_blocks.borrow_mut().push(RenderedTextBlock {
            block_id: block_id.clone(),
            scope_id: scope_id.clone(),
            text: String::new(),
            bounds: bounds_cell,
            layout: None,
        });

        let bounds_tracker = canvas(
            move |bounds, _window, _cx| {
                bounds_for_canvas.set(Some(bounds));
            },
            |_bounds, (), _window, _cx| {},
        )
        .absolute()
        .inset(Space::Zero.px());

        let key_for_down = tab_key.clone();
        let scope_for_down = scope_id;
        let id_for_down = block_id;

        let mut row = div()
            .relative()
            .w_full()
            .h(line_height)
            .cursor_text()
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(move |this, event: &MouseDownEvent, window, cx| {
                    this.begin_agent_text_selection(
                        &key_for_down,
                        &scope_for_down,
                        &id_for_down,
                        event.position,
                        window,
                        cx,
                    );
                    cx.stop_propagation();
                }),
            );

        if is_selected {
            row = row.child(
                div()
                    .w(Space::Space1.px())
                    .h(line_height)
                    .bg(theme.color(ColorToken::Selection)),
            );
        }

        row.child(bounds_tracker).into_any_element()
    }

    fn render_markdown_document(
        &self,
        theme: &Theme,
        tab_key: &TabKey,
        id_prefix: &str,
        doc: &MarkdownDocument,
        highlights: &ActiveBlockHighlights,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        self.render_markdown_blocks(theme, tab_key, id_prefix, &doc.blocks, highlights, cx)
    }

    fn render_markdown_blocks(
        &self,
        theme: &Theme,
        tab_key: &TabKey,
        id_prefix: &str,
        blocks: &[MarkdownBlock],
        highlights: &ActiveBlockHighlights,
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
                highlights,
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
        highlights: &ActiveBlockHighlights,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let timeline_scope = SharedString::new_static(TIMELINE_SELECTION_SCOPE);
        match block {
            MarkdownBlock::Paragraph(spans) => {
                let block_id = SharedString::from(format!("{block_prefix}-p"));
                let selection = highlights.range_for(&block_id);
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
                    .child(self.render_selectable_text_block(
                        tab_key,
                        timeline_scope,
                        block_id,
                        text,
                        runs,
                        cx,
                    ))
                    .into_any_element()
            },

            MarkdownBlock::Heading { level, spans } => {
                let scale = if *level <= 2 {
                    TypeScale::Lg
                } else {
                    TypeScale::Md
                };
                let block_id = SharedString::from(format!("{block_prefix}-h{level}"));
                let selection = highlights.range_for(&block_id);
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
                    .child(self.render_selectable_text_block(
                        tab_key,
                        timeline_scope,
                        block_id,
                        text,
                        runs,
                        cx,
                    ))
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
                            highlights,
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
                                highlights,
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
                    timeline_scope,
                    &format!("{block_prefix}-code"),
                    &line_refs,
                    highlights,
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
                        let selection = highlights.range_for(&block_id);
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
                        cell = cell.child(self.render_selectable_text_block(
                            tab_key,
                            timeline_scope.clone(),
                            block_id,
                            text,
                            runs,
                            cx,
                        ));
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
                        let selection = highlights.range_for(&block_id);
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
                        cell = cell.child(self.render_selectable_text_block(
                            tab_key,
                            timeline_scope.clone(),
                            block_id,
                            text,
                            runs,
                            cx,
                        ));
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
        scope_id: SharedString,
        id_prefix: &str,
        lines: &[&str],
        highlights: &ActiveBlockHighlights,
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
            let line_content: AnyElement = if line.is_empty() {
                let is_selected = highlights.is_empty_block_selected(&block_id);
                self.render_empty_selectable_line(
                    tab_key,
                    scope_id.clone(),
                    block_id,
                    line_height,
                    is_selected,
                    theme,
                    cx,
                )
            } else {
                let selection = highlights.range_for(&block_id);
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
                        scope_id.clone(),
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
        highlights: &ActiveBlockHighlights,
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
                        highlights,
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
        highlights: &ActiveBlockHighlights,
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
                    let selection = highlights.range_for(&block_id);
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
                                    SharedString::new_static(TIMELINE_SELECTION_SCOPE),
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
                let tool_scope = row_id.clone();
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
                        tool_scope,
                        &format!("t{turn_idx}-s{step_idx}-tool"),
                        &lines,
                        highlights,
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
                    highlights,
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
                    highlights,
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
        let TabDetails::Agent(agent_meta) = &active_tab.details else {
            self.agent_text_blocks.borrow_mut().clear();
            return div().flex_1().w_full().into_any_element();
        };

        let tab_key = TabKey {
            machine: selected_ws.machine.clone(),
            tab_id: active_tab.tab_id,
        };

        // Precompute per-block highlight ranges from the previous frame's rendered block order
        // BEFORE clearing `agent_text_blocks` to record this frame's blocks.
        let highlights = {
            let prev_blocks = self.agent_text_blocks.borrow();
            match self
                .agent_selection
                .as_ref()
                .filter(|sel| sel.tab_key == tab_key)
            {
                Some(sel) => {
                    let spans: Vec<TextBlockSpan<'_>> = prev_blocks
                        .iter()
                        .map(|b| TextBlockSpan {
                            block_id: b.block_id.as_ref(),
                            scope_id: b.scope_id.as_ref(),
                            text: b.text.as_str(),
                        })
                        .collect();
                    let (ranges, selected_empty_blocks) =
                        compute_block_highlight_ranges(sel, &spans);
                    ActiveBlockHighlights {
                        ranges,
                        selected_empty_blocks,
                    }
                },
                None => ActiveBlockHighlights::empty(),
            }
        };
        self.agent_text_blocks.borrow_mut().clear();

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
                            &highlights,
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
                            &highlights,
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

        let key_for_text_down = tab_key.clone();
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
        .hit_map(&self.composer_hit_map)
        .on_text_mouse_down(
            cx.listener(move |this, event: &MouseDownEvent, window, cx| {
                this.begin_composer_selection(&key_for_text_down, event, window, cx);
            }),
        )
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
                    this.composer_selecting = None;
                    if this.agent_selection.take().is_some() {
                        this.agent_selecting = false;
                        cx.notify();
                    }
                }),
            )
            .on_mouse_move(
                cx.listener(move |this, event: &MouseMoveEvent, _window, cx| {
                    if this.composer_selecting.is_some() {
                        this.update_composer_selection(&key_for_move, event.position, cx);
                    } else {
                        this.update_agent_text_selection(&key_for_move, event.position, cx);
                    }
                }),
            )
            .on_mouse_up(
                MouseButton::Left,
                cx.listener(move |this, event: &MouseUpEvent, _window, cx| {
                    if this.composer_selecting.is_some() {
                        this.finish_composer_selection(&key_for_up, event.position, cx);
                    } else {
                        this.finish_agent_text_selection(&key_for_up, event.position, cx);
                    }
                }),
            )
            .on_mouse_up_out(
                MouseButton::Left,
                cx.listener(move |this, event: &MouseUpEvent, _window, cx| {
                    if this.composer_selecting.is_some() {
                        this.finish_composer_selection(&key_for_up_out, event.position, cx);
                    } else {
                        this.finish_agent_text_selection(&key_for_up_out, event.position, cx);
                    }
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

        let tab_key = TabKey {
            machine: MachineName::try_new("box-a")?,
            tab_id: TabId::from_bytes([1; 16]),
        };
        let single_sel = AgentTextSelection {
            tab_key: tab_key.clone(),
            scope_id: SharedString::new_static("timeline"),
            anchor_block_id: SharedString::new_static("b0"),
            anchor_byte: 12,
            head_block_id: SharedString::new_static("b0"),
            head_byte: 4,
        };
        let blocks = vec![TextBlockSpan {
            block_id: "b0",
            scope_id: "timeline",
            text: "0123456789abcdef",
        }];
        assert_eq!(
            resolve_ordered_block_selection(&single_sel, &blocks),
            Some(OrderedBlockSelection {
                start_idx: 0,
                start_byte: 4,
                end_idx: 0,
                end_byte: 12,
            })
        );
        assert_eq!(
            extract_selected_blocks_text(&single_sel, &blocks),
            Some("456789ab".to_owned())
        );
        Ok(())
    }

    #[test]
    fn multi_block_selection_handles_forward_backward_empty_lines_utf8_and_scope_isolation()
    -> Result<(), atc_protocol::ProtocolError> {
        let tab_key = TabKey {
            machine: MachineName::try_new("box-a")?,
            tab_id: TabId::from_bytes([2; 16]),
        };
        let blocks = vec![
            TextBlockSpan {
                block_id: "l0",
                scope_id: "timeline",
                text: "fn 🦀_first() {",
            },
            TextBlockSpan {
                block_id: "l1",
                scope_id: "timeline",
                text: "",
            },
            TextBlockSpan {
                block_id: "l2",
                scope_id: "tool-0-1",
                text: "isolated tool line",
            },
            TextBlockSpan {
                block_id: "l3",
                scope_id: "timeline",
                text: "    println!(\"日\");",
            },
            TextBlockSpan {
                block_id: "l4",
                scope_id: "timeline",
                text: "}",
            },
        ];

        // 1. Forward drag across an empty line + an interleaved foreign-scope block + multi-byte UTF-8.
        //    Interior byte 5 inside '🦀' (bytes 3..7) clamps cleanly to byte 3.
        let forward = AgentTextSelection {
            tab_key: tab_key.clone(),
            scope_id: SharedString::new_static("timeline"),
            anchor_block_id: SharedString::new_static("l0"),
            anchor_byte: 5,
            head_block_id: SharedString::new_static("l3"),
            head_byte: 17, // right after '日' (bytes 14..17)
        };
        assert_eq!(
            extract_selected_blocks_text(&forward, &blocks),
            Some("🦀_first() {\n\n    println!(\"日".to_owned())
        );
        let (ranges, empty_sel) = compute_block_highlight_ranges(&forward, &blocks);
        assert_eq!(
            ranges.get(&SharedString::new_static("l0")),
            Some(&(3..blocks[0].text.len()))
        );
        assert!(empty_sel.contains(&SharedString::new_static("l1")));
        assert!(!ranges.contains_key(&SharedString::new_static("l2")));
        assert_eq!(ranges.get(&SharedString::new_static("l3")), Some(&(0..17)));
        assert!(!ranges.contains_key(&SharedString::new_static("l4")));

        // 2. Backward/upward drag produces identical ordered text and highlight map.
        let backward = AgentTextSelection {
            tab_key: tab_key.clone(),
            scope_id: SharedString::new_static("timeline"),
            anchor_block_id: SharedString::new_static("l3"),
            anchor_byte: 17,
            head_block_id: SharedString::new_static("l0"),
            head_byte: 3,
        };
        assert_eq!(
            extract_selected_blocks_text(&backward, &blocks),
            Some("🦀_first() {\n\n    println!(\"日".to_owned())
        );

        // 3. Zero-length click without drag returns None.
        let click_only = AgentTextSelection {
            tab_key: tab_key.clone(),
            scope_id: SharedString::new_static("timeline"),
            anchor_block_id: SharedString::new_static("l0"),
            anchor_byte: 3,
            head_block_id: SharedString::new_static("l0"),
            head_byte: 3,
        };
        assert_eq!(resolve_ordered_block_selection(&click_only, &blocks), None);
        assert_eq!(extract_selected_blocks_text(&click_only, &blocks), None);

        // 4. Selection inside `tool-0-1` stays isolated from `timeline` blocks.
        let tool_sel = AgentTextSelection {
            tab_key,
            scope_id: SharedString::new_static("tool-0-1"),
            anchor_block_id: SharedString::new_static("l2"),
            anchor_byte: 0,
            head_block_id: SharedString::new_static("l2"),
            head_byte: 8,
        };
        assert_eq!(
            extract_selected_blocks_text(&tool_sel, &blocks),
            Some("isolated".to_owned())
        );
        Ok(())
    }

    #[test]
    fn hit_test_blocks_for_point_handles_inside_gaps_above_below_and_table_rows() {
        let rects = vec![
            // Row 0: two table columns side-by-side at y=10..30.
            TextBlockRect {
                index: 0,
                top: 10.0,
                bottom: 30.0,
                left: 0.0,
                right: 100.0,
            },
            TextBlockRect {
                index: 1,
                top: 10.0,
                bottom: 30.0,
                left: 110.0,
                right: 210.0,
            },
            // Gap y=30..40, then code line at y=40..60.
            TextBlockRect {
                index: 2,
                top: 40.0,
                bottom: 60.0,
                left: 0.0,
                right: 210.0,
            },
        ];

        assert_eq!(hit_test_blocks_for_point(50.0, 20.0, &[]), None);
        assert_eq!(hit_test_blocks_for_point(f32::NAN, 20.0, &rects), None);

        // Inside left and right table cells.
        assert_eq!(
            hit_test_blocks_for_point(40.0, 20.0, &rects),
            Some(BlockHitTarget::Inside(0))
        );
        assert_eq!(
            hit_test_blocks_for_point(150.0, 20.0, &rects),
            Some(BlockHitTarget::Inside(1))
        );

        // Above first block clamps to start of block 0.
        assert_eq!(
            hit_test_blocks_for_point(80.0, 2.0, &rects),
            Some(BlockHitTarget::ClampStart(0))
        );

        // Below last block clamps to end of block 2.
        assert_eq!(
            hit_test_blocks_for_point(80.0, 90.0, &rects),
            Some(BlockHitTarget::ClampEnd(2))
        );

        // Inside vertical gap: closer to top row clamps to end of row 0 (rightmost index 1);
        // closer to bottom row clamps to start of block 2.
        assert_eq!(
            hit_test_blocks_for_point(80.0, 33.0, &rects),
            Some(BlockHitTarget::ClampEnd(1))
        );
        assert_eq!(
            hit_test_blocks_for_point(80.0, 38.0, &rects),
            Some(BlockHitTarget::ClampStart(2))
        );
    }
}
