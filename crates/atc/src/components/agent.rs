//! Reusable GPUI Agent chat composer (`UI/ChatComposer`) and collapsible tool-call row
//! (`UI/ToolCallRow`) primitives implementing Page 1 of `design/atc.fig`.

use {
    crate::{
        app::MultiLineTextState,
        components::{
            ClickHandler, active_theme, apply_text_style,
            badge::{ActivityStatusIndicator, Pill},
            icons::IconName,
            input::clamp_cursor_to_char_boundary,
            render_icon_sized,
            theme::{ColorToken, Theme},
            tokens::{IconSize, LayoutMetric, Radius, Space, Stroke},
            typography::{FontRole, TypeScale, TypeWeight},
        },
    },
    atc_protocol::{ActivityStatus, HarnessKind, ToolCallStatus},
    core::ops::Range,
    gpui::{
        AnyElement, App, Bounds, ClickEvent, ElementId, FocusHandle, InteractiveElement,
        IntoElement, KeyDownEvent, MouseButton, MouseDownEvent, ParentElement, Pixels, Point,
        RenderOnce, SharedString, StatefulInteractiveElement, Styled, StyledText, TextLayout,
        TextRun, Window, canvas, div, fill, point, size,
    },
    std::{
        cell::{Cell, RefCell},
        rc::Rc,
    },
};

/// Placeholder copy rendered inside an empty [`ChatComposer`] matching `design/atc.fig`.
pub const CHAT_COMPOSER_PLACEHOLDER: &str =
    "Message the agent — Markdown supported, Shift-Enter for a new line";

/// Boxed key-down event handler attached to an interactive [`ChatComposer`].
type KeyDownHandler = Box<dyn Fn(&KeyDownEvent, &mut Window, &mut App) + 'static>;

/// Boxed mouse-down event handler invoked when the user clicks inside [`ChatComposer`]'s text area.
type TextMouseDownHandler = Box<dyn Fn(&MouseDownEvent, &mut Window, &mut App) + 'static>;

/// Pure vertical geometry for one prepainted composer line used by [`hit_test_composer_line`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ComposerLineRect {
    pub index: usize,
    pub top: f32,
    pub bottom: f32,
}

/// Target line resolution returned by [`hit_test_composer_line`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ComposerLineHit {
    /// Pointer is strictly above the first line; clamp to byte `0`.
    BeforeFirst,
    /// Pointer maps to rendered line `index`.
    Inside(usize),
    /// Pointer is strictly below the last line; clamp to the end of the draft.
    AfterLast,
}

/// Resolves which composer line (or top/bottom clamp) a pointer `y` coordinate targets across
/// prepainted [`ComposerLineRect`] entries.
pub fn hit_test_composer_line(y: f32, rects: &[ComposerLineRect]) -> Option<ComposerLineHit> {
    if rects.is_empty() || !y.is_finite() {
        return None;
    }

    for rect in rects {
        if y >= rect.top && y <= rect.bottom {
            return Some(ComposerLineHit::Inside(rect.index));
        }
    }

    let mut above: Option<(f32, usize)> = None;
    let mut below: Option<(f32, usize)> = None;
    for rect in rects {
        if rect.bottom < y {
            let dist = y - rect.bottom;
            if above.is_none_or(|(best, _)| dist <= best) {
                above = Some((dist, rect.index));
            }
        } else if rect.top > y {
            let dist = rect.top - y;
            if below.is_none_or(|(best, _)| dist < best) {
                below = Some((dist, rect.index));
            }
        }
    }

    match (above, below) {
        (None, Some(_)) => Some(ComposerLineHit::BeforeFirst),
        (Some(_), None) => Some(ComposerLineHit::AfterLast),
        (Some((dist_above, above_idx)), Some((dist_below, below_idx))) => {
            if dist_above <= dist_below {
                Some(ComposerLineHit::Inside(above_idx))
            } else {
                Some(ComposerLineHit::Inside(below_idx))
            }
        },
        (None, None) => None,
    }
}

/// Maps a [`ComposerLineHit`] plus optional line-local byte offset into a clamped draft-wide
/// UTF-8 byte offset.
pub fn resolve_composer_byte_offset(
    hit: ComposerLineHit,
    line_start_byte: usize,
    line_text: &str,
    local_byte: usize,
    total_len: usize,
) -> usize {
    match hit {
        ComposerLineHit::BeforeFirst => 0,
        ComposerLineHit::AfterLast => total_len,
        ComposerLineHit::Inside(_) => {
            let clamped_local = clamp_cursor_to_char_boundary(line_text, local_byte);
            line_start_byte.saturating_add(clamped_local).min(total_len)
        },
    }
}

struct ComposerLineHitEntry {
    line_start_byte: usize,
    line_text: String,
    bounds: Rc<Cell<Option<Bounds<Pixels>>>>,
    layout: Option<TextLayout>,
}

#[derive(Default)]
struct ComposerHitMapInner {
    total_len: usize,
    lines: Vec<ComposerLineHitEntry>,
}

/// Cloneable per-frame hit-test handle populated by [`ChatComposer`] during render and prepaint
/// so mouse clicks and drags map cleanly to UTF-8 byte offsets in [`MultiLineTextState`].
#[derive(Clone, Default)]
pub struct ComposerHitMap {
    inner: Rc<RefCell<ComposerHitMapInner>>,
}

impl ComposerHitMap {
    /// Creates an empty [`ComposerHitMap`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Clears all recorded line layouts and resets total draft length to `0`.
    pub fn clear(&self) {
        let mut inner = self.inner.borrow_mut();
        inner.total_len = 0;
        inner.lines.clear();
    }

    fn reset(&self, total_len: usize) {
        let mut inner = self.inner.borrow_mut();
        inner.total_len = total_len;
        inner.lines.clear();
    }

    fn push_line(
        &self,
        line_start_byte: usize,
        line_text: String,
        bounds: Rc<Cell<Option<Bounds<Pixels>>>>,
        layout: Option<TextLayout>,
    ) {
        self.inner.borrow_mut().lines.push(ComposerLineHitEntry {
            line_start_byte,
            line_text,
            bounds,
            layout,
        });
    }

    /// Maps window-space pointer coordinates `position` to a valid UTF-8 byte offset within the
    /// rendered [`MultiLineTextState`], guarding all [`TextLayout::index_for_position`] lookups
    /// behind prepainted bounds.
    pub fn hit_test(&self, position: Point<Pixels>) -> Option<usize> {
        let inner = self.inner.borrow();
        if inner.total_len == 0 {
            return Some(0);
        }

        let mut rects = Vec::with_capacity(inner.lines.len());
        for (index, entry) in inner.lines.iter().enumerate() {
            if let Some(bounds) = entry.bounds.get() {
                rects.push(ComposerLineRect {
                    index,
                    top: f32::from(bounds.top()),
                    bottom: f32::from(bounds.bottom()),
                });
            }
        }

        let hit = hit_test_composer_line(f32::from(position.y), &rects)?;
        match hit {
            ComposerLineHit::BeforeFirst => Some(0),
            ComposerLineHit::AfterLast => Some(inner.total_len),
            ComposerLineHit::Inside(idx) => {
                let entry = inner.lines.get(idx)?;
                let local_byte = match entry.layout.as_ref() {
                    Some(layout) => match layout.index_for_position(position) {
                        Ok(i) | Err(i) => i,
                    },
                    None => 0,
                };
                Some(resolve_composer_byte_offset(
                    hit,
                    entry.line_start_byte,
                    &entry.line_text,
                    local_byte,
                    inner.total_len,
                ))
            },
        }
    }
}

/// Semantic turn and draft state governing [`ChatComposer`]'s border and action button.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ChatComposerTurnState {
    /// No active turn and the draft buffer is empty or whitespace-only.
    IdleEmpty,
    /// No active turn and the draft buffer contains non-blank prompt text ready to submit.
    IdleReady,
    /// An ACP agent turn is currently running (`ActivityStatus::Working`).
    Working,
}

/// Pure resolved semantic styling for [`ChatComposer`] matching `UI/ChatComposer` in
/// `design/atc.fig`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ChatComposerStyle {
    pub card_bg: ColorToken,
    pub card_border: ColorToken,
    pub action_bg: ColorToken,
    pub action_icon: IconName,
    pub action_icon_size: IconSize,
    pub action_icon_color: ColorToken,
    pub action_opacity: f32,
    pub action_clickable: bool,
    pub show_caret: bool,
}

/// Resolves the [`ChatComposerTurnState`] from the Agent tab's [`ActivityStatus`] and whether
/// the unsent composer draft is blank.
pub const fn resolve_chat_composer_turn_state(
    status: ActivityStatus,
    is_draft_blank: bool,
) -> ChatComposerTurnState {
    if matches!(status, ActivityStatus::Working) {
        ChatComposerTurnState::Working
    } else if is_draft_blank {
        ChatComposerTurnState::IdleEmpty
    } else {
        ChatComposerTurnState::IdleReady
    }
}

/// Resolves semantic color, icon, opacity, caret, and clickability tokens for `UI/ChatComposer`.
pub const fn resolve_chat_composer_style(
    state: ChatComposerTurnState,
    focused: bool,
    action_disabled: bool,
) -> ChatComposerStyle {
    let card_border = if focused || matches!(state, ChatComposerTurnState::IdleReady) {
        ColorToken::Accent
    } else {
        ColorToken::Border
    };

    match state {
        ChatComposerTurnState::Working => ChatComposerStyle {
            card_bg: ColorToken::SurfaceRaised,
            card_border,
            action_bg: ColorToken::Danger,
            action_icon: IconName::Stop,
            action_icon_size: IconSize::Xs,
            action_icon_color: ColorToken::ButtonInk,
            action_opacity: if action_disabled {
                0.4
            } else {
                1.0
            },
            action_clickable: !action_disabled,
            show_caret: focused,
        },
        ChatComposerTurnState::IdleReady => ChatComposerStyle {
            card_bg: ColorToken::SurfaceRaised,
            card_border,
            action_bg: ColorToken::Accent,
            action_icon: IconName::Send,
            action_icon_size: IconSize::Sm,
            action_icon_color: ColorToken::ButtonInk,
            action_opacity: if action_disabled {
                0.4
            } else {
                1.0
            },
            action_clickable: !action_disabled,
            show_caret: focused,
        },
        ChatComposerTurnState::IdleEmpty => ChatComposerStyle {
            card_bg: ColorToken::SurfaceRaised,
            card_border,
            action_bg: ColorToken::Accent,
            action_icon: IconName::Send,
            action_icon_size: IconSize::Sm,
            action_icon_color: ColorToken::ButtonInk,
            action_opacity: 0.4,
            action_clickable: false,
            show_caret: focused,
        },
    }
}

/// One projected line of [`MultiLineTextState`] with line-local selection and caret byte offsets.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ComposerLineView<'a> {
    /// Line slice excluding any trailing `'\n'`.
    pub text: &'a str,
    /// Start byte offset of this line inside [`MultiLineTextState::text`].
    pub line_start_byte: usize,
    /// Line-local byte range (`0..=text.len()`) highlighted by the active selection, if non-empty.
    pub selection_range: Option<Range<usize>>,
    /// `true` when the active selection spans across the `'\n'` terminator following this line.
    pub selects_newline: bool,
    /// Line-local byte offset (`0..=text.len()`) of the caret when the cursor sits on this line.
    pub cursor_byte: Option<usize>,
}

/// Splits `state` into ordered [`ComposerLineView`] slices with per-line selection and cursor
/// byte offsets clamped to valid UTF-8 character boundaries.
pub fn split_composer_lines_for_render(state: &MultiLineTextState) -> Vec<ComposerLineView<'_>> {
    let full = state.text();
    let cursor = clamp_cursor_to_char_boundary(full, state.cursor_byte());
    let selection = state.selection_range().and_then(|range| {
        let start = clamp_cursor_to_char_boundary(full, range.start);
        let end = clamp_cursor_to_char_boundary(full, range.end);
        (start < end).then_some(start..end)
    });

    let mut lines = Vec::new();
    let mut line_start = 0usize;

    for raw_line in full.split('\n') {
        let line_end = line_start + raw_line.len();
        let has_newline = line_end < full.len();

        let cursor_byte = (cursor >= line_start && cursor <= line_end).then(|| cursor - line_start);

        let (selection_range, selects_newline) = match &selection {
            Some(sel) => {
                let local_start = sel.start.clamp(line_start, line_end) - line_start;
                let local_end = sel.end.clamp(line_start, line_end) - line_start;
                let range = (local_start < local_end).then_some(local_start..local_end);
                let spans_nl = has_newline && sel.start <= line_end && sel.end > line_end;
                (range, spans_nl)
            },
            None => (None, false),
        };

        lines.push(ComposerLineView {
            text: raw_line,
            line_start_byte: line_start,
            selection_range,
            selects_newline,
            cursor_byte,
        });

        line_start = line_end.saturating_add(1);
    }

    lines
}

/// Builds GPUI [`TextRun`] segments for one non-empty composer line, applying [`ColorToken::Selection`]
/// background over `selection_range` when present.
fn build_composer_line_runs(
    text: &str,
    selection_range: Option<Range<usize>>,
    theme: &Theme,
) -> Vec<TextRun> {
    let font = theme.typography().font(FontRole::Ui, TypeWeight::Regular);
    let color = theme.color(ColorToken::Ink);
    let selection_bg = theme.color(ColorToken::Selection);

    let make_run = |len: usize, selected: bool| TextRun {
        len,
        font: font.clone(),
        color,
        background_color: selected.then_some(selection_bg),
        underline: None,
        strikethrough: None,
    };

    let Some(sel) = selection_range else {
        return vec![make_run(text.len(), false)];
    };

    let start = clamp_cursor_to_char_boundary(text, sel.start);
    let end = clamp_cursor_to_char_boundary(text, sel.end);
    if start >= end {
        return vec![make_run(text.len(), false)];
    }

    let mut runs = Vec::with_capacity(3);
    if start > 0 {
        runs.push(make_run(start, false));
    }
    runs.push(make_run(end - start, true));
    if end < text.len() {
        runs.push(make_run(text.len() - end, false));
    }
    runs
}

/// Multi-line Agent chat composer card implementing `UI/ChatComposer` from Page 1 of
/// `design/atc.fig`.
#[derive(IntoElement)]
pub struct ChatComposer {
    id: ElementId,
    harness: HarnessKind,
    status: ActivityStatus,
    draft: MultiLineTextState,
    focused: bool,
    action_disabled: bool,
    focus_handle: Option<FocusHandle>,
    hit_map: Option<ComposerHitMap>,
    on_text_mouse_down: Option<TextMouseDownHandler>,
    on_send: Option<ClickHandler>,
    on_cancel: Option<ClickHandler>,
    on_key_down: Option<KeyDownHandler>,
}

impl ChatComposer {
    /// Creates a [`ChatComposer`] bound to `harness`, `status`, and the current unsent `draft`.
    pub fn new(
        id: impl Into<ElementId>,
        harness: HarnessKind,
        status: ActivityStatus,
        draft: &MultiLineTextState,
    ) -> Self {
        Self {
            id: id.into(),
            harness,
            status,
            draft: draft.clone(),
            focused: false,
            action_disabled: false,
            focus_handle: None,
            hit_map: None,
            on_text_mouse_down: None,
            on_send: None,
            on_cancel: None,
            on_key_down: None,
        }
    }

    /// Marks whether the composer text area currently holds keyboard focus.
    pub const fn focused(mut self, focused: bool) -> Self {
        self.focused = focused;
        self
    }

    /// Disables the right-hand Send / Stop action button (for example while an RPC is in flight
    /// or the target machine is offline).
    pub const fn action_disabled(mut self, disabled: bool) -> Self {
        self.action_disabled = disabled;
        self
    }

    /// Attaches a GPUI [`FocusHandle`] so clicking the composer focuses it and delivers key events.
    pub fn focus_handle(mut self, handle: &FocusHandle) -> Self {
        self.focus_handle = Some(handle.clone());
        self
    }

    /// Attaches a [`ComposerHitMap`] populated with every rendered line's bounds and text layout
    /// so clicks and drags inside the text area resolve accurately to draft byte offsets.
    pub fn hit_map(mut self, map: &ComposerHitMap) -> Self {
        self.hit_map = Some(map.clone());
        self
    }

    /// Registers a mouse-down handler invoked on left-clicks inside the composer text area
    /// (excluding the bottom controls row and Send/Stop button).
    pub fn on_text_mouse_down(
        mut self,
        handler: impl Fn(&MouseDownEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_text_mouse_down = Some(Box::new(handler));
        self
    }

    /// Registers a click handler invoked when the `IdleReady` Send button is clicked.
    pub fn on_send(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_send = Some(Box::new(handler));
        self
    }

    /// Registers a click handler invoked when the `Working` Stop button is clicked.
    pub fn on_cancel(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_cancel = Some(Box::new(handler));
        self
    }

    /// Registers a key-down handler invoked while this composer holds keyboard focus.
    pub fn on_key_down(
        mut self,
        handler: impl Fn(&KeyDownEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_key_down = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for ChatComposer {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = active_theme(cx);
        let turn_state = resolve_chat_composer_turn_state(self.status, self.draft.is_blank());
        let style = resolve_chat_composer_style(turn_state, self.focused, self.action_disabled);

        if let Some(hit_map) = &self.hit_map {
            hit_map.reset(self.draft.text().len());
        }

        let text_area_id = SharedString::from(format!("{}-text-area", self.id));
        let action_btn_id = SharedString::from(format!("{}-action", self.id));
        let line_height = TypeScale::Md.relaxed_line_height();
        let caret_y_offset = (line_height - LayoutMetric::CaretH.px()) * 0.5;
        let accent_color = theme.color(ColorToken::Accent);
        let selection_color = theme.color(ColorToken::Selection);

        let mut text_area = div()
            .id(text_area_id)
            .w_full()
            .min_h(line_height)
            .max_h(LayoutMetric::ComposerMaxH.px())
            .overflow_y_scroll()
            .cursor_text()
            .font_family(theme.typography().family(FontRole::Ui))
            .text_size(TypeScale::Md.font_size())
            .line_height(line_height)
            .font_weight(TypeWeight::Regular.font_weight())
            .flex()
            .flex_col();

        if self.draft.is_empty() {
            let mut placeholder_row = div()
                .w_full()
                .min_h(line_height)
                .flex()
                .flex_row()
                .items_center();

            if style.show_caret {
                placeholder_row = placeholder_row.child(
                    div()
                        .w(LayoutMetric::CaretW.px())
                        .h(LayoutMetric::CaretH.px())
                        .flex_shrink_0()
                        .bg(accent_color),
                );
            }

            placeholder_row = placeholder_row.child(
                div()
                    .flex_1()
                    .min_w(Space::Zero.px())
                    .text_color(theme.color(ColorToken::InkSubtle))
                    .child(CHAT_COMPOSER_PLACEHOLDER),
            );
            text_area = text_area.child(placeholder_row);
        } else {
            let lines = split_composer_lines_for_render(&self.draft);
            for line in lines {
                if line.text.is_empty() {
                    let mut empty_row = div()
                        .relative()
                        .w_full()
                        .h(line_height)
                        .flex()
                        .flex_row()
                        .items_center();

                    if style.show_caret && line.cursor_byte.is_some() {
                        empty_row = empty_row.child(
                            div()
                                .w(LayoutMetric::CaretW.px())
                                .h(LayoutMetric::CaretH.px())
                                .flex_shrink_0()
                                .bg(accent_color),
                        );
                    }
                    if line.selects_newline {
                        empty_row = empty_row.child(
                            div()
                                .w(Space::Space1.px())
                                .h(line_height)
                                .flex_shrink_0()
                                .bg(selection_color),
                        );
                    }
                    if let Some(hit_map) = &self.hit_map {
                        let bounds_cell = Rc::new(Cell::new(None));
                        let bounds_for_prepaint = bounds_cell.clone();
                        hit_map.push_line(line.line_start_byte, String::new(), bounds_cell, None);
                        let bounds_tracker = canvas(
                            move |bounds, _window, _cx| {
                                bounds_for_prepaint.set(Some(bounds));
                            },
                            |_bounds, (), _window, _cx| {},
                        )
                        .absolute()
                        .inset(Space::Zero.px());
                        empty_row = empty_row.child(bounds_tracker);
                    }
                    text_area = text_area.child(empty_row);
                } else {
                    let runs = build_composer_line_runs(line.text, line.selection_range, &theme);
                    let styled = StyledText::new(line.text.to_owned()).with_runs(runs);
                    let layout = styled.layout().clone();

                    let mut line_box = div()
                        .relative()
                        .w_full()
                        .min_h(line_height)
                        .text_color(theme.color(ColorToken::Ink))
                        .child(styled);

                    let bounds_cell = self.hit_map.as_ref().map(|hit_map| {
                        let cell = Rc::new(Cell::new(None));
                        hit_map.push_line(
                            line.line_start_byte,
                            line.text.to_owned(),
                            cell.clone(),
                            Some(layout.clone()),
                        );
                        cell
                    });
                    let caret_opt = style.show_caret.then_some(line.cursor_byte).flatten();

                    if bounds_cell.is_some() || caret_opt.is_some() {
                        let line_overlay = canvas(
                            move |bounds, _window, _cx| {
                                if let Some(cell) = &bounds_cell {
                                    cell.set(Some(bounds));
                                }
                            },
                            move |bounds, (), window, _cx| {
                                if let Some(cursor_byte) = caret_opt
                                    && let Some(pos) = layout.position_for_index(cursor_byte)
                                {
                                    let max_x = (bounds.origin.x + bounds.size.width
                                        - LayoutMetric::CaretW.px())
                                    .max(bounds.origin.x);
                                    let x = pos.x.clamp(bounds.origin.x, max_x);
                                    let caret_bounds = Bounds::new(
                                        point(x, pos.y + caret_y_offset),
                                        size(LayoutMetric::CaretW.px(), LayoutMetric::CaretH.px()),
                                    );
                                    window.paint_quad(fill(caret_bounds, accent_color));
                                }
                            },
                        )
                        .absolute()
                        .inset(Space::Zero.px());
                        line_box = line_box.child(line_overlay);
                    }

                    text_area = text_area.child(line_box);
                }
            }
        }

        if self.on_text_mouse_down.is_some() || self.focus_handle.is_some() {
            let focus_for_text = self.focus_handle.clone();
            let text_mouse_down = self.on_text_mouse_down;
            text_area = text_area.on_mouse_down(MouseButton::Left, move |event, window, cx| {
                if let Some(handle) = &focus_for_text {
                    window.focus(handle, cx);
                }
                if let Some(handler) = &text_mouse_down {
                    handler(event, window, cx);
                }
                cx.stop_propagation();
            });
        }

        let action_icon = render_icon_sized(
            style.action_icon,
            style.action_icon_size,
            theme.color(style.action_icon_color),
        );

        let mut action_btn = div()
            .id(action_btn_id)
            .size(LayoutMetric::ControlH.px())
            .flex_shrink_0()
            .rounded(Radius::Default.px())
            .bg(theme.color(style.action_bg))
            .opacity(style.action_opacity)
            .flex()
            .items_center()
            .justify_center()
            .on_mouse_down(MouseButton::Left, |_event, _window, cx| {
                cx.stop_propagation();
            })
            .child(action_icon);

        if style.action_clickable {
            action_btn = action_btn.cursor_pointer().hover(|s| s.opacity(0.9));
            let handler = match turn_state {
                ChatComposerTurnState::Working => self.on_cancel,
                ChatComposerTurnState::IdleReady => self.on_send,
                ChatComposerTurnState::IdleEmpty => None,
            };
            if let Some(handler) = handler {
                action_btn = action_btn.on_click(move |event, window, cx| {
                    handler(event, window, cx);
                });
            }
        } else {
            action_btn = action_btn.cursor_default();
        }

        let controls_row = div()
            .w_full()
            .h(LayoutMetric::ControlH.px())
            .flex()
            .flex_row()
            .items_center()
            .justify_between()
            .child(Pill::harness(self.harness))
            .child(action_btn);

        let mut card = div()
            .id(self.id)
            .w_full()
            .p(Space::Space3.px())
            .gap(Space::Space2.px())
            .rounded(Radius::Default.px())
            .border(Stroke::Thin.px())
            .border_color(theme.color(style.card_border))
            .bg(theme.color(style.card_bg))
            .flex()
            .flex_col()
            .child(text_area)
            .child(controls_row);

        if let Some(focus_handle) = self.focus_handle {
            let focus_for_click = focus_handle.clone();
            card = card.track_focus(&focus_handle).on_mouse_down(
                MouseButton::Left,
                move |_event, window, cx| {
                    window.focus(&focus_for_click, cx);
                    cx.stop_propagation();
                },
            );
        }

        if let Some(handler) = self.on_key_down {
            card = card.on_key_down(move |event, window, cx| {
                handler(event, window, cx);
            });
        }

        card
    }
}

/// Pure resolved semantic visual specification for [`ToolCallRow`] (`UI/ToolCallRow` in
/// `design/atc.fig`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ToolCallRowVisual {
    pub chevron: IconName,
    pub status_icon: IconName,
    pub status_color: ColorToken,
    pub activity_status: ActivityStatus,
    pub is_spinning: bool,
}

/// Resolves the chevron, status icon, semantic color, and spinner flag for `UI/ToolCallRow`.
pub const fn resolve_tool_call_visual(status: ToolCallStatus, expanded: bool) -> ToolCallRowVisual {
    let chevron = if expanded {
        IconName::ChevronDown
    } else {
        IconName::ChevronRight
    };

    match status {
        ToolCallStatus::Completed => ToolCallRowVisual {
            chevron,
            status_icon: IconName::StatusDone,
            status_color: ColorToken::Success,
            activity_status: ActivityStatus::Done,
            is_spinning: false,
        },
        ToolCallStatus::Pending | ToolCallStatus::InProgress => ToolCallRowVisual {
            chevron,
            status_icon: IconName::StatusWorking,
            status_color: ColorToken::Accent,
            activity_status: ActivityStatus::Working,
            is_spinning: true,
        },
        ToolCallStatus::Failed => ToolCallRowVisual {
            chevron,
            status_icon: IconName::StatusNeedsInput,
            status_color: ColorToken::Danger,
            activity_status: ActivityStatus::NeedsInput,
            is_spinning: false,
        },
    }
}

/// Splits an optional leading verb (such as `"Read"`, `"Edit"`, `"Run"`, or `"read_file:"`) from
/// its trailing monospace argument path/command while preserving single-token or path-headed
/// titles cleanly.
pub fn split_tool_call_title(title: &str) -> (&str, Option<&str>) {
    let trimmed = title.trim();
    if trimmed.is_empty() {
        return ("", None);
    }

    let Some((raw_head, raw_tail)) = trimmed.split_once(char::is_whitespace) else {
        return (trimmed, None);
    };
    let arg = raw_tail.trim();
    if arg.is_empty() {
        return (trimmed, None);
    }

    let verb = raw_head.strip_suffix(':').unwrap_or(raw_head);
    let is_verb_token = !verb.is_empty()
        && verb
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        && verb.bytes().any(|b| b.is_ascii_alphabetic());

    if is_verb_token {
        (verb, Some(arg))
    } else {
        (trimmed, None)
    }
}

/// Splits tool-call output `detail` into ordered lines without a phantom trailing blank line
/// after a final `\n` or `\r\n`.
pub fn split_tool_output_lines(detail: &str) -> Vec<&str> {
    if detail.is_empty() {
        return Vec::new();
    }
    let body = detail
        .strip_suffix("\r\n")
        .or_else(|| detail.strip_suffix('\n'))
        .unwrap_or(detail);
    body.split('\n')
        .map(|line| line.strip_suffix('\r').unwrap_or(line))
        .collect()
}

/// Formats a line count header caption (`"1 line"` or `"{n} lines"`).
pub fn format_line_count_label(line_count: usize) -> String {
    if line_count == 1 {
        "1 line".to_owned()
    } else {
        format!("{line_count} lines")
    }
}

/// Expandable tool-call timeline row implementing `UI/ToolCallRow` from Page 1 of
/// `design/atc.fig`.
#[derive(IntoElement)]
pub struct ToolCallRow {
    id: ElementId,
    title: SharedString,
    detail: Option<SharedString>,
    status: ToolCallStatus,
    expanded: bool,
    detail_content: Option<AnyElement>,
    on_toggle: Option<ClickHandler>,
}

impl ToolCallRow {
    /// Creates a [`ToolCallRow`] in collapsed state with no output detail.
    pub fn new(
        id: impl Into<ElementId>,
        title: impl Into<SharedString>,
        status: ToolCallStatus,
    ) -> Self {
        Self {
            id: id.into(),
            title: title.into(),
            detail: None,
            status,
            expanded: false,
            detail_content: None,
            on_toggle: None,
        }
    }

    /// Sets optional tool output detail text displayed when expanded.
    pub fn detail(mut self, detail: Option<impl Into<SharedString>>) -> Self {
        self.detail = detail.map(Into::into);
        self
    }

    /// Sets whether the tool output block is expanded.
    pub const fn expanded(mut self, expanded: bool) -> Self {
        self.expanded = expanded;
        self
    }

    /// Replaces the default numbered output lines inside the `Tool Output Block` with custom
    /// content (for example, selectable `StyledText` rows wired to highlight-to-copy).
    pub fn detail_content(mut self, element: impl IntoElement) -> Self {
        self.detail_content = Some(element.into_any_element());
        self
    }

    /// Registers a click handler invoked on the header row to toggle expand/collapse.
    pub fn on_toggle(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_toggle = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for ToolCallRow {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = active_theme(cx);
        let visual = resolve_tool_call_visual(self.status, self.expanded);
        let (verb, argument) = split_tool_call_title(self.title.as_ref());

        let header_id = SharedString::from(format!("{}-header", self.id));
        let output_id = SharedString::from(format!("{}-output", self.id));
        let hover_bg = theme.color(ColorToken::Hover);

        let mut title_el = apply_text_style(
            div(),
            &theme,
            FontRole::Ui,
            TypeScale::Md,
            TypeWeight::Medium,
        )
        .text_color(theme.color(ColorToken::Ink))
        .child(verb.to_owned());

        title_el = if argument.is_some() {
            title_el.flex_shrink_0()
        } else {
            title_el.flex_1().min_w(Space::Zero.px()).truncate()
        };

        let mut header = div()
            .id(header_id)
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
            .child(render_icon_sized(
                visual.chevron,
                IconSize::Sm,
                theme.color(ColorToken::InkSubtle),
            ))
            .child(ActivityStatusIndicator::new(visual.activity_status))
            .child(title_el);

        if let Some(arg) = argument {
            header = header.child(
                apply_text_style(
                    div(),
                    &theme,
                    FontRole::Mono,
                    TypeScale::Md,
                    TypeWeight::Regular,
                )
                .flex_1()
                .min_w(Space::Zero.px())
                .truncate()
                .text_color(theme.color(ColorToken::InkMuted))
                .child(arg.to_owned()),
            );
        }

        if let Some(handler) = self.on_toggle {
            header = header.on_click(move |event, window, cx| {
                handler(event, window, cx);
            });
        }

        let mut root = div()
            .id(self.id)
            .w_full()
            .flex()
            .flex_col()
            .gap(Space::Space1.px())
            .child(header);

        if self.expanded
            && let Some(detail) = self.detail.as_deref()
            && !detail.is_empty()
        {
            let lines = split_tool_output_lines(detail);
            let line_count = lines.len();

            let output_header = apply_text_style(
                div(),
                &theme,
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
            .child("Output")
            .child(format_line_count_label(line_count));

            let body = if let Some(custom_content) = self.detail_content {
                div()
                    .id(output_id)
                    .w_full()
                    .max_h(LayoutMetric::CodeBlockMaxH.px())
                    .overflow_y_scroll()
                    .child(custom_content)
            } else {
                let mut rows = div()
                    .id(output_id)
                    .w_full()
                    .max_h(LayoutMetric::CodeBlockMaxH.px())
                    .overflow_y_scroll()
                    .flex()
                    .flex_col();

                for (idx, line) in lines.iter().enumerate() {
                    let row_bg = if idx % 2 == 0 {
                        ColorToken::Canvas
                    } else {
                        ColorToken::Surface
                    };
                    let row = div()
                        .w_full()
                        .bg(theme.color(row_bg))
                        .px(Space::Space2.px())
                        .py(Space::Zero.px())
                        .gap(Space::Space2.px())
                        .flex()
                        .flex_row()
                        .items_start()
                        .child(
                            apply_text_style(
                                div(),
                                &theme,
                                FontRole::Mono,
                                TypeScale::Sm,
                                TypeWeight::Regular,
                            )
                            .w(LayoutMetric::CodeLineNoW.px())
                            .flex_shrink_0()
                            .flex()
                            .justify_end()
                            .line_height(TypeScale::Md.relaxed_line_height())
                            .text_color(theme.color(ColorToken::InkSubtle))
                            .child((idx + 1).to_string()),
                        )
                        .child(
                            apply_text_style(
                                div(),
                                &theme,
                                FontRole::Mono,
                                TypeScale::Md,
                                TypeWeight::Regular,
                            )
                            .flex_1()
                            .min_w(Space::Zero.px())
                            .line_height(TypeScale::Md.relaxed_line_height())
                            .text_color(theme.color(ColorToken::Ink))
                            .child((*line).to_owned()),
                        );
                    rows = rows.child(row);
                }
                rows
            };

            let output_block = div().w_full().pl(Space::Space4.px()).child(
                div()
                    .w_full()
                    .rounded(Radius::Default.px())
                    .border(Stroke::Thin.px())
                    .border_color(theme.color(ColorToken::Border))
                    .bg(theme.color(ColorToken::Canvas))
                    .overflow_hidden()
                    .flex()
                    .flex_col()
                    .child(output_header)
                    .child(body),
            );
            root = root.child(output_block);
        }

        root
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chat_composer_turn_state_maps_all_activity_statuses_and_blank_drafts() {
        assert_eq!(
            resolve_chat_composer_turn_state(ActivityStatus::Idle, true),
            ChatComposerTurnState::IdleEmpty
        );
        assert_eq!(
            resolve_chat_composer_turn_state(ActivityStatus::Idle, false),
            ChatComposerTurnState::IdleReady
        );
        assert_eq!(
            resolve_chat_composer_turn_state(ActivityStatus::Done, true),
            ChatComposerTurnState::IdleEmpty
        );
        assert_eq!(
            resolve_chat_composer_turn_state(ActivityStatus::Done, false),
            ChatComposerTurnState::IdleReady
        );
        assert_eq!(
            resolve_chat_composer_turn_state(ActivityStatus::NeedsInput, true),
            ChatComposerTurnState::IdleEmpty
        );
        assert_eq!(
            resolve_chat_composer_turn_state(ActivityStatus::NeedsInput, false),
            ChatComposerTurnState::IdleReady
        );
        assert_eq!(
            resolve_chat_composer_turn_state(ActivityStatus::Working, true),
            ChatComposerTurnState::Working
        );
        assert_eq!(
            resolve_chat_composer_turn_state(ActivityStatus::Working, false),
            ChatComposerTurnState::Working
        );
    }

    #[test]
    fn chat_composer_style_matches_idle_empty_idle_ready_working_focus_and_disabled_states() {
        // IdleEmpty unfocused: Border stroke, disabled 0.4 Accent Send button, no caret.
        let idle_empty =
            resolve_chat_composer_style(ChatComposerTurnState::IdleEmpty, false, false);
        assert_eq!(idle_empty.card_bg, ColorToken::SurfaceRaised);
        assert_eq!(idle_empty.card_border, ColorToken::Border);
        assert_eq!(idle_empty.action_bg, ColorToken::Accent);
        assert_eq!(idle_empty.action_icon, IconName::Send);
        assert_eq!(idle_empty.action_icon_size, IconSize::Sm);
        assert_eq!(idle_empty.action_icon_color, ColorToken::ButtonInk);
        assert_eq!(idle_empty.action_opacity, 0.4);
        assert!(!idle_empty.action_clickable);
        assert!(!idle_empty.show_caret);

        // IdleEmpty focused: Accent border + caret, button still non-clickable at 0.4 opacity.
        let idle_empty_focused =
            resolve_chat_composer_style(ChatComposerTurnState::IdleEmpty, true, false);
        assert_eq!(idle_empty_focused.card_border, ColorToken::Accent);
        assert!(idle_empty_focused.show_caret);
        assert!(!idle_empty_focused.action_clickable);
        assert_eq!(idle_empty_focused.action_opacity, 0.4);

        // IdleReady unfocused & enabled: Accent border + clickable full-opacity Send button.
        let idle_ready =
            resolve_chat_composer_style(ChatComposerTurnState::IdleReady, false, false);
        assert_eq!(idle_ready.card_border, ColorToken::Accent);
        assert_eq!(idle_ready.action_bg, ColorToken::Accent);
        assert_eq!(idle_ready.action_icon, IconName::Send);
        assert_eq!(idle_ready.action_opacity, 1.0);
        assert!(idle_ready.action_clickable);
        assert!(!idle_ready.show_caret);

        // IdleReady disabled (e.g., offline or in-flight submit): dimmed & non-clickable.
        let idle_ready_disabled =
            resolve_chat_composer_style(ChatComposerTurnState::IdleReady, true, true);
        assert_eq!(idle_ready_disabled.action_opacity, 0.4);
        assert!(!idle_ready_disabled.action_clickable);
        assert!(idle_ready_disabled.show_caret);

        // Working enabled: Danger Stop button with Xs icon, Border when unfocused, Accent when focused.
        let working_unfocused =
            resolve_chat_composer_style(ChatComposerTurnState::Working, false, false);
        assert_eq!(working_unfocused.card_border, ColorToken::Border);
        assert_eq!(working_unfocused.action_bg, ColorToken::Danger);
        assert_eq!(working_unfocused.action_icon, IconName::Stop);
        assert_eq!(working_unfocused.action_icon_size, IconSize::Xs);
        assert_eq!(working_unfocused.action_icon_color, ColorToken::ButtonInk);
        assert_eq!(working_unfocused.action_opacity, 1.0);
        assert!(working_unfocused.action_clickable);

        let working_disabled =
            resolve_chat_composer_style(ChatComposerTurnState::Working, true, true);
        assert_eq!(working_disabled.card_border, ColorToken::Accent);
        assert_eq!(working_disabled.action_opacity, 0.4);
        assert!(!working_disabled.action_clickable);
        assert!(working_disabled.show_caret);
    }

    #[test]
    fn split_composer_lines_for_render_projects_ascii_multiline_trailing_newline_and_utf8() {
        // Empty buffer produces one empty line with cursor at 0.
        let empty = MultiLineTextState::default();
        assert_eq!(split_composer_lines_for_render(&empty), vec![
            ComposerLineView {
                text: "",
                line_start_byte: 0,
                selection_range: None,
                selects_newline: false,
                cursor_byte: Some(0),
            }
        ]);

        // Trailing newline places cursor on the trailing empty line.
        let trailing_nl = MultiLineTextState::new("hello\n");
        assert_eq!(split_composer_lines_for_render(&trailing_nl), vec![
            ComposerLineView {
                text: "hello",
                line_start_byte: 0,
                selection_range: None,
                selects_newline: false,
                cursor_byte: None,
            },
            ComposerLineView {
                text: "",
                line_start_byte: 6,
                selection_range: None,
                selects_newline: false,
                cursor_byte: Some(0),
            },
        ]);

        // Multi-line multi-byte UTF-8 selection spanning across an empty middle line.
        let mut utf8 = MultiLineTextState::new("🦀 hi\n\n日本語!");
        assert!(utf8.move_left(false)); // before '!'
        assert!(utf8.move_up(true)); // select across line 2 to empty middle line
        assert!(utf8.move_up(true)); // select onto line 0
        // Cursor moved from col 3 ("日本語") -> col 0 ("") -> col 0 ("🦀 hi").
        let lines = split_composer_lines_for_render(&utf8);
        assert_eq!(lines.len(), 3);
        assert_eq!(lines[0], ComposerLineView {
            text: "🦀 hi",
            line_start_byte: 0,
            selection_range: Some(0..7),
            selects_newline: true,
            cursor_byte: Some(0),
        });
        assert_eq!(lines[1], ComposerLineView {
            text: "",
            line_start_byte: 8,
            selection_range: None,
            selects_newline: true,
            cursor_byte: None,
        });
        assert_eq!(lines[2], ComposerLineView {
            text: "日本語!",
            line_start_byte: 9,
            selection_range: Some(0..9),
            selects_newline: false,
            cursor_byte: None,
        });

        // Verify runs produced for a selected UTF-8 line sum to exact byte length.
        let theme = Theme::default();
        let runs =
            build_composer_line_runs(lines[2].text, lines[2].selection_range.clone(), &theme);
        assert_eq!(runs.len(), 2);
        assert_eq!(runs[0].len, 9);
        assert!(runs[0].background_color.is_some());
        assert_eq!(runs[1].len, 1);
        assert!(runs[1].background_color.is_none());
        assert_eq!(
            runs.iter().map(|r| r.len).sum::<usize>(),
            lines[2].text.len()
        );
    }

    #[test]
    fn tool_call_visual_covers_all_four_statuses_and_collapse_states() {
        let completed_collapsed = resolve_tool_call_visual(ToolCallStatus::Completed, false);
        assert_eq!(completed_collapsed.chevron, IconName::ChevronRight);
        assert_eq!(completed_collapsed.status_icon, IconName::StatusDone);
        assert_eq!(completed_collapsed.status_color, ColorToken::Success);
        assert_eq!(completed_collapsed.activity_status, ActivityStatus::Done);
        assert!(!completed_collapsed.is_spinning);

        let completed_expanded = resolve_tool_call_visual(ToolCallStatus::Completed, true);
        assert_eq!(completed_expanded.chevron, IconName::ChevronDown);
        assert_eq!(completed_expanded.status_icon, IconName::StatusDone);

        for active in [ToolCallStatus::Pending, ToolCallStatus::InProgress] {
            let visual = resolve_tool_call_visual(active, false);
            assert_eq!(visual.chevron, IconName::ChevronRight);
            assert_eq!(visual.status_icon, IconName::StatusWorking);
            assert_eq!(visual.status_color, ColorToken::Accent);
            assert_eq!(visual.activity_status, ActivityStatus::Working);
            assert!(visual.is_spinning);
        }

        let failed = resolve_tool_call_visual(ToolCallStatus::Failed, true);
        assert_eq!(failed.chevron, IconName::ChevronDown);
        assert_eq!(failed.status_icon, IconName::StatusNeedsInput);
        assert_eq!(failed.status_color, ColorToken::Danger);
        assert_eq!(failed.activity_status, ActivityStatus::NeedsInput);
        assert!(!failed.is_spinning);
    }

    #[test]
    fn split_tool_call_title_and_output_lines_handle_verbs_paths_crlf_and_empty_inputs() {
        assert_eq!(
            split_tool_call_title("Read crates/atc/src/agent/markdown.rs"),
            ("Read", Some("crates/atc/src/agent/markdown.rs"))
        );
        assert_eq!(
            split_tool_call_title("  Edit:   docs/spec.md  "),
            ("Edit", Some("docs/spec.md"))
        );
        assert_eq!(
            split_tool_call_title("read_file Cargo.toml"),
            ("read_file", Some("Cargo.toml"))
        );
        assert_eq!(split_tool_call_title("terminal"), ("terminal", None));
        assert_eq!(
            split_tool_call_title("src/main.rs summary"),
            ("src/main.rs summary", None)
        );
        assert_eq!(split_tool_call_title("   "), ("", None));

        assert!(split_tool_output_lines("").is_empty());
        assert_eq!(split_tool_output_lines("single"), vec!["single"]);
        assert_eq!(split_tool_output_lines("a\nb\n"), vec!["a", "b"]);
        assert_eq!(split_tool_output_lines("a\r\nb\r\n"), vec!["a", "b"]);
        assert_eq!(split_tool_output_lines("a\n\nb"), vec!["a", "", "b"]);
        assert_eq!(format_line_count_label(0), "0 lines");
        assert_eq!(format_line_count_label(1), "1 line");
        assert_eq!(format_line_count_label(42), "42 lines");
    }

    #[test]
    fn composer_line_hit_test_and_byte_offset_mapping_handle_multiline_empty_and_utf8() {
        let rects = vec![
            ComposerLineRect {
                index: 0,
                top: 100.0,
                bottom: 120.0,
            },
            ComposerLineRect {
                index: 1,
                top: 120.0,
                bottom: 140.0,
            },
            ComposerLineRect {
                index: 2,
                top: 144.0,
                bottom: 164.0,
            },
        ];

        assert_eq!(hit_test_composer_line(110.0, &[]), None);
        assert_eq!(hit_test_composer_line(f32::NAN, &rects), None);

        // Above first line -> BeforeFirst (byte 0).
        assert_eq!(
            hit_test_composer_line(80.0, &rects),
            Some(ComposerLineHit::BeforeFirst)
        );
        // Inside each line.
        assert_eq!(
            hit_test_composer_line(110.0, &rects),
            Some(ComposerLineHit::Inside(0))
        );
        assert_eq!(
            hit_test_composer_line(130.0, &rects),
            Some(ComposerLineHit::Inside(1))
        );
        // Inside small inter-line gap picks closer line.
        assert_eq!(
            hit_test_composer_line(141.0, &rects),
            Some(ComposerLineHit::Inside(1))
        );
        assert_eq!(
            hit_test_composer_line(143.0, &rects),
            Some(ComposerLineHit::Inside(2))
        );
        // Below last line -> AfterLast (end of draft).
        assert_eq!(
            hit_test_composer_line(200.0, &rects),
            Some(ComposerLineHit::AfterLast)
        );

        // Draft: "🦀 hi\n\n日本語" (bytes: line 0 = 0..7, empty line 1 = 8..8, line 2 = 9..18, total 18).
        let total_len = "🦀 hi\n\n日本語".len();
        assert_eq!(
            resolve_composer_byte_offset(ComposerLineHit::BeforeFirst, 0, "🦀 hi", 5, total_len),
            0
        );
        assert_eq!(
            resolve_composer_byte_offset(ComposerLineHit::AfterLast, 9, "日本語", 0, total_len),
            total_len
        );
        // Interior byte inside 4-byte emoji on line 0 clamps safely to 0.
        assert_eq!(
            resolve_composer_byte_offset(ComposerLineHit::Inside(0), 0, "🦀 hi", 2, total_len),
            0
        );
        // Empty middle line resolves to its start byte offset (8).
        assert_eq!(
            resolve_composer_byte_offset(ComposerLineHit::Inside(1), 8, "", 0, total_len),
            8
        );
        // Interior byte 5 inside '本' (bytes 3..6 of "日本語") clamps to 3 -> 9 + 3 = 12.
        assert_eq!(
            resolve_composer_byte_offset(ComposerLineHit::Inside(2), 9, "日本語", 5, total_len),
            12
        );

        // Empty hit map returns Some(0) cleanly without panicking.
        let map = ComposerHitMap::new();
        assert_eq!(
            map.hit_test(point(Space::Zero.px(), Space::Zero.px())),
            Some(0)
        );
    }
}
