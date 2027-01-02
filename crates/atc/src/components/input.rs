use {
    crate::components::{
        ClickHandler, active_theme, apply_text_style,
        icons::IconName,
        menu::DropdownMenu,
        render_icon,
        theme::ColorToken,
        tokens::{LayoutMetric, Radius, Space, Stroke},
        typography::{FontRole, TypeScale, TypeWeight},
    },
    gpui::{
        AnyElement, App, ClickEvent, ElementId, FocusHandle, InteractiveElement, IntoElement,
        KeyDownEvent, ParentElement, RenderOnce, SharedString, StatefulInteractiveElement, Styled,
        Window, div,
    },
};

/// Visual state for [`InputField`] matching `UI/InputField` in `design/atc.fig`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum InputFieldState {
    #[default]
    Default,
    Focused,
    DropdownOpen,
    Error,
}

/// Pure resolved semantic styling for [`InputField`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InputFieldStyle {
    pub bg: ColorToken,
    pub border: ColorToken,
    pub round_bottom: bool,
    pub bottom_border: bool,
    pub show_caret: bool,
}

/// Resolves the effective [`InputFieldState`] when a floating [`DropdownMenu`]
/// is attached beneath [`InputField`].
pub const fn effective_input_field_state(
    state: InputFieldState,
    has_dropdown: bool,
) -> InputFieldState {
    if has_dropdown {
        InputFieldState::DropdownOpen
    } else {
        state
    }
}

/// Resolves semantic tokens and border rounding for `UI/InputField`.
pub const fn resolve_input_field_style(state: InputFieldState) -> InputFieldStyle {
    match state {
        InputFieldState::Default => InputFieldStyle {
            bg: ColorToken::SurfaceRaised,
            border: ColorToken::Border,
            round_bottom: true,
            bottom_border: true,
            show_caret: false,
        },
        InputFieldState::Focused => InputFieldStyle {
            bg: ColorToken::SurfaceRaised,
            border: ColorToken::Accent,
            round_bottom: true,
            bottom_border: true,
            show_caret: true,
        },
        InputFieldState::DropdownOpen => InputFieldStyle {
            bg: ColorToken::SurfaceRaised,
            border: ColorToken::Accent,
            round_bottom: false,
            bottom_border: false,
            show_caret: true,
        },
        InputFieldState::Error => InputFieldStyle {
            bg: ColorToken::SurfaceRaised,
            border: ColorToken::Danger,
            round_bottom: true,
            bottom_border: true,
            show_caret: false,
        },
    }
}

/// Boxed key-down event handler attached to an interactive [`InputField`].
type KeyDownHandler = Box<dyn Fn(&KeyDownEvent, &mut Window, &mut App) + 'static>;

/// Clamps `byte_index` to the nearest valid UTF-8 character boundary at or before `byte_index`.
pub fn clamp_cursor_to_char_boundary(text: &str, byte_index: usize) -> usize {
    let mut index = byte_index.min(text.len());
    while index > 0 && !text.is_char_boundary(index) {
        index -= 1;
    }
    index
}

/// Pure single-line UTF-8 text editing state with character-boundary-safe cursor operations.
///
/// Strips `\r` and `\n` on insertion/paste so single-line inputs (such as the `~/`
/// workspace path input) can never accumulate embedded line breaks.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TextInputState {
    text: String,
    cursor_byte: usize,
}

impl TextInputState {
    /// Creates a new [`TextInputState`] initialized with `initial` and the cursor at the end.
    pub fn new(initial: impl Into<String>) -> Self {
        let mut state = Self::default();
        state.insert_str(&initial.into());
        state
    }

    /// Returns the full current single-line text.
    pub fn text(&self) -> &str {
        &self.text
    }

    /// Returns the current cursor position as a valid UTF-8 byte offset within [`Self::text`].
    pub const fn cursor_byte(&self) -> usize {
        self.cursor_byte
    }

    /// Returns the slice of text strictly before the cursor.
    pub fn text_before_cursor(&self) -> &str {
        self.text.get(..self.cursor_byte).unwrap_or("")
    }

    /// Returns the slice of text strictly after the cursor.
    pub fn text_after_cursor(&self) -> &str {
        self.text.get(self.cursor_byte..).unwrap_or("")
    }

    /// Inserts `s` at the cursor after stripping `\r` and `\n`, advancing the cursor.
    pub fn insert_str(&mut self, s: &str) {
        let sanitized: String = s.chars().filter(|&ch| ch != '\r' && ch != '\n').collect();
        if sanitized.is_empty() {
            return;
        }
        self.text.insert_str(self.cursor_byte, &sanitized);
        self.cursor_byte += sanitized.len();
    }

    /// Deletes the Unicode scalar value immediately preceding the cursor.
    pub fn backspace(&mut self) -> bool {
        let Some((prev_byte, _)) = self.text_before_cursor().char_indices().next_back() else {
            return false;
        };
        self.text.drain(prev_byte..self.cursor_byte);
        self.cursor_byte = prev_byte;
        true
    }

    /// Deletes the Unicode scalar value immediately following the cursor.
    pub fn delete(&mut self) -> bool {
        let Some(next_char) = self.text_after_cursor().chars().next() else {
            return false;
        };
        let end_byte = self.cursor_byte + next_char.len_utf8();
        self.text.drain(self.cursor_byte..end_byte);
        true
    }

    /// Moves the cursor one Unicode scalar value to the left.
    pub fn move_left(&mut self) -> bool {
        let Some((prev_byte, _)) = self.text_before_cursor().char_indices().next_back() else {
            return false;
        };
        self.cursor_byte = prev_byte;
        true
    }

    /// Moves the cursor one Unicode scalar value to the right.
    pub fn move_right(&mut self) -> bool {
        let Some(next_char) = self.text_after_cursor().chars().next() else {
            return false;
        };
        self.cursor_byte += next_char.len_utf8();
        true
    }

    /// Moves the cursor to the start of the line (`byte 0`).
    pub fn move_home(&mut self) -> bool {
        if self.cursor_byte == 0 {
            return false;
        }
        self.cursor_byte = 0;
        true
    }

    /// Moves the cursor to the end of the line.
    pub fn move_end(&mut self) -> bool {
        if self.cursor_byte == self.text.len() {
            return false;
        }
        self.cursor_byte = self.text.len();
        true
    }

    /// Clears all text and resets the cursor to `0`.
    pub fn clear(&mut self) {
        self.text.clear();
        self.cursor_byte = 0;
    }

    /// Applies one GPUI keystroke (`key`, optional `key_char`, and whether platform/control
    /// modifiers are held). Returns `true` if the buffer or cursor changed.
    pub fn apply_keystroke(
        &mut self,
        key: &str,
        key_char: Option<&str>,
        has_platform_or_ctrl: bool,
    ) -> bool {
        if has_platform_or_ctrl {
            return false;
        }
        match key {
            "backspace" => self.backspace(),
            "delete" => self.delete(),
            "left" => self.move_left(),
            "right" => self.move_right(),
            "home" => self.move_home(),
            "end" => self.move_end(),
            "enter" | "escape" | "tab" | "up" | "down" => false,
            _ => {
                let Some(text) = key_char else {
                    return false;
                };
                let printable: String = text.chars().filter(|ch| !ch.is_control()).collect();
                if printable.is_empty() {
                    return false;
                }
                self.insert_str(&printable);
                true
            },
        }
    }
}

/// Single-line input container implementing `UI/InputField` (`32px` height, optional non-deletable `~/` prefix).
#[derive(IntoElement)]
pub struct InputField {
    id: ElementId,
    state: InputFieldState,
    icon: Option<IconName>,
    prefix: Option<SharedString>,
    value: SharedString,
    cursor_byte: Option<usize>,
    content: Option<AnyElement>,
    placeholder: Option<SharedString>,
    font_role: FontRole,
    full_width: bool,
    focus_handle: Option<FocusHandle>,
    dropdown: Option<DropdownMenu>,
    on_click: Option<ClickHandler>,
    on_key_down: Option<KeyDownHandler>,
}

impl InputField {
    /// Creates an [`InputField`] displaying `value`.
    pub fn new(id: impl Into<ElementId>, value: impl Into<SharedString>) -> Self {
        Self {
            id: id.into(),
            state: InputFieldState::Default,
            icon: None,
            prefix: None,
            value: value.into(),
            cursor_byte: None,
            content: None,
            placeholder: None,
            font_role: FontRole::Mono,
            full_width: false,
            focus_handle: None,
            dropdown: None,
            on_click: None,
            on_key_down: None,
        }
    }

    /// Sets the [`InputFieldState`].
    pub const fn state(mut self, state: InputFieldState) -> Self {
        self.state = state;
        self
    }

    /// Sets an optional leading icon (such as [`IconName::Folder`]).
    pub const fn icon(mut self, icon: IconName) -> Self {
        self.icon = Some(icon);
        self
    }

    /// Sets a non-deletable muted prefix (such as `"~/"` for `$HOME`-relative workspace paths).
    pub fn prefix(mut self, prefix: impl Into<SharedString>) -> Self {
        self.prefix = Some(prefix.into());
        self
    }

    /// Sets the UTF-8 byte offset where the focused caret renders inside `value`.
    ///
    /// When omitted, the caret renders at the end of `value`.
    pub const fn cursor_byte(mut self, byte_index: usize) -> Self {
        self.cursor_byte = Some(byte_index);
        self
    }

    /// Embeds a custom editable element (for example a GPUI `EntityInputHandler` view)
    /// inside `InputField`'s styled frame after any leading icon and non-deletable prefix.
    pub fn content(mut self, element: impl IntoElement) -> Self {
        self.content = Some(element.into_any_element());
        self
    }

    /// Sets placeholder text rendered when `value` is empty.
    pub fn placeholder(mut self, placeholder: impl Into<SharedString>) -> Self {
        self.placeholder = Some(placeholder.into());
        self
    }

    /// Selects [`FontRole::Mono`] (default) or [`FontRole::Ui`].
    pub const fn font_role(mut self, role: FontRole) -> Self {
        self.font_role = role;
        self
    }

    /// Expands to fill parent width instead of default `DropdownW` (`380px`).
    pub const fn full_width(mut self, full_width: bool) -> Self {
        self.full_width = full_width;
        self
    }

    /// Attaches a GPUI [`FocusHandle`] so this input receives keyboard focus and key events.
    pub fn focus_handle(mut self, handle: &FocusHandle) -> Self {
        self.focus_handle = Some(handle.clone());
        self
    }

    /// Attaches a floating [`DropdownMenu`] anchored flush beneath this input
    /// without pushing sibling elements downwards.
    pub fn dropdown(mut self, menu: DropdownMenu) -> Self {
        self.dropdown = Some(menu);
        self
    }

    /// Registers a click handler invoked when the field is clicked.
    pub fn on_click(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_click = Some(Box::new(handler));
        self
    }

    /// Registers a key-down handler invoked while this input holds keyboard focus.
    pub fn on_key_down(
        mut self,
        handler: impl Fn(&KeyDownEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_key_down = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for InputField {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = active_theme(cx);
        let state = effective_input_field_state(self.state, self.dropdown.is_some());
        let style = resolve_input_field_style(state);

        let mut root = apply_text_style(
            div().id(self.id),
            &theme,
            self.font_role,
            TypeScale::Md,
            TypeWeight::Regular,
        )
        .w_full()
        .h(LayoutMetric::InputH.px())
        .px(Space::Space3.px())
        .gap(Space::Space2.px())
        .flex()
        .flex_row()
        .items_center()
        .bg(theme.color(style.bg))
        .border_color(theme.color(style.border));

        root = if style.bottom_border {
            root.border(Stroke::Thin.px())
        } else {
            root.border_t(Stroke::Thin.px())
                .border_l(Stroke::Thin.px())
                .border_r(Stroke::Thin.px())
                .pb(Stroke::Thin.px())
        };

        root = if style.round_bottom {
            root.rounded(Radius::Default.px())
        } else {
            root.rounded_t(Radius::Default.px())
        };

        if let Some(icon) = self.icon {
            root = root.child(render_icon(icon, theme.color(ColorToken::InkMuted)));
        }

        let mut home_path_row = div()
            .flex_1()
            .min_w(Space::Zero.px())
            .flex()
            .flex_row()
            .items_center();

        if let Some(prefix) = self.prefix {
            home_path_row = home_path_row.child(
                div()
                    .flex_shrink_0()
                    .text_color(theme.color(ColorToken::InkMuted))
                    .child(prefix),
            );
        }

        let mut viewport = div()
            .flex_1()
            .min_w(Space::Zero.px())
            .overflow_hidden()
            .flex()
            .flex_row()
            .items_center();

        if let Some(custom_content) = self.content {
            viewport = viewport.child(custom_content);
        } else if self.value.is_empty() {
            if style.show_caret {
                viewport = viewport.child(
                    div()
                        .w(LayoutMetric::CaretW.px())
                        .h(LayoutMetric::CaretH.px())
                        .flex_shrink_0()
                        .bg(theme.color(ColorToken::Accent)),
                );
            }
            if let Some(placeholder) = self.placeholder {
                viewport = viewport.child(
                    div()
                        .text_color(theme.color(ColorToken::InkSubtle))
                        .truncate()
                        .child(placeholder),
                );
            }
        } else if style.show_caret {
            let value_str = self.value.as_ref();
            let split = clamp_cursor_to_char_boundary(
                value_str,
                self.cursor_byte.unwrap_or(value_str.len()),
            );
            let before = value_str.get(..split).unwrap_or("").to_owned();
            let after = value_str.get(split..).unwrap_or("").to_owned();

            if !before.is_empty() {
                viewport = viewport.child(
                    div()
                        .min_w(Space::Zero.px())
                        .flex_shrink_1()
                        .overflow_hidden()
                        .flex()
                        .flex_row()
                        .justify_end()
                        .child(
                            div()
                                .flex_shrink_0()
                                .whitespace_nowrap()
                                .text_color(theme.color(ColorToken::Ink))
                                .child(before),
                        ),
                );
            }
            viewport = viewport.child(
                div()
                    .w(LayoutMetric::CaretW.px())
                    .h(LayoutMetric::CaretH.px())
                    .flex_shrink_0()
                    .bg(theme.color(ColorToken::Accent)),
            );
            if !after.is_empty() {
                viewport = viewport.child(
                    div()
                        .min_w(Space::Zero.px())
                        .flex_shrink_1()
                        .overflow_hidden()
                        .flex()
                        .flex_row()
                        .justify_start()
                        .child(
                            div()
                                .flex_shrink_0()
                                .whitespace_nowrap()
                                .text_color(theme.color(ColorToken::Ink))
                                .child(after),
                        ),
                );
            }
        } else {
            viewport = viewport.child(
                div()
                    .text_color(theme.color(ColorToken::Ink))
                    .truncate()
                    .child(self.value),
            );
        }

        root = root.child(home_path_row.child(viewport));

        if let Some(focus_handle) = self.focus_handle {
            root = root.track_focus(&focus_handle).cursor_text();
        }
        if let Some(handler) = self.on_click {
            root = root.cursor_text().on_click(move |event, window, cx| {
                handler(event, window, cx);
            });
        }
        if let Some(handler) = self.on_key_down {
            root = root.on_key_down(move |event, window, cx| {
                handler(event, window, cx);
            });
        }

        let overlay = if let Some(menu) = self.dropdown {
            let (trigger_guard, overlay) = menu.into_floating_overlay_attached();
            if let Some(clicked_trigger) = trigger_guard {
                root = root.capture_any_mouse_down(move |_event, _window, _cx| {
                    clicked_trigger.set(true);
                });
            }
            Some(overlay)
        } else {
            None
        };

        let mut wrapper = div().relative().h(LayoutMetric::InputH.px()).child(root);
        wrapper = if self.full_width {
            wrapper.w_full()
        } else {
            wrapper.w(LayoutMetric::DropdownW.px())
        };
        if let Some(overlay) = overlay {
            wrapper = wrapper.child(overlay);
        }
        wrapper
    }
}

/// Visual state for [`SelectTrigger`] matching `UI/SelectTrigger` in `design/atc.fig`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum SelectTriggerState {
    #[default]
    Closed,
    Hover,
    Open,
    Disabled,
}

/// Pure resolved semantic styling for [`SelectTrigger`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SelectTriggerStyle {
    pub bg: ColorToken,
    pub hover_bg: Option<ColorToken>,
    pub border: ColorToken,
    pub text: ColorToken,
    pub opacity: f32,
    pub clickable: bool,
    pub round_bottom: bool,
    pub bottom_border: bool,
}

/// Resolves the effective [`SelectTriggerState`] when a floating [`DropdownMenu`]
/// is attached beneath [`SelectTrigger`].
pub const fn effective_select_trigger_state(
    state: SelectTriggerState,
    has_dropdown: bool,
) -> SelectTriggerState {
    if matches!(state, SelectTriggerState::Disabled) {
        SelectTriggerState::Disabled
    } else if has_dropdown {
        SelectTriggerState::Open
    } else {
        state
    }
}

/// Resolves semantic tokens for `UI/SelectTrigger` matching `design/atc.fig`.
pub const fn resolve_select_trigger_style(state: SelectTriggerState) -> SelectTriggerStyle {
    match state {
        SelectTriggerState::Closed => SelectTriggerStyle {
            bg: ColorToken::SurfaceRaised,
            hover_bg: Some(ColorToken::Hover),
            border: ColorToken::Border,
            text: ColorToken::Ink,
            opacity: 1.0,
            clickable: true,
            round_bottom: true,
            bottom_border: true,
        },
        SelectTriggerState::Hover => SelectTriggerStyle {
            bg: ColorToken::Hover,
            hover_bg: Some(ColorToken::Hover),
            border: ColorToken::Border,
            text: ColorToken::Ink,
            opacity: 1.0,
            clickable: true,
            round_bottom: true,
            bottom_border: true,
        },
        SelectTriggerState::Open => SelectTriggerStyle {
            bg: ColorToken::SurfaceRaised,
            hover_bg: None,
            border: ColorToken::Accent,
            text: ColorToken::Ink,
            opacity: 1.0,
            clickable: true,
            round_bottom: false,
            bottom_border: false,
        },
        SelectTriggerState::Disabled => SelectTriggerStyle {
            bg: ColorToken::Surface,
            hover_bg: None,
            border: ColorToken::Border,
            text: ColorToken::InkSubtle,
            opacity: 0.55,
            clickable: false,
            round_bottom: true,
            bottom_border: true,
        },
    }
}

/// Dropdown trigger button implementing `UI/SelectTrigger` (`32px` height, chevron indicator).
#[derive(IntoElement)]
pub struct SelectTrigger {
    id: ElementId,
    label: SharedString,
    icon: Option<IconName>,
    state: SelectTriggerState,
    full_width: bool,
    focus_handle: Option<FocusHandle>,
    dropdown: Option<DropdownMenu>,
    on_click: Option<ClickHandler>,
    on_key_down: Option<KeyDownHandler>,
}

impl SelectTrigger {
    /// Creates a [`SelectTrigger`] showing `label`.
    pub fn new(id: impl Into<ElementId>, label: impl Into<SharedString>) -> Self {
        Self {
            id: id.into(),
            label: label.into(),
            icon: Some(IconName::Server),
            state: SelectTriggerState::Closed,
            full_width: false,
            focus_handle: None,
            dropdown: None,
            on_click: None,
            on_key_down: None,
        }
    }

    /// Sets or clears the leading icon (defaults to [`IconName::Server`]).
    pub const fn icon(mut self, icon: Option<IconName>) -> Self {
        self.icon = icon;
        self
    }

    /// Sets the [`SelectTriggerState`].
    pub const fn state(mut self, state: SelectTriggerState) -> Self {
        self.state = state;
        self
    }

    /// Expands to fill parent width instead of default `DropdownW` (`380px`).
    pub const fn full_width(mut self, full_width: bool) -> Self {
        self.full_width = full_width;
        self
    }

    /// Attaches a GPUI [`FocusHandle`] so this trigger tracks focus and
    /// dismisses its attached dropdown when focus moves outside.
    pub fn focus_handle(mut self, handle: &FocusHandle) -> Self {
        self.focus_handle = Some(handle.clone());
        self
    }

    /// Attaches a floating [`DropdownMenu`] anchored flush beneath this trigger
    /// without pushing sibling elements downwards.
    pub fn dropdown(mut self, menu: DropdownMenu) -> Self {
        self.dropdown = Some(menu);
        self
    }

    /// Registers a click handler invoked to open or interact with the attached dropdown menu.
    pub fn on_click(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_click = Some(Box::new(handler));
        self
    }

    /// Registers a key-down handler invoked while this trigger holds keyboard focus.
    pub fn on_key_down(
        mut self,
        handler: impl Fn(&KeyDownEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_key_down = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for SelectTrigger {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = active_theme(cx);
        let state = effective_select_trigger_state(self.state, self.dropdown.is_some());
        let style = resolve_select_trigger_style(state);
        let icon_color = if style.clickable {
            theme.color(ColorToken::InkMuted)
        } else {
            theme.color(ColorToken::InkSubtle)
        };

        let mut left = div()
            .flex_1()
            .min_w(Space::Zero.px())
            .flex()
            .flex_row()
            .items_center()
            .gap(Space::Space2.px());
        if let Some(icon) = self.icon {
            left = left.child(render_icon(icon, icon_color));
        }
        left = left.child(
            div()
                .text_color(theme.color(style.text))
                .truncate()
                .child(self.label),
        );

        let mut root = apply_text_style(
            div().id(self.id),
            &theme,
            FontRole::Mono,
            TypeScale::Md,
            TypeWeight::Regular,
        )
        .w_full()
        .h(LayoutMetric::InputH.px())
        .px(Space::Space3.px())
        .flex()
        .flex_row()
        .items_center()
        .justify_between()
        .bg(theme.color(style.bg))
        .border_color(theme.color(style.border))
        .opacity(style.opacity)
        .child(left)
        .child(render_icon(IconName::ChevronDown, icon_color));

        root = if style.bottom_border {
            root.border(Stroke::Thin.px())
        } else {
            root.border_t(Stroke::Thin.px())
                .border_l(Stroke::Thin.px())
                .border_r(Stroke::Thin.px())
                .pb(Stroke::Thin.px())
        };

        root = if style.round_bottom {
            root.rounded(Radius::Default.px())
        } else {
            root.rounded_t(Radius::Default.px())
        };

        let overlay = if style.clickable {
            root = root.cursor_pointer();
            if let Some(hover_bg) = style.hover_bg {
                let hover_color = theme.color(hover_bg);
                root = root.hover(move |s| s.bg(hover_color));
            }
            if let Some(focus_handle) = self.focus_handle {
                root = root.track_focus(&focus_handle);
            }
            if let Some(handler) = self.on_click {
                root = root.on_click(move |event, window, cx| {
                    handler(event, window, cx);
                });
            }
            if let Some(handler) = self.on_key_down {
                root = root.on_key_down(move |event, window, cx| {
                    handler(event, window, cx);
                });
            }
            if let Some(menu) = self.dropdown {
                let (trigger_guard, overlay) = menu.into_floating_overlay_attached();
                if let Some(clicked_trigger) = trigger_guard {
                    root = root.capture_any_mouse_down(move |_event, _window, _cx| {
                        clicked_trigger.set(true);
                    });
                }
                Some(overlay)
            } else {
                None
            }
        } else {
            root = root.cursor_default();
            None
        };

        let mut wrapper = div().relative().h(LayoutMetric::InputH.px()).child(root);
        wrapper = if self.full_width {
            wrapper.w_full()
        } else {
            wrapper.w(LayoutMetric::DropdownW.px())
        };
        if let Some(overlay) = overlay {
            wrapper = wrapper.child(overlay);
        }
        wrapper
    }
}

/// Pure resolved semantic styling for [`RadioCard`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct RadioCardStyle {
    pub bg: ColorToken,
    pub hover_bg: Option<ColorToken>,
    pub border: ColorToken,
    pub ring_border: ColorToken,
    pub show_dot: bool,
    pub opacity: f32,
    pub clickable: bool,
}

/// Resolves semantic tokens for `UI/RadioCard` matching `design/atc.fig`.
pub const fn resolve_radio_card_style(selected: bool, disabled: bool) -> RadioCardStyle {
    if disabled {
        return RadioCardStyle {
            bg: ColorToken::Surface,
            hover_bg: None,
            border: ColorToken::Border,
            ring_border: ColorToken::InkSubtle,
            show_dot: false,
            opacity: 0.55,
            clickable: false,
        };
    }

    if selected {
        RadioCardStyle {
            bg: ColorToken::Selection,
            hover_bg: None,
            border: ColorToken::Accent,
            ring_border: ColorToken::Accent,
            show_dot: true,
            opacity: 1.0,
            clickable: true,
        }
    } else {
        RadioCardStyle {
            bg: ColorToken::SurfaceRaised,
            hover_bg: Some(ColorToken::Hover),
            border: ColorToken::Border,
            ring_border: ColorToken::InkSubtle,
            show_dot: false,
            opacity: 1.0,
            clickable: true,
        }
    }
}

/// Selectable radio option card implementing `UI/RadioCard` (`36px` height, `14px` radio ring).
#[derive(IntoElement)]
pub struct RadioCard {
    id: ElementId,
    label: SharedString,
    icon: Option<IconName>,
    detail: Option<SharedString>,
    selected: bool,
    disabled: bool,
    full_width: bool,
    on_click: Option<ClickHandler>,
}

impl RadioCard {
    /// Creates a [`RadioCard`] labeled `label`.
    pub fn new(id: impl Into<ElementId>, label: impl Into<SharedString>) -> Self {
        Self {
            id: id.into(),
            label: label.into(),
            icon: None,
            detail: None,
            selected: false,
            disabled: false,
            full_width: false,
            on_click: None,
        }
    }

    /// Sets an optional option icon (e.g., [`IconName::Terminal`] or [`IconName::Agent`]).
    pub const fn icon(mut self, icon: IconName) -> Self {
        self.icon = Some(icon);
        self
    }

    /// Sets optional muted trailing detail text (e.g., harness status).
    pub fn detail(mut self, detail: impl Into<SharedString>) -> Self {
        self.detail = Some(detail.into());
        self
    }

    /// Marks this radio card as selected.
    pub const fn selected(mut self, selected: bool) -> Self {
        self.selected = selected;
        self
    }

    /// Disables pointer interaction.
    pub const fn disabled(mut self, disabled: bool) -> Self {
        self.disabled = disabled;
        self
    }

    /// Expands to fill parent width instead of default `RadioCardW` (`360px`).
    pub const fn full_width(mut self, full_width: bool) -> Self {
        self.full_width = full_width;
        self
    }

    /// Registers a click handler invoked when enabled and clicked.
    pub fn on_click(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_click = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for RadioCard {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = active_theme(cx);
        let style = resolve_radio_card_style(self.selected, self.disabled);

        let mut ring = div()
            .size(LayoutMetric::RadioRingSize.px())
            .flex_shrink_0()
            .rounded(Radius::Full.px())
            .border(Stroke::Thin.px())
            .border_color(theme.color(style.ring_border))
            .flex()
            .items_center()
            .justify_center();

        if style.show_dot {
            ring = ring.child(
                div()
                    .size(LayoutMetric::RadioDotSize.px())
                    .rounded(Radius::Full.px())
                    .bg(theme.color(ColorToken::Accent)),
            );
        }

        let mut root = apply_text_style(
            div().id(self.id),
            &theme,
            FontRole::Ui,
            TypeScale::Md,
            TypeWeight::Medium,
        )
        .h(LayoutMetric::RadioCardH.px())
        .px(Space::Space3.px())
        .gap(Space::Space3.px())
        .rounded(Radius::Default.px())
        .border(Stroke::Thin.px())
        .border_color(theme.color(style.border))
        .bg(theme.color(style.bg))
        .opacity(style.opacity)
        .flex()
        .flex_row()
        .items_center()
        .child(ring);

        root = if self.full_width {
            root.w_full()
        } else {
            root.w(LayoutMetric::RadioCardW.px())
        };

        if let Some(icon) = self.icon {
            let icon_color = if self.disabled {
                theme.color(ColorToken::InkSubtle)
            } else {
                theme.color(ColorToken::InkMuted)
            };
            root = root.child(render_icon(icon, icon_color));
        }

        let label_color = if self.disabled {
            theme.color(ColorToken::InkSubtle)
        } else {
            theme.color(ColorToken::Ink)
        };
        root = root.child(
            div()
                .flex_1()
                .min_w(Space::Zero.px())
                .text_color(label_color)
                .truncate()
                .child(self.label),
        );

        if let Some(detail) = self.detail {
            root = root.child(
                apply_text_style(
                    div(),
                    &theme,
                    FontRole::Ui,
                    TypeScale::Sm,
                    TypeWeight::Regular,
                )
                .flex_shrink_0()
                .text_color(theme.color(ColorToken::InkSubtle))
                .child(detail),
            );
        }

        if style.clickable {
            root = root.cursor_pointer();
            if let Some(hover_bg) = style.hover_bg {
                let hover_color = theme.color(hover_bg);
                root = root.hover(move |s| s.bg(hover_color));
            }
            if let Some(handler) = self.on_click {
                root = root.on_click(move |event, window, cx| {
                    handler(event, window, cx);
                });
            }
        } else {
            root = root.cursor_default();
        }
        root
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn input_field_style_matches_design_fig_states() {
        let default = resolve_input_field_style(InputFieldState::Default);
        assert_eq!(default.border, ColorToken::Border);
        assert!(default.round_bottom);
        assert!(default.bottom_border);
        assert!(!default.show_caret);

        let focused = resolve_input_field_style(InputFieldState::Focused);
        assert_eq!(focused.border, ColorToken::Accent);
        assert!(focused.round_bottom);
        assert!(focused.bottom_border);
        assert!(focused.show_caret);

        let dropdown = resolve_input_field_style(InputFieldState::DropdownOpen);
        assert_eq!(dropdown.border, ColorToken::Accent);
        assert!(!dropdown.round_bottom);
        assert!(!dropdown.bottom_border);
        assert!(dropdown.show_caret);

        let error = resolve_input_field_style(InputFieldState::Error);
        assert_eq!(error.border, ColorToken::Danger);
        assert!(error.round_bottom);
        assert!(error.bottom_border);
        assert!(!error.show_caret);

        for state in [
            InputFieldState::Default,
            InputFieldState::Focused,
            InputFieldState::DropdownOpen,
            InputFieldState::Error,
        ] {
            assert_eq!(effective_input_field_state(state, false), state);
            let effective = effective_input_field_state(state, true);
            assert_eq!(effective, InputFieldState::DropdownOpen);
            let resolved = resolve_input_field_style(effective);
            assert!(!resolved.round_bottom);
            assert!(!resolved.bottom_border);
            assert_eq!(resolved.border, ColorToken::Accent);
        }
    }

    #[test]
    fn select_trigger_and_radio_card_styles_match_design_fig() {
        let closed = resolve_select_trigger_style(SelectTriggerState::Closed);
        assert_eq!(closed.border, ColorToken::Border);
        assert!(closed.round_bottom);
        assert!(closed.bottom_border);
        assert_eq!(closed.hover_bg, Some(ColorToken::Hover));

        let hover = resolve_select_trigger_style(SelectTriggerState::Hover);
        assert_eq!(hover.border, ColorToken::Border);
        assert!(hover.round_bottom);
        assert!(hover.bottom_border);

        let open = resolve_select_trigger_style(SelectTriggerState::Open);
        assert_eq!(open.border, ColorToken::Accent);
        assert!(!open.round_bottom);
        assert!(!open.bottom_border);
        assert_eq!(open.hover_bg, None);
        assert!(open.clickable);

        let disabled = resolve_select_trigger_style(SelectTriggerState::Disabled);
        assert_eq!(disabled.bg, ColorToken::Surface);
        assert_eq!(disabled.border, ColorToken::Border);
        assert_eq!(disabled.text, ColorToken::InkSubtle);
        assert_eq!(disabled.hover_bg, None);
        assert_eq!(disabled.opacity, 0.55);
        assert!(!disabled.clickable);
        assert!(disabled.round_bottom);
        assert!(disabled.bottom_border);
        assert_eq!(
            effective_select_trigger_state(SelectTriggerState::Disabled, true),
            SelectTriggerState::Disabled
        );
        assert_eq!(
            effective_select_trigger_state(SelectTriggerState::Disabled, false),
            SelectTriggerState::Disabled
        );

        for state in [
            SelectTriggerState::Closed,
            SelectTriggerState::Hover,
            SelectTriggerState::Open,
        ] {
            assert_eq!(effective_select_trigger_state(state, false), state);
            let effective = effective_select_trigger_state(state, true);
            assert_eq!(effective, SelectTriggerState::Open);
            let resolved = resolve_select_trigger_style(effective);
            assert!(!resolved.round_bottom);
            assert!(!resolved.bottom_border);
            assert_eq!(resolved.border, ColorToken::Accent);
        }

        let radio_unselected = resolve_radio_card_style(false, false);
        assert_eq!(radio_unselected.bg, ColorToken::SurfaceRaised);
        assert_eq!(radio_unselected.border, ColorToken::Border);
        assert!(!radio_unselected.show_dot);
        assert!(radio_unselected.clickable);

        let radio_selected = resolve_radio_card_style(true, false);
        assert_eq!(radio_selected.bg, ColorToken::Selection);
        assert_eq!(radio_selected.border, ColorToken::Accent);
        assert_eq!(radio_selected.ring_border, ColorToken::Accent);
        assert!(radio_selected.show_dot);

        let radio_disabled = resolve_radio_card_style(true, true);
        assert_eq!(radio_disabled.opacity, 0.55);
        assert!(!radio_disabled.show_dot);
        assert!(!radio_disabled.clickable);
    }

    #[test]
    fn text_input_state_edits_ascii_moves_cursor_and_clamps_boundaries() {
        let mut state = TextInputState::new("atc");
        assert_eq!(state.text(), "atc");
        assert_eq!(state.cursor_byte(), 3);
        assert_eq!(state.text_before_cursor(), "atc");
        assert_eq!(state.text_after_cursor(), "");

        // Moving right or deleting at the end is a no-op.
        assert!(!state.move_right());
        assert!(!state.delete());
        assert!(!state.move_end());

        // Move left twice -> between 'a' and 't', then insert "bc".
        assert!(state.move_left());
        assert!(state.move_left());
        assert_eq!(state.text_before_cursor(), "a");
        assert_eq!(state.text_after_cursor(), "tc");
        state.insert_str("bc");
        assert_eq!(state.text(), "abctc");
        assert_eq!(state.text_before_cursor(), "abc");
        assert_eq!(state.text_after_cursor(), "tc");

        // Backspace deletes 'c'; delete removes 't'.
        assert!(state.backspace());
        assert_eq!(state.text(), "abtc");
        assert!(state.delete());
        assert_eq!(state.text(), "abc");

        // Home moves to 0; left/backspace at 0 are no-ops.
        assert!(state.move_home());
        assert_eq!(state.cursor_byte(), 0);
        assert!(!state.move_home());
        assert!(!state.move_left());
        assert!(!state.backspace());

        // End moves back to len; clear resets both text and cursor.
        assert!(state.move_end());
        assert_eq!(state.cursor_byte(), 3);
        state.clear();
        assert_eq!(state.text(), "");
        assert_eq!(state.cursor_byte(), 0);
    }

    #[test]
    fn text_input_state_handles_multibyte_utf8_emoji_and_newline_stripping() {
        // Initial construction strips CR/LF and places cursor at end.
        let mut state = TextInputState::new("café\r\n🚀");
        assert_eq!(state.text(), "café🚀");
        assert_eq!(state.cursor_byte(), "café🚀".len());

        // Clamping mid-codepoint offsets snaps to a valid UTF-8 boundary.
        let rocket_start = "café".len();
        assert_eq!(
            clamp_cursor_to_char_boundary(state.text(), rocket_start + 2),
            rocket_start
        );
        assert_eq!(
            clamp_cursor_to_char_boundary(state.text(), 999),
            state.text().len()
        );

        // Move left across 4-byte emoji and 2-byte 'é'.
        assert!(state.move_left());
        assert_eq!(state.text_before_cursor(), "café");
        assert_eq!(state.text_after_cursor(), "🚀");

        assert!(state.move_left());
        assert_eq!(state.text_before_cursor(), "caf");
        assert_eq!(state.text_after_cursor(), "é🚀");

        // Paste multiline UTF-8 text in the middle; newlines must be stripped.
        state.insert_str("日本語\nline2\r\n");
        assert_eq!(state.text(), "caf日本語line2é🚀");
        assert_eq!(state.text_before_cursor(), "caf日本語line2");
        assert_eq!(state.text_after_cursor(), "é🚀");

        // Delete removes 'é' cleanly without splitting bytes; backspace removes '2'.
        assert!(state.delete());
        assert_eq!(state.text(), "caf日本語line2🚀");
        assert!(state.backspace());
        assert_eq!(state.text(), "caf日本語line🚀");
    }

    #[test]
    fn text_input_state_apply_keystroke_filters_modifiers_and_control_keys() {
        let mut state = TextInputState::new("ab");

        // Shortcut chords (Cmd/Ctrl) must be ignored so callers handle clipboard/commands.
        assert!(!state.apply_keystroke("v", Some("v"), true));
        assert!(!state.apply_keystroke("backspace", None, true));
        assert_eq!(state.text(), "ab");

        // Printable input inserts at cursor.
        assert!(state.apply_keystroke("c", Some("c"), false));
        assert_eq!(state.text(), "abc");

        // Non-editable keys and control characters return false without mutating buffer.
        assert!(!state.apply_keystroke("enter", Some("\n"), false));
        assert!(!state.apply_keystroke("escape", None, false));
        assert!(!state.apply_keystroke("tab", Some("\t"), false));
        assert!(!state.apply_keystroke("x", Some("\u{0007}"), false));
        assert_eq!(state.text(), "abc");

        // Navigation and deletion keys mutate cursor/text and return true.
        assert!(state.apply_keystroke("home", None, false));
        assert_eq!(state.cursor_byte(), 0);
        assert!(state.apply_keystroke("right", None, false));
        assert_eq!(state.cursor_byte(), 1);
        assert!(state.apply_keystroke("delete", None, false));
        assert_eq!(state.text(), "ac");
        assert!(state.apply_keystroke("end", None, false));
        assert!(state.apply_keystroke("backspace", None, false));
        assert_eq!(state.text(), "a");
    }
}
