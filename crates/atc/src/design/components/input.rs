use {
    crate::design::{
        components::{ClickHandler, active_theme, apply_text_style, render_icon},
        icons::IconName,
        theme::ColorToken,
        tokens::{LayoutMetric, Radius, Space, Stroke},
        typography::{FontRole, TypeScale, TypeWeight},
    },
    gpui::{
        App, ClickEvent, ElementId, InteractiveElement, IntoElement, ParentElement, RenderOnce,
        SharedString, StatefulInteractiveElement, Styled, Window, div,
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
    pub show_caret: bool,
}

/// Resolves semantic tokens and border rounding for `UI/InputField`.
pub const fn resolve_input_field_style(state: InputFieldState) -> InputFieldStyle {
    match state {
        InputFieldState::Default => InputFieldStyle {
            bg: ColorToken::SurfaceRaised,
            border: ColorToken::Border,
            round_bottom: true,
            show_caret: false,
        },
        InputFieldState::Focused => InputFieldStyle {
            bg: ColorToken::SurfaceRaised,
            border: ColorToken::Accent,
            round_bottom: true,
            show_caret: true,
        },
        InputFieldState::DropdownOpen => InputFieldStyle {
            bg: ColorToken::SurfaceRaised,
            border: ColorToken::Accent,
            round_bottom: false,
            show_caret: true,
        },
        InputFieldState::Error => InputFieldStyle {
            bg: ColorToken::SurfaceRaised,
            border: ColorToken::Danger,
            round_bottom: true,
            show_caret: false,
        },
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
    placeholder: Option<SharedString>,
    font_role: FontRole,
    full_width: bool,
    on_click: Option<ClickHandler>,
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
            placeholder: None,
            font_role: FontRole::Mono,
            full_width: false,
            on_click: None,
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

    /// Registers a click handler invoked when the field is clicked.
    pub fn on_click(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_click = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for InputField {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = active_theme(cx);
        let style = resolve_input_field_style(self.state);

        let mut root = apply_text_style(
            div().id(self.id),
            &theme,
            self.font_role,
            TypeScale::Md,
            TypeWeight::Regular,
        )
        .h(LayoutMetric::InputH.px())
        .px(Space::Space3.px())
        .gap(Space::Space2.px())
        .flex()
        .flex_row()
        .items_center()
        .bg(theme.color(style.bg))
        .border(Stroke::Thin.px())
        .border_color(theme.color(style.border));

        root = if self.full_width {
            root.w_full()
        } else {
            root.w(LayoutMetric::DropdownW.px())
        };

        root = if style.round_bottom {
            root.rounded(Radius::Default.px())
        } else {
            root.rounded_t(Radius::Default.px())
        };

        if let Some(icon) = self.icon {
            root = root.child(render_icon(icon, theme.color(ColorToken::InkMuted)));
        }

        let mut text_row = div()
            .flex_1()
            .min_w(Space::Zero.px())
            .flex()
            .flex_row()
            .items_center()
            .overflow_hidden();

        if let Some(prefix) = self.prefix {
            text_row = text_row.child(
                div()
                    .flex_shrink_0()
                    .text_color(theme.color(ColorToken::InkMuted))
                    .child(prefix),
            );
        }

        if self.value.is_empty() {
            if let Some(placeholder) = self.placeholder {
                text_row = text_row.child(
                    div()
                        .text_color(theme.color(ColorToken::InkSubtle))
                        .truncate()
                        .child(placeholder),
                );
            }
        } else {
            text_row = text_row.child(
                div()
                    .text_color(theme.color(ColorToken::Ink))
                    .truncate()
                    .child(self.value),
            );
        }

        if style.show_caret {
            text_row = text_row.child(
                div()
                    .w(LayoutMetric::CaretW.px())
                    .h(LayoutMetric::CaretH.px())
                    .flex_shrink_0()
                    .bg(theme.color(ColorToken::Accent)),
            );
        }

        root = root.child(text_row);

        if let Some(handler) = self.on_click {
            root = root.cursor_pointer().on_click(move |event, window, cx| {
                handler(event, window, cx);
            });
        }
        root
    }
}

/// Visual state for [`SelectTrigger`] matching `UI/SelectTrigger` in `design/atc.fig`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum SelectTriggerState {
    #[default]
    Closed,
    Hover,
    Open,
}

/// Pure resolved semantic styling for [`SelectTrigger`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SelectTriggerStyle {
    pub bg: ColorToken,
    pub hover_bg: Option<ColorToken>,
    pub border: ColorToken,
    pub round_bottom: bool,
}

/// Resolves semantic tokens for `UI/SelectTrigger` matching `design/atc.fig`.
pub const fn resolve_select_trigger_style(state: SelectTriggerState) -> SelectTriggerStyle {
    match state {
        SelectTriggerState::Closed => SelectTriggerStyle {
            bg: ColorToken::SurfaceRaised,
            hover_bg: Some(ColorToken::Hover),
            border: ColorToken::Border,
            round_bottom: true,
        },
        SelectTriggerState::Hover => SelectTriggerStyle {
            bg: ColorToken::Hover,
            hover_bg: Some(ColorToken::Hover),
            border: ColorToken::Border,
            round_bottom: true,
        },
        SelectTriggerState::Open => SelectTriggerStyle {
            bg: ColorToken::SurfaceRaised,
            hover_bg: None,
            border: ColorToken::Accent,
            round_bottom: false,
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
    on_click: Option<ClickHandler>,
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
            on_click: None,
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

    /// Registers a click handler invoked to toggle the attached dropdown menu.
    pub fn on_click(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_click = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for SelectTrigger {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = active_theme(cx);
        let style = resolve_select_trigger_style(self.state);

        let mut left = div()
            .flex_1()
            .min_w(Space::Zero.px())
            .flex()
            .flex_row()
            .items_center()
            .gap(Space::Space2.px());
        if let Some(icon) = self.icon {
            left = left.child(render_icon(icon, theme.color(ColorToken::InkMuted)));
        }
        left = left.child(
            div()
                .text_color(theme.color(ColorToken::Ink))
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
        .h(LayoutMetric::InputH.px())
        .px(Space::Space3.px())
        .flex()
        .flex_row()
        .items_center()
        .justify_between()
        .bg(theme.color(style.bg))
        .border(Stroke::Thin.px())
        .border_color(theme.color(style.border))
        .cursor_pointer()
        .child(left)
        .child(render_icon(
            IconName::ChevronDown,
            theme.color(ColorToken::InkMuted),
        ));

        root = if self.full_width {
            root.w_full()
        } else {
            root.w(LayoutMetric::DropdownW.px())
        };

        root = if style.round_bottom {
            root.rounded(Radius::Default.px())
        } else {
            root.rounded_t(Radius::Default.px())
        };

        if let Some(hover_bg) = style.hover_bg {
            let hover_color = theme.color(hover_bg);
            root = root.hover(move |s| s.bg(hover_color));
        }

        if let Some(handler) = self.on_click {
            root = root.on_click(move |event, window, cx| {
                handler(event, window, cx);
            });
        }
        root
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
        assert!(!default.show_caret);

        let focused = resolve_input_field_style(InputFieldState::Focused);
        assert_eq!(focused.border, ColorToken::Accent);
        assert!(focused.round_bottom);
        assert!(focused.show_caret);

        let dropdown = resolve_input_field_style(InputFieldState::DropdownOpen);
        assert_eq!(dropdown.border, ColorToken::Accent);
        assert!(!dropdown.round_bottom);
        assert!(dropdown.show_caret);

        let error = resolve_input_field_style(InputFieldState::Error);
        assert_eq!(error.border, ColorToken::Danger);
        assert!(error.round_bottom);
        assert!(!error.show_caret);
    }

    #[test]
    fn select_trigger_and_radio_card_styles_match_design_fig() {
        let closed = resolve_select_trigger_style(SelectTriggerState::Closed);
        assert_eq!(closed.border, ColorToken::Border);
        assert!(closed.round_bottom);
        assert_eq!(closed.hover_bg, Some(ColorToken::Hover));

        let open = resolve_select_trigger_style(SelectTriggerState::Open);
        assert_eq!(open.border, ColorToken::Accent);
        assert!(!open.round_bottom);
        assert_eq!(open.hover_bg, None);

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
}
