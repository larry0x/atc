pub use atc_protocol::{AgentsSortOrder as AgentSortOrder, SpacesSortOrder as WorkspaceSortOrder};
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
    std::rc::Rc,
};

/// Visual tone for [`Button`] matching `UI/Button` in `design/atc.fig`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum ButtonTone {
    /// Accent-filled primary call to action.
    Primary,
    /// Raised neutral surface with a `1px` border.
    #[default]
    Secondary,
    /// Danger-filled destructive confirmation button.
    Danger,
}

/// Visual interaction state for [`Button`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum ButtonState {
    #[default]
    Default,
    Hover,
    Disabled,
}

/// Pure resolved semantic styling for [`Button`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ButtonStyle {
    pub bg: ColorToken,
    pub border: Option<ColorToken>,
    pub text: ColorToken,
    pub opacity: f32,
}

/// Resolves semantic tokens and opacity for `UI/Button` matching `design/atc.fig`.
pub const fn resolve_button_style(tone: ButtonTone, state: ButtonState) -> ButtonStyle {
    match (tone, state) {
        (ButtonTone::Secondary, ButtonState::Default) => ButtonStyle {
            bg: ColorToken::SurfaceRaised,
            border: Some(ColorToken::Border),
            text: ColorToken::Ink,
            opacity: 1.0,
        },
        (ButtonTone::Secondary, ButtonState::Hover) => ButtonStyle {
            bg: ColorToken::Hover,
            border: Some(ColorToken::Border),
            text: ColorToken::Ink,
            opacity: 1.0,
        },
        (ButtonTone::Secondary, ButtonState::Disabled) => ButtonStyle {
            bg: ColorToken::Surface,
            border: Some(ColorToken::Border),
            text: ColorToken::InkSubtle,
            opacity: 0.6,
        },
        (ButtonTone::Primary, ButtonState::Default) => ButtonStyle {
            bg: ColorToken::Accent,
            border: None,
            text: ColorToken::ButtonInk,
            opacity: 1.0,
        },
        (ButtonTone::Primary, ButtonState::Hover) => ButtonStyle {
            bg: ColorToken::Accent,
            border: None,
            text: ColorToken::ButtonInk,
            opacity: 0.9,
        },
        (ButtonTone::Primary, ButtonState::Disabled) => ButtonStyle {
            bg: ColorToken::Surface,
            border: Some(ColorToken::Border),
            text: ColorToken::InkSubtle,
            opacity: 0.7,
        },
        (ButtonTone::Danger, ButtonState::Default) => ButtonStyle {
            bg: ColorToken::Danger,
            border: None,
            text: ColorToken::ButtonInk,
            opacity: 1.0,
        },
        (ButtonTone::Danger, ButtonState::Hover) => ButtonStyle {
            bg: ColorToken::Danger,
            border: None,
            text: ColorToken::ButtonInk,
            opacity: 0.9,
        },
        (ButtonTone::Danger, ButtonState::Disabled) => ButtonStyle {
            bg: ColorToken::Surface,
            border: Some(ColorToken::Border),
            text: ColorToken::InkSubtle,
            opacity: 0.6,
        },
    }
}

/// Reusable button primitive implementing `UI/Button` (`30px` height, `12px` horizontal padding).
#[derive(IntoElement)]
pub struct Button {
    id: ElementId,
    label: SharedString,
    tone: ButtonTone,
    disabled: bool,
    full_width: bool,
    icon: Option<IconName>,
    on_click: Option<ClickHandler>,
}

impl Button {
    /// Creates a new [`Button`] with default [`ButtonTone::Secondary`].
    pub fn new(id: impl Into<ElementId>, label: impl Into<SharedString>) -> Self {
        Self {
            id: id.into(),
            label: label.into(),
            tone: ButtonTone::Secondary,
            disabled: false,
            full_width: false,
            icon: None,
            on_click: None,
        }
    }

    /// Sets the visual tone ([`ButtonTone::Primary`], [`ButtonTone::Secondary`], or [`ButtonTone::Danger`]).
    pub const fn tone(mut self, tone: ButtonTone) -> Self {
        self.tone = tone;
        self
    }

    /// Disables pointer interaction and renders the disabled token set.
    pub const fn disabled(mut self, disabled: bool) -> Self {
        self.disabled = disabled;
        self
    }

    /// Expands the button to fill its parent container width.
    pub const fn full_width(mut self, full_width: bool) -> Self {
        self.full_width = full_width;
        self
    }

    /// Sets an optional leading monochrome icon.
    pub const fn icon(mut self, icon: IconName) -> Self {
        self.icon = Some(icon);
        self
    }

    /// Registers a click handler invoked when the button is enabled and clicked.
    pub fn on_click(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_click = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for Button {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = active_theme(cx);
        let state = if self.disabled {
            ButtonState::Disabled
        } else {
            ButtonState::Default
        };
        let style = resolve_button_style(self.tone, state);
        let hover_style = resolve_button_style(self.tone, ButtonState::Hover);

        let mut root = apply_text_style(
            div().id(self.id),
            &theme,
            FontRole::Ui,
            TypeScale::Md,
            TypeWeight::Medium,
        )
        .h(LayoutMetric::ButtonH.px())
        .px(Space::Space3.px())
        .gap(Space::Space2.px())
        .rounded(Radius::Default.px())
        .flex()
        .flex_row()
        .items_center()
        .justify_center()
        .bg(theme.color(style.bg))
        .text_color(theme.color(style.text))
        .opacity(style.opacity);

        if self.full_width {
            root = root.w_full();
        }
        if let Some(border_token) = style.border {
            root = root
                .border(Stroke::Thin.px())
                .border_color(theme.color(border_token));
        }

        if let Some(icon) = self.icon {
            root = root.child(render_icon(icon, theme.color(style.text)));
        }
        root = root.child(self.label);

        if self.disabled {
            root.cursor_default()
        } else {
            let hover_bg = theme.color(hover_style.bg);
            let hover_opacity = hover_style.opacity;
            let mut interactive = root
                .cursor_pointer()
                .hover(move |s| s.bg(hover_bg).opacity(hover_opacity));
            if let Some(handler) = self.on_click {
                interactive = interactive.on_click(move |event, window, cx| {
                    handler(event, window, cx);
                });
            }
            interactive
        }
    }
}

/// Canonical icon button presets matching `UI/IconButton` in `design/atc.fig`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum IconButtonKind {
    Plus,
    Split,
    Close,
}

impl IconButtonKind {
    /// Returns the embedded [`IconName`] for this preset.
    pub const fn icon(self) -> IconName {
        match self {
            Self::Plus => IconName::Plus,
            Self::Split => IconName::ColumnsSplit,
            Self::Close => IconName::Close,
        }
    }
}

/// Compact `28x28` icon-only button implementing `UI/IconButton`.
#[derive(IntoElement)]
pub struct IconButton {
    id: ElementId,
    icon: IconName,
    active: bool,
    disabled: bool,
    on_click: Option<ClickHandler>,
}

impl IconButton {
    /// Creates an [`IconButton`] displaying `icon`.
    pub fn new(id: impl Into<ElementId>, icon: IconName) -> Self {
        Self {
            id: id.into(),
            icon,
            active: false,
            disabled: false,
            on_click: None,
        }
    }

    /// Creates an [`IconButton`] from one of the `UI/IconButton` presets.
    pub fn preset(id: impl Into<ElementId>, kind: IconButtonKind) -> Self {
        Self::new(id, kind.icon())
    }

    /// Convenience constructor for a `Plus` (`+`) icon button.
    pub fn plus(id: impl Into<ElementId>) -> Self {
        Self::preset(id, IconButtonKind::Plus)
    }

    /// Convenience constructor for a `Split` icon button.
    pub fn split(id: impl Into<ElementId>) -> Self {
        Self::preset(id, IconButtonKind::Split)
    }

    /// Convenience constructor for a `Close` (`×`) icon button.
    pub fn close(id: impl Into<ElementId>) -> Self {
        Self::preset(id, IconButtonKind::Close)
    }

    /// Marks the icon button as toggled active.
    pub const fn active(mut self, active: bool) -> Self {
        self.active = active;
        self
    }

    /// Disables pointer interaction.
    pub const fn disabled(mut self, disabled: bool) -> Self {
        self.disabled = disabled;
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

impl RenderOnce for IconButton {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = active_theme(cx);
        let icon_color = if self.disabled {
            theme.color(ColorToken::InkSubtle)
        } else if self.active {
            theme.color(ColorToken::Ink)
        } else {
            theme.color(ColorToken::InkMuted)
        };

        let hover_ink = theme.color(ColorToken::Ink);
        let group_name = SharedString::from(format!("icon-btn-{}", self.id));

        let mut icon = render_icon(self.icon, icon_color);
        if !self.disabled {
            icon = icon.group_hover(group_name.clone(), move |s| s.text_color(hover_ink));
        }

        let mut root = div()
            .id(self.id)
            .group(group_name)
            .size(LayoutMetric::ControlH.px())
            .flex_shrink_0()
            .rounded(Radius::Default.px())
            .flex()
            .items_center()
            .justify_center()
            .child(icon);

        if self.active && !self.disabled {
            root = root.bg(theme.color(ColorToken::ControlHover));
        }

        if self.disabled {
            root.opacity(0.55).cursor_default()
        } else {
            let hover_bg = theme.color(ColorToken::Hover);
            let mut interactive = root.cursor_pointer().hover(move |s| s.bg(hover_bg));
            if let Some(handler) = self.on_click {
                interactive = interactive.on_click(move |event, window, cx| {
                    handler(event, window, cx);
                });
            }
            interactive
        }
    }
}

/// Manual window tab-strip layout mode controlled by `UI/SidebarTopBar`'s split toggle.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum SplitStripMode {
    /// Separate left session tab strip and right file/diff tab strip.
    #[default]
    Split,
    /// Single unified merged tab strip across all tab kinds.
    Merged,
}

impl SplitStripMode {
    /// Toggles between [`Self::Split`] and [`Self::Merged`].
    pub const fn toggle(self) -> Self {
        match self {
            Self::Split => Self::Merged,
            Self::Merged => Self::Split,
        }
    }

    /// Returns `true` when the tab strip is currently split.
    pub const fn is_split(self) -> bool {
        matches!(self, Self::Split)
    }

    /// Human-readable status label for tooltips and showcase inspection.
    pub const fn label(self) -> &'static str {
        match self {
            Self::Split => "Split",
            Self::Merged => "Merged",
        }
    }
}

/// Pure resolved semantic styling for [`SplitToggle`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SplitToggleStyle {
    pub bg: Option<ColorToken>,
    pub hover_bg: ColorToken,
    pub icon: ColorToken,
}

/// Resolves semantic tokens for the split/merged tab-strip toggle button.
pub const fn resolve_split_toggle_style(mode: SplitStripMode) -> SplitToggleStyle {
    match mode {
        SplitStripMode::Split => SplitToggleStyle {
            bg: Some(ColorToken::ControlHover),
            hover_bg: ColorToken::Hover,
            icon: ColorToken::Ink,
        },
        SplitStripMode::Merged => SplitToggleStyle {
            bg: None,
            hover_bg: ColorToken::Hover,
            icon: ColorToken::InkMuted,
        },
    }
}

/// Interactive `28x28` split/merged tab-strip toggle button from `UI/SidebarTopBar`.
#[derive(IntoElement)]
pub struct SplitToggle {
    id: ElementId,
    mode: SplitStripMode,
    on_toggle: Option<ClickHandler>,
}

impl SplitToggle {
    /// Creates a [`SplitToggle`] reflecting `mode`.
    pub fn new(id: impl Into<ElementId>, mode: SplitStripMode) -> Self {
        Self {
            id: id.into(),
            mode,
            on_toggle: None,
        }
    }

    /// Registers a click handler invoked to flip [`SplitStripMode`].
    pub fn on_toggle(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_toggle = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for SplitToggle {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = active_theme(cx);
        let style = resolve_split_toggle_style(self.mode);
        let hover_bg = theme.color(style.hover_bg);

        let mut root = div()
            .id(self.id)
            .size(LayoutMetric::ControlH.px())
            .flex_shrink_0()
            .rounded(Radius::Default.px())
            .flex()
            .items_center()
            .justify_center()
            .cursor_pointer()
            .child(render_icon(IconName::ColumnsSplit, theme.color(style.icon)))
            .hover(move |s| s.bg(hover_bg));

        if let Some(bg) = style.bg {
            root = root.bg(theme.color(bg));
        }
        if let Some(handler) = self.on_toggle {
            root = root.on_click(move |event, window, cx| {
                handler(event, window, cx);
            });
        }
        root
    }
}

/// Directory-column mode toggled by `UI/ModeToggler` (independent of open `File`/`Diff` tabs).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum DirectoryMode {
    /// Workspace file tree (`ReadWorkspaceTree`).
    #[default]
    Code,
    /// Staged and unstaged Git changes list (`ReadGitChanges`).
    Diff,
}

/// Pure resolved semantic styling for one segment of [`ModeToggler`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ModeSegmentStyle {
    pub bg: ColorToken,
    pub hover_bg: Option<ColorToken>,
    pub text: ColorToken,
    pub hover_text: ColorToken,
    pub opacity: f32,
    pub clickable: bool,
}

/// Resolves semantic tokens for one segment of `UI/ModeToggler` matching `design/atc.fig`.
pub const fn resolve_mode_segment_style(
    segment: DirectoryMode,
    active: DirectoryMode,
    diff_disabled: bool,
) -> ModeSegmentStyle {
    if matches!(segment, DirectoryMode::Diff) && diff_disabled {
        return ModeSegmentStyle {
            bg: ColorToken::Surface,
            hover_bg: None,
            text: ColorToken::InkSubtle,
            hover_text: ColorToken::InkSubtle,
            opacity: 0.55,
            clickable: false,
        };
    }

    let is_active = matches!(
        (segment, active),
        (DirectoryMode::Code, DirectoryMode::Code) | (DirectoryMode::Diff, DirectoryMode::Diff)
    );
    if is_active {
        ModeSegmentStyle {
            bg: ColorToken::SurfaceRaised,
            hover_bg: None,
            text: ColorToken::Ink,
            hover_text: ColorToken::Ink,
            opacity: 1.0,
            clickable: false,
        }
    } else {
        ModeSegmentStyle {
            bg: ColorToken::Surface,
            hover_bg: Some(ColorToken::Hover),
            text: ColorToken::InkMuted,
            hover_text: ColorToken::Ink,
            opacity: 1.0,
            clickable: true,
        }
    }
}

/// Formats the `Diff` segment label for [`ModeToggler`] (`"Diff"` or `"Diff (N)"`).
pub fn format_diff_segment_label(changed_count: Option<usize>) -> String {
    match changed_count {
        Some(count) if count > 0 => format!("Diff ({count})"),
        _ => "Diff".to_owned(),
    }
}

type ModeChangeHandler = Rc<dyn Fn(&DirectoryMode, &mut Window, &mut App) + 'static>;

/// Segmented `Code`/`Diff` directory-column mode toggler implementing `UI/ModeToggler`.
#[derive(IntoElement)]
pub struct ModeToggler {
    id_prefix: SharedString,
    active_mode: DirectoryMode,
    diff_count: Option<usize>,
    diff_disabled: bool,
    on_change: Option<ModeChangeHandler>,
}

impl ModeToggler {
    /// Creates a [`ModeToggler`] with `active_mode` selected.
    pub fn new(id_prefix: impl Into<SharedString>, active_mode: DirectoryMode) -> Self {
        Self {
            id_prefix: id_prefix.into(),
            active_mode,
            diff_count: None,
            diff_disabled: false,
            on_change: None,
        }
    }

    /// Displays an inline changed-file count on the `Diff` segment (`Diff (N)`).
    pub const fn diff_count(mut self, count: Option<usize>) -> Self {
        self.diff_count = count;
        self
    }

    /// Disables the `Diff` segment (used for non-Git workspaces per spec Section `5.4.4`).
    pub const fn diff_disabled(mut self, disabled: bool) -> Self {
        self.diff_disabled = disabled;
        self
    }

    /// Registers a callback fired when the user clicks an inactive enabled segment.
    pub fn on_change(
        mut self,
        handler: impl Fn(&DirectoryMode, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_change = Some(Rc::new(handler));
        self
    }
}

impl RenderOnce for ModeToggler {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = active_theme(cx);
        let effective_active = if self.diff_disabled {
            DirectoryMode::Code
        } else {
            self.active_mode
        };

        let code_style =
            resolve_mode_segment_style(DirectoryMode::Code, effective_active, self.diff_disabled);
        let diff_style =
            resolve_mode_segment_style(DirectoryMode::Diff, effective_active, self.diff_disabled);

        let border_color = theme.color(ColorToken::Border);
        let code_id = SharedString::from(format!("{}-code", self.id_prefix));
        let diff_id = SharedString::from(format!("{}-diff", self.id_prefix));
        let code_group = SharedString::from(format!("{}-code-grp", self.id_prefix));
        let diff_group = SharedString::from(format!("{}-diff-grp", self.id_prefix));
        let diff_label = format_diff_segment_label(self.diff_count);

        let mut code_icon = render_icon(IconName::File, theme.color(code_style.text));
        if code_style.clickable {
            let hover_text = theme.color(code_style.hover_text);
            code_icon =
                code_icon.group_hover(code_group.clone(), move |s| s.text_color(hover_text));
        }

        let mut code_seg = apply_text_style(
            div().id(code_id).group(code_group),
            &theme,
            FontRole::Ui,
            TypeScale::Sm,
            TypeWeight::Medium,
        )
        .flex_1()
        .h_full()
        .flex()
        .flex_row()
        .items_center()
        .justify_center()
        .gap(Space::Space1.px())
        .rounded_l(Radius::Default.px())
        .border(Stroke::Thin.px())
        .border_color(border_color)
        .bg(theme.color(code_style.bg))
        .text_color(theme.color(code_style.text))
        .opacity(code_style.opacity)
        .child(code_icon)
        .child("Code");

        if code_style.clickable {
            let hover_bg = theme.color(code_style.hover_bg.unwrap_or(ColorToken::Hover));
            let hover_text = theme.color(code_style.hover_text);
            code_seg = code_seg
                .cursor_pointer()
                .hover(move |s| s.bg(hover_bg).text_color(hover_text));
            if let Some(handler) = self.on_change.clone() {
                code_seg = code_seg.on_click(move |_event, window, cx| {
                    handler(&DirectoryMode::Code, window, cx);
                });
            }
        } else {
            code_seg = code_seg.cursor_default();
        }

        let mut diff_icon = render_icon(IconName::Diff, theme.color(diff_style.text));
        if diff_style.clickable {
            let hover_text = theme.color(diff_style.hover_text);
            diff_icon =
                diff_icon.group_hover(diff_group.clone(), move |s| s.text_color(hover_text));
        }

        let mut diff_seg = apply_text_style(
            div().id(diff_id).group(diff_group),
            &theme,
            FontRole::Ui,
            TypeScale::Sm,
            TypeWeight::Medium,
        )
        .flex_1()
        .h_full()
        .flex()
        .flex_row()
        .items_center()
        .justify_center()
        .gap(Space::Space1.px())
        .rounded_r(Radius::Default.px())
        .border_t(Stroke::Thin.px())
        .border_r(Stroke::Thin.px())
        .border_b(Stroke::Thin.px())
        .border_color(border_color)
        .bg(theme.color(diff_style.bg))
        .text_color(theme.color(diff_style.text))
        .opacity(diff_style.opacity)
        .child(diff_icon)
        .child(diff_label);

        if diff_style.clickable {
            let hover_bg = theme.color(diff_style.hover_bg.unwrap_or(ColorToken::Hover));
            let hover_text = theme.color(diff_style.hover_text);
            diff_seg = diff_seg
                .cursor_pointer()
                .hover(move |s| s.bg(hover_bg).text_color(hover_text));
            if let Some(handler) = self.on_change {
                diff_seg = diff_seg.on_click(move |_event, window, cx| {
                    handler(&DirectoryMode::Diff, window, cx);
                });
            }
        } else {
            diff_seg = diff_seg.cursor_default();
        }

        div()
            .w(LayoutMetric::ModeTogglerW.px())
            .h(LayoutMetric::ControlH.px())
            .flex()
            .flex_row()
            .items_center()
            .child(code_seg)
            .child(diff_seg)
    }
}

/// Single-button cycling sort control implementing `UI/SortButton` (`28px` height).
#[derive(IntoElement)]
pub struct SortButton {
    id: ElementId,
    label: SharedString,
    on_click: Option<ClickHandler>,
}

impl SortButton {
    /// Creates a [`SortButton`] with a custom label.
    pub fn new(id: impl Into<ElementId>, label: impl Into<SharedString>) -> Self {
        Self {
            id: id.into(),
            label: label.into(),
            on_click: None,
        }
    }

    /// Creates a [`SortButton`] labeled for [`WorkspaceSortOrder`] (`"A–Z"` or `"Recent"`).
    pub fn for_workspaces(id: impl Into<ElementId>, order: WorkspaceSortOrder) -> Self {
        Self::new(id, SharedString::new_static(order.label()))
    }

    /// Creates a [`SortButton`] labeled for [`AgentSortOrder`] (`"Created"` or `"Recent"`).
    pub fn for_agents(id: impl Into<ElementId>, order: AgentSortOrder) -> Self {
        Self::new(id, SharedString::new_static(order.label()))
    }

    /// Registers a click handler invoked to cycle the sort order.
    pub fn on_click(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_click = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for SortButton {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = active_theme(cx);
        let hover_bg = theme.color(ColorToken::Hover);
        let hover_ink = theme.color(ColorToken::Ink);
        let muted = theme.color(ColorToken::InkMuted);
        let group_name = SharedString::from(format!("sort-btn-{}", self.id));

        let mut root = apply_text_style(
            div().id(self.id).group(group_name.clone()),
            &theme,
            FontRole::Ui,
            TypeScale::Sm,
            TypeWeight::Medium,
        )
        .h(LayoutMetric::ControlH.px())
        .px(Space::Space2.px())
        .gap(Space::Space1.px())
        .rounded(Radius::Default.px())
        .flex()
        .flex_row()
        .items_center()
        .text_color(muted)
        .cursor_pointer()
        .hover(move |s| s.bg(hover_bg).text_color(hover_ink))
        .child(
            render_icon(IconName::Sort, muted)
                .group_hover(group_name, move |s| s.text_color(hover_ink)),
        )
        .child(self.label);

        if let Some(handler) = self.on_click {
            root = root.on_click(move |event, window, cx| {
                handler(event, window, cx);
            });
        }
        root
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn button_style_resolution_matches_design_fig_variants() {
        let sec = resolve_button_style(ButtonTone::Secondary, ButtonState::Default);
        assert_eq!(sec.bg, ColorToken::SurfaceRaised);
        assert_eq!(sec.border, Some(ColorToken::Border));
        assert_eq!(sec.text, ColorToken::Ink);
        assert_eq!(sec.opacity, 1.0);

        let sec_hover = resolve_button_style(ButtonTone::Secondary, ButtonState::Hover);
        assert_eq!(sec_hover.bg, ColorToken::Hover);
        assert_eq!(sec_hover.border, Some(ColorToken::Border));

        let sec_dis = resolve_button_style(ButtonTone::Secondary, ButtonState::Disabled);
        assert_eq!(sec_dis.bg, ColorToken::Surface);
        assert_eq!(sec_dis.text, ColorToken::InkSubtle);
        assert_eq!(sec_dis.opacity, 0.6);

        let pri = resolve_button_style(ButtonTone::Primary, ButtonState::Default);
        assert_eq!(pri.bg, ColorToken::Accent);
        assert_eq!(pri.border, None);
        assert_eq!(pri.text, ColorToken::ButtonInk);

        let pri_hover = resolve_button_style(ButtonTone::Primary, ButtonState::Hover);
        assert_eq!(pri_hover.bg, ColorToken::Accent);
        assert_eq!(pri_hover.opacity, 0.9);

        let pri_dis = resolve_button_style(ButtonTone::Primary, ButtonState::Disabled);
        assert_eq!(pri_dis.bg, ColorToken::Surface);
        assert_eq!(pri_dis.border, Some(ColorToken::Border));
        assert_eq!(pri_dis.opacity, 0.7);

        let danger = resolve_button_style(ButtonTone::Danger, ButtonState::Default);
        assert_eq!(danger.bg, ColorToken::Danger);
        assert_eq!(danger.border, None);
        assert_eq!(danger.text, ColorToken::ButtonInk);

        let danger_dis = resolve_button_style(ButtonTone::Danger, ButtonState::Disabled);
        assert_eq!(danger_dis.bg, ColorToken::Surface);
        assert_eq!(danger_dis.opacity, 0.6);
    }

    #[test]
    fn mode_toggler_segment_resolution_and_diff_label_follow_spec() {
        let code_active =
            resolve_mode_segment_style(DirectoryMode::Code, DirectoryMode::Code, false);
        assert_eq!(code_active.bg, ColorToken::SurfaceRaised);
        assert_eq!(code_active.text, ColorToken::Ink);
        assert!(!code_active.clickable);

        let diff_inactive =
            resolve_mode_segment_style(DirectoryMode::Diff, DirectoryMode::Code, false);
        assert_eq!(diff_inactive.bg, ColorToken::Surface);
        assert_eq!(diff_inactive.hover_bg, Some(ColorToken::Hover));
        assert_eq!(diff_inactive.text, ColorToken::InkMuted);
        assert!(diff_inactive.clickable);

        let diff_disabled =
            resolve_mode_segment_style(DirectoryMode::Diff, DirectoryMode::Code, true);
        assert_eq!(diff_disabled.bg, ColorToken::Surface);
        assert_eq!(diff_disabled.text, ColorToken::InkSubtle);
        assert_eq!(diff_disabled.opacity, 0.55);
        assert!(!diff_disabled.clickable);

        assert_eq!(format_diff_segment_label(None), "Diff");
        assert_eq!(format_diff_segment_label(Some(0)), "Diff");
        assert_eq!(format_diff_segment_label(Some(4)), "Diff (4)");
    }

    #[test]
    fn split_mode_and_sort_orders_cycle_cleanly() {
        assert_eq!(SplitStripMode::default(), SplitStripMode::Split);
        assert!(SplitStripMode::Split.is_split());
        assert_eq!(SplitStripMode::Split.toggle(), SplitStripMode::Merged);
        assert!(!SplitStripMode::Merged.is_split());
        assert_eq!(SplitStripMode::Merged.toggle(), SplitStripMode::Split);

        let split_style = resolve_split_toggle_style(SplitStripMode::Split);
        let merged_style = resolve_split_toggle_style(SplitStripMode::Merged);
        assert_eq!(split_style.bg, Some(ColorToken::ControlHover));
        assert_eq!(merged_style.bg, None);

        assert_eq!(WorkspaceSortOrder::Alphabetical.label(), "A–Z");
        assert_eq!(
            WorkspaceSortOrder::Alphabetical.cycle(),
            WorkspaceSortOrder::MostRecent
        );
        assert_eq!(WorkspaceSortOrder::MostRecent.label(), "Recent");
        assert_eq!(
            WorkspaceSortOrder::MostRecent.cycle(),
            WorkspaceSortOrder::Alphabetical
        );

        assert_eq!(AgentSortOrder::CreationTime.label(), "Created");
        assert_eq!(
            AgentSortOrder::CreationTime.cycle(),
            AgentSortOrder::MostRecent
        );
        assert_eq!(AgentSortOrder::MostRecent.label(), "Recent");
        assert_eq!(
            AgentSortOrder::MostRecent.cycle(),
            AgentSortOrder::CreationTime
        );
    }
}
