use {
    crate::design::{
        components::{ClickHandler, active_theme, apply_text_style, render_icon},
        icons::IconName,
        theme::ColorToken,
        tokens::{Elevation, LayoutMetric, Radius, Space, Stroke},
        typography::{FontRole, TypeScale, TypeWeight},
    },
    gpui::{
        AnyElement, App, ClickEvent, ElementId, InteractiveElement, IntoElement, ParentElement,
        RenderOnce, SharedString, StatefulInteractiveElement, Styled, Window, div,
    },
};

/// Floating dropdown menu surface implementing the joined and standalone floating menus on `Page 2` of `design/atc.fig`.
#[derive(IntoElement)]
pub struct DropdownMenu {
    joined_to_trigger: bool,
    full_width: bool,
    children: Vec<AnyElement>,
}

impl DropdownMenu {
    /// Creates a floating [`DropdownMenu`] joined seamlessly beneath an open [`super::SelectTrigger`] or [`super::InputField`].
    pub fn joined() -> Self {
        Self {
            joined_to_trigger: true,
            full_width: false,
            children: Vec::new(),
        }
    }

    /// Creates a standalone bordered floating [`DropdownMenu`].
    pub fn standalone() -> Self {
        Self {
            joined_to_trigger: false,
            full_width: false,
            children: Vec::new(),
        }
    }

    /// Expands to fill parent width instead of default `DropdownW` (`380px`).
    pub const fn full_width(mut self, full_width: bool) -> Self {
        self.full_width = full_width;
        self
    }

    /// Appends a child row element.
    pub fn child(mut self, child: impl IntoElement) -> Self {
        self.children.push(child.into_any_element());
        self
    }

    /// Appends multiple child row elements.
    pub fn children<I, E>(mut self, children: I) -> Self
    where
        I: IntoIterator<Item = E>,
        E: IntoElement,
    {
        for child in children {
            self.children.push(child.into_any_element());
        }
        self
    }
}

impl RenderOnce for DropdownMenu {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = active_theme(cx);

        let mut root = div()
            .flex()
            .flex_col()
            .bg(theme.color(ColorToken::SurfaceRaised))
            .shadow(theme.elevation(Elevation::Floating))
            .overflow_hidden();

        root = if self.full_width {
            root.w_full()
        } else {
            root.w(LayoutMetric::DropdownW.px())
        };

        if self.joined_to_trigger {
            root = root
                .rounded_b(Radius::Default.px())
                .border_l(Stroke::Thin.px())
                .border_r(Stroke::Thin.px())
                .border_b(Stroke::Thin.px())
                .border_color(theme.color(ColorToken::Accent))
                .child(
                    div()
                        .w_full()
                        .h(Stroke::Thin.px())
                        .bg(theme.color(ColorToken::Border)),
                );
        } else {
            root = root
                .rounded(Radius::Default.px())
                .border(Stroke::Thin.px())
                .border_color(theme.color(ColorToken::Border));
        }

        root.children(self.children)
    }
}

/// Visual state for [`HostOptionRow`] matching `UI/HostOptionRow` in `design/atc.fig`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum HostOptionState {
    #[default]
    Default,
    Selected,
    Offline,
}

/// Pure resolved semantic styling for [`HostOptionRow`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct HostOptionStyle {
    pub bg: Option<ColorToken>,
    pub hover_bg: Option<ColorToken>,
    pub name_color: ColorToken,
    pub name_weight: TypeWeight,
    pub show_check: bool,
    pub opacity: f32,
    pub selectable: bool,
}

/// Resolves semantic tokens for `UI/HostOptionRow` matching `design/atc.fig`.
pub const fn resolve_host_option_style(state: HostOptionState) -> HostOptionStyle {
    match state {
        HostOptionState::Default => HostOptionStyle {
            bg: None,
            hover_bg: Some(ColorToken::Hover),
            name_color: ColorToken::Ink,
            name_weight: TypeWeight::Regular,
            show_check: false,
            opacity: 1.0,
            selectable: true,
        },
        HostOptionState::Selected => HostOptionStyle {
            bg: Some(ColorToken::Selection),
            hover_bg: None,
            name_color: ColorToken::Ink,
            name_weight: TypeWeight::Medium,
            show_check: true,
            opacity: 1.0,
            selectable: true,
        },
        HostOptionState::Offline => HostOptionStyle {
            bg: None,
            hover_bg: None,
            name_color: ColorToken::InkSubtle,
            name_weight: TypeWeight::Regular,
            show_check: false,
            opacity: 0.55,
            selectable: false,
        },
    }
}

/// Host picker option row implementing `UI/HostOptionRow` (`28px` height).
#[derive(IntoElement)]
pub struct HostOptionRow {
    id: ElementId,
    machine_name: SharedString,
    endpoint: SharedString,
    state: HostOptionState,
    on_select: Option<ClickHandler>,
}

impl HostOptionRow {
    /// Creates a [`HostOptionRow`] for `machine_name` and `endpoint`.
    pub fn new(
        id: impl Into<ElementId>,
        machine_name: impl Into<SharedString>,
        endpoint: impl Into<SharedString>,
    ) -> Self {
        Self {
            id: id.into(),
            machine_name: machine_name.into(),
            endpoint: endpoint.into(),
            state: HostOptionState::Default,
            on_select: None,
        }
    }

    /// Sets the [`HostOptionState`].
    pub const fn state(mut self, state: HostOptionState) -> Self {
        self.state = state;
        self
    }

    /// Registers a click handler invoked when the host is online and clicked.
    pub fn on_select(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_select = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for HostOptionRow {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = active_theme(cx);
        let style = resolve_host_option_style(self.state);

        let left = div()
            .flex()
            .flex_row()
            .items_center()
            .gap(Space::Space2.px())
            .min_w(Space::Zero.px())
            .child(render_icon(
                IconName::Server,
                theme.color(ColorToken::InkMuted),
            ))
            .child(
                apply_text_style(
                    div(),
                    &theme,
                    FontRole::Mono,
                    TypeScale::Md,
                    style.name_weight,
                )
                .text_color(theme.color(style.name_color))
                .truncate()
                .child(self.machine_name),
            );

        let mut root = div()
            .id(self.id)
            .w_full()
            .h(LayoutMetric::ControlH.px())
            .px(Space::Space3.px())
            .gap(Space::Space2.px())
            .flex()
            .flex_row()
            .items_center()
            .justify_between()
            .opacity(style.opacity)
            .child(left);

        if let Some(bg) = style.bg {
            root = root.bg(theme.color(bg));
        }

        if style.show_check {
            root = root.child(render_icon(
                IconName::Check,
                theme.color(ColorToken::Accent),
            ));
        } else {
            let trailing = if matches!(self.state, HostOptionState::Offline) {
                SharedString::new_static("(offline)")
            } else {
                self.endpoint
            };
            root = root.child(
                apply_text_style(
                    div(),
                    &theme,
                    FontRole::Mono,
                    TypeScale::Sm,
                    TypeWeight::Regular,
                )
                .flex_shrink_0()
                .text_color(theme.color(ColorToken::InkSubtle))
                .child(trailing),
            );
        }

        if style.selectable {
            root = root.cursor_pointer();
            if let Some(hover_bg) = style.hover_bg {
                let hover_color = theme.color(hover_bg);
                root = root.hover(move |s| s.bg(hover_color));
            }
            if let Some(handler) = self.on_select {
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

/// Classification of one wildcard path completion entry matching `UI/PathSuggestionRow`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum PathSuggestionKind {
    #[default]
    Normal,
    NewFolder,
    AlreadyOpened,
}

/// Pure resolved semantic styling for [`PathSuggestionRow`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PathSuggestionStyle {
    pub bg: Option<ColorToken>,
    pub hover_bg: Option<ColorToken>,
    pub path_color: ColorToken,
    pub suffix_label: Option<(&'static str, ColorToken)>,
    pub opacity: f32,
    pub selectable: bool,
}

/// Resolves semantic tokens for `UI/PathSuggestionRow` matching `design/atc.fig`.
pub const fn resolve_path_suggestion_style(
    kind: PathSuggestionKind,
    highlighted: bool,
) -> PathSuggestionStyle {
    match kind {
        PathSuggestionKind::Normal => PathSuggestionStyle {
            bg: if highlighted {
                Some(ColorToken::Selection)
            } else {
                None
            },
            hover_bg: if highlighted {
                None
            } else {
                Some(ColorToken::Hover)
            },
            path_color: ColorToken::Ink,
            suffix_label: None,
            opacity: 1.0,
            selectable: true,
        },
        PathSuggestionKind::NewFolder => PathSuggestionStyle {
            bg: if highlighted {
                Some(ColorToken::Selection)
            } else {
                None
            },
            hover_bg: if highlighted {
                None
            } else {
                Some(ColorToken::Hover)
            },
            path_color: ColorToken::Ink,
            suffix_label: Some(("(new folder)", ColorToken::Accent)),
            opacity: 1.0,
            selectable: true,
        },
        PathSuggestionKind::AlreadyOpened => PathSuggestionStyle {
            bg: None,
            hover_bg: None,
            path_color: ColorToken::InkSubtle,
            suffix_label: Some(("(already opened)", ColorToken::InkSubtle)),
            opacity: 0.65,
            selectable: false,
        },
    }
}

/// Wildcard folder completion row implementing `UI/PathSuggestionRow` (`28px` height).
#[derive(IntoElement)]
pub struct PathSuggestionRow {
    id: ElementId,
    path_display: SharedString,
    kind: PathSuggestionKind,
    highlighted: bool,
    on_select: Option<ClickHandler>,
}

impl PathSuggestionRow {
    /// Creates a [`PathSuggestionRow`] displaying `path_display` (e.g. `"~/workspace/local/atc"`).
    pub fn new(id: impl Into<ElementId>, path_display: impl Into<SharedString>) -> Self {
        Self {
            id: id.into(),
            path_display: path_display.into(),
            kind: PathSuggestionKind::Normal,
            highlighted: false,
            on_select: None,
        }
    }

    /// Sets the [`PathSuggestionKind`].
    pub const fn kind(mut self, kind: PathSuggestionKind) -> Self {
        self.kind = kind;
        self
    }

    /// Marks the row as keyboard- or pointer-highlighted.
    pub const fn highlighted(mut self, highlighted: bool) -> Self {
        self.highlighted = highlighted;
        self
    }

    /// Registers a click handler invoked when selectable and clicked.
    pub fn on_select(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_select = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for PathSuggestionRow {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = active_theme(cx);
        let style = resolve_path_suggestion_style(self.kind, self.highlighted);

        let left = div()
            .flex_1()
            .min_w(Space::Zero.px())
            .flex()
            .flex_row()
            .items_center()
            .gap(Space::Space2.px())
            .child(render_icon(
                IconName::Folder,
                theme.color(ColorToken::InkMuted),
            ))
            .child(
                apply_text_style(
                    div(),
                    &theme,
                    FontRole::Mono,
                    TypeScale::Md,
                    TypeWeight::Regular,
                )
                .text_color(theme.color(style.path_color))
                .truncate()
                .child(self.path_display),
            );

        let mut root = div()
            .id(self.id)
            .w_full()
            .h(LayoutMetric::ControlH.px())
            .px(Space::Space3.px())
            .gap(Space::Space2.px())
            .flex()
            .flex_row()
            .items_center()
            .justify_between()
            .opacity(style.opacity)
            .child(left);

        if let Some(bg) = style.bg {
            root = root.bg(theme.color(bg));
        }

        if let Some((suffix, suffix_token)) = style.suffix_label {
            root = root.child(
                apply_text_style(
                    div(),
                    &theme,
                    FontRole::Mono,
                    TypeScale::Sm,
                    TypeWeight::Regular,
                )
                .flex_shrink_0()
                .text_color(theme.color(suffix_token))
                .child(suffix),
            );
        }

        if style.selectable {
            root = root.cursor_pointer();
            if let Some(hover_bg) = style.hover_bg {
                let hover_color = theme.color(hover_bg);
                root = root.hover(move |s| s.bg(hover_color));
            }
            if let Some(handler) = self.on_select {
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

/// Reusable context-menu action row (`32px` height) used inside [`WorkspaceContextMenu`].
#[derive(IntoElement)]
pub struct MenuActionItem {
    id: ElementId,
    icon: IconName,
    label: SharedString,
    hint: Option<SharedString>,
    danger: bool,
    disabled: bool,
    on_click: Option<ClickHandler>,
}

impl MenuActionItem {
    /// Creates a [`MenuActionItem`] with `icon` and `label`.
    pub fn new(id: impl Into<ElementId>, icon: IconName, label: impl Into<SharedString>) -> Self {
        Self {
            id: id.into(),
            icon,
            label: label.into(),
            hint: None,
            danger: false,
            disabled: false,
            on_click: None,
        }
    }

    /// Sets an optional muted trailing hint (for example `"Close all open tabs first"`).
    pub fn hint(mut self, hint: impl Into<SharedString>) -> Self {
        self.hint = Some(hint.into());
        self
    }

    /// Styles the action as destructive (`Danger` ink, `DangerSoft` hover).
    pub const fn danger(mut self, danger: bool) -> Self {
        self.danger = danger;
        self
    }

    /// Disables the action (`0.55` opacity, `InkSubtle` ink, zero click handling).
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

impl RenderOnce for MenuActionItem {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = active_theme(cx);
        let text_token = if self.disabled {
            ColorToken::InkSubtle
        } else if self.danger {
            ColorToken::Danger
        } else {
            ColorToken::Ink
        };
        let text_color = theme.color(text_token);

        let left_cluster = div()
            .flex()
            .flex_row()
            .items_center()
            .gap(Space::Space2.px())
            .opacity(if self.disabled {
                0.55
            } else {
                1.0
            })
            .child(render_icon(self.icon, text_color))
            .child(
                apply_text_style(
                    div(),
                    &theme,
                    FontRole::Ui,
                    TypeScale::Md,
                    TypeWeight::Regular,
                )
                .text_color(text_color)
                .child(self.label),
            );

        let mut root = div()
            .id(self.id)
            .w_full()
            .h(LayoutMetric::InputH.px())
            .px(Space::Space3.px())
            .gap(Space::Space2.px())
            .flex()
            .flex_row()
            .items_center()
            .justify_between()
            .child(left_cluster);

        if let Some(hint) = self.hint {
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
                .child(hint),
            );
        }

        if self.disabled {
            root.cursor_default()
        } else {
            let hover_bg = if self.danger {
                theme.color(ColorToken::DangerSoft)
            } else {
                theme.color(ColorToken::Hover)
            };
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

/// Workspace close-action eligibility derived from open session tab count $n_{\text{tabs}}(W)$.
///
/// Per Section `3.4` of `docs/spec.md`, closing a workspace is permitted if and only if
/// $n_{\text{tabs}}(W) = 0$.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum WorkspaceCloseState {
    DisabledOpenTabs { open_tabs: u32 },
    EnabledEmpty,
}

impl WorkspaceCloseState {
    /// Derives [`WorkspaceCloseState`] from the workspace's persisted open session tab count.
    pub const fn from_open_tabs(open_tabs: u32) -> Self {
        if open_tabs == 0 {
            Self::EnabledEmpty
        } else {
            Self::DisabledOpenTabs { open_tabs }
        }
    }

    /// Returns `true` when closing the workspace is allowed.
    pub const fn can_close(self) -> bool {
        matches!(self, Self::EnabledEmpty)
    }
}

/// Workspace right-click context menu implementing `UI/WorkspaceContextMenu` (`276px` width).
#[derive(IntoElement)]
pub struct WorkspaceContextMenu {
    id_prefix: SharedString,
    close_state: WorkspaceCloseState,
    on_close_workspace: Option<ClickHandler>,
}

impl WorkspaceContextMenu {
    /// Creates a [`WorkspaceContextMenu`] for a workspace with `close_state`.
    pub fn new(id_prefix: impl Into<SharedString>, close_state: WorkspaceCloseState) -> Self {
        Self {
            id_prefix: id_prefix.into(),
            close_state,
            on_close_workspace: None,
        }
    }

    /// Registers a click handler invoked when `close_state` is [`WorkspaceCloseState::EnabledEmpty`].
    pub fn on_close_workspace(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_close_workspace = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for WorkspaceContextMenu {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = active_theme(cx);
        let worktree_id = SharedString::from(format!("{}-new-worktree", self.id_prefix));
        let close_id = SharedString::from(format!("{}-close", self.id_prefix));

        let worktree_item =
            MenuActionItem::new(worktree_id, IconName::GitBranch, "New worktree").disabled(true);

        let mut close_item = MenuActionItem::new(close_id, IconName::Close, "Close").danger(true);
        if self.close_state.can_close() {
            if let Some(handler) = self.on_close_workspace {
                close_item = close_item.on_click(move |event, window, cx| {
                    handler(event, window, cx);
                });
            }
        } else {
            close_item = close_item.disabled(true).hint("Close all open tabs first");
        }

        div()
            .w(LayoutMetric::ContextMenuW.px())
            .flex()
            .flex_col()
            .rounded(Radius::Default.px())
            .border(Stroke::Thin.px())
            .border_color(theme.color(ColorToken::Border))
            .bg(theme.color(ColorToken::SurfaceRaised))
            .shadow(theme.elevation(Elevation::Floating))
            .overflow_hidden()
            .child(worktree_item)
            .child(
                div()
                    .w_full()
                    .h(Stroke::Thin.px())
                    .bg(theme.color(ColorToken::Border)),
            )
            .child(close_item)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn host_option_and_path_suggestion_styles_match_design_fig() {
        let online = resolve_host_option_style(HostOptionState::Default);
        assert!(online.selectable);
        assert!(!online.show_check);
        assert_eq!(online.hover_bg, Some(ColorToken::Hover));

        let selected = resolve_host_option_style(HostOptionState::Selected);
        assert!(selected.selectable);
        assert!(selected.show_check);
        assert_eq!(selected.bg, Some(ColorToken::Selection));
        assert_eq!(selected.name_weight, TypeWeight::Medium);

        let offline = resolve_host_option_style(HostOptionState::Offline);
        assert!(!offline.selectable);
        assert_eq!(offline.opacity, 0.55);
        assert_eq!(offline.name_color, ColorToken::InkSubtle);

        let normal = resolve_path_suggestion_style(PathSuggestionKind::Normal, false);
        assert!(normal.selectable);
        assert_eq!(normal.suffix_label, None);

        let new_folder = resolve_path_suggestion_style(PathSuggestionKind::NewFolder, true);
        assert!(new_folder.selectable);
        assert_eq!(new_folder.bg, Some(ColorToken::Selection));
        assert_eq!(
            new_folder.suffix_label,
            Some(("(new folder)", ColorToken::Accent))
        );

        let opened = resolve_path_suggestion_style(PathSuggestionKind::AlreadyOpened, true);
        assert!(!opened.selectable);
        assert_eq!(opened.bg, None);
        assert_eq!(opened.opacity, 0.65);
        assert_eq!(
            opened.suffix_label,
            Some(("(already opened)", ColorToken::InkSubtle))
        );
    }

    #[test]
    fn workspace_close_state_enforces_zero_open_tabs_invariant() {
        assert_eq!(
            WorkspaceCloseState::from_open_tabs(0),
            WorkspaceCloseState::EnabledEmpty
        );
        assert!(WorkspaceCloseState::from_open_tabs(0).can_close());

        assert_eq!(
            WorkspaceCloseState::from_open_tabs(1),
            WorkspaceCloseState::DisabledOpenTabs { open_tabs: 1 }
        );
        assert!(!WorkspaceCloseState::from_open_tabs(1).can_close());
        assert!(!WorkspaceCloseState::from_open_tabs(4).can_close());
    }
}
