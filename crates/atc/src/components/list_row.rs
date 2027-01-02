use {
    crate::components::{
        ClickHandler, SecondaryClickHandler, active_theme, apply_text_style,
        badge::{ActivityStatusIndicator, CodeTag},
        icons::IconName,
        render_icon,
        theme::ColorToken,
        tokens::{LayoutMetric, Radius, Space, Stroke},
        typography::{FontRole, TypeScale, TypeWeight},
    },
    atc_protocol::{ActivityStatus, HarnessKind},
    gpui::{
        App, ClickEvent, ElementId, InteractiveElement, IntoElement, MouseButton, MouseDownEvent,
        ParentElement, RenderOnce, SharedString, StatefulInteractiveElement, Styled, Window, div,
        transparent_black,
    },
};

/// Visual state for [`WorkspaceRow`] matching `UI/WorkspaceRow` in `design/atc.fig`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum WorkspaceRowState {
    #[default]
    Default,
    Selected,
    Offline,
}

/// Pure resolved semantic styling for sidebar list rows.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ListRowStyle {
    pub bg: Option<ColorToken>,
    pub hover_bg: Option<ColorToken>,
    pub title_color: ColorToken,
    pub title_weight: TypeWeight,
    pub height: LayoutMetric,
    pub opacity: f32,
    pub clickable: bool,
    pub show_branch_row: bool,
}

/// Resolves semantic tokens and geometry for `UI/WorkspaceRow`.
///
/// Online Git rows (`has_branch == true`) render the two-line `51px`
/// ([`LayoutMetric::SidebarRowH`]) layout with the branch/ahead-behind row
/// visible. Online non-Git rows (`has_branch == false`) and offline rows omit
/// the branch row (`show_branch_row == false`) and collapse to the `34px`
/// ([`LayoutMetric::CompactSidebarRowH`]) single-line height.
pub const fn resolve_workspace_row_style(
    state: WorkspaceRowState,
    has_branch: bool,
) -> ListRowStyle {
    match state {
        WorkspaceRowState::Default => ListRowStyle {
            bg: None,
            hover_bg: Some(ColorToken::Hover),
            title_color: ColorToken::Ink,
            title_weight: TypeWeight::Medium,
            height: if has_branch {
                LayoutMetric::SidebarRowH
            } else {
                LayoutMetric::CompactSidebarRowH
            },
            opacity: 1.0,
            clickable: true,
            show_branch_row: has_branch,
        },
        WorkspaceRowState::Selected => ListRowStyle {
            bg: Some(ColorToken::Selection),
            hover_bg: None,
            title_color: ColorToken::Ink,
            title_weight: TypeWeight::Medium,
            height: if has_branch {
                LayoutMetric::SidebarRowH
            } else {
                LayoutMetric::CompactSidebarRowH
            },
            opacity: 1.0,
            clickable: true,
            show_branch_row: has_branch,
        },
        WorkspaceRowState::Offline => ListRowStyle {
            bg: None,
            hover_bg: None,
            title_color: ColorToken::InkSubtle,
            title_weight: TypeWeight::Regular,
            height: LayoutMetric::CompactSidebarRowH,
            opacity: 0.55,
            clickable: false,
            show_branch_row: false,
        },
    }
}

/// Formats optional ahead/behind commit counts into `↑N` and `↓M` indicators (omitting zeros).
pub fn format_ahead_behind(
    ahead: Option<u32>,
    behind: Option<u32>,
) -> (Option<String>, Option<String>) {
    let ahead_label = ahead.filter(|&n| n > 0).map(|n| format!("↑{n}"));
    let behind_label = behind.filter(|&n| n > 0).map(|n| format!("↓{n}"));
    (ahead_label, behind_label)
}

/// Flat multi-machine sidebar workspace row implementing `UI/WorkspaceRow`.
#[derive(IntoElement)]
pub struct WorkspaceRow {
    id: ElementId,
    machine_name: SharedString,
    title: SharedString,
    branch: Option<SharedString>,
    ahead: Option<u32>,
    behind: Option<u32>,
    status: ActivityStatus,
    state: WorkspaceRowState,
    full_width: bool,
    on_click: Option<ClickHandler>,
    on_secondary_click: Option<SecondaryClickHandler>,
}

impl WorkspaceRow {
    /// Creates a [`WorkspaceRow`] for `machine_name` and workspace `title`.
    pub fn new(
        id: impl Into<ElementId>,
        machine_name: impl Into<SharedString>,
        title: impl Into<SharedString>,
    ) -> Self {
        Self {
            id: id.into(),
            machine_name: machine_name.into(),
            title: title.into(),
            branch: None,
            ahead: None,
            behind: None,
            status: ActivityStatus::Idle,
            state: WorkspaceRowState::Default,
            full_width: false,
            on_click: None,
            on_secondary_click: None,
        }
    }

    /// Sets the current Git branch label shown on the second row.
    ///
    /// When omitted (or set to an empty/whitespace-only string), the workspace
    /// renders as a `34px` single-line non-Git row with no branch row.
    pub fn branch(mut self, branch: impl Into<SharedString>) -> Self {
        let branch = branch.into();
        self.branch = (!branch.trim().is_empty()).then_some(branch);
        self
    }

    /// Sets Git ahead/behind commit divergence counts (`↑N` / `↓M`) shown when
    /// a branch is present.
    pub const fn ahead_behind(mut self, ahead: Option<u32>, behind: Option<u32>) -> Self {
        self.ahead = ahead;
        self.behind = behind;
        self
    }

    /// Sets the rolled-up workspace [`ActivityStatus`].
    pub const fn status(mut self, status: ActivityStatus) -> Self {
        self.status = status;
        self
    }

    /// Sets the [`WorkspaceRowState`] (`Default`, `Selected`, or `Offline`).
    pub const fn state(mut self, state: WorkspaceRowState) -> Self {
        self.state = state;
        self
    }

    /// Expands to fill parent width instead of default `SidebarRowW` (`204px`).
    pub const fn full_width(mut self, full_width: bool) -> Self {
        self.full_width = full_width;
        self
    }

    /// Registers a click handler invoked when online and clicked.
    pub fn on_click(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_click = Some(Box::new(handler));
        self
    }

    /// Registers a secondary-click (right-click) handler invoked when online.
    ///
    /// Stops event propagation so opening a context menu does not bubble to
    /// parent dismissal handlers, and forwards the [`MouseDownEvent`] so
    /// callers receive the pointer coordinates for menu positioning.
    pub fn on_secondary_click(
        mut self,
        handler: impl Fn(&MouseDownEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_secondary_click = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for WorkspaceRow {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = active_theme(cx);
        let branch = self.branch.filter(|name| !name.trim().is_empty());
        let style = resolve_workspace_row_style(self.state, branch.is_some());
        let is_offline = matches!(self.state, WorkspaceRowState::Offline);

        let title_row = div()
            .w_full()
            .h(LayoutMetric::CodeTagH.px())
            .flex()
            .flex_row()
            .items_center()
            .gap(Space::Space1.px())
            .child(CodeTag::neutral(self.machine_name))
            .child(
                apply_text_style(
                    div(),
                    &theme,
                    FontRole::Ui,
                    TypeScale::Md,
                    style.title_weight,
                )
                .flex_1()
                .min_w(Space::Zero.px())
                .text_color(theme.color(style.title_color))
                .truncate()
                .child(self.title),
            );

        let mut labels = div()
            .flex_1()
            .min_w(Space::Zero.px())
            .flex()
            .flex_col()
            .gap(Space::Space1.px())
            .child(title_row);

        if style.show_branch_row
            && let Some(branch_text) = branch
        {
            let (ahead_label, behind_label) = format_ahead_behind(self.ahead, self.behind);

            let mut branch_row = div()
                .w_full()
                .flex()
                .flex_row()
                .items_center()
                .gap(Space::Space2.px())
                .child(
                    apply_text_style(
                        div(),
                        &theme,
                        FontRole::Ui,
                        TypeScale::Sm,
                        TypeWeight::Regular,
                    )
                    .text_color(theme.color(ColorToken::InkMuted))
                    .truncate()
                    .child(branch_text),
                );

            if ahead_label.is_some() || behind_label.is_some() {
                let mut counters = div()
                    .flex_shrink_0()
                    .flex()
                    .flex_row()
                    .items_center()
                    .gap(Space::Space1.px());
                if let Some(ahead) = ahead_label {
                    counters = counters.child(
                        apply_text_style(
                            div(),
                            &theme,
                            FontRole::Ui,
                            TypeScale::Sm,
                            TypeWeight::Medium,
                        )
                        .text_color(theme.color(ColorToken::Success))
                        .child(ahead),
                    );
                }
                if let Some(behind) = behind_label {
                    counters = counters.child(
                        apply_text_style(
                            div(),
                            &theme,
                            FontRole::Ui,
                            TypeScale::Sm,
                            TypeWeight::Medium,
                        )
                        .text_color(theme.color(ColorToken::Danger))
                        .child(behind),
                    );
                }
                branch_row = branch_row.child(counters);
            }

            labels = labels.child(branch_row);
        }

        let mut root = div()
            .id(self.id)
            .min_h(style.height.px())
            .p(Space::Space2.px())
            .gap(Space::Space2.px())
            .rounded(Radius::Default.px())
            .opacity(style.opacity)
            .flex()
            .flex_row()
            .items_start()
            .child(ActivityStatusIndicator::new(if is_offline {
                ActivityStatus::Idle
            } else {
                self.status
            }))
            .child(labels);

        root = if self.full_width {
            root.w_full()
        } else {
            root.w(LayoutMetric::SidebarRowW.px())
        };

        if let Some(bg) = style.bg {
            root = root.bg(theme.color(bg));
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
            if let Some(handler) = self.on_secondary_click {
                root = root.on_mouse_down(MouseButton::Right, move |event, window, cx| {
                    cx.stop_propagation();
                    handler(event, window, cx);
                });
            }
        } else {
            root = root.cursor_default();
        }
        root
    }
}

/// Flat multi-machine sidebar Agent row implementing `UI/AgentRow`.
#[derive(IntoElement)]
pub struct AgentRow {
    id: ElementId,
    workspace_label: SharedString,
    title: SharedString,
    harness: HarnessKind,
    status: ActivityStatus,
    selected: bool,
    full_width: bool,
    on_click: Option<ClickHandler>,
}

impl AgentRow {
    /// Creates an [`AgentRow`] showing `[workspace]` tag, agent `title`, and `harness`.
    pub fn new(
        id: impl Into<ElementId>,
        workspace_label: impl Into<SharedString>,
        title: impl Into<SharedString>,
        harness: HarnessKind,
    ) -> Self {
        Self {
            id: id.into(),
            workspace_label: workspace_label.into(),
            title: title.into(),
            harness,
            status: ActivityStatus::Idle,
            selected: false,
            full_width: false,
            on_click: None,
        }
    }

    /// Sets the Agent tab's [`ActivityStatus`].
    pub const fn status(mut self, status: ActivityStatus) -> Self {
        self.status = status;
        self
    }

    /// Marks the row as selected.
    pub const fn selected(mut self, selected: bool) -> Self {
        self.selected = selected;
        self
    }

    /// Expands to fill parent width instead of default `SidebarRowW` (`204px`).
    pub const fn full_width(mut self, full_width: bool) -> Self {
        self.full_width = full_width;
        self
    }

    /// Registers a click handler invoked to focus this Agent tab and its parent workspace.
    pub fn on_click(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_click = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for AgentRow {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = active_theme(cx);
        let row_state = if self.selected {
            WorkspaceRowState::Selected
        } else {
            WorkspaceRowState::Default
        };
        let style = resolve_workspace_row_style(row_state, true);

        let top_row = div()
            .w_full()
            .h(LayoutMetric::CodeTagH.px())
            .flex()
            .flex_row()
            .items_center()
            .gap(Space::Space1.px())
            .child(CodeTag::neutral(self.workspace_label))
            .child(
                apply_text_style(
                    div(),
                    &theme,
                    FontRole::Ui,
                    TypeScale::Md,
                    TypeWeight::Medium,
                )
                .flex_1()
                .min_w(Space::Zero.px())
                .text_color(theme.color(ColorToken::Ink))
                .truncate()
                .child(self.title),
            );

        let labels = div()
            .flex_1()
            .min_w(Space::Zero.px())
            .flex()
            .flex_col()
            .gap(Space::Space1.px())
            .child(top_row)
            .child(
                apply_text_style(
                    div(),
                    &theme,
                    FontRole::Ui,
                    TypeScale::Sm,
                    TypeWeight::Regular,
                )
                .text_color(theme.color(ColorToken::InkMuted))
                .truncate()
                .child(self.harness.display_name()),
            );

        let mut root = div()
            .id(self.id)
            .min_h(style.height.px())
            .p(Space::Space2.px())
            .gap(Space::Space2.px())
            .rounded(Radius::Default.px())
            .flex()
            .flex_row()
            .items_start()
            .cursor_pointer()
            .child(ActivityStatusIndicator::new(self.status))
            .child(labels);

        root = if self.full_width {
            root.w_full()
        } else {
            root.w(LayoutMetric::SidebarRowW.px())
        };

        if let Some(bg) = style.bg {
            root = root.bg(theme.color(bg));
        }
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

/// Tab category matching `UI/Tab` in `design/atc.fig`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TabKind {
    Terminal,
    Agent,
    File,
    Diff,
}

impl TabKind {
    /// Returns the leading monochrome icon for this tab category.
    pub const fn icon(self) -> IconName {
        match self {
            Self::Terminal => IconName::Terminal,
            Self::Agent => IconName::Agent,
            Self::File => IconName::File,
            Self::Diff => IconName::Diff,
        }
    }
}

/// Explicit state of [`TabCloseButton`] matching `UI/TabCloseButton` in `design/atc.fig`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum TabCloseState {
    #[default]
    Default,
    Hover,
    Dirty,
}

/// Pure resolved glyph representation inside [`TabCloseButton`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum TabCloseVisual {
    /// Muted or danger `×` close glyph.
    CloseIcon { color: ColorToken, opacity: f32 },
    /// `6px` circular unsaved-edits indicator dot.
    DirtyDot { color: ColorToken },
}

/// Resolves whether a tab's `18x18` close target renders the muted `×`, danger `×`, or dirty dot.
pub const fn resolve_tab_close_visual(dirty: bool, hovered: bool) -> TabCloseVisual {
    if hovered {
        TabCloseVisual::CloseIcon {
            color: ColorToken::Danger,
            opacity: 1.0,
        }
    } else if dirty {
        TabCloseVisual::DirtyDot {
            color: ColorToken::InkMuted,
        }
    } else {
        TabCloseVisual::CloseIcon {
            color: ColorToken::InkMuted,
            opacity: 0.7,
        }
    }
}

/// `18x18` tab close / dirty-dot button implementing `UI/TabCloseButton`.
#[derive(IntoElement)]
pub struct TabCloseButton {
    id: ElementId,
    state: TabCloseState,
    on_click: Option<ClickHandler>,
}

impl TabCloseButton {
    /// Creates a [`TabCloseButton`] in `state`.
    pub fn new(id: impl Into<ElementId>, state: TabCloseState) -> Self {
        Self {
            id: id.into(),
            state,
            on_click: None,
        }
    }

    /// Registers a click handler invoked to close the owning tab.
    pub fn on_click(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_click = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for TabCloseButton {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = active_theme(cx);
        let visual = match self.state {
            TabCloseState::Default => resolve_tab_close_visual(false, false),
            TabCloseState::Hover => resolve_tab_close_visual(false, true),
            TabCloseState::Dirty => resolve_tab_close_visual(true, false),
        };

        let danger = theme.color(ColorToken::Danger);
        let group_name = SharedString::from(format!("tab-close-{}", self.id));
        let mut root = div()
            .id(self.id)
            .group(group_name.clone())
            .size(LayoutMetric::TabCloseSize.px())
            .flex_shrink_0()
            .rounded(Radius::Default.px())
            .flex()
            .items_center()
            .justify_center()
            .cursor_pointer();

        match visual {
            TabCloseVisual::CloseIcon { color, opacity } => {
                let initial_color = if matches!(self.state, TabCloseState::Hover) {
                    danger
                } else {
                    theme.color(color)
                };
                root = root.opacity(opacity).hover(move |s| s.opacity(1.0)).child(
                    render_icon(IconName::Close, initial_color)
                        .group_hover(group_name, move |s| s.text_color(danger)),
                );
            },
            TabCloseVisual::DirtyDot { color } => {
                let dot_layer = div()
                    .absolute()
                    .inset_0()
                    .flex()
                    .items_center()
                    .justify_center()
                    .opacity(1.0)
                    .group_hover(group_name.clone(), |s| s.opacity(0.0))
                    .child(
                        div()
                            .size(LayoutMetric::DirtyDotSize.px())
                            .rounded(Radius::Full.px())
                            .bg(theme.color(color)),
                    );
                let close_layer = div()
                    .absolute()
                    .inset_0()
                    .flex()
                    .items_center()
                    .justify_center()
                    .opacity(0.0)
                    .group_hover(group_name, |s| s.opacity(1.0))
                    .child(render_icon(IconName::Close, danger));
                root = root.relative().child(dot_layer).child(close_layer);
            },
        }

        if let Some(handler) = self.on_click {
            root = root.on_click(move |event, window, cx| {
                cx.stop_propagation();
                handler(event, window, cx);
            });
        }
        root
    }
}

/// Pure resolved semantic styling for [`Tab`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TabStyle {
    pub bg: Option<ColorToken>,
    pub hover_bg: Option<ColorToken>,
    /// Border thickness reserved in both selected and unselected states so switching
    /// selection never shifts neighboring tabs horizontally.
    pub border_stroke: Stroke,
    pub border: Option<ColorToken>,
    pub text: ColorToken,
    pub hover_text: ColorToken,
    pub weight: TypeWeight,
    /// Font weight reserved for title layout width in both states so switching
    /// between `Regular` and `Medium` never changes the width of a tab.
    pub layout_weight: TypeWeight,
}

/// Resolves semantic tokens for `UI/Tab` matching `design/atc.fig`.
pub const fn resolve_tab_style(selected: bool) -> TabStyle {
    if selected {
        TabStyle {
            bg: Some(ColorToken::SurfaceRaised),
            hover_bg: None,
            border_stroke: Stroke::Thin,
            border: Some(ColorToken::Border),
            text: ColorToken::Ink,
            hover_text: ColorToken::Ink,
            weight: TypeWeight::Medium,
            layout_weight: TypeWeight::Medium,
        }
    } else {
        TabStyle {
            bg: None,
            hover_bg: Some(ColorToken::Hover),
            border_stroke: Stroke::Thin,
            border: None,
            text: ColorToken::InkMuted,
            hover_text: ColorToken::Ink,
            weight: TypeWeight::Regular,
            layout_weight: TypeWeight::Medium,
        }
    }
}

/// Tab strip item implementing `UI/Tab` (`28px` height, icon, label, and close/dirty slot).
#[derive(IntoElement)]
pub struct Tab {
    id_prefix: SharedString,
    kind: TabKind,
    title: SharedString,
    selected: bool,
    dirty: bool,
    close_hovered: bool,
    on_select: Option<ClickHandler>,
    on_close: Option<ClickHandler>,
}

impl Tab {
    /// Creates a [`Tab`] of `kind` titled `title`.
    pub fn new(
        id_prefix: impl Into<SharedString>,
        kind: TabKind,
        title: impl Into<SharedString>,
    ) -> Self {
        Self {
            id_prefix: id_prefix.into(),
            kind,
            title: title.into(),
            selected: false,
            dirty: false,
            close_hovered: false,
            on_select: None,
            on_close: None,
        }
    }

    /// Marks the tab as active/selected.
    pub const fn selected(mut self, selected: bool) -> Self {
        self.selected = selected;
        self
    }

    /// Marks the tab as having unsaved local buffer modifications (displays the dirty dot).
    pub const fn dirty(mut self, dirty: bool) -> Self {
        self.dirty = dirty;
        self
    }

    /// Forces the hover-close visual state (`Danger` `×`) for static design-system previews.
    pub const fn close_hovered(mut self, hovered: bool) -> Self {
        self.close_hovered = hovered;
        self
    }

    /// Registers a click handler invoked when the tab body is clicked.
    pub fn on_select(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_select = Some(Box::new(handler));
        self
    }

    /// Registers a click handler invoked when the close button is clicked.
    pub fn on_close(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_close = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for Tab {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = active_theme(cx);
        let style = resolve_tab_style(self.selected);
        let close_state = if self.close_hovered {
            TabCloseState::Hover
        } else if self.dirty {
            TabCloseState::Dirty
        } else {
            TabCloseState::Default
        };

        let tab_id = SharedString::from(format!("{}-tab", self.id_prefix));
        let close_id = SharedString::from(format!("{}-close", self.id_prefix));
        let tab_group = SharedString::from(format!("{}-tab-grp", self.id_prefix));

        let mut close_btn = TabCloseButton::new(close_id, close_state);
        if let Some(on_close) = self.on_close {
            close_btn = close_btn.on_click(move |event, window, cx| {
                on_close(event, window, cx);
            });
        }

        let mut kind_icon = render_icon(self.kind.icon(), theme.color(style.text));
        if style.hover_bg.is_some() {
            let hover_text_color = theme.color(style.hover_text);
            kind_icon =
                kind_icon.group_hover(tab_group.clone(), move |s| s.text_color(hover_text_color));
        }

        let mut title_slot = div().relative().flex_1().min_w(Space::Zero.px());
        if style.weight == style.layout_weight {
            title_slot = title_slot.child(
                div()
                    .font_weight(style.layout_weight.font_weight())
                    .truncate()
                    .child(self.title),
            );
        } else {
            title_slot = title_slot
                .child(
                    div()
                        .font_weight(style.layout_weight.font_weight())
                        .truncate()
                        .invisible()
                        .child(self.title.clone()),
                )
                .child(div().absolute().inset_0().truncate().child(self.title));
        }

        let mut root = apply_text_style(
            div().id(tab_id).group(tab_group),
            &theme,
            FontRole::Ui,
            TypeScale::Md,
            style.weight,
        )
        .h(LayoutMetric::ControlH.px())
        .min_w(LayoutMetric::TabMinW.px())
        .max_w(LayoutMetric::TabMaxW.px())
        .pl(Space::Space2.px())
        .pr(Space::Space1.px())
        .gap(Space::Space2.px())
        .rounded(Radius::Default.px())
        .border(style.border_stroke.px())
        .border_color(
            style
                .border
                .map_or_else(transparent_black, |token| theme.color(token)),
        )
        .flex()
        .flex_row()
        .items_center()
        .text_color(theme.color(style.text))
        .cursor_pointer()
        .child(kind_icon)
        .child(title_slot)
        .child(close_btn);

        if let Some(bg) = style.bg {
            root = root.bg(theme.color(bg));
        }
        if let Some(hover_bg) = style.hover_bg {
            let hover_bg_color = theme.color(hover_bg);
            let hover_text_color = theme.color(style.hover_text);
            root = root.hover(move |s| s.bg(hover_bg_color).text_color(hover_text_color));
        }
        if let Some(on_select) = self.on_select {
            root = root.on_click(move |event, window, cx| {
                on_select(event, window, cx);
            });
        }
        root
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workspace_row_style_and_ahead_behind_formatting_match_spec() {
        // Default + Git branch: two-line 51px row with branch row visible.
        let default_git = resolve_workspace_row_style(WorkspaceRowState::Default, true);
        assert_eq!(default_git.bg, None);
        assert_eq!(default_git.hover_bg, Some(ColorToken::Hover));
        assert_eq!(default_git.title_color, ColorToken::Ink);
        assert_eq!(default_git.title_weight, TypeWeight::Medium);
        assert_eq!(default_git.height, LayoutMetric::SidebarRowH);
        assert_eq!(default_git.height.pixels_u16(), 51);
        assert_eq!(default_git.opacity, 1.0);
        assert!(default_git.clickable);
        assert!(default_git.show_branch_row);

        // Selected + Git branch: two-line 51px row with Selection background.
        let selected_git = resolve_workspace_row_style(WorkspaceRowState::Selected, true);
        assert_eq!(selected_git.bg, Some(ColorToken::Selection));
        assert_eq!(selected_git.hover_bg, None);
        assert_eq!(selected_git.title_color, ColorToken::Ink);
        assert_eq!(selected_git.title_weight, TypeWeight::Medium);
        assert_eq!(selected_git.height, LayoutMetric::SidebarRowH);
        assert_eq!(selected_git.height.pixels_u16(), 51);
        assert_eq!(selected_git.opacity, 1.0);
        assert!(selected_git.clickable);
        assert!(selected_git.show_branch_row);

        // Default + non-Git: single-line 34px row, still online & interactive.
        let default_nongit = resolve_workspace_row_style(WorkspaceRowState::Default, false);
        assert_eq!(default_nongit.bg, None);
        assert_eq!(default_nongit.hover_bg, Some(ColorToken::Hover));
        assert_eq!(default_nongit.title_color, ColorToken::Ink);
        assert_eq!(default_nongit.title_weight, TypeWeight::Medium);
        assert_eq!(default_nongit.height, LayoutMetric::CompactSidebarRowH);
        assert_eq!(default_nongit.height.pixels_u16(), 34);
        assert_eq!(default_nongit.opacity, 1.0);
        assert!(default_nongit.clickable);
        assert!(!default_nongit.show_branch_row);

        // Selected + non-Git: single-line 34px row with Selection background.
        let selected_nongit = resolve_workspace_row_style(WorkspaceRowState::Selected, false);
        assert_eq!(selected_nongit.bg, Some(ColorToken::Selection));
        assert_eq!(selected_nongit.hover_bg, None);
        assert_eq!(selected_nongit.title_color, ColorToken::Ink);
        assert_eq!(selected_nongit.title_weight, TypeWeight::Medium);
        assert_eq!(selected_nongit.height, LayoutMetric::CompactSidebarRowH);
        assert_eq!(selected_nongit.height.pixels_u16(), 34);
        assert_eq!(selected_nongit.opacity, 1.0);
        assert!(selected_nongit.clickable);
        assert!(!selected_nongit.show_branch_row);

        // Offline (both with and without a branch argument): single-line 34px
        // non-interactive dimmed row with branch row suppressed.
        for has_branch in [false, true] {
            let offline = resolve_workspace_row_style(WorkspaceRowState::Offline, has_branch);
            assert_eq!(offline.bg, None);
            assert_eq!(offline.hover_bg, None);
            assert_eq!(offline.title_color, ColorToken::InkSubtle);
            assert_eq!(offline.title_weight, TypeWeight::Regular);
            assert_eq!(offline.height, LayoutMetric::CompactSidebarRowH);
            assert_eq!(offline.height.pixels_u16(), 34);
            assert_eq!(offline.opacity, 0.55);
            assert!(!offline.clickable);
            assert!(!offline.show_branch_row);
        }

        assert_eq!(format_ahead_behind(None, None), (None, None));
        assert_eq!(format_ahead_behind(Some(0), Some(0)), (None, None));
        assert_eq!(
            format_ahead_behind(Some(3), Some(0)),
            (Some("↑3".to_owned()), None)
        );
        assert_eq!(
            format_ahead_behind(Some(12), Some(4)),
            (Some("↑12".to_owned()), Some("↓4".to_owned()))
        );
    }

    #[test]
    fn workspace_row_builder_normalizes_empty_branch_and_wires_secondary_click() {
        let nongit = WorkspaceRow::new("ws-nongit", "workstation", "notes");
        assert!(nongit.branch.is_none());
        assert!(nongit.on_secondary_click.is_none());

        let blank_branch = WorkspaceRow::new("ws-blank", "workstation", "notes").branch("   ");
        assert!(blank_branch.branch.is_none());

        let git = WorkspaceRow::new("ws-git", "workstation", "atc")
            .branch("main")
            .on_secondary_click(|_event, _window, _cx| {});
        assert_eq!(git.branch.as_deref(), Some("main"));
        assert!(git.on_secondary_click.is_some());
    }

    #[test]
    fn tab_style_and_close_visual_resolution_match_design_fig() {
        assert_eq!(TabKind::Terminal.icon(), IconName::Terminal);
        assert_eq!(TabKind::Agent.icon(), IconName::Agent);
        assert_eq!(TabKind::File.icon(), IconName::File);
        assert_eq!(TabKind::Diff.icon(), IconName::Diff);

        let unselected = resolve_tab_style(false);
        assert_eq!(unselected.bg, None);
        assert_eq!(unselected.border_stroke, Stroke::Thin);
        assert_eq!(unselected.border, None);
        assert_eq!(unselected.text, ColorToken::InkMuted);
        assert_eq!(unselected.weight, TypeWeight::Regular);
        assert_eq!(unselected.layout_weight, TypeWeight::Medium);

        let selected = resolve_tab_style(true);
        assert_eq!(selected.bg, Some(ColorToken::SurfaceRaised));
        assert_eq!(selected.border_stroke, Stroke::Thin);
        assert_eq!(selected.border, Some(ColorToken::Border));
        assert_eq!(selected.text, ColorToken::Ink);
        assert_eq!(selected.weight, TypeWeight::Medium);
        assert_eq!(selected.layout_weight, TypeWeight::Medium);

        // Selected and unselected tabs must reserve identical horizontal border and
        // title-weight geometry so switching tabs never shifts the tab bar.
        assert_eq!(selected.border_stroke, unselected.border_stroke);
        assert_eq!(selected.layout_weight, unselected.layout_weight);

        assert_eq!(
            resolve_tab_close_visual(false, false),
            TabCloseVisual::CloseIcon {
                color: ColorToken::InkMuted,
                opacity: 0.7,
            }
        );
        assert_eq!(
            resolve_tab_close_visual(true, false),
            TabCloseVisual::DirtyDot {
                color: ColorToken::InkMuted,
            }
        );
        assert_eq!(
            resolve_tab_close_visual(true, true),
            TabCloseVisual::CloseIcon {
                color: ColorToken::Danger,
                opacity: 1.0,
            }
        );
        assert_eq!(
            resolve_tab_close_visual(false, true),
            TabCloseVisual::CloseIcon {
                color: ColorToken::Danger,
                opacity: 1.0,
            }
        );
    }
}
