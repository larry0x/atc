#![forbid(unsafe_code)]
#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::let_underscore_must_use
)]

//! Interactive GPUI visual gallery showcasing every ATC design token, icon,
//! and primitive component across `Light`, `Dimmed`, and `Dark` themes.
//!
//! Run with: `cargo run -p atc --example design_system`

use {
    atc::{
        app::MultiLineTextState,
        components::{
            ActivityStatusIndicator, AgentRow, AgentSortOrder, AtcAssetSource, Banner, BannerKind,
            BannerSlot, Button, ButtonTone, ChatComposer, CodeTag, ColorToken, ConfirmationModal,
            DirectoryMode, DropdownMenu, FontRole, HostOptionRow, HostOptionState, IconButton,
            IconName, InputField, InputFieldState, LayoutMetric, ModalTone, ModeToggler,
            PathSuggestionKind, PathSuggestionRow, Pill, RadioCard, Radius, SelectTrigger,
            SelectTriggerState, SortButton, Space, SplitMode, SplitToggle, Stroke, Tab, TabKind,
            TextInputState, Theme, ToolCallRow, TypeScale, TypeWeight, WorkspaceCloseState,
            WorkspaceContextMenu, WorkspaceRow, WorkspaceRowState, WorkspaceSortOrder, render_icon,
        },
        config::ThemeName,
    },
    atc_protocol::{ActivityStatus, HarnessKind, ToolCallStatus},
    gpui::{
        App, AppContext, Bounds, Context, FocusHandle, InteractiveElement, IntoElement,
        KeyDownEvent, MouseDownEvent, ParentElement, Render, SharedString,
        StatefulInteractiveElement, Styled, TitlebarOptions, Window, WindowBounds, WindowOptions,
        div, size,
    },
    std::time::Instant,
};

const SAMPLE_HOSTS: [(&str, &str, bool); 3] = [
    (
        "workstation",
        "unix:///Users/alice/.local/state/atc/daemon/atcd.sock",
        true,
    ),
    ("host-alpha", "tcp://100.64.0.12:7640", true),
    ("host-beta", "tcp://host-beta.tailnet.ts.net:7640", false),
];

struct DesignSystemGallery {
    focus_handle: FocusHandle,
    path_input_focus: FocusHandle,
    host_select_focus: FocusHandle,
    path_input: TextInputState,
    theme_name: ThemeName,
    directory_mode: DirectoryMode,
    split_mode: SplitMode,
    workspace_sort: WorkspaceSortOrder,
    agent_sort: AgentSortOrder,
    selected_tab: usize,
    selected_workspace: usize,
    selected_agent: usize,
    path_dropdown_open: bool,
    host_dropdown_open: bool,
    selected_host: usize,
    selected_radio: usize,
    highlighted_path: usize,
    banner_slot: BannerSlot,
    modal_open: bool,
    tool_call_expanded: bool,
    last_action: SharedString,
}

impl DesignSystemGallery {
    fn new(cx: &mut Context<Self>) -> Self {
        Self {
            focus_handle: cx.focus_handle(),
            path_input_focus: cx.focus_handle(),
            host_select_focus: cx.focus_handle(),
            path_input: TextInputState::new("workspace/local/atc"),
            theme_name: ThemeName::Light,
            directory_mode: DirectoryMode::Code,
            split_mode: SplitMode::Split,
            workspace_sort: WorkspaceSortOrder::Alphabetical,
            agent_sort: AgentSortOrder::CreationTime,
            selected_tab: 1,
            selected_workspace: 1,
            selected_agent: 1,
            path_dropdown_open: false,
            host_dropdown_open: false,
            selected_host: 0,
            selected_radio: 0,
            highlighted_path: 0,
            banner_slot: BannerSlot::new(),
            modal_open: false,
            tool_call_expanded: true,
            last_action: SharedString::new_static("Ready — click any control to test interaction"),
        }
    }

    fn open_modal(
        &mut self,
        action: impl Into<SharedString>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.path_dropdown_open = false;
        self.host_dropdown_open = false;
        self.modal_open = true;
        window.focus(&self.focus_handle, cx);
        self.last_action = action.into();
        cx.notify();
    }

    fn open_host_dropdown(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.modal_open {
            return;
        }
        self.path_dropdown_open = false;
        self.host_dropdown_open = true;
        window.focus(&self.host_select_focus, cx);
        self.last_action = SharedString::new_static("Opened host dropdown");
        cx.notify();
    }

    fn dismiss_topmost_overlay(&mut self, window: &mut Window, cx: &mut Context<Self>) -> bool {
        if self.modal_open {
            self.modal_open = false;
            self.last_action = SharedString::new_static("Dismissed confirmation modal via Escape");
            cx.notify();
            true
        } else if self.host_dropdown_open && self.host_select_focus.is_focused(window) {
            self.host_dropdown_open = false;
            window.focus(&self.focus_handle, cx);
            self.last_action = SharedString::new_static("Dismissed host dropdown via Escape");
            cx.notify();
            true
        } else if self.path_dropdown_open && self.path_input_focus.is_focused(window) {
            self.path_dropdown_open = false;
            window.focus(&self.focus_handle, cx);
            self.last_action = SharedString::new_static("Dismissed path dropdown via Escape");
            cx.notify();
            true
        } else {
            self.host_dropdown_open = false;
            self.path_dropdown_open = false;
            false
        }
    }

    fn set_theme(&mut self, next: ThemeName, cx: &mut Context<Self>) {
        self.theme_name = next;
        let updated = cx
            .try_global::<Theme>()
            .map_or_else(|| Theme::for_name(next), |current| current.with_name(next));
        cx.set_global(updated);
        self.last_action = SharedString::from(format!("Switched theme to {}", next.as_str()));
        cx.notify();
    }

    fn push_banner(&mut self, kind: BannerKind, text: &str, cx: &mut Context<Self>) {
        let now = Instant::now();
        let id = self.banner_slot.push(kind, text, now).id;
        let delay = kind.auto_dismiss_duration();
        self.last_action = SharedString::from(format!("Triggered {kind:?} banner: {text}"));
        cx.notify();

        let weak = cx.entity().downgrade();
        cx.spawn(async move |_this, cx| {
            cx.background_executor().timer(delay).await;
            if weak
                .update(cx, |gallery, cx| {
                    if gallery.banner_slot.dismiss_if_id(id) {
                        cx.notify();
                    }
                })
                .is_err()
            {
                // Window closed before banner timer elapsed.
            }
        })
        .detach();
    }

    fn section_card(theme: &Theme, title: &str, subtitle: &str) -> gpui::Div {
        div()
            .w_full()
            .p(Space::Space4.px())
            .gap(Space::Space3.px())
            .rounded(Radius::Default.px())
            .border(Stroke::Thin.px())
            .border_color(theme.color(ColorToken::Border))
            .bg(theme.color(ColorToken::Surface))
            .flex()
            .flex_col()
            .child(
                div()
                    .flex()
                    .flex_col()
                    .gap(Space::Space1.px())
                    .child(
                        div()
                            .font_family(theme.typography().family(FontRole::Ui))
                            .text_size(TypeScale::Lg.font_size())
                            .line_height(TypeScale::Lg.line_height())
                            .font_weight(TypeWeight::Semibold.font_weight())
                            .text_color(theme.color(ColorToken::Ink))
                            .child(title.to_owned()),
                    )
                    .child(
                        div()
                            .font_family(theme.typography().family(FontRole::Ui))
                            .text_size(TypeScale::Sm.font_size())
                            .line_height(TypeScale::Sm.line_height())
                            .text_color(theme.color(ColorToken::InkMuted))
                            .child(subtitle.to_owned()),
                    ),
            )
    }

    fn render_top_bar(&self, theme: &Theme, cx: &mut Context<Self>) -> impl IntoElement {
        let mut theme_buttons = div()
            .flex()
            .flex_row()
            .items_center()
            .gap(Space::Space1.px());

        for preset in Theme::ALL {
            let is_active = self.theme_name == preset;
            let label = match preset {
                ThemeName::Light => "Light",
                ThemeName::Dimmed => "Dimmed",
                ThemeName::Dark => "Dark",
            };
            let btn = Button::new(SharedString::from(format!("theme-{label}")), label)
                .tone(if is_active {
                    ButtonTone::Primary
                } else {
                    ButtonTone::Secondary
                })
                .on_click(cx.listener(move |this, _event, _window, cx| {
                    this.set_theme(preset, cx);
                }));
            theme_buttons = theme_buttons.child(btn);
        }

        div()
            .w_full()
            .px(Space::Space4.px())
            .py(Space::Space2.px())
            .border_b(Stroke::Thin.px())
            .border_color(theme.color(ColorToken::Border))
            .bg(theme.color(ColorToken::Chrome))
            .flex()
            .flex_row()
            .items_center()
            .justify_between()
            .gap(Space::Space4.px())
            .child(
                div()
                    .flex()
                    .flex_col()
                    .gap(Space::Space1.px())
                    .child(
                        div()
                            .font_family(theme.typography().family(FontRole::Ui))
                            .text_size(TypeScale::Lg.font_size())
                            .line_height(TypeScale::Lg.line_height())
                            .font_weight(TypeWeight::Semibold.font_weight())
                            .text_color(theme.color(ColorToken::Ink))
                            .child(format!(
                                "ATC Design System Gallery — {} ({})",
                                self.theme_name.as_str(),
                                theme.ghostty_name()
                            )),
                    )
                    .child(
                        div()
                            .font_family(theme.typography().family(FontRole::Mono))
                            .text_size(TypeScale::Sm.font_size())
                            .line_height(TypeScale::Sm.line_height())
                            .text_color(theme.color(ColorToken::InkMuted))
                            .child(self.last_action.clone()),
                    ),
            )
            .child(theme_buttons)
    }

    fn render_tokens_and_icons(&self, theme: &Theme) -> impl IntoElement {
        let mut swatches = div().flex().flex_row().flex_wrap().gap(Space::Space2.px());
        for token in ColorToken::ALL {
            let rgba = theme.color_rgba(token);
            swatches = swatches.child(
                div()
                    .w(LayoutMetric::SwatchCardW.px())
                    .p(Space::Space2.px())
                    .gap(Space::Space1.px())
                    .rounded(Radius::Default.px())
                    .border(Stroke::Thin.px())
                    .border_color(theme.color(ColorToken::Border))
                    .bg(theme.color(ColorToken::SurfaceRaised))
                    .flex()
                    .flex_col()
                    .child(
                        div()
                            .w_full()
                            .h(LayoutMetric::SwatchH.px())
                            .rounded(Radius::Default.px())
                            .border(Stroke::Thin.px())
                            .border_color(theme.color(ColorToken::Border))
                            .bg(theme.color(token)),
                    )
                    .child(
                        div()
                            .font_family(theme.typography().family(FontRole::Ui))
                            .text_size(TypeScale::Sm.font_size())
                            .font_weight(TypeWeight::Medium.font_weight())
                            .text_color(theme.color(ColorToken::Ink))
                            .child(token.name()),
                    )
                    .child(
                        div()
                            .font_family(theme.typography().family(FontRole::Mono))
                            .text_size(TypeScale::Sm.font_size())
                            .text_color(theme.color(ColorToken::InkSubtle))
                            .child(rgba.to_hex_string()),
                    ),
            );
        }

        let typography_scale = div()
            .p(Space::Space3.px())
            .gap(Space::Space2.px())
            .rounded(Radius::Default.px())
            .border(Stroke::Thin.px())
            .border_color(theme.color(ColorToken::Border))
            .bg(theme.color(ColorToken::SurfaceRaised))
            .flex()
            .flex_col()
            .children([
                (
                    TypeScale::Sm,
                    TypeWeight::Medium,
                    "typeSm (11px / 15px) — Section headers, sort buttons, badges, line numbers",
                ),
                (
                    TypeScale::Md,
                    TypeWeight::Regular,
                    "typeMd (13px / 16px) — Sidebar titles, tabs, inputs, buttons, code & chat prose",
                ),
                (
                    TypeScale::Lg,
                    TypeWeight::Semibold,
                    "typeLg (15px / 18px) — Modal dialog headings and section titles",
                ),
            ]
            .into_iter()
            .map(|(scale, weight, sample)| {
                div()
                    .font_family(theme.typography().family(FontRole::Ui))
                    .text_size(scale.font_size())
                    .line_height(scale.line_height())
                    .font_weight(weight.font_weight())
                    .text_color(theme.color(ColorToken::Ink))
                    .child(sample)
            }));

        let mut icon_grid = div().flex().flex_row().flex_wrap().gap(Space::Space2.px());
        for icon in IconName::ALL {
            let short_name = icon
                .asset_path()
                .trim_start_matches("icons/")
                .trim_end_matches(".svg");
            icon_grid = icon_grid.child(
                div()
                    .px(Space::Space2.px())
                    .py(Space::Space2.px())
                    .gap(Space::Space2.px())
                    .rounded(Radius::Default.px())
                    .border(Stroke::Thin.px())
                    .border_color(theme.color(ColorToken::Border))
                    .bg(theme.color(ColorToken::SurfaceRaised))
                    .flex()
                    .flex_row()
                    .items_center()
                    .child(render_icon(icon, theme.color(ColorToken::Ink)))
                    .child(
                        div()
                            .font_family(theme.typography().family(FontRole::Mono))
                            .text_size(TypeScale::Sm.font_size())
                            .text_color(theme.color(ColorToken::InkMuted))
                            .child(short_name),
                    ),
            );
        }

        Self::section_card(
            theme,
            "1. Tokens & Icons",
            "All 33 semantic UI color tokens, 3-size typography scale, and all 23 embedded monochrome SVG icons",
        )
        .child(swatches)
        .child(typography_scale)
        .child(icon_grid)
    }

    fn render_buttons_and_controls(
        &self,
        theme: &Theme,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let buttons_row = div()
            .flex()
            .flex_row()
            .flex_wrap()
            .items_center()
            .gap(Space::Space2.px())
            .child(
                Button::new("btn-primary", "Primary")
                    .tone(ButtonTone::Primary)
                    .on_click(cx.listener(|this, _e, _w, cx| {
                        this.last_action = SharedString::new_static("Clicked Primary button");
                        cx.notify();
                    })),
            )
            .child(
                Button::new("btn-primary-dis", "Primary Disabled")
                    .tone(ButtonTone::Primary)
                    .disabled(true),
            )
            .child(
                Button::new("btn-secondary", "Secondary")
                    .tone(ButtonTone::Secondary)
                    .on_click(cx.listener(|this, _e, _w, cx| {
                        this.last_action = SharedString::new_static("Clicked Secondary button");
                        cx.notify();
                    })),
            )
            .child(
                Button::new("btn-secondary-dis", "Secondary Disabled")
                    .tone(ButtonTone::Secondary)
                    .disabled(true),
            )
            .child(
                Button::new("btn-danger", "Danger")
                    .tone(ButtonTone::Danger)
                    .on_click(cx.listener(|this, _e, _w, cx| {
                        this.last_action = SharedString::new_static("Clicked Danger button");
                        cx.notify();
                    })),
            )
            .child(
                Button::new("btn-danger-dis", "Danger Disabled")
                    .tone(ButtonTone::Danger)
                    .disabled(true),
            );

        let chrome_controls = div()
            .p(Space::Space3.px())
            .gap(Space::Space4.px())
            .rounded(Radius::Default.px())
            .border(Stroke::Thin.px())
            .border_color(theme.color(ColorToken::Border))
            .bg(theme.color(ColorToken::Chrome))
            .flex()
            .flex_row()
            .flex_wrap()
            .items_center()
            .child(
                div()
                    .flex()
                    .flex_row()
                    .items_center()
                    .gap(Space::Space2.px())
                    .child(IconButton::plus("icon-plus").on_click(cx.listener(
                        |this, _e, _w, cx| {
                            this.last_action = SharedString::new_static("Clicked IconButton::Plus");
                            cx.notify();
                        },
                    )))
                    .child(IconButton::split("icon-split").on_click(cx.listener(
                        |this, _e, _w, cx| {
                            this.last_action =
                                SharedString::new_static("Clicked IconButton::Split");
                            cx.notify();
                        },
                    )))
                    .child(IconButton::close("icon-close").on_click(cx.listener(
                        |this, _e, _w, cx| {
                            this.last_action =
                                SharedString::new_static("Clicked IconButton::Close");
                            cx.notify();
                        },
                    ))),
            )
            .child(
                div()
                    .flex()
                    .flex_row()
                    .items_center()
                    .gap(Space::Space2.px())
                    .child(SplitToggle::new("split-toggle", self.split_mode).on_toggle(
                        cx.listener(|this, _e, _w, cx| {
                            this.split_mode = this.split_mode.toggle();
                            this.last_action = SharedString::from(format!(
                                "Tab strip mode: {}",
                                this.split_mode.label()
                            ));
                            cx.notify();
                        }),
                    ))
                    .child(
                        div()
                            .font_family(theme.typography().family(FontRole::Mono))
                            .text_size(TypeScale::Sm.font_size())
                            .text_color(theme.color(ColorToken::InkMuted))
                            .child(self.split_mode.label()),
                    ),
            )
            .child(
                SortButton::for_workspaces("sort-spaces", self.workspace_sort).on_click(
                    cx.listener(|this, _e, _w, cx| {
                        this.workspace_sort = this.workspace_sort.cycle();
                        this.last_action = SharedString::from(format!(
                            "Spaces sort: {}",
                            this.workspace_sort.label()
                        ));
                        cx.notify();
                    }),
                ),
            )
            .child(
                SortButton::for_agents("sort-agents", self.agent_sort).on_click(cx.listener(
                    |this, _e, _w, cx| {
                        this.agent_sort = this.agent_sort.cycle();
                        this.last_action =
                            SharedString::from(format!("Agents sort: {}", this.agent_sort.label()));
                        cx.notify();
                    },
                )),
            );

        let mode_togglers = div()
            .flex()
            .flex_row()
            .flex_wrap()
            .items_center()
            .gap(Space::Space4.px())
            .child(
                ModeToggler::new("mode-live", self.directory_mode)
                    .diff_count(Some(4))
                    .on_change(cx.listener(|this, mode: &DirectoryMode, _w, cx| {
                        this.directory_mode = *mode;
                        this.last_action =
                            SharedString::from(format!("Directory column mode: {mode:?}"));
                        cx.notify();
                    })),
            )
            .child(ModeToggler::new("mode-disabled", DirectoryMode::Code).diff_disabled(true));

        Self::section_card(
            theme,
            "2. Buttons & Controls",
            "UI/Button, UI/IconButton, UI/ModeToggler (live + non-Git DiffDisabled), SplitToggle, and cycling UI/SortButton",
        )
        .child(buttons_row)
        .child(chrome_controls)
        .child(mode_togglers)
    }

    fn render_badges_and_status(&self, theme: &Theme) -> impl IntoElement {
        let pills = div()
            .flex()
            .flex_row()
            .flex_wrap()
            .items_center()
            .gap(Space::Space2.px())
            .child(Pill::harness(HarnessKind::Agy))
            .child(Pill::harness(HarnessKind::Opencode))
            .child(Pill::machine("workstation"))
            .child(Pill::workspace("atc"))
            .child(CodeTag::neutral("workstation"))
            .child(CodeTag::neutral("atc"))
            .child(CodeTag::markdown("cargo test"));

        let statuses = div()
            .flex()
            .flex_row()
            .flex_wrap()
            .items_center()
            .gap(Space::Space4.px())
            .child(ActivityStatusIndicator::new(ActivityStatus::Idle).with_label(true))
            .child(ActivityStatusIndicator::new(ActivityStatus::Working).with_label(true))
            .child(ActivityStatusIndicator::new(ActivityStatus::Done).with_label(true))
            .child(ActivityStatusIndicator::new(ActivityStatus::NeedsInput).with_label(true));

        Self::section_card(
            theme,
            "3. Badges, Pills & Activity Status",
            "UI/Pill harness & scope badges, UI/CodeTag (Neutral & Markdown), and all four ActivityStatus indicators",
        )
        .child(pills)
        .child(statuses)
    }

    fn render_tabs(&self, theme: &Theme, cx: &mut Context<Self>) -> impl IntoElement {
        let tabs = [
            (TabKind::Terminal, "Terminal", false, false),
            (TabKind::Agent, "Inspect PR 5.3", false, false),
            (TabKind::File, "tokens.rs", false, false),
            (TabKind::File, "config.toml", true, false),
            (TabKind::Diff, "theme.rs (Staged)", false, true),
        ];

        let mut strip = div()
            .w_full()
            .p(Space::Space2.px())
            .gap(Space::Space1.px())
            .rounded(Radius::Default.px())
            .border(Stroke::Thin.px())
            .border_color(theme.color(ColorToken::Border))
            .bg(theme.color(ColorToken::Chrome))
            .flex()
            .flex_row()
            .flex_wrap()
            .items_center();

        for (idx, (kind, title, dirty, close_hovered)) in tabs.into_iter().enumerate() {
            strip = strip.child(
                Tab::new(SharedString::from(format!("tab-{idx}")), kind, title)
                    .selected(self.selected_tab == idx)
                    .dirty(dirty)
                    .close_hovered(close_hovered)
                    .on_select(cx.listener(move |this, _e, _w, cx| {
                        this.selected_tab = idx;
                        this.last_action = SharedString::from(format!("Selected tab: {title}"));
                        cx.notify();
                    }))
                    .on_close(cx.listener(move |this, _e, window, cx| {
                        if dirty {
                            this.open_modal(
                                format!(
                                    "Close requested on dirty tab {title} — opened confirmation modal"
                                ),
                                window,
                                cx,
                            );
                        } else {
                            this.last_action =
                                SharedString::from(format!("Close clicked on tab: {title}"));
                            cx.notify();
                        }
                    })),
            );
        }

        Self::section_card(
            theme,
            "4. Tabs",
            "UI/Tab across Terminal, Agent, File, Dirty File (click dirty dot to preview modal), and Diff (hover-close preview)",
        )
        .child(strip)
    }

    fn render_sidebar_rows(&self, theme: &Theme, cx: &mut Context<Self>) -> impl IntoElement {
        let workspaces = [
            (
                "workstation",
                "atc",
                Some("main"),
                Some(2),
                Some(0),
                ActivityStatus::Idle,
                false,
            ),
            (
                "host-alpha",
                "kernel-lab",
                Some("feat/acp"),
                Some(5),
                Some(1),
                ActivityStatus::Working,
                false,
            ),
            (
                "workstation",
                "dotfiles",
                Some("main"),
                Some(0),
                Some(0),
                ActivityStatus::Done,
                false,
            ),
            (
                "host-alpha",
                "infra",
                Some("release"),
                Some(0),
                Some(3),
                ActivityStatus::NeedsInput,
                false,
            ),
            (
                "workstation",
                "notes",
                None,
                None,
                None,
                ActivityStatus::Idle,
                false,
            ),
            (
                "host-beta",
                "offline",
                None,
                None,
                None,
                ActivityStatus::Idle,
                true,
            ),
        ];

        let mut ws_col = div()
            .p(Space::Space2.px())
            .gap(Space::Space1.px())
            .rounded(Radius::Default.px())
            .border(Stroke::Thin.px())
            .border_color(theme.color(ColorToken::Border))
            .bg(theme.color(ColorToken::Chrome))
            .flex()
            .flex_col();

        for (idx, (host, title, branch, ahead, behind, status, offline)) in
            workspaces.into_iter().enumerate()
        {
            let state = if offline {
                WorkspaceRowState::Offline
            } else if self.selected_workspace == idx {
                WorkspaceRowState::Selected
            } else {
                WorkspaceRowState::Default
            };
            let mut row =
                WorkspaceRow::new(SharedString::from(format!("ws-row-{idx}")), host, title)
                    .status(status)
                    .state(state)
                    .ahead_behind(ahead, behind)
                    .on_click(cx.listener(move |this, _e, _w, cx| {
                        this.selected_workspace = idx;
                        this.last_action =
                            SharedString::from(format!("Selected workspace [{host}] {title}"));
                        cx.notify();
                    }))
                    .on_secondary_click(cx.listener(
                        move |this, event: &MouseDownEvent, _w, cx| {
                            let pos = event.position;
                            this.last_action = SharedString::from(format!(
                                "Right-clicked workspace [{host}] {title} at ({:.0}, {:.0})",
                                f32::from(pos.x),
                                f32::from(pos.y),
                            ));
                            cx.notify();
                        },
                    ));
            if let Some(branch) = branch {
                row = row.branch(branch);
            }
            ws_col = ws_col.child(row);
        }

        let agents = [
            ("atc", "New agent", HarnessKind::Agy, ActivityStatus::Idle),
            (
                "kernel-lab",
                "Audit PTY teardown",
                HarnessKind::Agy,
                ActivityStatus::Working,
            ),
            (
                "dotfiles",
                "Update Ghostty theme",
                HarnessKind::Opencode,
                ActivityStatus::Done,
            ),
            (
                "infra",
                "Verify Tailscale ACLs",
                HarnessKind::Opencode,
                ActivityStatus::NeedsInput,
            ),
        ];

        let mut agent_col = div()
            .p(Space::Space2.px())
            .gap(Space::Space1.px())
            .rounded(Radius::Default.px())
            .border(Stroke::Thin.px())
            .border_color(theme.color(ColorToken::Border))
            .bg(theme.color(ColorToken::Chrome))
            .flex()
            .flex_col();

        for (idx, (ws, title, harness, status)) in agents.into_iter().enumerate() {
            agent_col = agent_col.child(
                AgentRow::new(
                    SharedString::from(format!("agent-row-{idx}")),
                    ws,
                    title,
                    harness,
                )
                .status(status)
                .selected(self.selected_agent == idx)
                .on_click(cx.listener(move |this, _e, _w, cx| {
                    this.selected_agent = idx;
                    this.last_action = SharedString::from(format!("Focused agent [{ws}] {title}"));
                    cx.notify();
                })),
            );
        }

        Self::section_card(
            theme,
            "5. Sidebar List Rows",
            "Flat multi-machine UI/WorkspaceRow (Git, 34px single-line non-Git, offline; click + right-click) and UI/AgentRow",
        )
        .child(
            div()
                .flex()
                .flex_row()
                .flex_wrap()
                .items_start()
                .gap(Space::Space4.px())
                .child(ws_col)
                .child(agent_col),
        )
    }

    fn render_inputs_and_menus(
        &self,
        window: &Window,
        theme: &Theme,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let host_dropdown_open = !self.modal_open
            && self.host_dropdown_open
            && self.host_select_focus.is_focused(window);
        let input_focused =
            !self.modal_open && !host_dropdown_open && self.path_input_focus.is_focused(window);
        let show_path_dropdown = input_focused && self.path_dropdown_open;

        let mut interactive_input =
            InputField::new("input-interactive", self.path_input.text().to_owned())
                .icon(IconName::Folder)
                .prefix("~/")
                .placeholder("type workspace subpath…")
                .state(if show_path_dropdown {
                    InputFieldState::DropdownOpen
                } else if input_focused {
                    InputFieldState::Focused
                } else {
                    InputFieldState::Default
                })
                .cursor_byte(self.path_input.cursor_byte())
                .focus_handle(&self.path_input_focus)
                .on_click(cx.listener(|this, _e, window, cx| {
                    if this.modal_open {
                        return;
                    }
                    if this.host_dropdown_open {
                        this.host_dropdown_open = false;
                    }
                    this.path_dropdown_open = true;
                    window.focus(&this.path_input_focus, cx);
                    this.last_action = SharedString::new_static(
                        "Focused interactive ~/ input — type, select a path, or press Escape",
                    );
                    cx.notify();
                }))
                .on_key_down(cx.listener(|this, event: &KeyDownEvent, window, cx| {
                    if event.keystroke.key == "escape" {
                        if this.dismiss_topmost_overlay(window, cx) {
                            cx.stop_propagation();
                            return;
                        }
                        window.focus(&this.focus_handle, cx);
                        this.last_action =
                            SharedString::new_static("Blurred interactive ~/ input via Escape");
                        cx.stop_propagation();
                        cx.notify();
                        return;
                    }
                    if this.modal_open {
                        cx.stop_propagation();
                        return;
                    }
                    let has_platform_or_ctrl =
                        event.keystroke.modifiers.platform || event.keystroke.modifiers.control;
                    if has_platform_or_ctrl && event.keystroke.key.eq_ignore_ascii_case("v") {
                        if let Some(pasted) = cx.read_from_clipboard().and_then(|item| item.text())
                        {
                            this.path_input.insert_str(&pasted);
                            this.path_dropdown_open = true;
                            this.last_action = SharedString::from(format!(
                                "Input value: ~/{}",
                                this.path_input.text()
                            ));
                            cx.stop_propagation();
                            cx.notify();
                        }
                        return;
                    }
                    if this.path_input.apply_keystroke(
                        &event.keystroke.key,
                        event.keystroke.key_char.as_deref(),
                        has_platform_or_ctrl,
                    ) {
                        this.path_dropdown_open = true;
                        this.last_action = SharedString::from(format!(
                            "Input value: ~/{}",
                            this.path_input.text()
                        ));
                        cx.stop_propagation();
                        cx.notify();
                    }
                }));

        if show_path_dropdown {
            interactive_input = interactive_input.dropdown(
                DropdownMenu::joined()
                    .on_dismiss(cx.listener(|this, _e, _w, cx| {
                        if this.path_dropdown_open {
                            this.path_dropdown_open = false;
                            cx.notify();
                        }
                    }))
                    .child(
                        PathSuggestionRow::new("path-opened", "~/workspace/local/atc")
                            .kind(PathSuggestionKind::AlreadyOpened),
                    )
                    .child(
                        PathSuggestionRow::new("path-normal", "~/workspace/local/atc-cli")
                            .kind(PathSuggestionKind::Normal)
                            .highlighted(self.highlighted_path == 0)
                            .on_select(cx.listener(|this, _e, window, cx| {
                                this.highlighted_path = 0;
                                this.path_input = TextInputState::new("workspace/local/atc-cli");
                                this.path_dropdown_open = false;
                                window.focus(&this.focus_handle, cx);
                                this.last_action =
                                    SharedString::new_static("Selected ~/workspace/local/atc-cli");
                                cx.notify();
                            })),
                    )
                    .child(
                        PathSuggestionRow::new("path-new", "~/workspace/local/atc-next")
                            .kind(PathSuggestionKind::NewFolder)
                            .highlighted(self.highlighted_path == 1)
                            .on_select(cx.listener(|this, _e, window, cx| {
                                this.highlighted_path = 1;
                                this.path_input = TextInputState::new("workspace/local/atc-next");
                                this.path_dropdown_open = false;
                                window.focus(&this.focus_handle, cx);
                                this.last_action = SharedString::new_static(
                                    "Selected ~/workspace/local/atc-next (new folder)",
                                );
                                cx.notify();
                            })),
                    ),
            );
        }

        let inputs_col = div()
            .flex()
            .flex_col()
            .gap(Space::Space2.px())
            .child(interactive_input)
            .child(
                InputField::new("input-default", "workspace/local/atc")
                    .icon(IconName::Folder)
                    .prefix("~/")
                    .state(InputFieldState::Default),
            )
            .child(
                InputField::new("input-focused", "workspace/local/atc")
                    .icon(IconName::Folder)
                    .prefix("~/")
                    .state(InputFieldState::Focused),
            )
            .child(
                InputField::new("input-error", "../outside-home")
                    .icon(IconName::Folder)
                    .prefix("~/")
                    .state(InputFieldState::Error),
            );

        let selected_host_label = SAMPLE_HOSTS
            .get(self.selected_host)
            .map_or("workstation", |(name, ..)| *name);
        let mut host_picker = SelectTrigger::new("host-select", selected_host_label)
            .state(if host_dropdown_open {
                SelectTriggerState::Open
            } else {
                SelectTriggerState::Closed
            })
            .focus_handle(&self.host_select_focus)
            .on_click(cx.listener(|this, _e, window, cx| {
                this.open_host_dropdown(window, cx);
            }));

        if host_dropdown_open {
            let mut menu = DropdownMenu::joined().on_dismiss(cx.listener(|this, _e, _w, cx| {
                if this.host_dropdown_open {
                    this.host_dropdown_open = false;
                    cx.notify();
                }
            }));
            for (idx, (name, endpoint, online)) in SAMPLE_HOSTS.into_iter().enumerate() {
                let state = if !online {
                    HostOptionState::Offline
                } else if self.selected_host == idx {
                    HostOptionState::Selected
                } else {
                    HostOptionState::Default
                };
                let mut row = HostOptionRow::new(
                    SharedString::from(format!("host-opt-{idx}")),
                    name,
                    endpoint,
                )
                .state(state);
                if online {
                    row = row.on_select(cx.listener(move |this, _e, window, cx| {
                        this.selected_host = idx;
                        this.host_dropdown_open = false;
                        window.focus(&this.focus_handle, cx);
                        this.last_action = SharedString::from(format!("Selected host: {name}"));
                        cx.notify();
                    }));
                }
                menu = menu.child(row);
            }
            host_picker = host_picker.dropdown(menu);
        }

        let radio_cards = div()
            .flex()
            .flex_col()
            .gap(Space::Space2.px())
            .child(
                RadioCard::new("radio-terminal", "Terminal")
                    .icon(IconName::Terminal)
                    .selected(self.selected_radio == 0)
                    .on_click(cx.listener(|this, _e, _w, cx| {
                        this.selected_radio = 0;
                        this.last_action = SharedString::new_static("Selected RadioCard: Terminal");
                        cx.notify();
                    })),
            )
            .child(
                RadioCard::new("radio-agent-agy", "Antigravity")
                    .icon(IconName::Agent)
                    .detail("ACP ready")
                    .selected(self.selected_radio == 1)
                    .on_click(cx.listener(|this, _e, _w, cx| {
                        this.selected_radio = 1;
                        this.last_action =
                            SharedString::new_static("Selected RadioCard: Antigravity");
                        cx.notify();
                    })),
            )
            .child(
                RadioCard::new("radio-agent-opencode", "OpenCode")
                    .icon(IconName::Agent)
                    .detail("Not configured")
                    .disabled(true),
            );

        let context_menus = div()
            .flex()
            .flex_row()
            .flex_wrap()
            .gap(Space::Space4.px())
            .child(WorkspaceContextMenu::new(
                "ctx-disabled",
                WorkspaceCloseState::from_open_tabs(2),
            ))
            .child(
                WorkspaceContextMenu::new("ctx-enabled", WorkspaceCloseState::from_open_tabs(0))
                    .on_close_workspace(cx.listener(|this, _e, _w, cx| {
                        this.push_banner(BannerKind::Info, "Workspace closed (demo)", cx);
                    })),
            );

        let right_col = div()
            .flex()
            .flex_col()
            .gap(Space::Space4.px())
            .child(host_picker)
            .child(radio_cards);

        Self::section_card(
            theme,
            "6. Inputs, Dropdowns & Context Menus",
            "UI/InputField with non-deletable ~/ prefix, interactive UI/SelectTrigger + UI/HostOptionRow, UI/PathSuggestionRow, UI/RadioCard, and UI/WorkspaceContextMenu",
        )
        .child(
            div()
                .flex()
                .flex_row()
                .flex_wrap()
                .items_start()
                .gap(Space::Space4.px())
                .child(inputs_col)
                .child(right_col),
        )
        .child(context_menus)
    }

    fn render_banners_and_modal(&self, theme: &Theme, cx: &mut Context<Self>) -> impl IntoElement {
        let static_previews = div()
            .flex()
            .flex_row()
            .flex_wrap()
            .items_center()
            .gap(Space::Space3.px())
            .child(Banner::new(
                "static-info-banner",
                BannerKind::Info,
                "Copied to clipboard",
            ))
            .child(Banner::new(
                "static-error-banner",
                BannerKind::Error,
                "Save conflict: file modified on disk",
            ));

        let triggers = div()
            .flex()
            .flex_row()
            .flex_wrap()
            .items_center()
            .gap(Space::Space2.px())
            .child(
                Button::new("trigger-info", "Trigger Info Banner (2.5s)")
                    .tone(ButtonTone::Secondary)
                    .on_click(cx.listener(|this, _e, _w, cx| {
                        this.push_banner(
                            BannerKind::Info,
                            "Copied to clipboard — click to dismiss",
                            cx,
                        );
                    })),
            )
            .child(
                Button::new("trigger-error", "Trigger Error Banner (6.0s)")
                    .tone(ButtonTone::Danger)
                    .on_click(cx.listener(|this, _e, _w, cx| {
                        this.push_banner(
                            BannerKind::Error,
                            "Connection refused by host-beta — click to dismiss",
                            cx,
                        );
                    })),
            )
            .child(
                Button::new("open-modal", "Open Confirmation Modal")
                    .tone(ButtonTone::Primary)
                    .on_click(cx.listener(|this, _e, window, cx| {
                        this.open_modal("Opened ConfirmationModal overlay", window, cx);
                    })),
            );

        Self::section_card(
            theme,
            "7. Passive Banners & Confirmation Modal",
            "Static UI/Banner previews plus live single-slot replacement triggers (2.5s Info / 6.0s Error) and floating ConfirmationModal scrim",
        )
        .child(static_previews)
        .child(triggers)
    }

    fn render_agent_components(&self, theme: &Theme, cx: &mut Context<Self>) -> impl IntoElement {
        let empty_draft = MultiLineTextState::default();
        let ready_draft = MultiLineTextState::new(
            "Inspect `crates/atc/src/agent/markdown.rs`\nand verify GFM table alignment.",
        );

        let tool_rows = div()
            .w_full()
            .flex()
            .flex_col()
            .gap(Space::Space2.px())
            .child(
                ToolCallRow::new(
                    "gallery-tool-read",
                    "Read crates/atc/src/agent/markdown.rs",
                    ToolCallStatus::Completed,
                )
                .detail(Some(
                    "pub fn parse_markdown(input: &str) -> MarkdownDocument {\n    ...\n}\n",
                ))
                .expanded(self.tool_call_expanded)
                .on_toggle(cx.listener(|this, _e, _w, cx| {
                    this.tool_call_expanded = !this.tool_call_expanded;
                    this.last_action = SharedString::new_static("Toggled ToolCallRow expansion");
                    cx.notify();
                })),
            )
            .child(ToolCallRow::new(
                "gallery-tool-running",
                "Run cargo test -p atc",
                ToolCallStatus::InProgress,
            ))
            .child(ToolCallRow::new(
                "gallery-tool-failed",
                "Edit crates/atc/src/missing.rs",
                ToolCallStatus::Failed,
            ));

        let composers = div()
            .w_full()
            .flex()
            .flex_col()
            .gap(Space::Space3.px())
            .child(ChatComposer::new(
                "gallery-composer-idle-empty",
                HarnessKind::Agy,
                ActivityStatus::Idle,
                &empty_draft,
            ))
            .child(
                ChatComposer::new(
                    "gallery-composer-idle-ready",
                    HarnessKind::Opencode,
                    ActivityStatus::Done,
                    &ready_draft,
                )
                .focused(true)
                .on_send(cx.listener(|this, _e, _w, cx| {
                    this.push_banner(BannerKind::Info, "Send clicked in gallery preview", cx);
                })),
            )
            .child(
                ChatComposer::new(
                    "gallery-composer-working",
                    HarnessKind::Agy,
                    ActivityStatus::Working,
                    &empty_draft,
                )
                .on_cancel(cx.listener(|this, _e, _w, cx| {
                    this.push_banner(BannerKind::Info, "Stop clicked in gallery preview", cx);
                })),
            );

        Self::section_card(
            theme,
            "8. Agent Timeline Primitives (ToolCallRow & ChatComposer)",
            "UI/ToolCallRow (Completed, InProgress, Failed + expandable numbered output) and UI/ChatComposer (IdleEmpty, IdleReady, Working)",
        )
        .child(tool_rows)
        .child(composers)
    }
}

impl Render for DesignSystemGallery {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let theme = cx.try_global::<Theme>().cloned().unwrap_or_default();

        let body = div()
            .id("gallery-scroll")
            .flex_1()
            .w_full()
            .overflow_y_scroll()
            .p(Space::Space6.px())
            .flex()
            .flex_col()
            .items_center()
            .child(
                div()
                    .w_full()
                    .max_w(LayoutMetric::GalleryMaxContentW.px())
                    .gap(Space::Space6.px())
                    .flex()
                    .flex_col()
                    .child(self.render_tokens_and_icons(&theme))
                    .child(self.render_buttons_and_controls(&theme, cx))
                    .child(self.render_badges_and_status(&theme))
                    .child(self.render_tabs(&theme, cx))
                    .child(self.render_sidebar_rows(&theme, cx))
                    .child(self.render_inputs_and_menus(window, &theme, cx))
                    .child(self.render_banners_and_modal(&theme, cx))
                    .child(self.render_agent_components(&theme, cx)),
            );

        let mut root = div()
            .relative()
            .size_full()
            .track_focus(&self.focus_handle)
            .on_key_down(cx.listener(|this, event: &KeyDownEvent, window, cx| {
                if event.keystroke.key == "escape" && this.dismiss_topmost_overlay(window, cx) {
                    cx.stop_propagation();
                }
            }))
            .bg(theme.color(ColorToken::Canvas))
            .text_color(theme.color(ColorToken::Ink))
            .flex()
            .flex_col()
            .child(self.render_top_bar(&theme, cx))
            .child(body);

        if let Some(active_banner) = self.banner_slot.active() {
            let banner = Banner::from_message("live-banner", active_banner).on_dismiss(
                cx.listener(|this, _e, _w, cx| {
                    this.banner_slot.dismiss();
                    this.last_action = SharedString::new_static("Dismissed active banner");
                    cx.notify();
                }),
            );
            root = root.child(
                div()
                    .absolute()
                    .bottom(Space::Space4.px())
                    .left(Space::Zero.px())
                    .right(Space::Zero.px())
                    .flex()
                    .justify_center()
                    .child(banner),
            );
        }

        if self.modal_open {
            root = root.child(
                ConfirmationModal::new(
                    "discard-modal",
                    "Discard unsaved changes?",
                    "config.toml has unsaved edits in this window. Closing this tab will discard your local modifications.",
                    "Discard changes",
                )
                .tone(ModalTone::Danger)
                .on_cancel(cx.listener(|this, _e, _w, cx| {
                    this.modal_open = false;
                    this.last_action = SharedString::new_static("Cancelled confirmation modal");
                    cx.notify();
                }))
                .on_confirm(cx.listener(|this, _e, _w, cx| {
                    this.modal_open = false;
                    this.push_banner(BannerKind::Info, "Discarded unsaved edits (demo)", cx);
                })),
            );
        }

        root
    }
}

fn main() {
    gpui_platform::application()
        .with_assets(AtcAssetSource)
        .run(|cx: &mut App| {
            cx.set_global(Theme::for_name(ThemeName::Light));

            let bounds = Bounds::centered(
                None,
                size(
                    LayoutMetric::GalleryWindowW.px(),
                    LayoutMetric::GalleryWindowH.px(),
                ),
                cx,
            );
            let options = WindowOptions {
                window_bounds: Some(WindowBounds::Windowed(bounds)),
                titlebar: Some(TitlebarOptions {
                    title: Some(SharedString::new_static("ATC Design System Gallery")),
                    ..TitlebarOptions::default()
                }),
                ..WindowOptions::default()
            };

            cx.activate(true);
            let open_task = cx.open_window(options, |window, cx| {
                let entity = cx.new(DesignSystemGallery::new);
                let focus_handle = entity.read(cx).focus_handle.clone();
                window.focus(&focus_handle, cx);
                entity
            });
            cx.spawn(async move |cx| {
                if open_task.await.is_err() {
                    cx.update(|cx| cx.quit());
                }
            })
            .detach();
        });
}
