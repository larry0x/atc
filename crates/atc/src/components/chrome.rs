//! Window-chrome primitives implementing `UI/SidebarTopBar` and `UI/TabStripOverflowFade`
//! from `design/atc.fig`.

use {
    crate::components::{
        ClickHandler, active_theme,
        button::{SplitMode, SplitToggle},
        theme::ColorToken,
        tokens::{LayoutMetric, Radius, Space, Stroke},
    },
    gpui::{
        App, ClickEvent, ElementId, InteractiveElement, IntoElement, MouseButton, MouseDownEvent,
        ParentElement, RenderOnce, SharedString, StatefulInteractiveElement, Styled, Window,
        WindowControlArea, div,
    },
};

/// Handles `MouseButton::Left` mouse-down events on empty titlebar drag areas uniformly across
/// macOS (where `app_owns_titlebar_drag` is enabled) and Linux (`WindowDecorations::Client`).
///
/// Double-clicking triggers the platform titlebar action (`titlebar_double_click` on macOS,
/// `zoom_window` on Linux), while a single press initiates a native window drag.
pub fn handle_titlebar_mouse_down(event: &MouseDownEvent, window: &mut Window) {
    if event.click_count >= 2 {
        if cfg!(target_os = "macos") {
            window.titlebar_double_click();
        } else {
            window.zoom_window();
        }
    } else {
        window.start_window_move();
    }
}

/// Number of `4px` horizontal alpha-ramp slices composing `UI/TabStripOverflowFade` (`64px`).
pub const TAB_STRIP_FADE_SLICE_COUNT: usize = 16;

/// Platform window-control strategy inside [`SidebarTopBar`].
///
/// Both variants compile unconditionally on all target platforms so macOS and Linux chrome code
/// paths stay free of `#[cfg]` drift under `-D warnings`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SidebarWindowControls {
    /// macOS default: reserves [`LayoutMetric::TrafficLightReservedW`] (`68px`) on the left for
    /// native AppKit traffic lights positioned via `TitlebarOptions::traffic_light_position`.
    NativeTrafficLightInset,
    /// Linux `WindowDecorations::Client` default: renders the three `12px` top-left traffic-light
    /// buttons (`TrafficRed` close, `TrafficYellow` minimize, `TrafficGreen` zoom) directly inside
    /// `SidebarTopBar`.
    ClientTrafficLights,
}

impl SidebarWindowControls {
    /// Selects the default window-control strategy for the current target operating system.
    pub const fn platform_default() -> Self {
        if cfg!(target_os = "macos") {
            Self::NativeTrafficLightInset
        } else {
            Self::ClientTrafficLights
        }
    }
}

/// Pure resolved layout properties for [`SidebarTopBar`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SidebarTopBarLayout {
    pub bg: ColorToken,
    pub border: ColorToken,
    pub height: LayoutMetric,
    pub renders_client_traffic_lights: bool,
    pub reserves_native_inset: bool,
    pub shows_split_toggle: bool,
    pub handles_titlebar_mouse_down: bool,
}

/// Pure layout resolver for `UI/SidebarTopBar` matching `design/atc.fig`.
pub const fn resolve_sidebar_top_bar_layout(
    window_controls: SidebarWindowControls,
    split_toggle_visible: bool,
) -> SidebarTopBarLayout {
    let client = matches!(window_controls, SidebarWindowControls::ClientTrafficLights);
    SidebarTopBarLayout {
        bg: ColorToken::Chrome,
        border: ColorToken::Border,
        height: LayoutMetric::HeaderH,
        renders_client_traffic_lights: client,
        reserves_native_inset: !client,
        shows_split_toggle: split_toggle_visible,
        handles_titlebar_mouse_down: true,
    }
}

/// Top-left `220×36px` sidebar chrome bar implementing `UI/SidebarTopBar`.
///
/// Hosts either the reserved inset for macOS native AppKit traffic lights or client-drawn Linux
/// traffic-light buttons on the left, and the right-aligned [`SplitToggle`] strictly when at least
/// one workspace is open (`split_toggle_visible == true`).
#[derive(IntoElement)]
pub struct SidebarTopBar {
    id_prefix: SharedString,
    split_mode: SplitMode,
    split_toggle_visible: bool,
    window_controls: SidebarWindowControls,
    on_toggle_split: Option<ClickHandler>,
}

impl SidebarTopBar {
    /// Creates a [`SidebarTopBar`] using [`SidebarWindowControls::platform_default`].
    pub fn new(id_prefix: impl Into<SharedString>, split_mode: SplitMode) -> Self {
        Self {
            id_prefix: id_prefix.into(),
            split_mode,
            split_toggle_visible: true,
            window_controls: SidebarWindowControls::platform_default(),
            on_toggle_split: None,
        }
    }

    /// Controls whether the right-aligned [`SplitToggle`] is rendered (`false` when `0` workspaces
    /// are open, matching `UI/SidebarTopBar` `SplitMode=Hidden` in `design/atc.fig`).
    pub const fn split_toggle_visible(mut self, visible: bool) -> Self {
        self.split_toggle_visible = visible;
        self
    }

    /// Overrides the [`SidebarWindowControls`] strategy (primarily for cross-platform previews).
    pub const fn window_controls(mut self, controls: SidebarWindowControls) -> Self {
        self.window_controls = controls;
        self
    }

    /// Registers a click handler invoked when [`SplitToggle`] is clicked.
    pub fn on_toggle_split(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_toggle_split = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for SidebarTopBar {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = active_theme(cx);
        let layout =
            resolve_sidebar_top_bar_layout(self.window_controls, self.split_toggle_visible);

        let left_controls = if layout.renders_client_traffic_lights {
            let close_id =
                ElementId::Name(SharedString::from(format!("{}-win-close", self.id_prefix)));
            let min_id = ElementId::Name(SharedString::from(format!("{}-win-min", self.id_prefix)));
            let max_id = ElementId::Name(SharedString::from(format!("{}-win-max", self.id_prefix)));

            div()
                .pl(Space::Space3.px())
                .flex()
                .flex_row()
                .items_center()
                .gap(Space::Space2.px())
                .child(
                    div()
                        .id(close_id)
                        .size(LayoutMetric::TrafficDotSize.px())
                        .rounded(Radius::Full.px())
                        .bg(theme.color(ColorToken::TrafficRed))
                        .window_control_area(WindowControlArea::Close)
                        .cursor_pointer()
                        .hover(|s| s.opacity(0.85))
                        .on_mouse_down(MouseButton::Left, |_event, _window, cx| {
                            cx.stop_propagation();
                        })
                        .on_click(|_event, window, _cx| {
                            window.remove_window();
                        }),
                )
                .child(
                    div()
                        .id(min_id)
                        .size(LayoutMetric::TrafficDotSize.px())
                        .rounded(Radius::Full.px())
                        .bg(theme.color(ColorToken::TrafficYellow))
                        .window_control_area(WindowControlArea::Min)
                        .cursor_pointer()
                        .hover(|s| s.opacity(0.85))
                        .on_mouse_down(MouseButton::Left, |_event, _window, cx| {
                            cx.stop_propagation();
                        })
                        .on_click(|_event, window, _cx| {
                            window.minimize_window();
                        }),
                )
                .child(
                    div()
                        .id(max_id)
                        .size(LayoutMetric::TrafficDotSize.px())
                        .rounded(Radius::Full.px())
                        .bg(theme.color(ColorToken::TrafficGreen))
                        .window_control_area(WindowControlArea::Max)
                        .cursor_pointer()
                        .hover(|s| s.opacity(0.85))
                        .on_mouse_down(MouseButton::Left, |_event, _window, cx| {
                            cx.stop_propagation();
                        })
                        .on_click(|_event, window, _cx| {
                            window.zoom_window();
                        }),
                )
        } else {
            div()
                .w(LayoutMetric::TrafficLightReservedW.px())
                .h_full()
                .flex_shrink_0()
        };

        let mut bar = div()
            .id(SharedString::from(format!("{}-bar", self.id_prefix)))
            .w_full()
            .h(layout.height.px())
            .flex_shrink_0()
            .pr(Space::Space2.px())
            .bg(theme.color(layout.bg))
            .border_b(Stroke::Thin.px())
            .border_color(theme.color(layout.border))
            .window_control_area(WindowControlArea::Drag)
            .flex()
            .flex_row()
            .items_center()
            .justify_between()
            .child(left_controls);

        if layout.handles_titlebar_mouse_down {
            bar = bar.on_mouse_down(MouseButton::Left, |event, window, _cx| {
                handle_titlebar_mouse_down(event, window);
            });
        }

        if layout.shows_split_toggle {
            let toggle_id = SharedString::from(format!("{}-split-toggle", self.id_prefix));
            let mut toggle = SplitToggle::new(toggle_id, self.split_mode);
            if let Some(handler) = self.on_toggle_split {
                toggle = toggle.on_toggle(move |event, window, cx| {
                    handler(event, window, cx);
                });
            }
            bar = bar.child(
                div()
                    .on_mouse_down(MouseButton::Left, |_event, _window, cx| {
                        cx.stop_propagation();
                    })
                    .child(toggle),
            );
        }

        bar
    }
}

/// Computes the `16` monotonically increasing opacity steps (`0.0..=1.0`) for
/// [`TabStripOverflowFade`], fading cleanly from transparent on the left into solid
/// [`ColorToken::Chrome`] on the right.
pub fn tab_strip_fade_alphas() -> [f32; TAB_STRIP_FADE_SLICE_COUNT] {
    let mut alphas = [0.0; TAB_STRIP_FADE_SLICE_COUNT];
    let denom = (TAB_STRIP_FADE_SLICE_COUNT - 1) as f32;
    for (idx, slot) in alphas.iter_mut().enumerate() {
        *slot = (idx as f32) / denom;
    }
    alphas
}

/// Non-interactive `64px` right-edge fade overlay implementing `UI/TabStripOverflowFade` in
/// `design/atc.fig`.
///
/// Renders `16` pointer-transparent `4px` vertical slices fading from transparent to solid
/// [`ColorToken::Chrome`]. Because none of the slice divs register hitboxes or occlude mouse
/// input, clicks pass straight through to underlying tabs.
#[derive(IntoElement)]
pub struct TabStripOverflowFade;

impl TabStripOverflowFade {
    /// Creates a new [`TabStripOverflowFade`] overlay.
    pub const fn new() -> Self {
        Self
    }
}

impl Default for TabStripOverflowFade {
    fn default() -> Self {
        Self::new()
    }
}

impl RenderOnce for TabStripOverflowFade {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = active_theme(cx);
        let chrome = theme.color(ColorToken::Chrome);

        let mut overlay = div()
            .absolute()
            .top_0()
            .bottom_0()
            .right_0()
            .w(LayoutMetric::TabStripFadeW.px())
            .flex()
            .flex_row();

        for alpha in tab_strip_fade_alphas() {
            overlay = overlay.child(
                div()
                    .w(LayoutMetric::TabStripFadeSliceW.px())
                    .h_full()
                    .flex_shrink_0()
                    .bg(chrome.alpha(alpha)),
            );
        }

        overlay
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sidebar_window_controls_platform_default_matches_target_os() {
        let expected = if cfg!(target_os = "macos") {
            SidebarWindowControls::NativeTrafficLightInset
        } else {
            SidebarWindowControls::ClientTrafficLights
        };
        assert_eq!(SidebarWindowControls::platform_default(), expected);
    }

    #[test]
    fn sidebar_top_bar_layout_resolves_controls_and_split_visibility() {
        let mac_visible =
            resolve_sidebar_top_bar_layout(SidebarWindowControls::NativeTrafficLightInset, true);
        assert_eq!(mac_visible.bg, ColorToken::Chrome);
        assert_eq!(mac_visible.border, ColorToken::Border);
        assert_eq!(mac_visible.height, LayoutMetric::HeaderH);
        assert!(!mac_visible.renders_client_traffic_lights);
        assert!(mac_visible.reserves_native_inset);
        assert!(mac_visible.shows_split_toggle);
        assert!(mac_visible.handles_titlebar_mouse_down);

        let mac_hidden =
            resolve_sidebar_top_bar_layout(SidebarWindowControls::NativeTrafficLightInset, false);
        assert!(!mac_hidden.shows_split_toggle);
        assert!(mac_hidden.handles_titlebar_mouse_down);

        let linux_visible =
            resolve_sidebar_top_bar_layout(SidebarWindowControls::ClientTrafficLights, true);
        assert!(linux_visible.renders_client_traffic_lights);
        assert!(!linux_visible.reserves_native_inset);
        assert!(linux_visible.shows_split_toggle);
        assert!(linux_visible.handles_titlebar_mouse_down);

        let linux_hidden =
            resolve_sidebar_top_bar_layout(SidebarWindowControls::ClientTrafficLights, false);
        assert!(linux_hidden.renders_client_traffic_lights);
        assert!(!linux_hidden.shows_split_toggle);
        assert!(linux_hidden.handles_titlebar_mouse_down);
    }

    #[test]
    fn tab_strip_overflow_fade_geometry_and_alpha_ramp_match_design_fig() {
        assert_eq!(TAB_STRIP_FADE_SLICE_COUNT, 16);
        assert_eq!(
            u16::try_from(TAB_STRIP_FADE_SLICE_COUNT).expect("16 fits in u16")
                * LayoutMetric::TabStripFadeSliceW.pixels_u16(),
            LayoutMetric::TabStripFadeW.pixels_u16()
        );

        let alphas = tab_strip_fade_alphas();
        assert_eq!(alphas.len(), 16);
        assert_eq!(alphas[0], 0.0);
        assert_eq!(alphas[15], 1.0);
        for pair in alphas.windows(2) {
            assert!(pair[0] >= 0.0 && pair[0] <= 1.0);
            assert!(pair[1] >= 0.0 && pair[1] <= 1.0);
            assert!(
                pair[0] < pair[1],
                "fade opacity ramp must be strictly increasing"
            );
        }
    }
}
