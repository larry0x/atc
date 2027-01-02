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
        AnyElement, App, ClickEvent, CursorStyle, Decorations, ElementId, InteractiveElement,
        IntoElement, MouseButton, MouseDownEvent, ParentElement, RenderOnce, ResizeEdge,
        SharedString, StatefulInteractiveElement, Styled, Window, WindowControlArea, div,
    },
};

/// All eight client-side window resize handles (four straight edges followed by four corners).
pub const ALL_RESIZE_EDGES: [ResizeEdge; 8] = [
    ResizeEdge::Top,
    ResizeEdge::Right,
    ResizeEdge::Bottom,
    ResizeEdge::Left,
    ResizeEdge::TopLeft,
    ResizeEdge::TopRight,
    ResizeEdge::BottomRight,
    ResizeEdge::BottomLeft,
];

/// Maps a [`ResizeEdge`] to the corresponding directional GPUI [`CursorStyle`].
pub const fn cursor_style_for_resize_edge(edge: ResizeEdge) -> CursorStyle {
    match edge {
        ResizeEdge::Top | ResizeEdge::Bottom => CursorStyle::ResizeUpDown,
        ResizeEdge::Left | ResizeEdge::Right => CursorStyle::ResizeLeftRight,
        ResizeEdge::TopLeft | ResizeEdge::BottomRight => CursorStyle::ResizeUpLeftDownRight,
        ResizeEdge::TopRight | ResizeEdge::BottomLeft => CursorStyle::ResizeUpRightDownLeft,
    }
}

/// Returns `true` strictly when client-side resize handle `edge` should be active for a window.
///
/// Disabled whenever the window is non-resizable, maximized, fullscreen, uses server-side
/// decorations (including macOS), or has an edge/corner pinned by compositor tiling.
pub const fn is_resize_edge_active(
    edge: ResizeEdge,
    decorations: Decorations,
    is_resizable: bool,
    is_maximized: bool,
    is_fullscreen: bool,
) -> bool {
    if !is_resizable || is_maximized || is_fullscreen {
        return false;
    }
    let Decorations::Client { tiling } = decorations else {
        return false;
    };
    match edge {
        ResizeEdge::Top => !tiling.top,
        ResizeEdge::Right => !tiling.right,
        ResizeEdge::Bottom => !tiling.bottom,
        ResizeEdge::Left => !tiling.left,
        ResizeEdge::TopLeft => !tiling.top && !tiling.left,
        ResizeEdge::TopRight => !tiling.top && !tiling.right,
        ResizeEdge::BottomRight => !tiling.bottom && !tiling.right,
        ResizeEdge::BottomLeft => !tiling.bottom && !tiling.left,
    }
}

/// Collects all active client-side [`ResizeEdge`] handles in canonical [`ALL_RESIZE_EDGES`] order.
pub fn active_resize_edges(
    decorations: Decorations,
    is_resizable: bool,
    is_maximized: bool,
    is_fullscreen: bool,
) -> Vec<ResizeEdge> {
    ALL_RESIZE_EDGES
        .into_iter()
        .filter(|&edge| {
            is_resize_edge_active(edge, decorations, is_resizable, is_maximized, is_fullscreen)
        })
        .collect()
}

/// Builds non-overlapping `.absolute()` client-side resize hit areas around the window perimeter
/// for X11/Wayland windows running under `Decorations::Client`.
///
/// Returns an empty `Vec` on macOS and any server-decorated, maximized, fullscreen, or
/// non-resizable window. Straight edges are `4px` (`Space::Space1`) thick and inset by `8px`
/// (`Space::Space2`) at each corner so `8×8px` corner handles never overlap straight edges.
pub fn client_window_resize_handles(window: &Window) -> Vec<AnyElement> {
    let edges = active_resize_edges(
        window.window_decorations(),
        window.is_resizable(),
        window.is_maximized(),
        window.is_fullscreen(),
    );

    edges
        .into_iter()
        .map(|edge| {
            let base = div().absolute();
            let positioned = match edge {
                ResizeEdge::Top => base
                    .top_0()
                    .left(Space::Space2.px())
                    .right(Space::Space2.px())
                    .h(Space::Space1.px()),
                ResizeEdge::Bottom => base
                    .bottom_0()
                    .left(Space::Space2.px())
                    .right(Space::Space2.px())
                    .h(Space::Space1.px()),
                ResizeEdge::Left => base
                    .left_0()
                    .top(Space::Space2.px())
                    .bottom(Space::Space2.px())
                    .w(Space::Space1.px()),
                ResizeEdge::Right => base
                    .right_0()
                    .top(Space::Space2.px())
                    .bottom(Space::Space2.px())
                    .w(Space::Space1.px()),
                ResizeEdge::TopLeft => base.top_0().left_0().size(Space::Space2.px()),
                ResizeEdge::TopRight => base.top_0().right_0().size(Space::Space2.px()),
                ResizeEdge::BottomLeft => base.bottom_0().left_0().size(Space::Space2.px()),
                ResizeEdge::BottomRight => base.bottom_0().right_0().size(Space::Space2.px()),
            };

            positioned
                .occlude()
                .cursor(cursor_style_for_resize_edge(edge))
                .on_mouse_down(MouseButton::Left, move |_event, window, cx| {
                    cx.stop_propagation();
                    window.start_window_resize(edge);
                })
                .into_any_element()
        })
        .collect()
}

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
    use {super::*, gpui::Tiling};

    #[test]
    fn cursor_style_maps_all_eight_resize_edges_accurately() {
        assert_eq!(
            cursor_style_for_resize_edge(ResizeEdge::Top),
            CursorStyle::ResizeUpDown
        );
        assert_eq!(
            cursor_style_for_resize_edge(ResizeEdge::Bottom),
            CursorStyle::ResizeUpDown
        );
        assert_eq!(
            cursor_style_for_resize_edge(ResizeEdge::Left),
            CursorStyle::ResizeLeftRight
        );
        assert_eq!(
            cursor_style_for_resize_edge(ResizeEdge::Right),
            CursorStyle::ResizeLeftRight
        );
        assert_eq!(
            cursor_style_for_resize_edge(ResizeEdge::TopLeft),
            CursorStyle::ResizeUpLeftDownRight
        );
        assert_eq!(
            cursor_style_for_resize_edge(ResizeEdge::BottomRight),
            CursorStyle::ResizeUpLeftDownRight
        );
        assert_eq!(
            cursor_style_for_resize_edge(ResizeEdge::TopRight),
            CursorStyle::ResizeUpRightDownLeft
        );
        assert_eq!(
            cursor_style_for_resize_edge(ResizeEdge::BottomLeft),
            CursorStyle::ResizeUpRightDownLeft
        );
    }

    #[test]
    fn resize_edge_activation_respects_decorations_tiling_and_window_state() {
        let untiled = Decorations::Client {
            tiling: Tiling::default(),
        };

        // Untiled resizable client-decorated window enables all 8 handles.
        assert_eq!(
            active_resize_edges(untiled, true, false, false),
            ALL_RESIZE_EDGES.to_vec()
        );
        for edge in ALL_RESIZE_EDGES {
            assert!(is_resize_edge_active(edge, untiled, true, false, false));
        }

        // Server decorations, non-resizable, maximized, and fullscreen disable all handles.
        assert!(active_resize_edges(Decorations::Server, true, false, false).is_empty());
        assert!(active_resize_edges(untiled, false, false, false).is_empty());
        assert!(active_resize_edges(untiled, true, true, false).is_empty());
        assert!(active_resize_edges(untiled, true, false, true).is_empty());

        // Partially tiled (top + left pinned) disables Top, Left, TopLeft, TopRight, BottomLeft,
        // leaving solely Right, Bottom, and BottomRight active.
        let top_left_tiled = Decorations::Client {
            tiling: Tiling {
                top: true,
                left: true,
                bottom: false,
                right: false,
            },
        };
        assert_eq!(
            active_resize_edges(top_left_tiled, true, false, false),
            vec![
                ResizeEdge::Right,
                ResizeEdge::Bottom,
                ResizeEdge::BottomRight,
            ]
        );
        assert!(!is_resize_edge_active(
            ResizeEdge::Top,
            top_left_tiled,
            true,
            false,
            false
        ));
        assert!(!is_resize_edge_active(
            ResizeEdge::Left,
            top_left_tiled,
            true,
            false,
            false
        ));
        assert!(!is_resize_edge_active(
            ResizeEdge::TopLeft,
            top_left_tiled,
            true,
            false,
            false
        ));
        assert!(!is_resize_edge_active(
            ResizeEdge::TopRight,
            top_left_tiled,
            true,
            false,
            false
        ));
        assert!(!is_resize_edge_active(
            ResizeEdge::BottomLeft,
            top_left_tiled,
            true,
            false,
            false
        ));

        // Fully tiled disables all 8 handles.
        let fully_tiled = Decorations::Client {
            tiling: Tiling {
                top: true,
                left: true,
                bottom: true,
                right: true,
            },
        };
        assert!(active_resize_edges(fully_tiled, true, false, false).is_empty());
    }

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
