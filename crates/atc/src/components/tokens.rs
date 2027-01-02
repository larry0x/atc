use {
    crate::components::theme::{ColorToken, Theme},
    gpui::{BoxShadow, Pixels, Point, point},
};

/// Sealed pixel constructor accessible strictly within `crate::components`.
///
/// Feature modules outside `crate::components` are blocked from invoking `gpui::px`
/// directly via `clippy.toml`'s `disallowed-methods` list and must instead use
/// the closed token types defined in this module.
#[allow(clippy::disallowed_methods)]
pub(super) fn sealed_px(value: f32) -> Pixels {
    gpui::px(value)
}

/// Sealed spacing tokens matching `Scale/Space*` in `design/atc.fig`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Space {
    /// `0px` explicit reset.
    Zero,
    /// `4px` (`Scale/Space1`).
    Space1,
    /// `8px` (`Scale/Space2`).
    Space2,
    /// `12px` (`Scale/Space3`).
    Space3,
    /// `16px` (`Scale/Space4`).
    Space4,
    /// `24px` (`Scale/Space6`).
    Space6,
}

impl Space {
    /// All spacing tokens, including [`Self::Zero`], in ascending order.
    pub const ALL: [Self; 6] = [
        Self::Zero,
        Self::Space1,
        Self::Space2,
        Self::Space3,
        Self::Space4,
        Self::Space6,
    ];
    /// The five positive design-system spacing steps in ascending order.
    pub const SCALE: [Self; 5] = [
        Self::Space1,
        Self::Space2,
        Self::Space3,
        Self::Space4,
        Self::Space6,
    ];

    /// Returns the exact pixel value as an unsigned integer for testing and layout checks.
    pub const fn pixels_u16(self) -> u16 {
        match self {
            Self::Zero => 0,
            Self::Space1 => 4,
            Self::Space2 => 8,
            Self::Space3 => 12,
            Self::Space4 => 16,
            Self::Space6 => 24,
        }
    }

    /// Converts this spacing token into a GPUI [`Pixels`] value.
    pub fn px(self) -> Pixels {
        sealed_px(f32::from(self.pixels_u16()))
    }
}

/// Sealed corner-radius tokens matching `design/atc.fig`.
///
/// Per `design/atc.fig`, all standard rounded surfaces share a single `4px`
/// token (`Radius::Default`) and rounded containers are never nested inside
/// another rounded container. Circular indicator dots use [`Radius::Full`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Radius {
    /// `0px` — flush edges and nested inner elements.
    None,
    /// `4px` — `Scale/Radius` (`RadiusSm`, `RadiusMd`, `RadiusLg` in `design/atc.fig`).
    Default,
    /// `9999px` — fully circular indicators (dirty-file dot, window traffic lights).
    Full,
}

impl Radius {
    /// All distinct corner-radius tokens in ascending order.
    pub const ALL: [Self; 3] = [Self::None, Self::Default, Self::Full];
    /// Alias matching `Scale/RadiusLg` (`4px`) in `design/atc.fig`.
    pub const LG: Self = Self::Default;
    /// Alias matching `Scale/RadiusMd` (`4px`) in `design/atc.fig`.
    pub const MD: Self = Self::Default;
    /// Alias matching `Scale/RadiusSm` (`4px`) in `design/atc.fig`.
    pub const SM: Self = Self::Default;

    /// Returns the exact pixel value as an unsigned integer.
    pub const fn pixels_u16(self) -> u16 {
        match self {
            Self::None => 0,
            Self::Default => 4,
            Self::Full => 9999,
        }
    }

    /// Converts this corner-radius token into a GPUI [`Pixels`] value.
    pub fn px(self) -> Pixels {
        sealed_px(f32::from(self.pixels_u16()))
    }
}

/// Sealed border/stroke thickness tokens matching `Scale/StrokeThin` in `design/atc.fig`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Stroke {
    /// `0px` — borderless.
    None,
    /// `1px` — `Scale/StrokeThin`.
    Thin,
}

impl Stroke {
    /// All stroke-width tokens in ascending order.
    pub const ALL: [Self; 2] = [Self::None, Self::Thin];

    /// Returns the exact pixel width as an unsigned integer.
    pub const fn pixels_u16(self) -> u16 {
        match self {
            Self::None => 0,
            Self::Thin => 1,
        }
    }

    /// Converts this stroke-width token into a GPUI [`Pixels`] value.
    pub fn px(self) -> Pixels {
        sealed_px(f32::from(self.pixels_u16()))
    }
}

/// Sealed icon box sizes matching `01 · Icons — Standardized Icon Library` in `design/atc.fig`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum IconSize {
    /// `9px` — `Icon/Stop`.
    Xs,
    /// `12px` — `ChevronRight`, `ChevronDown`, `Close`, `Check`, `Edit`, `Send`.
    Sm,
    /// `13px` — `User`, `Server`, `GitBranch`, `Terminal`, `Agent`, `File`, `Diff`,
    /// `Folder`, `FolderOpen`, `Sort`.
    Md,
    /// `14px` — `Plus`, `ColumnsSplit`.
    Lg,
    /// `15px` — `StatusIdle`, `StatusWorking`, `StatusDone`, `StatusNeedsInput`.
    Xl,
}

impl IconSize {
    /// All standardized icon sizes in ascending order.
    pub const ALL: [Self; 5] = [Self::Xs, Self::Sm, Self::Md, Self::Lg, Self::Xl];

    /// Returns the exact square icon edge length in pixels.
    pub const fn pixels_u16(self) -> u16 {
        match self {
            Self::Xs => 9,
            Self::Sm => 12,
            Self::Md => 13,
            Self::Lg => 14,
            Self::Xl => 15,
        }
    }

    /// Converts this icon size into a GPUI [`Pixels`] value.
    pub fn px(self) -> Pixels {
        sealed_px(f32::from(self.pixels_u16()))
    }
}

/// Sealed structural and component dimensions defined in `design/atc.fig`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LayoutMetric {
    /// `36px` (`Scale/HeaderH`) — top bar and pane header height.
    HeaderH,
    /// `220px` (`Scale/SidebarW`) — fixed left sidebar width.
    SidebarW,
    /// `240px` (`Scale/FileTreeW`) — fixed file-tree and diff-list column width.
    FileTreeW,
    /// `30px` (`UI/Button`) — standard button height.
    ButtonH,
    /// `28px` (`UI/Tab`, `UI/ModeToggler`, `UI/IconButton`, `UI/SortButton`, `UI/HostOptionRow`, `UI/PathSuggestionRow`) — compact control height.
    ControlH,
    /// `26px` (`UI/FileTreeRow`) — workspace file-tree row height.
    FileTreeRowH,
    /// `32px` (`UI/InputField`, `UI/SelectTrigger`, `UI/WorkspaceContextMenu` item) — text input and menu row height.
    InputH,
    /// `36px` (`UI/RadioCard`) — selectable radio card height.
    RadioCardH,
    /// `14px` (`UI/RadioCard`) — outer radio indicator ring diameter.
    RadioRingSize,
    /// `6px` (`UI/RadioCard`) — selected inner radio indicator dot diameter.
    RadioDotSize,
    /// `2px` (`UI/InputField`) — focused text input caret width.
    CaretW,
    /// `16px` (`UI/InputField`) — focused text input caret height.
    CaretH,
    /// `32px` (`UI/Banner`) — passive notification banner minimum height.
    BannerH,
    /// `204px` (`UI/WorkspaceRow`, `UI/AgentRow`) — sidebar list row width (`SidebarW - 2 * Space2`).
    SidebarRowW,
    /// `51px` (`UI/WorkspaceRow`, `UI/AgentRow`) — two-line sidebar list row height.
    SidebarRowH,
    /// `34px` (`UI/WorkspaceRow` non-Git and offline variants) — single-line sidebar list row height.
    CompactSidebarRowH,
    /// `15px` (`UI/WorkspaceRow`, `UI/AgentRow`) — leading activity-status icon slot width.
    StatusIconSlotW,
    /// `18px` (`UI/WorkspaceRow`, `UI/AgentRow`) — leading activity-status icon slot height aligned with the title row.
    StatusIconSlotH,
    /// `18px` (`UI/CodeTag` Neutral variant, sidebar row title line) — compact tag and title-row height.
    CodeTagH,
    /// `224px` (`UI/ModeToggler`) — segmented `Code`/`Diff` directory-column mode toggler width.
    ModeTogglerW,
    /// `380px` (`UI/InputField`, `UI/SelectTrigger`, `UI/HostOptionRow`, `UI/PathSuggestionRow`) — standard form control and dropdown width.
    DropdownW,
    /// `224px` (`8 * ControlH`) — maximum scrollable viewport height for floating dropdown lists (`8` visible `28px` rows).
    DropdownMaxH,
    /// `276px` (`UI/WorkspaceContextMenu`) — workspace context menu width.
    ContextMenuW,
    /// `360px` (`UI/RadioCard`) — standard radio card width inside modals.
    RadioCardW,
    /// `380px` (`Unsaved Changes Modal` on Page 2) — confirmation modal dialog card width.
    ConfirmModalW,
    /// `440px` (`New Workspace Modal` on Page 2) — standard form modal dialog card width.
    ModalW,
    /// `96px` (`UI/Tab`) — minimum tab width ensuring icon, label, and close target remain legible.
    TabMinW,
    /// `220px` (`UI/Tab`) — maximum tab width before label truncation.
    TabMaxW,
    /// `18px` (`UI/Tab` close button / dirty-dot target and `Stop`/`Send` swatch).
    TabCloseSize,
    /// `12px` (`UI/SidebarTopBar`) — window traffic-light circle diameter.
    TrafficDotSize,
    /// `12px` (`UI/SidebarTopBar`) — macOS native traffic-light `(x, y)` inset.
    TrafficLightInset,
    /// `68px` (`UI/SidebarTopBar`) — reserved left-hand inset on macOS for native traffic lights.
    TrafficLightReservedW,
    /// `1440px` — default initial width of the main `atc` desktop window.
    MainWindowW,
    /// `860px` — default initial height of the main `atc` desktop window.
    MainWindowH,
    /// `960px` — minimum width of the main `atc` desktop window.
    MainWindowMinW,
    /// `600px` — minimum height of the main `atc` desktop window.
    MainWindowMinH,
    /// `240px` — default bottom `Agents` section height in the left-hand sidebar.
    AgentsSectionH,
    /// `64px` (`UI/TabStripOverflowFade`) — scrollable tab-strip right-edge fade width.
    TabStripFadeW,
    /// `4px` (`UI/TabStripOverflowFade`) — width of each of the `16` fade slices.
    TabStripFadeSliceW,
    /// `66px` (`UI/WorkspaceContextMenu`) — estimated context menu height for viewport clamping.
    ContextMenuEstH,
    /// `6px` (`UI/Tab`) — unsaved dirty-file dot diameter.
    DirtyDotSize,
    /// `6px` (`Scale/ShadowY`) — floating drop-shadow vertical offset.
    ShadowY,
    /// `20px` (`Scale/ShadowBlur`) — floating drop-shadow blur radius.
    ShadowBlur,
    /// `1200px` — default window width for the design system gallery example.
    GalleryWindowW,
    /// `900px` — default window height for the design system gallery example.
    GalleryWindowH,
    /// `1120px` — maximum content column width inside the design system gallery example.
    GalleryMaxContentW,
    /// `36px` — color swatch tile height inside the design system gallery example.
    SwatchH,
    /// `156px` — color swatch card width inside the design system gallery example.
    SwatchCardW,
    /// `24px` (`Agent Timeline Body`) — continuous vertical spine gutter width and `24×24px`
    /// User/Agent avatar diameter.
    SpineGutterW,
    /// `8px` (`Agent Timeline Body`) — circular step indicator ring diameter on the `1px`
    /// vertical spine line.
    SpineRingSize,
    /// `160px` (`UI/ChatComposer`) — maximum scrollable height for the multi-line composer
    /// text area.
    ComposerMaxH,
    /// `36px` (`Code Block` / `Tool Output Block`) — fixed right-aligned line-number gutter
    /// width inside numbered fenced code blocks and tool-call output blocks.
    CodeLineNoW,
    /// `320px` (`Tool Output Block`) — maximum scrollable height for very long tool-call
    /// output blocks.
    CodeBlockMaxH,
    /// `2px` (`Markdown BlockQuote`) — left accent/border bar width on Markdown blockquotes.
    BlockQuoteBarW,
}

impl LayoutMetric {
    /// All sealed layout metrics.
    pub const ALL: [Self; 54] = [
        Self::HeaderH,
        Self::SidebarW,
        Self::FileTreeW,
        Self::ButtonH,
        Self::ControlH,
        Self::FileTreeRowH,
        Self::InputH,
        Self::RadioCardH,
        Self::RadioRingSize,
        Self::RadioDotSize,
        Self::CaretW,
        Self::CaretH,
        Self::BannerH,
        Self::SidebarRowW,
        Self::SidebarRowH,
        Self::CompactSidebarRowH,
        Self::StatusIconSlotW,
        Self::StatusIconSlotH,
        Self::CodeTagH,
        Self::ModeTogglerW,
        Self::DropdownW,
        Self::DropdownMaxH,
        Self::ContextMenuW,
        Self::RadioCardW,
        Self::ConfirmModalW,
        Self::ModalW,
        Self::TabMinW,
        Self::TabMaxW,
        Self::TabCloseSize,
        Self::TrafficDotSize,
        Self::TrafficLightInset,
        Self::TrafficLightReservedW,
        Self::MainWindowW,
        Self::MainWindowH,
        Self::MainWindowMinW,
        Self::MainWindowMinH,
        Self::AgentsSectionH,
        Self::TabStripFadeW,
        Self::TabStripFadeSliceW,
        Self::ContextMenuEstH,
        Self::DirtyDotSize,
        Self::ShadowY,
        Self::ShadowBlur,
        Self::GalleryWindowW,
        Self::GalleryWindowH,
        Self::GalleryMaxContentW,
        Self::SwatchH,
        Self::SwatchCardW,
        Self::SpineGutterW,
        Self::SpineRingSize,
        Self::ComposerMaxH,
        Self::CodeLineNoW,
        Self::CodeBlockMaxH,
        Self::BlockQuoteBarW,
    ];

    /// Returns the exact pixel dimension as an unsigned integer.
    pub const fn pixels_u16(self) -> u16 {
        match self {
            Self::HeaderH => 36,
            Self::SidebarW => 220,
            Self::FileTreeW => 240,
            Self::ButtonH => 30,
            Self::ControlH => 28,
            Self::FileTreeRowH => 26,
            Self::InputH => 32,
            Self::RadioCardH => 36,
            Self::RadioRingSize => 14,
            Self::RadioDotSize => 6,
            Self::CaretW => 2,
            Self::CaretH => 16,
            Self::BannerH => 32,
            Self::SidebarRowW => 204,
            Self::SidebarRowH => 51,
            Self::CompactSidebarRowH => 34,
            Self::StatusIconSlotW => 15,
            Self::StatusIconSlotH => 18,
            Self::CodeTagH => 18,
            Self::ModeTogglerW => 224,
            Self::DropdownW => 380,
            Self::DropdownMaxH => 224,
            Self::ContextMenuW => 276,
            Self::RadioCardW => 360,
            Self::ConfirmModalW => 380,
            Self::ModalW => 440,
            Self::TabMinW => 96,
            Self::TabMaxW => 220,
            Self::TabCloseSize => 18,
            Self::TrafficDotSize => 12,
            Self::TrafficLightInset => 12,
            Self::TrafficLightReservedW => 68,
            Self::MainWindowW => 1440,
            Self::MainWindowH => 860,
            Self::MainWindowMinW => 960,
            Self::MainWindowMinH => 600,
            Self::AgentsSectionH => 240,
            Self::TabStripFadeW => 64,
            Self::TabStripFadeSliceW => 4,
            Self::ContextMenuEstH => 66,
            Self::DirtyDotSize => 6,
            Self::ShadowY => 6,
            Self::ShadowBlur => 20,
            Self::GalleryWindowW => 1200,
            Self::GalleryWindowH => 900,
            Self::GalleryMaxContentW => 1120,
            Self::SwatchH => 36,
            Self::SwatchCardW => 156,
            Self::SpineGutterW => 24,
            Self::SpineRingSize => 8,
            Self::ComposerMaxH => 160,
            Self::CodeLineNoW => 36,
            Self::CodeBlockMaxH => 320,
            Self::BlockQuoteBarW => 2,
        }
    }

    /// Converts this layout metric into a GPUI [`Pixels`] value.
    pub fn px(self) -> Pixels {
        sealed_px(f32::from(self.pixels_u16()))
    }
}

/// Sealed elevation presets matching `design/atc.fig`.
///
/// ATC defines a single standardized floating drop shadow shared across
/// banners, modals, and floating dropdown menus (`y = Scale/ShadowY = 6px`,
/// `blur = Scale/ShadowBlur = 20px`, `color = Theme/Shadow`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Elevation {
    /// Flat surface with no drop shadow.
    None,
    /// Single standardized floating shadow for banners, modals, and dropdown menus.
    Floating,
}

impl Elevation {
    /// All elevation tokens.
    pub const ALL: [Self; 2] = [Self::None, Self::Floating];

    /// Resolves the GPUI [`BoxShadow`] for this elevation under `theme`.
    pub fn box_shadow(self, theme: &Theme) -> Option<BoxShadow> {
        match self {
            Self::None => None,
            Self::Floating => Some(BoxShadow {
                color: theme.color(ColorToken::Shadow),
                offset: point(Space::Zero.px(), LayoutMetric::ShadowY.px()),
                blur_radius: LayoutMetric::ShadowBlur.px(),
                spread_radius: Space::Zero.px(),
                inset: false,
            }),
        }
    }

    /// Resolves the GPUI shadow list for direct use with `Styled::shadow(...)`.
    pub fn box_shadows(self, theme: &Theme) -> Vec<BoxShadow> {
        self.box_shadow(theme).into_iter().collect()
    }
}

/// Computes a viewport-clamped top-left origin for a floating popover of dimensions
/// `(popover_w, popover_h)` anchored at runtime pointer coordinates `(anchor_x, anchor_y)`.
///
/// Keeps an `8px` ([`Space::Space2`]) inset from all four viewport edges whenever the viewport is
/// large enough to accommodate the popover plus margins, and falls back smoothly to `0px` when the
/// viewport is tighter than the popover. Feature modules use this helper instead of invoking
/// `gpui::px` directly.
pub fn clamp_popover_origin(
    anchor_x: f32,
    anchor_y: f32,
    popover_w: LayoutMetric,
    popover_h: LayoutMetric,
    viewport_w: f32,
    viewport_h: f32,
) -> Point<Pixels> {
    let margin = f32::from(Space::Space2.pixels_u16());
    let x = clamp_axis(
        anchor_x,
        f32::from(popover_w.pixels_u16()),
        viewport_w,
        margin,
    );
    let y = clamp_axis(
        anchor_y,
        f32::from(popover_h.pixels_u16()),
        viewport_h,
        margin,
    );
    point(sealed_px(x), sealed_px(y))
}

fn clamp_axis(anchor: f32, size: f32, viewport: f32, margin: f32) -> f32 {
    let anchor = if anchor.is_finite() {
        anchor
    } else {
        0.0
    };
    let viewport = if viewport.is_finite() {
        viewport.max(0.0)
    } else {
        0.0
    };
    let max_pos = (viewport - size - margin).max(0.0);
    let min_pos = margin.min(max_pos);
    anchor.clamp(min_pos, max_pos)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn space_scale_is_strictly_increasing_and_matches_design_tokens() {
        let expected = [4, 8, 12, 16, 24];
        let actual: Vec<u16> = Space::SCALE.iter().map(|s| s.pixels_u16()).collect();
        assert_eq!(actual, expected);
        assert_eq!(Space::Zero.pixels_u16(), 0);

        for pair in Space::ALL.windows(2) {
            assert!(pair[0].pixels_u16() < pair[1].pixels_u16());
            assert!(pair[0].px() < pair[1].px());
        }
    }

    #[test]
    fn radius_aliases_all_resolve_to_single_4px_token() {
        assert_eq!(Radius::None.pixels_u16(), 0);
        assert_eq!(Radius::Default.pixels_u16(), 4);
        assert_eq!(Radius::SM, Radius::Default);
        assert_eq!(Radius::MD, Radius::Default);
        assert_eq!(Radius::LG, Radius::Default);
        assert_eq!(Radius::Full.pixels_u16(), 9999);
        assert!(Radius::None.px() < Radius::Default.px());
        assert!(Radius::Default.px() < Radius::Full.px());
    }

    #[test]
    fn stroke_icon_size_and_layout_metrics_match_design_fig() {
        assert_eq!(Stroke::None.pixels_u16(), 0);
        assert_eq!(Stroke::Thin.pixels_u16(), 1);

        let icon_sizes: Vec<u16> = IconSize::ALL.iter().map(|s| s.pixels_u16()).collect();
        assert_eq!(icon_sizes, vec![9, 12, 13, 14, 15]);
        for pair in IconSize::ALL.windows(2) {
            assert!(pair[0].px() < pair[1].px());
        }

        assert_eq!(LayoutMetric::ALL.len(), 54);
        assert_eq!(LayoutMetric::HeaderH.pixels_u16(), 36);
        assert_eq!(LayoutMetric::SidebarW.pixels_u16(), 220);
        assert_eq!(LayoutMetric::FileTreeW.pixels_u16(), 240);
        assert_eq!(LayoutMetric::ButtonH.pixels_u16(), 30);
        assert_eq!(LayoutMetric::ControlH.pixels_u16(), 28);
        assert_eq!(LayoutMetric::FileTreeRowH.pixels_u16(), 26);
        assert_eq!(LayoutMetric::InputH.pixels_u16(), 32);
        assert_eq!(LayoutMetric::RadioCardH.pixels_u16(), 36);
        assert_eq!(LayoutMetric::RadioRingSize.pixels_u16(), 14);
        assert_eq!(LayoutMetric::RadioDotSize.pixels_u16(), 6);
        assert_eq!(LayoutMetric::CaretW.pixels_u16(), 2);
        assert_eq!(LayoutMetric::CaretH.pixels_u16(), 16);
        assert_eq!(LayoutMetric::BannerH.pixels_u16(), 32);
        assert_eq!(LayoutMetric::SidebarRowW.pixels_u16(), 204);
        assert_eq!(LayoutMetric::SidebarRowH.pixels_u16(), 51);
        assert_eq!(LayoutMetric::CompactSidebarRowH.pixels_u16(), 34);
        assert_eq!(LayoutMetric::StatusIconSlotW.pixels_u16(), 15);
        assert_eq!(LayoutMetric::StatusIconSlotH.pixels_u16(), 18);
        assert_eq!(LayoutMetric::CodeTagH.pixels_u16(), 18);
        assert_eq!(LayoutMetric::ModeTogglerW.pixels_u16(), 224);
        assert_eq!(LayoutMetric::DropdownW.pixels_u16(), 380);
        assert_eq!(LayoutMetric::DropdownMaxH.pixels_u16(), 224);
        assert_eq!(
            LayoutMetric::DropdownMaxH.pixels_u16(),
            8 * LayoutMetric::ControlH.pixels_u16()
        );
        assert_eq!(LayoutMetric::ContextMenuW.pixels_u16(), 276);
        assert_eq!(LayoutMetric::RadioCardW.pixels_u16(), 360);
        assert_eq!(LayoutMetric::ConfirmModalW.pixels_u16(), 380);
        assert_eq!(LayoutMetric::ModalW.pixels_u16(), 440);
        assert_eq!(LayoutMetric::TabMinW.pixels_u16(), 96);
        assert_eq!(LayoutMetric::TabMaxW.pixels_u16(), 220);
        assert_eq!(LayoutMetric::TabCloseSize.pixels_u16(), 18);
        assert_eq!(LayoutMetric::TrafficDotSize.pixels_u16(), 12);
        assert_eq!(LayoutMetric::TrafficLightInset.pixels_u16(), 12);
        assert_eq!(LayoutMetric::TrafficLightReservedW.pixels_u16(), 68);
        assert_eq!(LayoutMetric::MainWindowW.pixels_u16(), 1440);
        assert_eq!(LayoutMetric::MainWindowH.pixels_u16(), 860);
        assert_eq!(LayoutMetric::MainWindowMinW.pixels_u16(), 960);
        assert_eq!(LayoutMetric::MainWindowMinH.pixels_u16(), 600);
        assert_eq!(LayoutMetric::AgentsSectionH.pixels_u16(), 240);
        assert_eq!(LayoutMetric::TabStripFadeW.pixels_u16(), 64);
        assert_eq!(LayoutMetric::TabStripFadeSliceW.pixels_u16(), 4);
        assert_eq!(LayoutMetric::ContextMenuEstH.pixels_u16(), 66);
        assert_eq!(LayoutMetric::DirtyDotSize.pixels_u16(), 6);
        assert_eq!(LayoutMetric::ShadowY.pixels_u16(), 6);
        assert_eq!(LayoutMetric::ShadowBlur.pixels_u16(), 20);
        assert_eq!(LayoutMetric::GalleryWindowW.pixels_u16(), 1200);
        assert_eq!(LayoutMetric::GalleryWindowH.pixels_u16(), 900);
        assert_eq!(LayoutMetric::GalleryMaxContentW.pixels_u16(), 1120);
        assert_eq!(LayoutMetric::SwatchH.pixels_u16(), 36);
        assert_eq!(LayoutMetric::SwatchCardW.pixels_u16(), 156);
        assert_eq!(LayoutMetric::SpineGutterW.pixels_u16(), 24);
        assert_eq!(LayoutMetric::SpineRingSize.pixels_u16(), 8);
        assert_eq!(LayoutMetric::ComposerMaxH.pixels_u16(), 160);
        assert_eq!(LayoutMetric::CodeLineNoW.pixels_u16(), 36);
        assert_eq!(LayoutMetric::CodeBlockMaxH.pixels_u16(), 320);
        assert_eq!(LayoutMetric::BlockQuoteBarW.pixels_u16(), 2);
        for metric in LayoutMetric::ALL {
            assert!(metric.pixels_u16() > 0);
            assert!(metric.px() > Space::Zero.px());
        }
    }

    #[test]
    fn clamp_popover_origin_clamps_all_four_edges_and_degenerate_viewports() {
        let vw = 1440.0;
        let vh = 860.0;
        let w = LayoutMetric::ContextMenuW;
        let h = LayoutMetric::ContextMenuEstH;

        // Interior point stays unchanged.
        let interior = clamp_popover_origin(180.0, 220.0, w, h, vw, vh);
        assert_eq!(f32::from(interior.x), 180.0);
        assert_eq!(f32::from(interior.y), 220.0);

        // Top-left overflow clamps to the 8px inset.
        let top_left = clamp_popover_origin(-20.0, 0.0, w, h, vw, vh);
        assert_eq!(f32::from(top_left.x), 8.0);
        assert_eq!(f32::from(top_left.y), 8.0);

        // Bottom-right overflow clamps to `viewport - popover - 8px`.
        let bottom_right = clamp_popover_origin(1430.0, 855.0, w, h, vw, vh);
        assert_eq!(f32::from(bottom_right.x), 1440.0 - 276.0 - 8.0);
        assert_eq!(f32::from(bottom_right.y), 860.0 - 66.0 - 8.0);

        // Right edge with valid Y, and bottom edge with valid X.
        let right_edge = clamp_popover_origin(1300.0, 120.0, w, h, vw, vh);
        assert_eq!(f32::from(right_edge.x), 1440.0 - 276.0 - 8.0);
        assert_eq!(f32::from(right_edge.y), 120.0);

        let bottom_edge = clamp_popover_origin(120.0, 840.0, w, h, vw, vh);
        assert_eq!(f32::from(bottom_edge.x), 120.0);
        assert_eq!(f32::from(bottom_edge.y), 860.0 - 66.0 - 8.0);

        // Viewport narrower/shorter than popover falls back cleanly to 0px without panicking.
        let tiny = clamp_popover_origin(50.0, 50.0, w, h, 200.0, 40.0);
        assert_eq!(f32::from(tiny.x), 0.0);
        assert_eq!(f32::from(tiny.y), 0.0);

        // Non-finite inputs sanitize to bounded non-negative coordinates.
        let nan_origin = clamp_popover_origin(f32::NAN, f32::INFINITY, w, h, vw, vh);
        assert_eq!(f32::from(nan_origin.x), 8.0);
        assert_eq!(f32::from(nan_origin.y), 8.0);
    }
}
