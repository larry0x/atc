use {
    crate::design::theme::{ColorToken, Theme},
    gpui::{BoxShadow, Pixels, point},
};

/// Sealed pixel constructor accessible strictly within `crate::design`.
///
/// Feature modules outside `crate::design` are blocked from invoking `gpui::px`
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
    /// `28px` (`UI/Tab`, `UI/ModeToggler`, `UI/IconButton`, `UI/DiffFileRow`) — compact control height.
    ControlH,
    /// `26px` (`UI/FileTreeRow`) — workspace file-tree row height.
    FileTreeRowH,
    /// `18px` (`UI/Tab` close button / dirty-dot target and `Stop`/`Send` swatch).
    TabCloseSize,
    /// `12px` (`UI/SidebarTopBar`) — window traffic-light circle diameter.
    TrafficDotSize,
    /// `6px` (`UI/Tab`) — unsaved dirty-file dot diameter.
    DirtyDotSize,
    /// `6px` (`Scale/ShadowY`) — floating drop-shadow vertical offset.
    ShadowY,
    /// `20px` (`Scale/ShadowBlur`) — floating drop-shadow blur radius.
    ShadowBlur,
}

impl LayoutMetric {
    /// All sealed layout metrics.
    pub const ALL: [Self; 11] = [
        Self::HeaderH,
        Self::SidebarW,
        Self::FileTreeW,
        Self::ButtonH,
        Self::ControlH,
        Self::FileTreeRowH,
        Self::TabCloseSize,
        Self::TrafficDotSize,
        Self::DirtyDotSize,
        Self::ShadowY,
        Self::ShadowBlur,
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
            Self::TabCloseSize => 18,
            Self::TrafficDotSize => 12,
            Self::DirtyDotSize => 6,
            Self::ShadowY => 6,
            Self::ShadowBlur => 20,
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

        assert_eq!(LayoutMetric::HeaderH.pixels_u16(), 36);
        assert_eq!(LayoutMetric::SidebarW.pixels_u16(), 220);
        assert_eq!(LayoutMetric::FileTreeW.pixels_u16(), 240);
        assert_eq!(LayoutMetric::ButtonH.pixels_u16(), 30);
        assert_eq!(LayoutMetric::ControlH.pixels_u16(), 28);
        assert_eq!(LayoutMetric::FileTreeRowH.pixels_u16(), 26);
        assert_eq!(LayoutMetric::TabCloseSize.pixels_u16(), 18);
        assert_eq!(LayoutMetric::TrafficDotSize.pixels_u16(), 12);
        assert_eq!(LayoutMetric::DirtyDotSize.pixels_u16(), 6);
        assert_eq!(LayoutMetric::ShadowY.pixels_u16(), 6);
        assert_eq!(LayoutMetric::ShadowBlur.pixels_u16(), 20);
    }
}
