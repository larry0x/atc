use {
    crate::{components::tokens::sealed_px, config::AppearanceConfig},
    gpui::{Font, FontFallbacks, FontFeatures, FontStyle, FontWeight, Pixels, SharedString},
};

/// GPUI virtual system UI font identifier (resolves to the OS sans-serif UI font).
pub const DEFAULT_UI_FONT_FAMILY: &str = ".SystemUIFont";

/// Default OS monospace font family when `[appearance].mono_font` is omitted.
#[cfg(target_os = "macos")]
pub const DEFAULT_MONO_FONT_FAMILY: &str = "Menlo";

/// Default OS monospace font family when `[appearance].mono_font` is omitted.
#[cfg(not(target_os = "macos"))]
pub const DEFAULT_MONO_FONT_FAMILY: &str = "monospace";

/// Sealed typography scale strictly limited to the three sizes defined in `design/atc.fig`.
///
/// - [`TypeScale::Sm`] (`11px`): section headers, sort controls, badges/tags, line numbers,
///   Git flags, and thinking traces.
/// - [`TypeScale::Md`] (`13px`): sidebar titles, tabs, file trees, terminal and code lines,
///   agent prose, inputs, and buttons.
/// - [`TypeScale::Lg`] (`15px`): modal dialog headings and section titles.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TypeScale {
    /// `11px` (`Scale/typeSm`).
    Sm,
    /// `13px` (`Scale/typeMd`).
    Md,
    /// `15px` (`Scale/typeLg`).
    Lg,
}

impl TypeScale {
    /// All three permitted typography sizes in ascending order.
    pub const ALL: [Self; 3] = [Self::Sm, Self::Md, Self::Lg];

    /// Returns the exact font size in pixels.
    pub const fn size_u16(self) -> u16 {
        match self {
            Self::Sm => 11,
            Self::Md => 13,
            Self::Lg => 15,
        }
    }

    /// Returns the standard single-line and compact-row line height in pixels
    /// matching `Typography Scale (3 Sizes Only)` in `design/atc.fig`.
    pub const fn line_height_u16(self) -> u16 {
        match self {
            Self::Sm => 15,
            Self::Md => 16,
            Self::Lg => 18,
        }
    }

    /// Returns the relaxed multi-line prose/code line height in pixels.
    pub const fn relaxed_line_height_u16(self) -> u16 {
        match self {
            Self::Sm => 16,
            Self::Md => 20,
            Self::Lg => 22,
        }
    }

    /// Converts this font size into GPUI [`Pixels`].
    pub fn font_size(self) -> Pixels {
        sealed_px(f32::from(self.size_u16()))
    }

    /// Converts the compact line height into GPUI [`Pixels`].
    pub fn line_height(self) -> Pixels {
        sealed_px(f32::from(self.line_height_u16()))
    }

    /// Converts the relaxed multi-line line height into GPUI [`Pixels`].
    pub fn relaxed_line_height(self) -> Pixels {
        sealed_px(f32::from(self.relaxed_line_height_u16()))
    }
}

/// Sealed font weights used across `design/atc.fig`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TypeWeight {
    /// `400` — body text, inputs, terminal and code lines.
    Regular,
    /// `500` — buttons, pills, selected tabs, section titles.
    Medium,
    /// `600` — modal headings and emphasized workspace titles.
    Semibold,
}

impl TypeWeight {
    /// All permitted typography weights in ascending order.
    pub const ALL: [Self; 3] = [Self::Regular, Self::Medium, Self::Semibold];

    /// Converts this weight into a GPUI [`FontWeight`].
    pub const fn font_weight(self) -> FontWeight {
        match self {
            Self::Regular => FontWeight::NORMAL,
            Self::Medium => FontWeight::MEDIUM,
            Self::Semibold => FontWeight::SEMIBOLD,
        }
    }
}

/// Semantic font family role (proportional UI versus monospace code/terminal).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum FontRole {
    /// Proportional UI sans-serif font (`[appearance].ui_font` or OS default).
    Ui,
    /// Monospace code, terminal, path, and diff font (`[appearance].mono_font` or OS default).
    Mono,
}

/// Resolved UI and monospace font families derived from [`AppearanceConfig`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Typography {
    ui_family: SharedString,
    mono_family: SharedString,
}

impl Typography {
    /// Constructs typography using OS default sans-serif and monospace families.
    pub fn system_defaults() -> Self {
        Self {
            ui_family: SharedString::new_static(DEFAULT_UI_FONT_FAMILY),
            mono_family: SharedString::new_static(DEFAULT_MONO_FONT_FAMILY),
        }
    }

    /// Resolves font families from validated `[appearance]` configuration.
    pub fn from_appearance(appearance: &AppearanceConfig) -> Self {
        let ui_family = match appearance.ui_font.as_ref() {
            Some(name) => SharedString::from(name.as_str().to_owned()),
            None => SharedString::new_static(DEFAULT_UI_FONT_FAMILY),
        };
        let mono_family = match appearance.mono_font.as_ref() {
            Some(name) => SharedString::from(name.as_str().to_owned()),
            None => SharedString::new_static(DEFAULT_MONO_FONT_FAMILY),
        };
        Self {
            ui_family,
            mono_family,
        }
    }

    /// Returns the resolved proportional UI font family name.
    pub fn ui_family(&self) -> SharedString {
        self.ui_family.clone()
    }

    /// Returns the resolved monospace font family name.
    pub fn mono_family(&self) -> SharedString {
        self.mono_family.clone()
    }

    /// Returns the resolved font family name for `role`.
    pub fn family(&self, role: FontRole) -> SharedString {
        match role {
            FontRole::Ui => self.ui_family(),
            FontRole::Mono => self.mono_family(),
        }
    }

    /// Builds a GPUI [`Font`] for `role` and `weight`.
    pub fn font(&self, role: FontRole, weight: TypeWeight) -> Font {
        Font {
            family: self.family(role),
            features: FontFeatures::default(),
            fallbacks: None::<FontFallbacks>,
            weight: weight.font_weight(),
            style: FontStyle::Normal,
        }
    }
}

impl Default for Typography {
    fn default() -> Self {
        Self::system_defaults()
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::config::{FontFamilyName, ThemeName},
    };

    #[test]
    fn type_scale_has_exactly_three_strictly_increasing_sizes() {
        assert_eq!(TypeScale::ALL.len(), 3);
        assert_eq!(TypeScale::Sm.size_u16(), 11);
        assert_eq!(TypeScale::Md.size_u16(), 13);
        assert_eq!(TypeScale::Lg.size_u16(), 15);

        for scale in TypeScale::ALL {
            assert!(
                scale.line_height_u16() > scale.size_u16(),
                "compact line height must exceed font size for {scale:?}"
            );
            assert!(
                scale.relaxed_line_height_u16() > scale.line_height_u16(),
                "relaxed line height must exceed compact line height for {scale:?}"
            );
            assert!(scale.line_height() > scale.font_size());
            assert!(scale.relaxed_line_height() > scale.line_height());
        }

        for pair in TypeScale::ALL.windows(2) {
            assert!(pair[0].font_size() < pair[1].font_size());
            assert!(pair[0].line_height() < pair[1].line_height());
            assert!(pair[0].relaxed_line_height() < pair[1].relaxed_line_height());
        }
    }

    #[test]
    fn type_weights_map_monotonically_to_gpui_font_weights() {
        assert_eq!(TypeWeight::Regular.font_weight(), FontWeight::NORMAL);
        assert_eq!(TypeWeight::Medium.font_weight(), FontWeight::MEDIUM);
        assert_eq!(TypeWeight::Semibold.font_weight(), FontWeight::SEMIBOLD);
        assert!(TypeWeight::Regular.font_weight().0 < TypeWeight::Medium.font_weight().0);
        assert!(TypeWeight::Medium.font_weight().0 < TypeWeight::Semibold.font_weight().0);
    }

    #[test]
    fn typography_defaults_to_os_families_and_honors_config_overrides()
    -> Result<(), Box<dyn core::error::Error>> {
        let defaults = Typography::from_appearance(&AppearanceConfig::default());
        assert_eq!(defaults.ui_family().as_ref(), DEFAULT_UI_FONT_FAMILY);
        assert_eq!(defaults.mono_family().as_ref(), DEFAULT_MONO_FONT_FAMILY);
        assert_eq!(defaults.family(FontRole::Ui), defaults.ui_family());
        assert_eq!(defaults.family(FontRole::Mono), defaults.mono_family());

        let custom = AppearanceConfig {
            theme: ThemeName::Dark,
            ui_font: Some(FontFamilyName::try_new("Inter")?),
            mono_font: Some(FontFamilyName::try_new("JetBrains Mono")?),
        };
        let resolved = Typography::from_appearance(&custom);
        assert_eq!(resolved.ui_family().as_ref(), "Inter");
        assert_eq!(resolved.mono_family().as_ref(), "JetBrains Mono");

        let mono_medium = resolved.font(FontRole::Mono, TypeWeight::Medium);
        assert_eq!(mono_medium.family.as_ref(), "JetBrains Mono");
        assert_eq!(mono_medium.weight, FontWeight::MEDIUM);
        assert_eq!(mono_medium.style, FontStyle::Normal);
        Ok(())
    }
}
