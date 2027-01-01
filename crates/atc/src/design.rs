//! Compile-time-enforced design system tokens, Ghostty-aligned themes,
//! typography scale, and embedded SVG icon assets implementing `design/atc.fig`.
//!
//! Feature modules outside `crate::design` cannot construct arbitrary pixel
//! dimensions, font sizes, or hexadecimal colors: `clippy.toml` disallows
//! `gpui::px`, `gpui::rgb`, `gpui::rgba`, and `gpui::hsla` globally, and every
//! token type exported here is a closed enum or sealed value struct.

pub mod components;
pub mod icons;
pub mod theme;
pub mod tokens;
pub mod typography;

pub use {
    icons::{AtcAssetSource, IconName},
    theme::{
        AnsiColor, ColorToken, RgbaColor, SCRIM_BACKDROP_ALPHA, TerminalPalette, Theme, UiPalette,
    },
    tokens::{Elevation, IconSize, LayoutMetric, Radius, Space, Stroke},
    typography::{
        DEFAULT_MONO_FONT_FAMILY, DEFAULT_UI_FONT_FAMILY, FontRole, TypeScale, TypeWeight,
        Typography,
    },
};

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::config::{AppearanceConfig, FontFamilyName, ThemeName},
    };

    #[test]
    fn theme_elevation_and_typography_integrate_cleanly_across_submodules()
    -> Result<(), Box<dyn core::error::Error>> {
        let appearance = AppearanceConfig {
            theme: ThemeName::Dimmed,
            ui_font: Some(FontFamilyName::try_new("Inter")?),
            mono_font: Some(FontFamilyName::try_new("JetBrains Mono")?),
        };
        let theme = Theme::from_appearance(&appearance);

        assert_eq!(theme.name(), ThemeName::Dimmed);
        assert_eq!(theme.typography().ui_family().as_ref(), "Inter");
        assert_eq!(theme.typography().mono_family().as_ref(), "JetBrains Mono");

        assert!(theme.elevation(Elevation::None).is_empty());
        let floating = theme.elevation(Elevation::Floating);
        assert_eq!(floating.len(), 1);
        let shadow = &floating[0];
        assert_eq!(shadow.color, theme.color(ColorToken::Shadow));
        assert_eq!(shadow.offset.x, Space::Zero.px());
        assert_eq!(shadow.offset.y, LayoutMetric::ShadowY.px());
        assert_eq!(shadow.blur_radius, LayoutMetric::ShadowBlur.px());
        assert_eq!(shadow.spread_radius, Space::Zero.px());
        assert!(!shadow.inset);

        for preset in Theme::all_presets() {
            let shadows = Elevation::Floating.box_shadows(&preset);
            assert_eq!(shadows.len(), 1);
            assert_eq!(shadows[0].color, preset.color(ColorToken::Shadow));
        }
        Ok(())
    }
}
