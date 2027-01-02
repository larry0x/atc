//! Compile-time-enforced design system tokens, Ghostty-aligned themes,
//! typography scale, embedded SVG icon assets, and reusable GPUI primitive UI
//! components implementing `Page 1 · Design System` and `Page 2 · Window States
//! & Dialogs` of `design/atc.fig`.
//!
//! Feature modules outside `crate::components` cannot construct arbitrary pixel
//! dimensions, font sizes, or hexadecimal colors: `clippy.toml` disallows
//! `gpui::px`, `gpui::rgb`, `gpui::rgba`, and `gpui::hsla` globally, and every
//! token type exported here is a closed enum or sealed value struct. Inside
//! `crate::components`, `#[allow(clippy::disallowed_methods)]` is strictly
//! confined to [`tokens`] and [`theme`].
//!
//! # `design/atc.fig` → Rust Component Lookup
//!
//! | `design/atc.fig` Layer / Component | Rust Type(s) | Module |
//! | --- | --- | --- |
//! | `UI/Button` | [`Button`], [`ButtonTone`], [`ButtonState`] | [`button`] |
//! | `UI/IconButton` | [`IconButton`], [`IconButtonKind`] | [`button`] |
//! | `UI/ModeToggler` | [`ModeToggler`], [`DirectoryMode`] | [`button`] |
//! | `UI/SortButton` | [`SortButton`], [`WorkspaceSortOrder`], [`AgentSortOrder`] | [`button`] |
//! | `UI/SidebarTopBar` (`SplitMode`) | [`SidebarTopBar`], [`SidebarWindowControls`], [`SplitToggle`], [`SplitMode`] | [`chrome`], [`button`] |
//! | `UI/TabStripOverflowFade` | [`TabStripOverflowFade`] | [`chrome`] |
//! | `UI/Pill` | [`Pill`], [`PillTone`] | [`badge`] |
//! | `UI/CodeTag` | [`CodeTag`], [`CodeTagTone`] | [`badge`] |
//! | `UI/WorkspaceRow` | [`WorkspaceRow`], [`WorkspaceRowState`] | [`list_row`] |
//! | `UI/AgentRow` | [`AgentRow`] | [`list_row`] |
//! | `UI/Tab` | [`Tab`], [`TabKind`] | [`list_row`] |
//! | `UI/TabCloseButton` | [`TabCloseButton`], [`TabCloseState`] | [`list_row`] |
//! | `UI/InputField` | [`InputField`], [`InputFieldState`] | [`input`] |
//! | `UI/SelectTrigger` | [`SelectTrigger`], [`SelectTriggerState`] | [`input`] |
//! | `UI/RadioCard` | [`RadioCard`] | [`input`] |
//! | `UI/HostOptionRow` | [`HostOptionRow`], [`HostOptionState`] | [`menu`] |
//! | `UI/PathSuggestionRow` | [`PathSuggestionRow`], [`PathSuggestionKind`] | [`menu`] |
//! | `UI/WorkspaceContextMenu` | [`WorkspaceContextMenu`], [`WorkspaceCloseState`], [`MenuActionItem`] | [`menu`] |
//! | `UI/Banner` | [`Banner`], [`BannerKind`], [`BannerSlot`] | [`banner`] |
//! | `UI/ChatComposer` | [`ChatComposer`], [`ChatComposerTurnState`], [`ChatComposerStyle`] | [`agent`] |
//! | `UI/ToolCallRow` | [`ToolCallRow`], [`ToolCallRowVisual`] | [`agent`] |
//! | `Page 2` · `13 · Modal — Discard Unsaved Changes Confirmation` | [`ConfirmationModal`], [`ModalTone`] | [`modal`] |

pub mod agent;
pub mod badge;
pub mod banner;
pub mod button;
pub mod chrome;
pub mod icons;
pub mod input;
pub mod list_row;
pub mod menu;
pub mod modal;
pub mod theme;
pub mod tokens;
pub mod typography;

use gpui::{App, ClickEvent, Hsla, MouseDownEvent, Styled, Svg, Window, svg};
pub use {
    agent::{
        CHAT_COMPOSER_PLACEHOLDER, ChatComposer, ChatComposerStyle, ChatComposerTurnState,
        ComposerHitMap, ComposerLineHit, ComposerLineRect, ComposerLineView, ToolCallRow,
        ToolCallRowVisual, format_line_count_label, hit_test_composer_line,
        resolve_chat_composer_style, resolve_chat_composer_turn_state,
        resolve_composer_byte_offset, resolve_tool_call_visual, split_composer_lines_for_render,
        split_tool_call_title, split_tool_output_lines,
    },
    badge::{
        ActivityStatusIndicator, ActivityStatusVisual, CodeTag, CodeTagStyle, CodeTagTone, Pill,
        PillStyle, PillTone, WORKING_SPIN_PERIOD, activity_status_visual, format_bracket_badge,
        format_harness_label, resolve_code_tag_style, resolve_pill_style,
    },
    banner::{
        Banner, BannerKind, BannerMessage, BannerSlot, BannerStyle, ERROR_AUTO_DISMISS,
        INFO_AUTO_DISMISS, resolve_banner_style,
    },
    button::{
        AgentSortOrder, Button, ButtonState, ButtonStyle, ButtonTone, DirectoryMode, IconButton,
        IconButtonKind, ModeSegmentStyle, ModeToggler, SortButton, SplitMode, SplitToggle,
        SplitToggleStyle, WorkspaceSortOrder, format_diff_segment_label, resolve_button_style,
        resolve_mode_segment_style, resolve_split_toggle_style,
    },
    chrome::{
        ALL_RESIZE_EDGES, SidebarTopBar, SidebarTopBarLayout, SidebarWindowControls,
        TAB_STRIP_FADE_SLICE_COUNT, TabStripOverflowFade, active_resize_edges,
        client_window_resize_handles, cursor_style_for_resize_edge, handle_titlebar_mouse_down,
        is_resize_edge_active, resolve_sidebar_top_bar_layout, tab_strip_fade_alphas,
    },
    icons::{AtcAssetSource, IconName},
    input::{
        InputField, InputFieldState, InputFieldStyle, RadioCard, RadioCardStyle, SelectTrigger,
        SelectTriggerState, SelectTriggerStyle, TextInputState, clamp_cursor_to_char_boundary,
        effective_input_field_state, effective_select_trigger_state, resolve_input_field_style,
        resolve_radio_card_style, resolve_select_trigger_style,
    },
    list_row::{
        AgentRow, ListRowStyle, Tab, TabCloseButton, TabCloseState, TabCloseVisual, TabKind,
        TabStyle, WorkspaceRow, WorkspaceRowState, format_ahead_behind, resolve_tab_close_visual,
        resolve_tab_style, resolve_workspace_row_style,
    },
    menu::{
        DROPDOWN_OVERLAY_PRIORITY, DropdownMenu, HOST_NAME_MAX_WIDTH_FRACTION, HostOptionRow,
        HostOptionState, HostOptionStyle, MenuActionItem, PathSuggestionKind, PathSuggestionRow,
        PathSuggestionStyle, WorkspaceCloseState, WorkspaceContextMenu, resolve_host_option_style,
        resolve_path_suggestion_style, should_dismiss_dropdown_on_mouse_down_out,
    },
    modal::{ConfirmationModal, ModalTone},
    theme::{
        AnsiColor, ColorToken, RgbaColor, SCRIM_BACKDROP_ALPHA, TerminalPalette, Theme, UiPalette,
    },
    tokens::{Elevation, IconSize, LayoutMetric, Radius, Space, Stroke, clamp_popover_origin},
    typography::{
        DEFAULT_MONO_FONT_FAMILY, DEFAULT_UI_FONT_FAMILY, FontRole, TypeScale, TypeWeight,
        Typography,
    },
};

/// Shared boxed click handler signature used across interactive primitive components.
pub type ClickHandler = Box<dyn Fn(&ClickEvent, &mut Window, &mut App) + 'static>;

/// Shared boxed secondary-click (right-click) handler signature used across
/// interactive primitive components that open context menus.
pub type SecondaryClickHandler = Box<dyn Fn(&MouseDownEvent, &mut Window, &mut App) + 'static>;

/// Resolves the active [`Theme`] from GPUI globals, falling back to [`Theme::default`]
/// if no global theme has been installed yet.
fn active_theme(cx: &App) -> Theme {
    cx.try_global::<Theme>().cloned().unwrap_or_default()
}

/// Renders an embedded monochrome [`IconName`] at its natural design-system size
/// tinted with `color`.
pub fn render_icon(icon: IconName, color: Hsla) -> Svg {
    render_icon_sized(icon, icon.natural_size(), color)
}

/// Renders an embedded monochrome [`IconName`] at an explicit sealed [`IconSize`]
/// tinted with `color`.
pub fn render_icon_sized(icon: IconName, size: IconSize, color: Hsla) -> Svg {
    svg()
        .path(icon.asset_path())
        .size(size.px())
        .flex_shrink_0()
        .text_color(color)
}

/// Applies ATC's sealed typography role, size, compact line height, and weight
/// to any GPUI [`Styled`] container.
fn apply_text_style<E: Styled>(
    element: E,
    theme: &Theme,
    role: FontRole,
    scale: TypeScale,
    weight: TypeWeight,
) -> E {
    element
        .font_family(theme.typography().family(role))
        .text_size(scale.font_size())
        .line_height(scale.line_height())
        .font_weight(weight.font_weight())
}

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
