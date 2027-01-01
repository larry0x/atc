//! Reusable GPUI primitive UI components implementing `Page 1 · Design System`
//! and `Page 2 · Window States & Dialogs` of `design/atc.fig`.
//!
//! Every component strictly consumes the sealed token types from
//! `crate::design::{tokens, theme, typography, icons}` and never calls raw
//! `gpui::px`, `gpui::rgb`, `gpui::rgba`, or `gpui::hsla` constructors.
//!
//! # `design/atc.fig` → Rust Component Lookup
//!
//! | `design/atc.fig` Layer / Component | Rust Type(s) | Module |
//! | --- | --- | --- |
//! | `UI/Button` | [`Button`], [`ButtonTone`], [`ButtonState`] | [`button`] |
//! | `UI/IconButton` | [`IconButton`], [`IconButtonKind`] | [`button`] |
//! | `UI/ModeToggler` | [`ModeToggler`], [`DirectoryMode`] | [`button`] |
//! | `UI/SortButton` | [`SortButton`], [`WorkspaceSortOrder`], [`AgentSortOrder`] | [`button`] |
//! | `UI/SidebarTopBar` (`SplitMode`) | [`SplitToggle`], [`SplitMode`] | [`button`] |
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
//! | `Page 2` · `13 · Modal — Discard Unsaved Changes Confirmation` | [`ConfirmationModal`], [`ModalTone`] | [`modal`] |

pub mod badge;
pub mod banner;
pub mod button;
pub mod input;
pub mod list_row;
pub mod menu;
pub mod modal;

use {
    crate::design::{
        icons::IconName,
        theme::Theme,
        tokens::IconSize,
        typography::{FontRole, TypeScale, TypeWeight},
    },
    gpui::{App, ClickEvent, Hsla, Styled, Svg, Window, svg},
};
pub use {
    badge::{
        ActivityStatusIndicator, ActivityStatusVisual, CodeTag, CodeTagStyle, CodeTagTone, Pill,
        PillStyle, PillTone, activity_status_visual, format_bracket_badge, format_harness_label,
        resolve_code_tag_style, resolve_pill_style,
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
    input::{
        InputField, InputFieldState, InputFieldStyle, RadioCard, RadioCardStyle, SelectTrigger,
        SelectTriggerState, SelectTriggerStyle, resolve_input_field_style,
        resolve_radio_card_style, resolve_select_trigger_style,
    },
    list_row::{
        AgentRow, ListRowStyle, Tab, TabCloseButton, TabCloseState, TabCloseVisual, TabKind,
        TabStyle, WorkspaceRow, WorkspaceRowState, format_ahead_behind, resolve_tab_close_visual,
        resolve_tab_style, resolve_workspace_row_style,
    },
    menu::{
        DropdownMenu, HostOptionRow, HostOptionState, HostOptionStyle, MenuActionItem,
        PathSuggestionKind, PathSuggestionRow, PathSuggestionStyle, WorkspaceCloseState,
        WorkspaceContextMenu, resolve_host_option_style, resolve_path_suggestion_style,
    },
    modal::{ConfirmationModal, ModalTone},
};

/// Shared boxed click handler signature used across interactive primitive components.
pub type ClickHandler = Box<dyn Fn(&ClickEvent, &mut Window, &mut App) + 'static>;

/// Resolves the active [`Theme`] from GPUI globals, falling back to [`Theme::default`]
/// if no global theme has been installed yet.
pub(super) fn active_theme(cx: &App) -> Theme {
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
pub(super) fn apply_text_style<E: Styled>(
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
