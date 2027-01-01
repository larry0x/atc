use {
    crate::components::{
        active_theme, apply_text_style,
        icons::IconName,
        render_icon,
        theme::ColorToken,
        tokens::{LayoutMetric, Radius, Space},
        typography::{FontRole, TypeScale, TypeWeight},
    },
    atc_protocol::{ActivityStatus, HarnessKind},
    gpui::{
        App, IntoElement, ParentElement, RenderOnce, SharedString, Styled, TimedTransformation,
        Transformation, Window, div,
    },
    std::time::Duration,
};

/// Semantic color tone for [`Pill`] (`UI/Pill` in `design/atc.fig`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum PillTone {
    /// Default `UI/Pill` styling (`Surface` fill, `Ink` text) used for harness badges (`Antigravity`, `OpenCode`).
    #[default]
    Surface,
    /// Soft accent badge (`AccentSoft` fill, `Accent` text).
    Accent,
    /// Soft success badge (`SuccessSoft` fill, `Success` text).
    Success,
    /// Soft warning badge (`WarningSoft` fill, `Warning` text).
    Warning,
    /// Soft danger badge (`DangerSoft` fill, `Danger` text).
    Danger,
    /// Muted chrome badge (`Chrome` fill, `InkMuted` text).
    Muted,
}

/// Pure resolved semantic tokens for [`Pill`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PillStyle {
    pub bg: ColorToken,
    pub text: ColorToken,
}

/// Resolves semantic background and text tokens for [`PillTone`].
pub const fn resolve_pill_style(tone: PillTone) -> PillStyle {
    match tone {
        PillTone::Surface => PillStyle {
            bg: ColorToken::Surface,
            text: ColorToken::Ink,
        },
        PillTone::Accent => PillStyle {
            bg: ColorToken::AccentSoft,
            text: ColorToken::Accent,
        },
        PillTone::Success => PillStyle {
            bg: ColorToken::SuccessSoft,
            text: ColorToken::Success,
        },
        PillTone::Warning => PillStyle {
            bg: ColorToken::WarningSoft,
            text: ColorToken::Warning,
        },
        PillTone::Danger => PillStyle {
            bg: ColorToken::DangerSoft,
            text: ColorToken::Danger,
        },
        PillTone::Muted => PillStyle {
            bg: ColorToken::Chrome,
            text: ColorToken::InkMuted,
        },
    }
}

/// Formats an inline bracketed scope label (`[machine]` or `[workspace]`).
pub fn format_bracket_badge(label: &str) -> String {
    format!("[{label}]")
}

/// Returns the canonical display label for a [`HarnessKind`] (`"Antigravity"` or `"OpenCode"`).
pub const fn format_harness_label(harness: HarnessKind) -> &'static str {
    harness.display_name()
}

/// Compact rounded badge implementing `UI/Pill` (`Space2` horizontal, `Space1` vertical padding).
#[derive(IntoElement)]
pub struct Pill {
    label: SharedString,
    tone: PillTone,
}

impl Pill {
    /// Creates a [`Pill`] with [`PillTone::Surface`].
    pub fn new(label: impl Into<SharedString>) -> Self {
        Self {
            label: label.into(),
            tone: PillTone::Surface,
        }
    }

    /// Creates a harness pill (`"Antigravity"` or `"OpenCode"`).
    pub fn harness(harness: HarnessKind) -> Self {
        Self::new(SharedString::new_static(format_harness_label(harness)))
    }

    /// Creates a bracketed `[machine]` pill.
    pub fn machine(machine_name: &str) -> Self {
        Self::new(format_bracket_badge(machine_name)).tone(PillTone::Muted)
    }

    /// Creates a bracketed `[workspace]` pill.
    pub fn workspace(workspace_name: &str) -> Self {
        Self::new(format_bracket_badge(workspace_name)).tone(PillTone::Muted)
    }

    /// Sets the [`PillTone`].
    pub const fn tone(mut self, tone: PillTone) -> Self {
        self.tone = tone;
        self
    }
}

impl RenderOnce for Pill {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = active_theme(cx);
        let style = resolve_pill_style(self.tone);

        apply_text_style(
            div(),
            &theme,
            FontRole::Ui,
            TypeScale::Sm,
            TypeWeight::Medium,
        )
        .flex_shrink_0()
        .px(Space::Space2.px())
        .py(Space::Space1.px())
        .rounded(Radius::Default.px())
        .bg(theme.color(style.bg))
        .text_color(theme.color(style.text))
        .whitespace_nowrap()
        .child(self.label)
    }
}

/// Tone variants for [`CodeTag`] matching `UI/CodeTag` in `design/atc.fig`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum CodeTagTone {
    /// Translucent sidebar scope chip (`SidebarTagBg` fill, `Ink` text, `500` weight).
    #[default]
    Neutral,
    /// Inline Markdown code span (`CodeInlineBg` fill, `CodeInlineInk` text, `400` weight).
    Markdown,
}

/// Pure resolved semantic tokens for [`CodeTag`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CodeTagStyle {
    pub bg: ColorToken,
    pub text: ColorToken,
    pub weight: TypeWeight,
}

/// Resolves semantic tokens for `UI/CodeTag` matching `design/atc.fig`.
pub const fn resolve_code_tag_style(tone: CodeTagTone) -> CodeTagStyle {
    match tone {
        CodeTagTone::Neutral => CodeTagStyle {
            bg: ColorToken::SidebarTagBg,
            text: ColorToken::Ink,
            weight: TypeWeight::Medium,
        },
        CodeTagTone::Markdown => CodeTagStyle {
            bg: ColorToken::CodeInlineBg,
            text: ColorToken::CodeInlineInk,
            weight: TypeWeight::Regular,
        },
    }
}

/// Monospace compact chip implementing `UI/CodeTag` (`Space1` horizontal padding, `typeSm` monospace).
#[derive(IntoElement)]
pub struct CodeTag {
    text: SharedString,
    tone: CodeTagTone,
}

impl CodeTag {
    /// Creates a [`CodeTag`] with [`CodeTagTone::Neutral`] (used for sidebar machine/workspace tags).
    pub fn neutral(text: impl Into<SharedString>) -> Self {
        Self {
            text: text.into(),
            tone: CodeTagTone::Neutral,
        }
    }

    /// Creates a [`CodeTag`] with [`CodeTagTone::Markdown`] (used for inline Markdown code spans).
    pub fn markdown(text: impl Into<SharedString>) -> Self {
        Self {
            text: text.into(),
            tone: CodeTagTone::Markdown,
        }
    }

    /// Sets the [`CodeTagTone`].
    pub const fn tone(mut self, tone: CodeTagTone) -> Self {
        self.tone = tone;
        self
    }
}

impl RenderOnce for CodeTag {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = active_theme(cx);
        let style = resolve_code_tag_style(self.tone);

        let mut root = apply_text_style(div(), &theme, FontRole::Mono, TypeScale::Sm, style.weight)
            .flex_shrink_0()
            .flex()
            .items_center()
            .px(Space::Space1.px())
            .rounded(Radius::Default.px())
            .bg(theme.color(style.bg))
            .text_color(theme.color(style.text))
            .whitespace_nowrap()
            .child(self.text);

        if matches!(self.tone, CodeTagTone::Neutral) {
            root = root.h(LayoutMetric::CodeTagH.px());
        }
        root
    }
}

/// Full clockwise revolution period for the spinning [`ActivityStatus::Working`] indicator.
pub const WORKING_SPIN_PERIOD: Duration = Duration::from_secs(1);

/// Pure visual specification for one [`ActivityStatus`] state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ActivityStatusVisual {
    pub icon: IconName,
    pub color: ColorToken,
    pub label: &'static str,
    pub spin_period: Option<Duration>,
}

/// Maps every [`ActivityStatus`] variant to its exact `design/atc.fig` icon, semantic color,
/// label, and optional continuous spin period.
pub const fn activity_status_visual(status: ActivityStatus) -> ActivityStatusVisual {
    match status {
        ActivityStatus::Idle => ActivityStatusVisual {
            icon: IconName::StatusIdle,
            color: ColorToken::InkSubtle,
            label: "Idle",
            spin_period: None,
        },
        ActivityStatus::Working => ActivityStatusVisual {
            icon: IconName::StatusWorking,
            color: ColorToken::Accent,
            label: "Working",
            spin_period: Some(WORKING_SPIN_PERIOD),
        },
        ActivityStatus::Done => ActivityStatusVisual {
            icon: IconName::StatusDone,
            color: ColorToken::Success,
            label: "Done",
            spin_period: None,
        },
        ActivityStatus::NeedsInput => ActivityStatusVisual {
            icon: IconName::StatusNeedsInput,
            color: ColorToken::Danger,
            label: "Needs input",
            spin_period: None,
        },
    }
}

/// Activity status icon slot (`15x18`, centering a `15x15` status SVG) with optional inline label.
#[derive(IntoElement)]
pub struct ActivityStatusIndicator {
    status: ActivityStatus,
    show_label: bool,
}

impl ActivityStatusIndicator {
    /// Creates an icon-only [`ActivityStatusIndicator`] sized for sidebar rows.
    pub const fn new(status: ActivityStatus) -> Self {
        Self {
            status,
            show_label: false,
        }
    }

    /// Displays the semantic status label alongside the icon.
    pub const fn with_label(mut self, show_label: bool) -> Self {
        self.show_label = show_label;
        self
    }
}

impl RenderOnce for ActivityStatusIndicator {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = active_theme(cx);
        let visual = activity_status_visual(self.status);
        let color = theme.color(visual.color);

        let mut icon = render_icon(visual.icon, color);
        if let Some(period) = visual.spin_period {
            icon = icon.with_timed_transformation(TimedTransformation::rotation(
                period,
                Transformation::default(),
            ));
        }

        let icon_slot = div()
            .w(LayoutMetric::StatusIconSlotW.px())
            .h(LayoutMetric::StatusIconSlotH.px())
            .flex_shrink_0()
            .flex()
            .items_center()
            .justify_center()
            .child(icon);

        if self.show_label {
            apply_text_style(
                div(),
                &theme,
                FontRole::Ui,
                TypeScale::Sm,
                TypeWeight::Medium,
            )
            .flex()
            .flex_row()
            .items_center()
            .gap(Space::Space1.px())
            .text_color(color)
            .child(icon_slot)
            .child(visual.label)
        } else {
            icon_slot
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pill_and_code_tag_style_resolution_matches_design_fig() {
        let surface = resolve_pill_style(PillTone::Surface);
        assert_eq!(surface.bg, ColorToken::Surface);
        assert_eq!(surface.text, ColorToken::Ink);

        let danger = resolve_pill_style(PillTone::Danger);
        assert_eq!(danger.bg, ColorToken::DangerSoft);
        assert_eq!(danger.text, ColorToken::Danger);

        let neutral = resolve_code_tag_style(CodeTagTone::Neutral);
        assert_eq!(neutral.bg, ColorToken::SidebarTagBg);
        assert_eq!(neutral.text, ColorToken::Ink);
        assert_eq!(neutral.weight, TypeWeight::Medium);

        let markdown = resolve_code_tag_style(CodeTagTone::Markdown);
        assert_eq!(markdown.bg, ColorToken::CodeInlineBg);
        assert_eq!(markdown.text, ColorToken::CodeInlineInk);
        assert_eq!(markdown.weight, TypeWeight::Regular);
    }

    #[test]
    fn badge_formatters_produce_canonical_spec_labels() {
        assert_eq!(format_bracket_badge("workstation"), "[workstation]");
        assert_eq!(format_bracket_badge("atc"), "[atc]");
        assert_eq!(format_harness_label(HarnessKind::Agy), "Antigravity");
        assert_eq!(format_harness_label(HarnessKind::Opencode), "OpenCode");
    }

    #[test]
    fn activity_status_visuals_cover_all_four_protocol_states() {
        assert!(!WORKING_SPIN_PERIOD.is_zero());

        let idle = activity_status_visual(ActivityStatus::Idle);
        assert_eq!(idle.icon, IconName::StatusIdle);
        assert_eq!(idle.color, ColorToken::InkSubtle);
        assert_eq!(idle.label, "Idle");
        assert_eq!(idle.spin_period, None);

        let working = activity_status_visual(ActivityStatus::Working);
        assert_eq!(working.icon, IconName::StatusWorking);
        assert_eq!(working.color, ColorToken::Accent);
        assert_eq!(working.label, "Working");
        assert_eq!(working.spin_period, Some(WORKING_SPIN_PERIOD));

        let done = activity_status_visual(ActivityStatus::Done);
        assert_eq!(done.icon, IconName::StatusDone);
        assert_eq!(done.color, ColorToken::Success);
        assert_eq!(done.label, "Done");
        assert_eq!(done.spin_period, None);

        let needs_input = activity_status_visual(ActivityStatus::NeedsInput);
        assert_eq!(needs_input.icon, IconName::StatusNeedsInput);
        assert_eq!(needs_input.color, ColorToken::Danger);
        assert_eq!(needs_input.label, "Needs input");
        assert_eq!(needs_input.spin_period, None);
    }
}
