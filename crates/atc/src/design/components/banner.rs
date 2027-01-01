use {
    crate::design::{
        components::{ClickHandler, active_theme, apply_text_style, render_icon},
        icons::IconName,
        theme::ColorToken,
        tokens::{Elevation, LayoutMetric, Radius, Space, Stroke},
        typography::{FontRole, TypeScale, TypeWeight},
    },
    core::time::Duration,
    gpui::{
        App, ClickEvent, ElementId, InteractiveElement, IntoElement, ParentElement, RenderOnce,
        SharedString, StatefulInteractiveElement, Styled, Window, div,
    },
    std::time::Instant,
};

/// Passive `Info` banner auto-dismiss duration (`2.5` seconds) per Section `5.4.4` of `docs/spec.md`.
pub const INFO_AUTO_DISMISS: Duration = Duration::from_millis(2_500);

/// Passive `Error` banner auto-dismiss duration (`6.0` seconds) per Section `5.4.4` of `docs/spec.md`.
pub const ERROR_AUTO_DISMISS: Duration = Duration::from_secs(6);

/// Polarity of a passive notification banner matching `UI/Banner` in `design/atc.fig`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum BannerKind {
    /// Positive passive confirmation (e.g., clipboard copy).
    Info,
    /// Asynchronous or daemon-rejected background error.
    Error,
}

impl BannerKind {
    /// Returns the spec-defined auto-dismiss duration for this banner kind.
    pub const fn auto_dismiss_duration(self) -> Duration {
        match self {
            Self::Info => INFO_AUTO_DISMISS,
            Self::Error => ERROR_AUTO_DISMISS,
        }
    }
}

/// Pure resolved semantic tokens for [`NotificationBanner`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BannerStyle {
    pub bg: ColorToken,
    pub border: ColorToken,
    pub text: ColorToken,
    pub icon: IconName,
}

/// Resolves semantic tokens and icon for `UI/Banner` matching `design/atc.fig`.
pub const fn resolve_banner_style(kind: BannerKind) -> BannerStyle {
    match kind {
        BannerKind::Info => BannerStyle {
            bg: ColorToken::SuccessSoft,
            border: ColorToken::Success,
            text: ColorToken::Success,
            icon: IconName::StatusDone,
        },
        BannerKind::Error => BannerStyle {
            bg: ColorToken::DangerSoft,
            border: ColorToken::Danger,
            text: ColorToken::Danger,
            icon: IconName::StatusNeedsInput,
        },
    }
}

/// Active banner payload managed by [`BannerSlot`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BannerMessage {
    pub id: u64,
    pub kind: BannerKind,
    pub text: String,
    pub expires_at: Instant,
}

/// Pure single-slot passive banner state machine enforcing replacement semantics.
///
/// Per Section `5.4.4` of `docs/spec.md`, triggering a new passive banner always
/// replaces any currently visible banner rather than stacking multiple banners.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BannerSlot {
    next_id: u64,
    active: Option<BannerMessage>,
}

impl BannerSlot {
    /// Creates an empty [`BannerSlot`].
    pub const fn new() -> Self {
        Self {
            next_id: 0,
            active: None,
        }
    }

    /// Pushes a new passive banner at monotonic timestamp `now`, replacing any
    /// currently displayed banner and returning the newly installed message.
    pub fn push(&mut self, kind: BannerKind, text: &str, now: Instant) -> &BannerMessage {
        self.next_id = self.next_id.wrapping_add(1);
        let message = BannerMessage {
            id: self.next_id,
            kind,
            text: text.to_owned(),
            expires_at: now + kind.auto_dismiss_duration(),
        };
        self.active.insert(message)
    }

    /// Returns the currently displayed banner, if any.
    pub const fn active(&self) -> Option<&BannerMessage> {
        self.active.as_ref()
    }

    /// Dismisses the active banner unconditionally, returning it if one was active.
    pub fn dismiss(&mut self) -> Option<BannerMessage> {
        self.active.take()
    }

    /// Dismisses the active banner only if its `id` matches, preventing an expired
    /// timer from dismissing a newer replacement banner.
    pub fn dismiss_if_id(&mut self, id: u64) -> bool {
        if self.active.as_ref().is_some_and(|msg| msg.id == id) {
            self.active = None;
            true
        } else {
            false
        }
    }

    /// Clears the active banner if `now >= active.expires_at`.
    pub fn expire(&mut self, now: Instant) -> bool {
        if self
            .active
            .as_ref()
            .is_some_and(|msg| now >= msg.expires_at)
        {
            self.active = None;
            true
        } else {
            false
        }
    }
}

/// Passive floating notification banner implementing `UI/Banner`.
#[derive(IntoElement)]
pub struct NotificationBanner {
    id: ElementId,
    kind: BannerKind,
    text: SharedString,
    on_dismiss: Option<ClickHandler>,
}

impl NotificationBanner {
    /// Creates a [`NotificationBanner`] of `kind` displaying `text`.
    pub fn new(id: impl Into<ElementId>, kind: BannerKind, text: impl Into<SharedString>) -> Self {
        Self {
            id: id.into(),
            kind,
            text: text.into(),
            on_dismiss: None,
        }
    }

    /// Creates a [`NotificationBanner`] directly from an active [`BannerMessage`].
    pub fn from_message(id: impl Into<ElementId>, message: &BannerMessage) -> Self {
        Self::new(id, message.kind, message.text.clone())
    }

    /// Registers a click-to-dismiss handler.
    pub fn on_dismiss(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_dismiss = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for NotificationBanner {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = active_theme(cx);
        let style = resolve_banner_style(self.kind);
        let text_color = theme.color(style.text);

        let mut root = apply_text_style(
            div().id(self.id),
            &theme,
            FontRole::Ui,
            TypeScale::Md,
            TypeWeight::Medium,
        )
        .min_h(LayoutMetric::BannerH.px())
        .px(Space::Space3.px())
        .py(Space::Space2.px())
        .gap(Space::Space2.px())
        .rounded(Radius::Default.px())
        .border(Stroke::Thin.px())
        .border_color(theme.color(style.border))
        .bg(theme.color(style.bg))
        .text_color(text_color)
        .shadow(theme.elevation(Elevation::Floating))
        .flex()
        .flex_row()
        .items_center()
        .child(render_icon(style.icon, text_color))
        .child(self.text);

        if let Some(handler) = self.on_dismiss {
            root = root.cursor_pointer().on_click(move |event, window, cx| {
                handler(event, window, cx);
            });
        }
        root
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn banner_durations_and_styles_match_spec_and_design_fig() {
        assert_eq!(
            BannerKind::Info.auto_dismiss_duration(),
            Duration::from_millis(2_500)
        );
        assert_eq!(
            BannerKind::Error.auto_dismiss_duration(),
            Duration::from_secs(6)
        );

        let info = resolve_banner_style(BannerKind::Info);
        assert_eq!(info.bg, ColorToken::SuccessSoft);
        assert_eq!(info.border, ColorToken::Success);
        assert_eq!(info.text, ColorToken::Success);
        assert_eq!(info.icon, IconName::StatusDone);

        let err = resolve_banner_style(BannerKind::Error);
        assert_eq!(err.bg, ColorToken::DangerSoft);
        assert_eq!(err.border, ColorToken::Danger);
        assert_eq!(err.text, ColorToken::Danger);
        assert_eq!(err.icon, IconName::StatusNeedsInput);
    }

    #[test]
    fn banner_slot_replaces_existing_banner_and_guards_stale_timer_dismissals() {
        let t0 = Instant::now();
        let mut slot = BannerSlot::new();
        assert!(slot.active().is_none());

        let first_id = slot.push(BannerKind::Info, "Copied to clipboard", t0).id;
        assert_eq!(
            slot.active().map(|m| (m.id, m.kind, m.text.as_str())),
            Some((first_id, BannerKind::Info, "Copied to clipboard"))
        );

        // Just before 2.5s it must remain visible.
        assert!(!slot.expire(t0 + Duration::from_millis(2_499)));
        assert!(slot.active().is_some());

        // Pushing a second banner replaces the first instead of stacking.
        let t1 = t0 + Duration::from_secs(1);
        let second_id = slot
            .push(BannerKind::Error, "Daemon rejected CloseWorkspace", t1)
            .id;
        assert_ne!(first_id, second_id);
        assert_eq!(
            slot.active().map(|m| (m.id, m.kind, m.text.as_str())),
            Some((
                second_id,
                BannerKind::Error,
                "Daemon rejected CloseWorkspace"
            ))
        );

        // Stale timer callback for `first_id` must not dismiss the replacement banner.
        assert!(!slot.dismiss_if_id(first_id));
        assert!(slot.active().is_some());

        // Passing the first banner's original expiry (t0 + 2.5s) must not expire the replacement.
        assert!(!slot.expire(t0 + Duration::from_millis(2_500)));
        assert!(slot.active().is_some());

        // At t1 + 6.0s the replacement error banner expires cleanly.
        assert!(slot.expire(t1 + Duration::from_secs(6)));
        assert!(slot.active().is_none());

        // Click-to-dismiss clears active banner immediately.
        let third_id = slot
            .push(BannerKind::Info, "Saved", t1 + Duration::from_secs(7))
            .id;
        assert!(slot.dismiss_if_id(third_id));
        assert!(slot.active().is_none());
        assert!(slot.dismiss().is_none());
    }
}
