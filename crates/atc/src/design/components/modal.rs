use {
    crate::design::{
        components::{
            ClickHandler, active_theme, apply_text_style,
            button::{Button, ButtonTone, IconButton},
        },
        theme::ColorToken,
        tokens::{Elevation, LayoutMetric, Radius, Space, Stroke},
        typography::{FontRole, TypeScale, TypeWeight},
    },
    gpui::{
        App, ClickEvent, InteractiveElement, IntoElement, ParentElement, RenderOnce, SharedString,
        StatefulInteractiveElement, Styled, Window, div,
    },
    std::rc::Rc,
};

/// Confirmation action polarity for [`ConfirmationModal`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum ModalTone {
    /// Standard accent confirmation action.
    #[default]
    Primary,
    /// Destructive danger confirmation action (e.g., `Discard changes`).
    Danger,
}

impl ModalTone {
    /// Maps this modal tone to the corresponding confirm [`ButtonTone`].
    pub const fn confirm_button_tone(self) -> ButtonTone {
        match self {
            Self::Primary => ButtonTone::Primary,
            Self::Danger => ButtonTone::Danger,
        }
    }
}

type SharedClickHandler = Rc<dyn Fn(&ClickEvent, &mut Window, &mut App) + 'static>;

/// Centered confirmation dialog over `theme.scrim_backdrop()` implementing
/// `13 · Modal — Discard Unsaved Changes Confirmation` on `Page 2` of `design/atc.fig`.
#[derive(IntoElement)]
pub struct ConfirmationModal {
    id_prefix: SharedString,
    title: SharedString,
    body: SharedString,
    cancel_label: SharedString,
    confirm_label: SharedString,
    tone: ModalTone,
    on_cancel: Option<SharedClickHandler>,
    on_confirm: Option<ClickHandler>,
}

impl ConfirmationModal {
    /// Creates a [`ConfirmationModal`] with `title`, `body`, and `confirm_label` (`Cancel` defaults to `"Cancel"`).
    pub fn new(
        id_prefix: impl Into<SharedString>,
        title: impl Into<SharedString>,
        body: impl Into<SharedString>,
        confirm_label: impl Into<SharedString>,
    ) -> Self {
        Self {
            id_prefix: id_prefix.into(),
            title: title.into(),
            body: body.into(),
            cancel_label: SharedString::new_static("Cancel"),
            confirm_label: confirm_label.into(),
            tone: ModalTone::Primary,
            on_cancel: None,
            on_confirm: None,
        }
    }

    /// Overrides the cancel button label (defaults to `"Cancel"`).
    pub fn cancel_label(mut self, label: impl Into<SharedString>) -> Self {
        self.cancel_label = label.into();
        self
    }

    /// Sets the [`ModalTone`] (`Primary` or `Danger`).
    pub const fn tone(mut self, tone: ModalTone) -> Self {
        self.tone = tone;
        self
    }

    /// Registers a handler invoked when clicking the backdrop scrim, top-right close button, or `Cancel` button.
    pub fn on_cancel(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_cancel = Some(Rc::new(handler));
        self
    }

    /// Registers a handler invoked when clicking the confirm button.
    pub fn on_confirm(
        mut self,
        handler: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_confirm = Some(Box::new(handler));
        self
    }
}

impl RenderOnce for ConfirmationModal {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = active_theme(cx);
        let scrim_id = SharedString::from(format!("{}-scrim", self.id_prefix));
        let card_id = SharedString::from(format!("{}-card", self.id_prefix));
        let close_id = SharedString::from(format!("{}-close", self.id_prefix));
        let cancel_id = SharedString::from(format!("{}-cancel", self.id_prefix));
        let confirm_id = SharedString::from(format!("{}-confirm", self.id_prefix));

        let mut close_button = IconButton::close(close_id);
        let mut cancel_button =
            Button::new(cancel_id, self.cancel_label).tone(ButtonTone::Secondary);
        if let Some(cancel) = self.on_cancel.clone() {
            let cancel_for_close = cancel.clone();
            close_button = close_button.on_click(move |event, window, cx| {
                cancel_for_close(event, window, cx);
            });
            cancel_button = cancel_button.on_click(move |event, window, cx| {
                cancel(event, window, cx);
            });
        }

        let mut confirm_button =
            Button::new(confirm_id, self.confirm_label).tone(self.tone.confirm_button_tone());
        if let Some(confirm) = self.on_confirm {
            confirm_button = confirm_button.on_click(move |event, window, cx| {
                confirm(event, window, cx);
            });
        }

        let header = div()
            .w_full()
            .h(LayoutMetric::ControlH.px())
            .flex()
            .flex_row()
            .items_center()
            .justify_between()
            .child(
                apply_text_style(
                    div(),
                    &theme,
                    FontRole::Ui,
                    TypeScale::Lg,
                    TypeWeight::Medium,
                )
                .text_color(theme.color(ColorToken::Ink))
                .child(self.title),
            )
            .child(close_button);

        let body = apply_text_style(
            div(),
            &theme,
            FontRole::Ui,
            TypeScale::Md,
            TypeWeight::Regular,
        )
        .line_height(TypeScale::Md.relaxed_line_height())
        .text_color(theme.color(ColorToken::InkMuted))
        .child(self.body);

        let actions = div()
            .w_full()
            .flex()
            .flex_row()
            .items_center()
            .justify_end()
            .gap(Space::Space2.px())
            .child(cancel_button)
            .child(confirm_button);

        let card = div()
            .id(card_id)
            .w(LayoutMetric::ConfirmModalW.px())
            .p(Space::Space4.px())
            .gap(Space::Space4.px())
            .rounded(Radius::Default.px())
            .border(Stroke::Thin.px())
            .border_color(theme.color(ColorToken::Border))
            .bg(theme.color(ColorToken::SurfaceRaised))
            .shadow(theme.elevation(Elevation::Floating))
            .flex()
            .flex_col()
            .on_click(|_event, _window, cx| {
                cx.stop_propagation();
            })
            .child(header)
            .child(body)
            .child(actions);

        let mut backdrop = div()
            .id(scrim_id)
            .absolute()
            .inset_0()
            .bg(theme.scrim_backdrop())
            .flex()
            .items_center()
            .justify_center()
            .child(card);

        if let Some(cancel) = self.on_cancel {
            backdrop = backdrop.on_click(move |event, window, cx| {
                cancel(event, window, cx);
            });
        }
        backdrop
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn modal_tone_maps_to_expected_confirm_button_tone() {
        assert_eq!(ModalTone::default(), ModalTone::Primary);
        assert_eq!(
            ModalTone::Primary.confirm_button_tone(),
            ButtonTone::Primary
        );
        assert_eq!(ModalTone::Danger.confirm_button_tone(), ButtonTone::Danger);
    }
}
