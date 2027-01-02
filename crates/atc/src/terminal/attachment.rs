//! Pure generation-gated Terminal tab attachment state machine (**Policy 4A**).
//!
//! Policy 4A lifecycle rules:
//! - Pre-existing Terminal tabs discovered in `DaemonSnapshot` start [`TerminalTabAttachment::Detached`]
//!   and lazily trigger `AttachTerminalTab` strictly on their first view (`on_viewed()`).
//! - Newly created Terminal tabs returned by `CreateTerminalTab` start immediately in
//!   [`TerminalTabAttachment::Attached`] with the daemon-bound generation and initial size.
//! - Once attached, the terminal stream remains attached and retained in client memory across tab
//!   and workspace switches until the tab is closed or its host machine disconnects (`on_disconnected()`).

use crate::{bridge::TerminalAttachmentGeneration, terminal::engine::TerminalGridSize};

/// Pure generation-gated attachment lifecycle state for one Terminal tab.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TerminalTabAttachment {
    /// Pre-existing tab not yet viewed (or reset after host disconnect).
    Detached,
    /// Single-flight `AttachTerminalTab` RPC is currently in flight.
    Attaching,
    /// Actively attached to a daemon terminal stream identified by `generation`.
    Attached {
        generation: TerminalAttachmentGeneration,
        last_sent_size: Option<TerminalGridSize>,
    },
    /// Previous `AttachTerminalTab` attempt failed; eligible to retry on the next view.
    Failed { reason: String },
}

impl TerminalTabAttachment {
    /// Initializes a pre-existing Terminal tab in [`Self::Detached`] (lazy attach on first view).
    pub const fn new_detached() -> Self {
        Self::Detached
    }

    /// Initializes a newly created Terminal tab directly in [`Self::Attached`] with the
    /// `generation` and `initial_size` sent in `CreateTerminalTab`.
    pub const fn new_attached(
        generation: TerminalAttachmentGeneration,
        initial_size: TerminalGridSize,
    ) -> Self {
        Self::Attached {
            generation,
            last_sent_size: Some(initial_size),
        }
    }

    /// Records that the user is viewing this Terminal tab.
    ///
    /// Returns `true` **if and only if** the caller should now dispatch an `AttachTerminalTab` RPC
    /// (transitioning `Detached` or `Failed` into `Attaching`). Repeated views while `Attaching`
    /// or `Attached` return `false` without altering state.
    pub fn on_viewed(&mut self) -> bool {
        match self {
            Self::Detached | Self::Failed { .. } => {
                *self = Self::Attaching;
                true
            },
            Self::Attaching | Self::Attached { .. } => false,
        }
    }

    /// Completes an in-flight `AttachTerminalTab` RPC with `generation`.
    ///
    /// Transitions `Attaching` -> `Attached { generation, last_sent_size: None }` and returns
    /// `true`. Returns `false` and ignores stale completions arriving after `on_disconnected()`
    /// or while already attached.
    pub fn on_attached(&mut self, generation: TerminalAttachmentGeneration) -> bool {
        if !matches!(self, Self::Attaching) {
            return false;
        }
        *self = Self::Attached {
            generation,
            last_sent_size: None,
        };
        true
    }

    /// Records that an in-flight `AttachTerminalTab` RPC failed with `reason`.
    ///
    /// Transitions `Attaching` -> `Failed { reason }`. Stale failures arriving after
    /// `on_disconnected()` or while already `Attached` are ignored.
    pub fn on_attach_failed(&mut self, reason: impl Into<String>) {
        if matches!(self, Self::Attaching) {
            *self = Self::Failed {
                reason: reason.into(),
            };
        }
    }

    /// Returns `true` **if and only if** this tab is currently [`Self::Attached`] with the exact
    /// matching `generation`, rejecting stale chunks from prior connections or superseded attaches.
    pub const fn accepts_output(&self, generation: TerminalAttachmentGeneration) -> bool {
        matches!(self, Self::Attached { generation: active, .. } if active.get() == generation.get())
    }

    /// Returns `true` **if and only if** this tab is [`Self::Attached`] and `size` differs from
    /// the most recently sent `last_sent_size` (or no size has been sent yet for this attachment).
    pub const fn needs_resize(&self, size: TerminalGridSize) -> bool {
        match self {
            Self::Attached {
                last_sent_size: Some(prev),
                ..
            } => prev.cols != size.cols || prev.rows != size.rows,
            Self::Attached {
                last_sent_size: None,
                ..
            } => true,
            Self::Detached | Self::Attaching | Self::Failed { .. } => false,
        }
    }

    /// Records that `ResizeTerminalTab` was dispatched for `size` while [`Self::Attached`].
    pub fn record_resize_sent(&mut self, size: TerminalGridSize) {
        if let Self::Attached { last_sent_size, .. } = self {
            *last_sent_size = Some(size);
        }
    }

    /// Resets any attachment state back to [`Self::Detached`] when the host machine disconnects.
    pub fn on_disconnected(&mut self) {
        *self = Self::Detached;
    }

    /// Returns the active [`TerminalAttachmentGeneration`] when [`Self::Attached`].
    pub const fn generation(&self) -> Option<TerminalAttachmentGeneration> {
        match self {
            Self::Attached { generation, .. } => Some(*generation),
            Self::Detached | Self::Attaching | Self::Failed { .. } => None,
        }
    }

    /// Returns the most recently sent [`TerminalGridSize`] when [`Self::Attached`].
    pub const fn last_sent_size(&self) -> Option<TerminalGridSize> {
        match self {
            Self::Attached { last_sent_size, .. } => *last_sent_size,
            Self::Detached | Self::Attaching | Self::Failed { .. } => None,
        }
    }

    /// Returns `true` strictly when in [`Self::Attached`].
    pub const fn is_attached(&self) -> bool {
        matches!(self, Self::Attached { .. })
    }

    /// Returns `true` strictly when in [`Self::Attaching`].
    pub const fn is_attaching(&self) -> bool {
        matches!(self, Self::Attaching)
    }

    /// Returns the failure message when in [`Self::Failed`].
    pub fn failure_reason(&self) -> Option<&str> {
        match self {
            Self::Failed { reason } => Some(reason.as_str()),
            Self::Detached | Self::Attaching | Self::Attached { .. } => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use {super::*, proptest::prelude::*};

    fn generation(raw: u64) -> TerminalAttachmentGeneration {
        TerminalAttachmentGeneration::new_for_test(raw)
    }

    #[test]
    fn lazy_attach_policy_4a_transitions_and_generation_gating() {
        let mut att = TerminalTabAttachment::new_detached();
        let size_a = TerminalGridSize::new(80, 24);
        let size_b = TerminalGridSize::new(120, 40);

        assert!(!att.is_attached());
        assert!(!att.is_attaching());
        assert!(!att.accepts_output(generation(1)));
        assert!(!att.needs_resize(size_a));
        assert!(!att.on_attached(generation(1)));

        // First view starts single-flight AttachTerminalTab.
        assert!(att.on_viewed());
        assert!(att.is_attaching());
        // Second view while in flight does NOT duplicate RPC.
        assert!(!att.on_viewed());
        assert!(!att.accepts_output(generation(1)));
        assert!(!att.needs_resize(size_a));

        // Completion binds generation 1 with `last_sent_size: None`.
        assert!(att.on_attached(generation(1)));
        assert!(att.is_attached());
        assert_eq!(att.generation(), Some(generation(1)));
        assert_eq!(att.last_sent_size(), None);
        assert!(att.accepts_output(generation(1)));
        assert!(!att.accepts_output(generation(2)));

        // Viewing again stays attached (Policy 4A retention).
        assert!(!att.on_viewed());
        assert!(!att.on_attached(generation(2)));

        // Resize deduplication.
        assert!(att.needs_resize(size_a));
        att.record_resize_sent(size_a);
        assert!(!att.needs_resize(size_a));
        assert!(att.needs_resize(size_b));
        att.record_resize_sent(size_b);
        assert!(!att.needs_resize(size_b));
        assert_eq!(att.last_sent_size(), Some(size_b));

        // Disconnect resets cleanly and invalidates prior generation output.
        att.on_disconnected();
        assert_eq!(att, TerminalTabAttachment::Detached);
        assert!(!att.accepts_output(generation(1)));
        assert!(!att.needs_resize(size_b));

        // Re-viewing after disconnect re-enters Attaching and binds a newer generation.
        assert!(att.on_viewed());
        assert!(att.on_attached(generation(2)));
        assert!(!att.accepts_output(generation(1)));
        assert!(att.accepts_output(generation(2)));
        assert!(att.needs_resize(size_b));
    }

    #[test]
    fn created_terminal_tab_starts_immediately_attached_with_initial_size() {
        let initial = TerminalGridSize::new(100, 30);
        let mut att = TerminalTabAttachment::new_attached(generation(7), initial);

        assert!(att.is_attached());
        assert_eq!(att.generation(), Some(generation(7)));
        assert_eq!(att.last_sent_size(), Some(initial));
        assert!(att.accepts_output(generation(7)));
        assert!(!att.accepts_output(generation(6)));
        assert!(!att.on_viewed());
        assert!(!att.needs_resize(initial));
        assert!(att.needs_resize(TerminalGridSize::new(100, 31)));
    }

    #[test]
    fn attach_failure_transitions_to_failed_and_retries_on_next_view() {
        let mut att = TerminalTabAttachment::new_detached();

        // Stale failure outside Attaching is ignored.
        att.on_attach_failed("stale");
        assert_eq!(att, TerminalTabAttachment::Detached);

        assert!(att.on_viewed());
        att.on_attach_failed("tab not found");
        assert_eq!(att.failure_reason(), Some("tab not found"));
        assert!(!att.accepts_output(generation(1)));
        assert!(!att.needs_resize(TerminalGridSize::new(80, 24)));

        // Re-viewing retries cleanly.
        assert!(att.on_viewed());
        assert!(att.is_attaching());
        assert_eq!(att.failure_reason(), None);

        // Disconnecting while Attaching discards any stale completion arriving afterward.
        att.on_disconnected();
        assert!(!att.on_attached(generation(5)));
        att.on_attach_failed("late error");
        assert_eq!(att, TerminalTabAttachment::Detached);
    }

    #[derive(Clone, Debug)]
    enum AttachmentAction {
        Viewed,
        Attached(u64),
        Failed,
        RecordResize(u16, u16),
        Disconnected,
    }

    fn action_strategy() -> impl Strategy<Value = AttachmentAction> {
        prop_oneof![
            Just(AttachmentAction::Viewed),
            (1u64..10).prop_map(AttachmentAction::Attached),
            Just(AttachmentAction::Failed),
            (1u16..200, 1u16..100).prop_map(|(c, r)| AttachmentAction::RecordResize(c, r)),
            Just(AttachmentAction::Disconnected),
        ]
    }

    proptest! {
        #[test]
        fn prop_attachment_invariants_hold_under_arbitrary_transition_sequences(
            start_attached in any::<bool>(),
            actions in prop::collection::vec(action_strategy(), 0..64),
        ) {
            let mut att = if start_attached {
                TerminalTabAttachment::new_attached(generation(1), TerminalGridSize::new(80, 24))
            } else {
                TerminalTabAttachment::new_detached()
            };

            for action in actions {
                match action {
                    AttachmentAction::Viewed => {
                        let was_detached_or_failed = matches!(
                            att,
                            TerminalTabAttachment::Detached | TerminalTabAttachment::Failed { .. }
                        );
                        let started = att.on_viewed();
                        prop_assert_eq!(started, was_detached_or_failed);
                    },
                    AttachmentAction::Attached(raw) => {
                        let was_attaching = att.is_attaching();
                        let accepted = att.on_attached(generation(raw));
                        prop_assert_eq!(accepted, was_attaching);
                        if accepted {
                            prop_assert!(att.accepts_output(generation(raw)));
                            prop_assert!(!att.accepts_output(generation(raw.wrapping_add(1))));
                            prop_assert_eq!(att.last_sent_size(), None);
                        }
                    },
                    AttachmentAction::Failed => {
                        let was_attaching = att.is_attaching();
                        att.on_attach_failed("err");
                        if was_attaching {
                            prop_assert_eq!(att.failure_reason(), Some("err"));
                        }
                    },
                    AttachmentAction::RecordResize(c, r) => {
                        let sz = TerminalGridSize::new(c, r);
                        att.record_resize_sent(sz);
                        if att.is_attached() {
                            prop_assert!(!att.needs_resize(sz));
                        }
                    },
                    AttachmentAction::Disconnected => {
                        att.on_disconnected();
                        prop_assert_eq!(&att, &TerminalTabAttachment::Detached);
                        prop_assert!(!att.is_attached());
                    },
                }

                // Global invariants: only Attached accepts output or requests resizes.
                if let Some(active_gen) = att.generation() {
                    prop_assert!(att.is_attached());
                    prop_assert!(att.accepts_output(active_gen));
                } else {
                    prop_assert!(!att.is_attached());
                    prop_assert!(!att.needs_resize(TerminalGridSize::new(80, 24)));
                    prop_assert!(!att.accepts_output(generation(1)));
                }
            }
        }
    }
}
