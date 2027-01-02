//! Pure generation- and attempt-gated Terminal tab attachment state machine (**Policy 4A**).
//!
//! Policy 4A lifecycle rules:
//! - Pre-existing Terminal tabs discovered in `DaemonSnapshot` start
//!   [`TerminalAttachmentPhase::Detached`] and lazily trigger `AttachTerminalTab` strictly on
//!   their first view (`on_viewed()`), returning a strictly monotonic [`AttachAttemptId`].
//! - Newly created Terminal tabs returned by `CreateTerminalTab` start immediately in
//!   [`TerminalAttachmentPhase::Attached`] with the daemon-bound generation and initial size.
//! - Once attached, the terminal stream remains attached and retained in client memory across tab
//!   and workspace switches until the tab is closed or its host machine disconnects
//!   (`on_disconnected()`).
//! - Monotonic [`AttachAttemptId`] tokens are never reset by `on_disconnected()`, guaranteeing
//!   that delayed `on_attached` or `on_attach_failed` completions from a pre-disconnect attach
//!   cannot overwrite or fail a newer in-flight attach attempt.

use crate::{bridge::TerminalAttachmentGeneration, terminal::engine::TerminalGridSize};

/// Complete PTY window geometry (`cols × rows` plus usable viewport pixel dimensions) tracked by
/// [`TerminalTabAttachment`] so sub-cell pixel resizes still trigger `ResizeTerminalTab`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct TerminalWindowSize {
    pub grid: TerminalGridSize,
    pub pixel_w: u16,
    pub pixel_h: u16,
}

impl TerminalWindowSize {
    /// Constructs a [`TerminalWindowSize`] from character-grid and usable pixel dimensions.
    pub const fn new(grid: TerminalGridSize, pixel_w: u16, pixel_h: u16) -> Self {
        Self {
            grid,
            pixel_w,
            pixel_h,
        }
    }

    /// Constructs a [`TerminalWindowSize`] from `grid` with `(0, 0)` pixel dimensions.
    pub const fn from_grid(grid: TerminalGridSize) -> Self {
        Self {
            grid,
            pixel_w: 0,
            pixel_h: 0,
        }
    }
}

/// Strictly monotonic identifier correlating one in-flight `AttachTerminalTab` RPC with its
/// [`TerminalTabAttachment`] state transitions.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AttachAttemptId(u64);

impl AttachAttemptId {
    /// Returns the underlying monotonic attempt number.
    pub const fn get(self) -> u64 {
        self.0
    }
}

/// Algebraic attachment lifecycle phase of one Terminal tab.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TerminalAttachmentPhase {
    /// Pre-existing tab not yet viewed (or reset after host disconnect).
    Detached,
    /// Single-flight `AttachTerminalTab` RPC is currently in flight under `attempt`.
    Attaching { attempt: AttachAttemptId },
    /// Actively attached to a daemon terminal stream identified by `generation`.
    Attached {
        generation: TerminalAttachmentGeneration,
        last_sent_size: Option<TerminalWindowSize>,
    },
    /// Previous `AttachTerminalTab` attempt failed; eligible to retry on the next view.
    Failed { reason: String },
}

/// Pure generation- and attempt-gated attachment state machine for one Terminal tab.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TerminalTabAttachment {
    phase: TerminalAttachmentPhase,
    next_attempt_id: u64,
}

impl TerminalTabAttachment {
    /// Initializes a pre-existing Terminal tab in [`TerminalAttachmentPhase::Detached`]
    /// (lazy attach on first view).
    pub const fn new_detached() -> Self {
        Self {
            phase: TerminalAttachmentPhase::Detached,
            next_attempt_id: 1,
        }
    }

    /// Initializes a newly created Terminal tab directly in [`TerminalAttachmentPhase::Attached`]
    /// with the `generation` and `initial_size` sent in `CreateTerminalTab`.
    pub const fn new_attached(
        generation: TerminalAttachmentGeneration,
        initial_size: TerminalWindowSize,
    ) -> Self {
        Self {
            phase: TerminalAttachmentPhase::Attached {
                generation,
                last_sent_size: Some(initial_size),
            },
            next_attempt_id: 1,
        }
    }

    /// Returns the current algebraic [`TerminalAttachmentPhase`].
    pub const fn phase(&self) -> &TerminalAttachmentPhase {
        &self.phase
    }

    /// Returns the active [`AttachAttemptId`] while in [`TerminalAttachmentPhase::Attaching`].
    pub const fn active_attempt(&self) -> Option<AttachAttemptId> {
        match self.phase {
            TerminalAttachmentPhase::Attaching { attempt } => Some(attempt),
            TerminalAttachmentPhase::Detached
            | TerminalAttachmentPhase::Attached { .. }
            | TerminalAttachmentPhase::Failed { .. } => None,
        }
    }

    /// Records that the user is viewing this Terminal tab.
    ///
    /// Returns `Some(attempt)` **if and only if** the caller should now dispatch an
    /// `AttachTerminalTab` RPC (transitioning `Detached` or `Failed` into
    /// `Attaching { attempt }`). Repeated views while `Attaching` or `Attached` return `None`
    /// without altering state.
    pub fn on_viewed(&mut self) -> Option<AttachAttemptId> {
        match self.phase {
            TerminalAttachmentPhase::Detached | TerminalAttachmentPhase::Failed { .. } => {
                let attempt = AttachAttemptId(self.next_attempt_id);
                self.next_attempt_id = self.next_attempt_id.wrapping_add(1);
                self.phase = TerminalAttachmentPhase::Attaching { attempt };
                Some(attempt)
            },
            TerminalAttachmentPhase::Attaching { .. }
            | TerminalAttachmentPhase::Attached { .. } => None,
        }
    }

    /// Completes the in-flight `AttachTerminalTab` RPC for `attempt` with `generation`.
    ///
    /// Transitions `Attaching { attempt }` -> `Attached { generation, last_sent_size: None }`
    /// strictly when `attempt` matches the currently active attempt, returning `true`. Stale
    /// completions from pre-disconnect or superseded attempts return `false` without mutating
    /// state.
    pub fn on_attached(
        &mut self,
        attempt: AttachAttemptId,
        generation: TerminalAttachmentGeneration,
    ) -> bool {
        if !matches!(
            self.phase,
            TerminalAttachmentPhase::Attaching { attempt: active } if active == attempt
        ) {
            return false;
        }
        self.phase = TerminalAttachmentPhase::Attached {
            generation,
            last_sent_size: None,
        };
        true
    }

    /// Records that the in-flight `AttachTerminalTab` RPC for `attempt` failed with `reason`.
    ///
    /// Transitions `Attaching { attempt }` -> `Failed { reason }` strictly when `attempt` matches
    /// the currently active attempt, returning `true`. Stale failures from superseded attempts
    /// return `false` without mutating state.
    pub fn on_attach_failed(
        &mut self,
        attempt: AttachAttemptId,
        reason: impl Into<String>,
    ) -> bool {
        if !matches!(
            self.phase,
            TerminalAttachmentPhase::Attaching { attempt: active } if active == attempt
        ) {
            return false;
        }
        self.phase = TerminalAttachmentPhase::Failed {
            reason: reason.into(),
        };
        true
    }

    /// Returns `true` **if and only if** this tab is currently [`TerminalAttachmentPhase::Attached`]
    /// with the exact matching `generation`, rejecting stale chunks from prior connections or
    /// superseded attaches.
    pub const fn accepts_output(&self, generation: TerminalAttachmentGeneration) -> bool {
        matches!(
            self.phase,
            TerminalAttachmentPhase::Attached { generation: active, .. }
                if active.get() == generation.get()
        )
    }

    /// Returns `true` **if and only if** this tab is [`TerminalAttachmentPhase::Attached`] and
    /// `size` (either grid dimensions or usable pixel dimensions) differs from the most recently
    /// sent `last_sent_size` (or no size has been sent yet for this attachment).
    pub const fn needs_resize(&self, size: TerminalWindowSize) -> bool {
        match self.phase {
            TerminalAttachmentPhase::Attached {
                last_sent_size: Some(prev),
                ..
            } => {
                prev.grid.cols != size.grid.cols
                    || prev.grid.rows != size.grid.rows
                    || prev.pixel_w != size.pixel_w
                    || prev.pixel_h != size.pixel_h
            },
            TerminalAttachmentPhase::Attached {
                last_sent_size: None,
                ..
            } => true,
            TerminalAttachmentPhase::Detached
            | TerminalAttachmentPhase::Attaching { .. }
            | TerminalAttachmentPhase::Failed { .. } => false,
        }
    }

    /// Records that `ResizeTerminalTab` was dispatched for `size` while
    /// [`TerminalAttachmentPhase::Attached`].
    pub fn record_resize_sent(&mut self, size: TerminalWindowSize) {
        if let TerminalAttachmentPhase::Attached { last_sent_size, .. } = &mut self.phase {
            *last_sent_size = Some(size);
        }
    }

    /// Resets the attachment phase back to [`TerminalAttachmentPhase::Detached`] when the host
    /// machine disconnects, preserving the monotonic [`AttachAttemptId`] counter.
    pub fn on_disconnected(&mut self) {
        self.phase = TerminalAttachmentPhase::Detached;
    }

    /// Returns the active [`TerminalAttachmentGeneration`] when
    /// [`TerminalAttachmentPhase::Attached`].
    pub const fn generation(&self) -> Option<TerminalAttachmentGeneration> {
        match self.phase {
            TerminalAttachmentPhase::Attached { generation, .. } => Some(generation),
            TerminalAttachmentPhase::Detached
            | TerminalAttachmentPhase::Attaching { .. }
            | TerminalAttachmentPhase::Failed { .. } => None,
        }
    }

    /// Returns the most recently sent [`TerminalWindowSize`] when
    /// [`TerminalAttachmentPhase::Attached`].
    pub const fn last_sent_size(&self) -> Option<TerminalWindowSize> {
        match self.phase {
            TerminalAttachmentPhase::Attached { last_sent_size, .. } => last_sent_size,
            TerminalAttachmentPhase::Detached
            | TerminalAttachmentPhase::Attaching { .. }
            | TerminalAttachmentPhase::Failed { .. } => None,
        }
    }

    /// Returns `true` strictly when in [`TerminalAttachmentPhase::Attached`].
    pub const fn is_attached(&self) -> bool {
        matches!(self.phase, TerminalAttachmentPhase::Attached { .. })
    }

    /// Returns `true` strictly when in [`TerminalAttachmentPhase::Attaching`].
    pub const fn is_attaching(&self) -> bool {
        matches!(self.phase, TerminalAttachmentPhase::Attaching { .. })
    }

    /// Returns `true` strictly when in [`TerminalAttachmentPhase::Detached`].
    pub const fn is_detached(&self) -> bool {
        matches!(self.phase, TerminalAttachmentPhase::Detached)
    }

    /// Returns the failure message when in [`TerminalAttachmentPhase::Failed`].
    pub fn failure_reason(&self) -> Option<&str> {
        match &self.phase {
            TerminalAttachmentPhase::Failed { reason } => Some(reason.as_str()),
            TerminalAttachmentPhase::Detached
            | TerminalAttachmentPhase::Attaching { .. }
            | TerminalAttachmentPhase::Attached { .. } => None,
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
        let size_a = TerminalWindowSize::new(TerminalGridSize::new(80, 24), 640, 384);
        let size_a_subpixel = TerminalWindowSize::new(TerminalGridSize::new(80, 24), 644, 384);
        let size_b = TerminalWindowSize::new(TerminalGridSize::new(120, 40), 960, 640);

        assert!(att.is_detached());
        assert!(!att.is_attached());
        assert!(!att.is_attaching());
        assert_eq!(att.active_attempt(), None);
        assert!(!att.accepts_output(generation(1)));
        assert!(!att.needs_resize(size_a));
        assert!(!att.on_attached(AttachAttemptId(1), generation(1)));

        // First view starts single-flight AttachTerminalTab with attempt #1.
        let attempt_1 = att.on_viewed();
        assert_eq!(attempt_1, Some(AttachAttemptId(1)));
        let Some(attempt_1) = attempt_1 else {
            return;
        };
        assert_eq!(attempt_1.get(), 1);
        assert!(att.is_attaching());
        assert_eq!(att.active_attempt(), Some(attempt_1));

        // Second view while in flight does NOT duplicate RPC.
        assert_eq!(att.on_viewed(), None);
        assert!(!att.accepts_output(generation(1)));
        assert!(!att.needs_resize(size_a));

        // Completion binds generation 1 with `last_sent_size: None`.
        assert!(att.on_attached(attempt_1, generation(1)));
        assert!(att.is_attached());
        assert_eq!(att.active_attempt(), None);
        assert_eq!(att.generation(), Some(generation(1)));
        assert_eq!(att.last_sent_size(), None);
        assert!(att.accepts_output(generation(1)));
        assert!(!att.accepts_output(generation(2)));

        // Viewing again stays attached (Policy 4A retention).
        assert_eq!(att.on_viewed(), None);
        assert!(!att.on_attached(attempt_1, generation(2)));

        // Resize deduplication compares both grid and pixel dimensions.
        assert!(att.needs_resize(size_a));
        att.record_resize_sent(size_a);
        assert!(!att.needs_resize(size_a));
        assert!(att.needs_resize(size_a_subpixel));
        att.record_resize_sent(size_a_subpixel);
        assert!(!att.needs_resize(size_a_subpixel));
        assert!(att.needs_resize(size_b));
        att.record_resize_sent(size_b);
        assert!(!att.needs_resize(size_b));
        assert_eq!(att.last_sent_size(), Some(size_b));

        // Disconnect resets phase to Detached without resetting monotonic attempt IDs.
        att.on_disconnected();
        assert_eq!(att.phase(), &TerminalAttachmentPhase::Detached);
        assert!(!att.accepts_output(generation(1)));
        assert!(!att.needs_resize(size_b));

        // Re-viewing after disconnect allocates a strictly newer attempt ID (#2).
        let attempt_2 = att.on_viewed();
        assert_eq!(attempt_2, Some(AttachAttemptId(2)));
        let Some(attempt_2) = attempt_2 else {
            return;
        };
        assert!(att.on_attached(attempt_2, generation(2)));
        assert!(!att.accepts_output(generation(1)));
        assert!(att.accepts_output(generation(2)));
        assert!(att.needs_resize(size_b));
    }

    #[test]
    fn delayed_replies_from_pre_disconnect_attempt_cannot_clobber_new_attach() {
        let mut att = TerminalTabAttachment::new_detached();

        // Start attach A.
        let Some(attempt_a) = att.on_viewed() else {
            panic!("expected initial attach attempt A");
        };
        assert_eq!(att.active_attempt(), Some(attempt_a));

        // Disconnect mid-flight, then reconnect and start attach B.
        att.on_disconnected();
        let Some(attempt_b) = att.on_viewed() else {
            panic!("expected post-reconnect attach attempt B");
        };
        assert_ne!(attempt_a, attempt_b);
        assert_eq!(att.active_attempt(), Some(attempt_b));

        // Delayed success from A must be rejected and MUST NOT install A's generation.
        assert!(!att.on_attached(attempt_a, generation(10)));
        assert!(att.is_attaching());
        assert_eq!(att.active_attempt(), Some(attempt_b));
        assert_eq!(att.generation(), None);
        assert!(!att.accepts_output(generation(10)));

        // Delayed failure from A must be rejected and MUST NOT mark B as Failed.
        assert!(!att.on_attach_failed(attempt_a, "old connection dropped"));
        assert!(att.is_attaching());
        assert_eq!(att.active_attempt(), Some(attempt_b));
        assert_eq!(att.failure_reason(), None);

        // B's completion succeeds, accepts B's output, and rejects A's output.
        assert!(att.on_attached(attempt_b, generation(20)));
        assert!(att.is_attached());
        assert_eq!(att.generation(), Some(generation(20)));
        assert!(att.accepts_output(generation(20)));
        assert!(!att.accepts_output(generation(10)));
    }

    #[test]
    fn created_terminal_tab_starts_immediately_attached_with_initial_size() {
        let initial = TerminalWindowSize::new(TerminalGridSize::new(100, 30), 800, 480);
        let mut att = TerminalTabAttachment::new_attached(generation(7), initial);

        assert!(att.is_attached());
        assert_eq!(att.generation(), Some(generation(7)));
        assert_eq!(att.last_sent_size(), Some(initial));
        assert!(att.accepts_output(generation(7)));
        assert!(!att.accepts_output(generation(6)));
        assert_eq!(att.on_viewed(), None);
        assert!(!att.needs_resize(initial));
        assert!(att.needs_resize(TerminalWindowSize::new(
            TerminalGridSize::new(100, 30),
            805,
            480
        )));
        assert!(att.needs_resize(TerminalWindowSize::new(
            TerminalGridSize::new(100, 30),
            800,
            485
        )));
        assert!(att.needs_resize(TerminalWindowSize::new(
            TerminalGridSize::new(100, 31),
            800,
            480
        )));
    }

    #[test]
    fn attach_failure_transitions_to_failed_and_retries_on_next_view() {
        let mut att = TerminalTabAttachment::new_detached();

        // Stale failure outside Attaching is ignored.
        assert!(!att.on_attach_failed(AttachAttemptId(1), "stale"));
        assert!(att.is_detached());

        let Some(attempt_1) = att.on_viewed() else {
            panic!("expected attempt 1");
        };
        assert!(att.on_attach_failed(attempt_1, "tab not found"));
        assert_eq!(att.failure_reason(), Some("tab not found"));
        assert!(!att.accepts_output(generation(1)));
        assert!(!att.needs_resize(TerminalWindowSize::from_grid(TerminalGridSize::new(80, 24))));

        // Re-viewing retries cleanly with a fresh attempt ID.
        let Some(attempt_2) = att.on_viewed() else {
            panic!("expected retry attempt 2");
        };
        assert!(attempt_2.get() > attempt_1.get());
        assert!(att.is_attaching());
        assert_eq!(att.failure_reason(), None);

        // Disconnecting while Attaching discards any late completion or failure for attempt_2.
        att.on_disconnected();
        assert!(!att.on_attached(attempt_2, generation(5)));
        assert!(!att.on_attach_failed(attempt_2, "late error"));
        assert!(att.is_detached());
    }

    #[derive(Clone, Debug)]
    enum AttachmentAction {
        Viewed,
        /// Deliver `on_attached` using either the active attempt or a previously seen stale attempt.
        Attached {
            attempt_idx: usize,
            gen_raw: u64,
        },
        /// Deliver `on_attach_failed` using either the active attempt or a stale attempt.
        Failed {
            attempt_idx: usize,
        },
        RecordResize(u16, u16, u16, u16),
        Disconnected,
    }

    fn action_strategy() -> impl Strategy<Value = AttachmentAction> {
        prop_oneof![
            Just(AttachmentAction::Viewed),
            (0usize..8, 1u64..10).prop_map(|(attempt_idx, gen_raw)| AttachmentAction::Attached {
                attempt_idx,
                gen_raw,
            }),
            (0usize..8).prop_map(|attempt_idx| AttachmentAction::Failed { attempt_idx }),
            (1u16..200, 1u16..100, 0u16..2000, 0u16..2000)
                .prop_map(|(c, r, pw, ph)| AttachmentAction::RecordResize(c, r, pw, ph)),
            Just(AttachmentAction::Disconnected),
        ]
    }

    proptest! {
        #[test]
        fn prop_attachment_invariants_and_attempt_isolation_hold_under_arbitrary_sequences(
            start_attached in any::<bool>(),
            actions in prop::collection::vec(action_strategy(), 0..64),
        ) {
            let mut att = if start_attached {
                TerminalTabAttachment::new_attached(
                    generation(1),
                    TerminalWindowSize::from_grid(TerminalGridSize::new(80, 24)),
                )
            } else {
                TerminalTabAttachment::new_detached()
            };
            let mut seen_attempts: Vec<AttachAttemptId> = vec![AttachAttemptId(999)];

            for action in actions {
                match action {
                    AttachmentAction::Viewed => {
                        let was_detached_or_failed = matches!(
                            att.phase(),
                            TerminalAttachmentPhase::Detached
                                | TerminalAttachmentPhase::Failed { .. }
                        );
                        let started = att.on_viewed();
                        prop_assert_eq!(started.is_some(), was_detached_or_failed);
                        if let Some(attempt) = started {
                            prop_assert!(!seen_attempts.contains(&attempt));
                            seen_attempts.push(attempt);
                        }
                    },
                    AttachmentAction::Attached {
                        attempt_idx,
                        gen_raw,
                    } => {
                        let target = seen_attempts[attempt_idx % seen_attempts.len()];
                        let expected_accept = att.active_attempt() == Some(target);
                        let accepted = att.on_attached(target, generation(gen_raw));
                        prop_assert_eq!(accepted, expected_accept);
                        if accepted {
                            prop_assert!(att.accepts_output(generation(gen_raw)));
                            prop_assert!(!att.accepts_output(generation(gen_raw.wrapping_add(1))));
                            prop_assert_eq!(att.last_sent_size(), None);
                        }
                    },
                    AttachmentAction::Failed { attempt_idx } => {
                        let target = seen_attempts[attempt_idx % seen_attempts.len()];
                        let expected_fail = att.active_attempt() == Some(target);
                        let failed = att.on_attach_failed(target, "err");
                        prop_assert_eq!(failed, expected_fail);
                        if failed {
                            prop_assert_eq!(att.failure_reason(), Some("err"));
                        }
                    },
                    AttachmentAction::RecordResize(c, r, pw, ph) => {
                        let sz = TerminalWindowSize::new(TerminalGridSize::new(c, r), pw, ph);
                        att.record_resize_sent(sz);
                        if att.is_attached() {
                            prop_assert!(!att.needs_resize(sz));
                            let px_bump = TerminalWindowSize::new(
                                sz.grid,
                                pw.wrapping_add(1),
                                ph,
                            );
                            prop_assert!(att.needs_resize(px_bump));
                        }
                    },
                    AttachmentAction::Disconnected => {
                        att.on_disconnected();
                        prop_assert!(att.is_detached());
                        prop_assert!(!att.is_attached());
                        prop_assert_eq!(att.active_attempt(), None);
                    },
                }

                // Global invariants: only Attached accepts output or requests resizes.
                if let Some(active_gen) = att.generation() {
                    prop_assert!(att.is_attached());
                    prop_assert!(att.accepts_output(active_gen));
                    prop_assert_eq!(att.active_attempt(), None);
                } else {
                    prop_assert!(!att.is_attached());
                    prop_assert!(!att.needs_resize(TerminalWindowSize::from_grid(
                        TerminalGridSize::new(80, 24)
                    )));
                    prop_assert!(!att.accepts_output(generation(1)));
                }
            }
        }
    }
}
