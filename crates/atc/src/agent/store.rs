//! Pure, sans-GPUI sequence-ordered Agent timeline state machine, per-tab UI state store, and
//! conversation-turn view-model projection.
//!
//! Coordinates `GetAgentTabState` loading with live `DaemonEvent::AgentUpdated` streaming:
//! - While a tab is [`AgentTabLoadPhase::Loading`], incoming `(SeqNo, AgentUpdate)` deltas are
//!   buffered up to [`MAX_PENDING_AGENT_UPDATES`].
//! - Upon [`AgentTabStore::complete_load`], stale [`AgentLoadAttemptId`] responses are rejected;
//!   if the buffer overflowed, the session resets to [`AgentTabLoadPhase::Unloaded`] and returns
//!   [`AgentLoadCompletion::NeedsReload`]; otherwise buffered deltas with `seq <= snapshot_seq`
//!   are discarded and deltas with `seq > snapshot_seq` are sorted by `SeqNo` and reduced via
//!   [`atc_protocol::apply_agent_update`].
//! - While [`AgentTabLoadPhase::Loaded`], live deltas with `seq <= applied_seq` are ignored as
//!   duplicates and deltas with `seq > applied_seq` are reduced in place (resetting to `Unloaded`
//!   and returning [`AgentEventOutcome::NeedsReload`] on any reducer failure).
//! - Disconnects, reconnects, and snapshot resynchronizations reset loaded transcript state and
//!   in-flight prompt/cancel flags while preserving unsent multi-line composer drafts, per-entry
//!   thought/tool-call expansion state, sticky-bottom preference, and monotonic attempt counters.

use {
    crate::{
        app::{AppState, AppUpdateEffects, MachineReplica, MultiLineTextState, TabKey},
        bridge::SequencedAgentTabState,
    },
    atc_protocol::{
        ActivityStatus, AgentTabSnapshot, AgentTimelineEntry, AgentUpdate, MachineName, SeqNo,
        apply_agent_update,
    },
    core::fmt,
    std::{
        collections::{BTreeMap, BTreeSet, VecDeque},
        mem,
    },
};

/// Maximum in-flight `(SeqNo, AgentUpdate)` deltas buffered per tab while `GetAgentTabState` is
/// in flight before marking the load overflowed and requiring a clean reload.
pub const MAX_PENDING_AGENT_UPDATES: usize = 2_048;

/// Strictly monotonic identifier correlating one in-flight `GetAgentTabState` RPC with its
/// [`AgentTabSession`] state transitions.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AgentLoadAttemptId(u64);

impl AgentLoadAttemptId {
    /// Returns the underlying monotonic attempt number.
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for AgentLoadAttemptId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Public algebraic transcript load lifecycle phase of one `Agent` tab.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AgentTabLoadPhase {
    /// Transcript has not been loaded yet (or was invalidated on disconnect, resync, or error).
    Unloaded,
    /// Single-flight `GetAgentTabState` RPC is in flight under `attempt`.
    Loading {
        attempt: AgentLoadAttemptId,
        pending_count: usize,
        overflowed: bool,
    },
    /// Transcript is loaded and synchronized through `applied_seq`.
    Loaded { applied_seq: SeqNo },
    /// Previous `GetAgentTabState` RPC failed with `reason`.
    Failed { reason: String },
}

/// Disposition returned by [`AgentTabStore::complete_load`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum AgentLoadCompletion {
    /// Active attempt completed and all post-snapshot deltas applied cleanly.
    Loaded,
    /// Pending delta buffer overflowed or a post-snapshot delta failed reduction; session was
    /// reset to [`AgentTabLoadPhase::Unloaded`] so the caller should re-fetch.
    NeedsReload,
    /// Completion targeted an unknown tab or a superseded/stale [`AgentLoadAttemptId`].
    IgnoredStale,
}

/// Disposition returned by [`AgentTabStore::apply_agent_event`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum AgentEventOutcome {
    /// Delta had `seq > applied_seq` and applied cleanly to the loaded snapshot.
    Applied,
    /// Tab is currently `Loading`; delta was buffered (or flagged overflow if buffer full).
    Buffered,
    /// Tab is `Loaded` and `seq <= applied_seq`; duplicate delta was ignored.
    IgnoredDuplicate,
    /// Tab is absent, `Unloaded`, or `Failed`; delta was ignored (snapshot will cover it on load).
    IgnoredUnloaded,
    /// Delta had `seq > applied_seq` while `Loaded`, but [`apply_agent_update`] failed; session
    /// was reset to [`AgentTabLoadPhase::Unloaded`] so the caller should re-fetch.
    NeedsReload,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum LoadState {
    Unloaded,
    Loading {
        attempt: AgentLoadAttemptId,
        pending_updates: VecDeque<(SeqNo, AgentUpdate)>,
        overflowed: bool,
    },
    Loaded {
        applied_seq: SeqNo,
        snapshot: AgentTabSnapshot,
    },
    Failed {
        reason: String,
    },
}

/// Typed key distinguishing expandable [`AgentTimelineEntry::Thought`] and
/// [`AgentTimelineEntry::ToolCall`] rows even when a harness emits a `tool_call_id` that
/// collides with a synthesized thought `entry_id`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AgentEntryKey {
    Thought(String),
    ToolCall(String),
}

impl AgentEntryKey {
    /// Constructs a key targeting an [`AgentTimelineEntry::Thought`] row by `entry_id`.
    pub fn thought(entry_id: impl Into<String>) -> Self {
        Self::Thought(entry_id.into())
    }

    /// Constructs a key targeting an [`AgentTimelineEntry::ToolCall`] row by `tool_call_id`.
    pub fn tool_call(tool_call_id: impl Into<String>) -> Self {
        Self::ToolCall(tool_call_id.into())
    }

    /// Derives an [`AgentEntryKey`] for an expandable [`AgentTimelineEntry`], returning `None`
    /// for non-collapsible entries (`UserPrompt` and `AssistantMessage`).
    pub fn for_entry(entry: &AgentTimelineEntry) -> Option<Self> {
        match entry {
            AgentTimelineEntry::Thought { entry_id, .. } => Some(Self::Thought(entry_id.clone())),
            AgentTimelineEntry::ToolCall { tool_call_id, .. } => {
                Some(Self::ToolCall(tool_call_id.clone()))
            },
            AgentTimelineEntry::UserPrompt { .. } | AgentTimelineEntry::AssistantMessage { .. } => {
                None
            },
        }
    }
}

/// Per-tab Agent timeline load state, collapse state, composer draft, and scroll/submission flags.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentTabSession {
    load_state: LoadState,
    next_attempt_id: u64,
    expanded_entries: BTreeSet<AgentEntryKey>,
    composer_draft: MultiLineTextState,
    submitting_prompt: bool,
    cancelling_turn: bool,
    sticky_bottom: bool,
}

impl Default for AgentTabSession {
    fn default() -> Self {
        Self::new()
    }
}

impl AgentTabSession {
    /// Creates a fresh [`AgentTabSession`] in [`AgentTabLoadPhase::Unloaded`] with empty draft,
    /// all thought/tool-call rows collapsed by default, and `sticky_bottom = true`.
    pub fn new() -> Self {
        Self {
            load_state: LoadState::Unloaded,
            next_attempt_id: 1,
            expanded_entries: BTreeSet::new(),
            composer_draft: MultiLineTextState::default(),
            submitting_prompt: false,
            cancelling_turn: false,
            sticky_bottom: true,
        }
    }

    /// Returns the current [`AgentTabLoadPhase`].
    pub fn phase(&self) -> AgentTabLoadPhase {
        match &self.load_state {
            LoadState::Unloaded => AgentTabLoadPhase::Unloaded,
            LoadState::Loading {
                attempt,
                pending_updates,
                overflowed,
            } => AgentTabLoadPhase::Loading {
                attempt: *attempt,
                pending_count: pending_updates.len(),
                overflowed: *overflowed,
            },
            LoadState::Loaded { applied_seq, .. } => AgentTabLoadPhase::Loaded {
                applied_seq: *applied_seq,
            },
            LoadState::Failed { reason } => AgentTabLoadPhase::Failed {
                reason: reason.clone(),
            },
        }
    }

    /// Returns the loaded [`AgentTabSnapshot`] when in [`AgentTabLoadPhase::Loaded`].
    pub const fn snapshot(&self) -> Option<&AgentTabSnapshot> {
        match &self.load_state {
            LoadState::Loaded { snapshot, .. } => Some(snapshot),
            LoadState::Unloaded | LoadState::Loading { .. } | LoadState::Failed { .. } => None,
        }
    }

    /// Returns the highest applied [`SeqNo`] when in [`AgentTabLoadPhase::Loaded`].
    pub const fn applied_seq(&self) -> Option<SeqNo> {
        match &self.load_state {
            LoadState::Loaded { applied_seq, .. } => Some(*applied_seq),
            LoadState::Unloaded | LoadState::Loading { .. } | LoadState::Failed { .. } => None,
        }
    }

    /// Returns the active [`AgentLoadAttemptId`] while in [`AgentTabLoadPhase::Loading`].
    pub const fn active_attempt(&self) -> Option<AgentLoadAttemptId> {
        match &self.load_state {
            LoadState::Loading { attempt, .. } => Some(*attempt),
            LoadState::Unloaded | LoadState::Loaded { .. } | LoadState::Failed { .. } => None,
        }
    }

    /// Returns `true` if `entry_key` is currently expanded. Entries default to collapsed (`false`).
    pub fn is_entry_expanded(&self, entry_key: &AgentEntryKey) -> bool {
        self.expanded_entries.contains(entry_key)
    }

    /// Toggles the expanded state of `entry_key` and returns its new state (`true` = expanded).
    pub fn toggle_entry_expanded(&mut self, entry_key: &AgentEntryKey) -> bool {
        if self.expanded_entries.remove(entry_key) {
            false
        } else {
            let _ = self.expanded_entries.insert(entry_key.clone());
            true
        }
    }

    /// Explicitly sets whether `entry_key` is expanded.
    pub fn set_entry_expanded(&mut self, entry_key: &AgentEntryKey, expanded: bool) {
        if expanded {
            let _ = self.expanded_entries.insert(entry_key.clone());
        } else {
            let _ = self.expanded_entries.remove(entry_key);
        }
    }

    /// Returns the set of currently expanded entry keys.
    pub const fn expanded_entries(&self) -> &BTreeSet<AgentEntryKey> {
        &self.expanded_entries
    }

    /// Returns the unsent multi-line composer draft for this Agent tab.
    pub const fn composer_draft(&self) -> &MultiLineTextState {
        &self.composer_draft
    }

    /// Returns a mutable reference to the unsent multi-line composer draft for this Agent tab.
    pub const fn composer_draft_mut(&mut self) -> &mut MultiLineTextState {
        &mut self.composer_draft
    }

    /// Returns `true` while a `SendAgentPrompt` RPC is currently in flight for this tab.
    pub const fn submitting_prompt(&self) -> bool {
        self.submitting_prompt
    }

    /// Updates whether a `SendAgentPrompt` RPC is currently in flight for this tab.
    pub const fn set_submitting_prompt(&mut self, submitting: bool) {
        self.submitting_prompt = submitting;
    }

    /// Returns `true` while a `CancelAgentTurn` RPC is currently in flight for this tab.
    pub const fn cancelling_turn(&self) -> bool {
        self.cancelling_turn
    }

    /// Updates whether a `CancelAgentTurn` RPC is currently in flight for this tab.
    pub const fn set_cancelling_turn(&mut self, cancelling: bool) {
        self.cancelling_turn = cancelling;
    }

    /// Returns `true` when streaming updates should keep the timeline scrolled to the bottom.
    pub const fn sticky_bottom(&self) -> bool {
        self.sticky_bottom
    }

    /// Updates the sticky-bottom auto-scroll preference for this tab.
    pub const fn set_sticky_bottom(&mut self, sticky: bool) {
        self.sticky_bottom = sticky;
    }

    fn reset_for_invalidation(&mut self) {
        self.load_state = LoadState::Unloaded;
        self.submitting_prompt = false;
        self.cancelling_turn = false;
    }
}

/// Pure, sans-GPUI store managing all client-side [`AgentTabSession`] instances across configured
/// machines.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AgentTabStore {
    sessions: BTreeMap<TabKey, AgentTabSession>,
}

impl AgentTabStore {
    /// Creates an empty [`AgentTabStore`].
    pub const fn new() -> Self {
        Self {
            sessions: BTreeMap::new(),
        }
    }

    /// Looks up one [`AgentTabSession`] by [`TabKey`].
    pub fn session(&self, tab_key: &TabKey) -> Option<&AgentTabSession> {
        self.sessions.get(tab_key)
    }

    /// Looks up one mutable [`AgentTabSession`] by [`TabKey`].
    pub fn session_mut(&mut self, tab_key: &TabKey) -> Option<&mut AgentTabSession> {
        self.sessions.get_mut(tab_key)
    }

    /// Returns the number of tracked [`AgentTabSession`] entries.
    pub fn session_count(&self) -> usize {
        self.sessions.len()
    }

    /// Returns the current [`AgentTabLoadPhase`] of `tab_key` (`Unloaded` if absent).
    pub fn phase(&self, tab_key: &TabKey) -> AgentTabLoadPhase {
        self.sessions
            .get(tab_key)
            .map_or(AgentTabLoadPhase::Unloaded, AgentTabSession::phase)
    }

    /// Returns the loaded [`AgentTabSnapshot`] of `tab_key`, if currently `Loaded`.
    pub fn snapshot(&self, tab_key: &TabKey) -> Option<&AgentTabSnapshot> {
        self.sessions
            .get(tab_key)
            .and_then(AgentTabSession::snapshot)
    }

    /// Removes the session for `tab_key`, returning `true` if one existed.
    pub fn remove_session(&mut self, tab_key: &TabKey) -> bool {
        self.sessions.remove(tab_key).is_some()
    }

    /// Records that `tab_key` is being viewed, creating a default session if absent and starting
    /// a single-flight `GetAgentTabState` load when `Unloaded` (or when `Failed` and
    /// `retry_failed` is `true`).
    ///
    /// Returns `Some(attempt)` **if and only if** the caller should dispatch `GetAgentTabState`.
    pub fn ensure_viewed(
        &mut self,
        tab_key: &TabKey,
        retry_failed: bool,
    ) -> Option<AgentLoadAttemptId> {
        let session = self.sessions.entry(tab_key.clone()).or_default();
        let should_start = match session.load_state {
            LoadState::Unloaded => true,
            LoadState::Failed { .. } => retry_failed,
            LoadState::Loading { .. } | LoadState::Loaded { .. } => false,
        };
        if !should_start {
            return None;
        }
        let attempt = AgentLoadAttemptId(session.next_attempt_id);
        session.next_attempt_id = session.next_attempt_id.wrapping_add(1);
        session.load_state = LoadState::Loading {
            attempt,
            pending_updates: VecDeque::new(),
            overflowed: false,
        };
        Some(attempt)
    }

    /// Completes an in-flight `GetAgentTabState` RPC for `(tab_key, attempt)` with `state`.
    ///
    /// - Returns [`AgentLoadCompletion::IgnoredStale`] without mutating state if `tab_key` is
    ///   absent or `attempt` does not match the active `Loading` attempt.
    /// - If the in-flight delta buffer overflowed or `state.snapshot.tab_id != tab_key.tab_id`,
    ///   resets to `Unloaded` and returns [`AgentLoadCompletion::NeedsReload`].
    /// - Otherwise discards buffered deltas with `seq <= state.snapshot_seq`, sorts buffered
    ///   deltas with `seq > state.snapshot_seq` by `SeqNo`, and reduces each strictly newer delta
    ///   via [`apply_agent_update`]. Any reducer error resets to `Unloaded` and returns
    ///   [`AgentLoadCompletion::NeedsReload`].
    pub fn complete_load(
        &mut self,
        tab_key: &TabKey,
        attempt: AgentLoadAttemptId,
        state: SequencedAgentTabState,
    ) -> AgentLoadCompletion {
        let Some(session) = self.sessions.get_mut(tab_key) else {
            return AgentLoadCompletion::IgnoredStale;
        };
        if !matches!(
            session.load_state,
            LoadState::Loading { attempt: active, .. } if active == attempt
        ) {
            return AgentLoadCompletion::IgnoredStale;
        }

        let LoadState::Loading {
            pending_updates,
            overflowed,
            ..
        } = mem::replace(&mut session.load_state, LoadState::Unloaded)
        else {
            return AgentLoadCompletion::IgnoredStale;
        };

        if overflowed || state.snapshot.tab_id != tab_key.tab_id {
            return AgentLoadCompletion::NeedsReload;
        }

        let mut applied_seq = state.snapshot_seq;
        let mut snapshot = state.snapshot;

        let mut post_snapshot: Vec<(SeqNo, AgentUpdate)> = pending_updates
            .into_iter()
            .filter(|(seq, _)| *seq > applied_seq)
            .collect();
        post_snapshot.sort_by_key(|(seq, _)| *seq);

        for (seq, update) in post_snapshot {
            if seq <= applied_seq {
                continue;
            }
            if apply_agent_update(&mut snapshot, &update).is_err() {
                session.load_state = LoadState::Unloaded;
                return AgentLoadCompletion::NeedsReload;
            }
            applied_seq = seq;
        }

        session.load_state = LoadState::Loaded {
            applied_seq,
            snapshot,
        };
        AgentLoadCompletion::Loaded
    }

    /// Records that the in-flight `GetAgentTabState` RPC for `(tab_key, attempt)` failed.
    ///
    /// Transitions `Loading { attempt, .. }` -> `Failed { reason }` strictly when `attempt`
    /// matches the currently active attempt, returning `true`. Stale failures return `false`
    /// without mutating state.
    pub fn fail_load(
        &mut self,
        tab_key: &TabKey,
        attempt: AgentLoadAttemptId,
        reason: impl Into<String>,
    ) -> bool {
        let Some(session) = self.sessions.get_mut(tab_key) else {
            return false;
        };
        if !matches!(
            session.load_state,
            LoadState::Loading { attempt: active, .. } if active == attempt
        ) {
            return false;
        }
        session.load_state = LoadState::Failed {
            reason: reason.into(),
        };
        true
    }

    /// Routes one live `DaemonEvent::AgentUpdated` delta at wire sequence `seq` for `tab_key`.
    pub fn apply_agent_event(
        &mut self,
        tab_key: &TabKey,
        seq: SeqNo,
        update: &AgentUpdate,
    ) -> AgentEventOutcome {
        let Some(session) = self.sessions.get_mut(tab_key) else {
            return AgentEventOutcome::IgnoredUnloaded;
        };
        match &mut session.load_state {
            LoadState::Unloaded | LoadState::Failed { .. } => AgentEventOutcome::IgnoredUnloaded,
            LoadState::Loading {
                pending_updates,
                overflowed,
                ..
            } => {
                if *overflowed || pending_updates.len() >= MAX_PENDING_AGENT_UPDATES {
                    *overflowed = true;
                } else {
                    pending_updates.push_back((seq, update.clone()));
                }
                AgentEventOutcome::Buffered
            },
            LoadState::Loaded {
                applied_seq,
                snapshot,
            } => {
                if seq <= *applied_seq {
                    return AgentEventOutcome::IgnoredDuplicate;
                }
                if apply_agent_update(snapshot, update).is_ok() {
                    *applied_seq = seq;
                    AgentEventOutcome::Applied
                } else {
                    session.load_state = LoadState::Unloaded;
                    AgentEventOutcome::NeedsReload
                }
            },
        }
    }

    /// Invalidates all sessions belonging to `machine` (for example on explicit resync or
    /// `BridgeUpdate::SnapshotResynced`), resetting load phase to `Unloaded` and clearing
    /// `submitting_prompt`/`cancelling_turn` while preserving `composer_draft`,
    /// `expanded_entries`, `sticky_bottom`, and monotonic `next_attempt_id`.
    pub fn invalidate_machine(&mut self, machine: &MachineName) {
        for (key, session) in &mut self.sessions {
            if key.machine == *machine {
                session.reset_for_invalidation();
            }
        }
    }

    /// Reconciles stored Agent sessions against [`AppUpdateEffects`] and the post-update
    /// [`AppState`].
    ///
    /// - Removes sessions for explicitly closed tabs (`effects.removed_tabs` on machines that did
    ///   not just transition offline) and tabs belonging to `effects.removed_workspaces` on online
    ///   machines.
    /// - For `effects.reconnected_machines`, prunes any session whose tab is absent from the
    ///   reconnected snapshot (if online).
    /// - For `effects.offline_machines` and `effects.reconnected_machines`, resets surviving
    ///   sessions to `Unloaded` and clears `submitting_prompt`/`cancelling_turn`, while preserving
    ///   `composer_draft`, `expanded_entries`, `sticky_bottom`, and monotonic `next_attempt_id`.
    pub fn reconcile_effects(&mut self, effects: &AppUpdateEffects, state: &AppState) {
        // 1. Remove explicitly closed tabs on machines that did not just go offline.
        for tab_key in &effects.removed_tabs {
            if effects.offline_machines.contains(&tab_key.machine) {
                continue;
            }
            let _ = self.sessions.remove(tab_key);
        }

        // 2. Remove sessions belonging to removed workspaces on online machines.
        if !effects.removed_workspaces.is_empty() {
            self.sessions.retain(|key, _| {
                if effects.offline_machines.contains(&key.machine) {
                    return true;
                }
                let affected_machine = effects
                    .removed_workspaces
                    .iter()
                    .any(|ws| ws.machine == key.machine);
                if !affected_machine {
                    return true;
                }
                state
                    .machine(&key.machine)
                    .and_then(MachineReplica::snapshot)
                    .is_some_and(|snapshot| {
                        snapshot.tabs.iter().any(|tab| tab.tab_id == key.tab_id)
                    })
            });
        }

        // 3. Prune sessions on reconnected machines that disappeared while offline/rebooted.
        if !effects.reconnected_machines.is_empty() {
            self.sessions.retain(|key, _| {
                if !effects.reconnected_machines.contains(&key.machine) {
                    return true;
                }
                match state
                    .machine(&key.machine)
                    .and_then(MachineReplica::snapshot)
                {
                    Some(snapshot) => snapshot.tabs.iter().any(|tab| tab.tab_id == key.tab_id),
                    None => true,
                }
            });
        }

        // 4. Invalidate surviving sessions on offline and reconnected machines while preserving
        //    drafts, expansion state, sticky-bottom preference, and monotonic attempt counters.
        if !effects.offline_machines.is_empty() || !effects.reconnected_machines.is_empty() {
            for (key, session) in &mut self.sessions {
                if effects.offline_machines.contains(&key.machine)
                    || effects.reconnected_machines.contains(&key.machine)
                {
                    session.reset_for_invalidation();
                }
            }
        }
    }

    /// Returns the unsent multi-line composer draft for `tab_key`, if a session exists.
    pub fn composer_draft(&self, tab_key: &TabKey) -> Option<&MultiLineTextState> {
        self.sessions
            .get(tab_key)
            .map(AgentTabSession::composer_draft)
    }

    /// Returns a mutable reference to the unsent multi-line composer draft for `tab_key`,
    /// initializing a default session if absent.
    pub fn composer_draft_mut(&mut self, tab_key: &TabKey) -> &mut MultiLineTextState {
        self.sessions
            .entry(tab_key.clone())
            .or_default()
            .composer_draft_mut()
    }

    /// Returns `true` if `entry_key` is expanded for `tab_key` (`false` by default).
    pub fn is_entry_expanded(&self, tab_key: &TabKey, entry_key: &AgentEntryKey) -> bool {
        self.sessions
            .get(tab_key)
            .is_some_and(|session| session.is_entry_expanded(entry_key))
    }

    /// Toggles the expanded state of `entry_key` for `tab_key` (creating a default session if
    /// absent) and returns the new expanded state.
    pub fn toggle_entry_expanded(&mut self, tab_key: &TabKey, entry_key: &AgentEntryKey) -> bool {
        self.sessions
            .entry(tab_key.clone())
            .or_default()
            .toggle_entry_expanded(entry_key)
    }

    /// Explicitly sets whether `entry_key` is expanded for `tab_key`.
    pub fn set_entry_expanded(
        &mut self,
        tab_key: &TabKey,
        entry_key: &AgentEntryKey,
        expanded: bool,
    ) {
        self.sessions
            .entry(tab_key.clone())
            .or_default()
            .set_entry_expanded(entry_key, expanded);
    }

    /// Returns the sticky-bottom auto-scroll preference for `tab_key` (`true` by default).
    pub fn sticky_bottom(&self, tab_key: &TabKey) -> bool {
        self.sessions
            .get(tab_key)
            .is_none_or(AgentTabSession::sticky_bottom)
    }

    /// Updates the sticky-bottom auto-scroll preference for `tab_key`.
    pub fn set_sticky_bottom(&mut self, tab_key: &TabKey, sticky: bool) {
        self.sessions
            .entry(tab_key.clone())
            .or_default()
            .set_sticky_bottom(sticky);
    }

    /// Returns `true` while a `SendAgentPrompt` RPC is in flight for `tab_key`.
    pub fn submitting_prompt(&self, tab_key: &TabKey) -> bool {
        self.sessions
            .get(tab_key)
            .is_some_and(AgentTabSession::submitting_prompt)
    }

    /// Updates whether a `SendAgentPrompt` RPC is in flight for `tab_key`.
    pub fn set_submitting_prompt(&mut self, tab_key: &TabKey, submitting: bool) {
        self.sessions
            .entry(tab_key.clone())
            .or_default()
            .set_submitting_prompt(submitting);
    }

    /// Returns `true` while a `CancelAgentTurn` RPC is in flight for `tab_key`.
    pub fn cancelling_turn(&self, tab_key: &TabKey) -> bool {
        self.sessions
            .get(tab_key)
            .is_some_and(AgentTabSession::cancelling_turn)
    }

    /// Updates whether a `CancelAgentTurn` RPC is in flight for `tab_key`.
    pub fn set_cancelling_turn(&mut self, tab_key: &TabKey, cancelling: bool) {
        self.sessions
            .entry(tab_key.clone())
            .or_default()
            .set_cancelling_turn(cancelling);
    }
}

/// Pure view-model grouping one conversation turn (`UserPrompt` plus all subsequent `Thought`,
/// `ToolCall`, and `AssistantMessage` steps up to the next `UserPrompt`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentTurnView<'a> {
    pub prompt: Option<&'a AgentTimelineEntry>,
    pub steps: Vec<&'a AgentTimelineEntry>,
    pub show_work_completed_rule: bool,
}

/// Groups `snapshot.entries` into ordered [`AgentTurnView`] turns for timeline rendering.
///
/// Completion rule (`show_work_completed_rule`):
/// - Fresh `Idle` snapshots (`entries.is_empty()`) return an empty vector.
/// - Every earlier turn followed by a subsequent `UserPrompt` has `show_work_completed_rule = true`.
/// - The final turn has `show_work_completed_rule = true` **if and only if**
///   `snapshot.status == ActivityStatus::Done`.
pub fn project_agent_turns(snapshot: &AgentTabSnapshot) -> Vec<AgentTurnView<'_>> {
    let mut turns: Vec<AgentTurnView<'_>> = Vec::new();
    for entry in &snapshot.entries {
        if matches!(entry, AgentTimelineEntry::UserPrompt { .. }) {
            if let Some(prev) = turns.last_mut() {
                prev.show_work_completed_rule = true;
            }
            turns.push(AgentTurnView {
                prompt: Some(entry),
                steps: Vec::new(),
                show_work_completed_rule: false,
            });
        } else if let Some(current) = turns.last_mut() {
            current.steps.push(entry);
        } else {
            turns.push(AgentTurnView {
                prompt: None,
                steps: vec![entry],
                show_work_completed_rule: false,
            });
        }
    }

    if snapshot.status == ActivityStatus::Done
        && let Some(last) = turns.last_mut()
    {
        last.show_work_completed_rule = true;
    }

    turns
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            app::WorkspaceKey,
            bridge::{BridgeUpdate, BridgeUpdateSeq, SequencedBridgeUpdate, ServerHelloMeta},
            config::{MachineConfig, MachineEndpoint},
        },
        atc_protocol::{
            AgentTabMeta, BootId, DaemonSnapshot, HarnessKind, HomeSubPath, NEW_AGENT_TAB_TITLE,
            PROTOCOL_VERSION, PromptBlock, TabDetails, TabId, TabRecord, ToolCallStatus,
            UtcTimestamp, WorkspaceId, WorkspaceRecord,
        },
        proptest::prelude::*,
        std::time::Instant,
    };

    fn ts(ms: i64) -> UtcTimestamp {
        UtcTimestamp::from_unix_millis(1_798_600_000_000 + ms)
            .expect("constant timestamp within bounds")
    }

    fn machine(name: &str) -> MachineName {
        MachineName::try_new(name).expect("valid machine name")
    }

    fn tab_key(host: &str, byte: u8) -> TabKey {
        TabKey {
            machine: machine(host),
            tab_id: TabId::from_bytes([byte; 16]),
        }
    }

    fn idle_snapshot(tab_id: TabId) -> AgentTabSnapshot {
        AgentTabSnapshot {
            tab_id,
            title: NEW_AGENT_TAB_TITLE.to_owned(),
            status: ActivityStatus::Idle,
            prompt_count: 0,
            entries: Vec::new(),
        }
    }

    fn working_snapshot(tab_id: TabId) -> AgentTabSnapshot {
        AgentTabSnapshot {
            tab_id,
            title: "First prompt".to_owned(),
            status: ActivityStatus::Working,
            prompt_count: 1,
            entries: vec![AgentTimelineEntry::UserPrompt {
                entry_id: "p1".to_owned(),
                blocks: vec![PromptBlock::Text {
                    text: "First prompt".to_owned(),
                }],
                submitted_at_utc: ts(0),
            }],
        }
    }

    fn make_app_with_online_machine(
        host: &str,
        ws_byte: u8,
        tab_bytes: &[u8],
    ) -> (AppState, MachineName, WorkspaceId) {
        let host_name = machine(host);
        let ws_id = WorkspaceId::from_bytes([ws_byte; 16]);
        let mut app = AppState::from_machines(&[MachineConfig {
            name: host_name.clone(),
            endpoint: MachineEndpoint::parse("unix:///tmp/test.sock").expect("valid endpoint"),
        }]);
        let stamp = ts(0);
        let tabs = tab_bytes
            .iter()
            .map(|&b| TabRecord {
                tab_id: TabId::from_bytes([b; 16]),
                workspace_id: ws_id,
                title: NEW_AGENT_TAB_TITLE.to_owned(),
                details: TabDetails::Agent(AgentTabMeta {
                    harness: HarnessKind::Agy,
                    acp_session_id: Some(format!("s-{b}")),
                    status: ActivityStatus::Idle,
                    prompt_count: 0,
                    status_updated_seq: SeqNo::ZERO,
                    status_updated_at_utc: stamp.clone(),
                }),
                created_at_utc: stamp.clone(),
                updated_at_utc: stamp.clone(),
            })
            .collect();
        let snapshot = DaemonSnapshot {
            configured_harnesses: vec![HarnessKind::Agy],
            workspaces: vec![WorkspaceRecord {
                workspace_id: ws_id,
                sub_path: HomeSubPath::try_new("workspace/atc").expect("valid subpath"),
                git_summary: None,
                created_at_utc: stamp.clone(),
                updated_at_utc: stamp,
            }],
            tabs,
        };
        let _ = app.apply_bridge_update(
            &SequencedBridgeUpdate {
                seq: BridgeUpdateSeq::new(1),
                update: BridgeUpdate::BecameOnline {
                    machine: host_name.clone(),
                    hello: ServerHelloMeta {
                        protocol_version: PROTOCOL_VERSION,
                        server_machine_name: host_name.clone(),
                        boot_id: BootId::try_new("boot-1").expect("valid boot id"),
                    },
                    seq: SeqNo::new(1),
                    snapshot,
                    reboot_detected: false,
                },
            },
            Instant::now(),
        );
        (app, host_name, ws_id)
    }

    #[test]
    fn unloaded_to_loading_to_loaded_lifecycle_and_single_flight_gating() {
        let mut store = AgentTabStore::new();
        let key = tab_key("pc1", 1);

        assert_eq!(store.phase(&key), AgentTabLoadPhase::Unloaded);
        assert!(store.snapshot(&key).is_none());
        assert!(store.sticky_bottom(&key));
        assert!(!store.is_entry_expanded(&key, &AgentEntryKey::thought("t1")));

        // Live event while Unloaded is ignored.
        assert_eq!(
            store.apply_agent_event(&key, SeqNo::new(1), &AgentUpdate::TurnFinished),
            AgentEventOutcome::IgnoredUnloaded
        );

        let a1 = store
            .ensure_viewed(&key, false)
            .expect("should start loading");
        assert_eq!(a1.get(), 1);
        assert_eq!(store.phase(&key), AgentTabLoadPhase::Loading {
            attempt: a1,
            pending_count: 0,
            overflowed: false,
        });
        // Single-flight: second ensure_viewed while Loading returns None.
        assert_eq!(store.ensure_viewed(&key, true), None);

        assert_eq!(
            store.complete_load(&key, a1, SequencedAgentTabState {
                snapshot_seq: SeqNo::new(4),
                snapshot: idle_snapshot(key.tab_id),
            }),
            AgentLoadCompletion::Loaded
        );
        assert_eq!(store.phase(&key), AgentTabLoadPhase::Loaded {
            applied_seq: SeqNo::new(4),
        });
        assert_eq!(store.ensure_viewed(&key, true), None);
    }

    #[test]
    fn complete_load_deduplicates_old_deltas_and_applies_newer_deltas_in_seq_order() {
        let mut store = AgentTabStore::new();
        let key = tab_key("pc1", 2);
        let a1 = store.ensure_viewed(&key, false).expect("loading started");

        // Deliberately buffer out-of-order + duplicate + pre-snapshot deltas while Loading.
        assert_eq!(
            store.apply_agent_event(&key, SeqNo::new(9), &AgentUpdate::AssistantDelta {
                entry_id: "a1".to_owned(),
                markdown_delta: "stale-at-9".to_owned(),
            },),
            AgentEventOutcome::Buffered
        );
        assert_eq!(
            store.apply_agent_event(&key, SeqNo::new(10), &AgentUpdate::AssistantDelta {
                entry_id: "a1".to_owned(),
                markdown_delta: "stale-at-10".to_owned(),
            },),
            AgentEventOutcome::Buffered
        );
        // Arrives out of order: seq 12 before seq 11, plus duplicate seq 11.
        assert_eq!(
            store.apply_agent_event(&key, SeqNo::new(12), &AgentUpdate::AssistantDelta {
                entry_id: "a1".to_owned(),
                markdown_delta: " world".to_owned(),
            },),
            AgentEventOutcome::Buffered
        );
        assert_eq!(
            store.apply_agent_event(&key, SeqNo::new(11), &AgentUpdate::AssistantDelta {
                entry_id: "a1".to_owned(),
                markdown_delta: "Hello".to_owned(),
            },),
            AgentEventOutcome::Buffered
        );
        assert_eq!(
            store.apply_agent_event(&key, SeqNo::new(11), &AgentUpdate::AssistantDelta {
                entry_id: "a1".to_owned(),
                markdown_delta: "DUPLICATE".to_owned(),
            },),
            AgentEventOutcome::Buffered
        );
        assert_eq!(
            store.apply_agent_event(&key, SeqNo::new(13), &AgentUpdate::TurnFinished),
            AgentEventOutcome::Buffered
        );

        assert_eq!(
            store.complete_load(&key, a1, SequencedAgentTabState {
                snapshot_seq: SeqNo::new(10),
                snapshot: working_snapshot(key.tab_id),
            }),
            AgentLoadCompletion::Loaded
        );
        assert_eq!(store.phase(&key), AgentTabLoadPhase::Loaded {
            applied_seq: SeqNo::new(13),
        });
        let snap = store.snapshot(&key).expect("loaded snapshot");
        assert_eq!(snap.status, ActivityStatus::Done);
        assert_eq!(snap.entries.len(), 2);
        assert_eq!(snap.entries[1], AgentTimelineEntry::AssistantMessage {
            entry_id: "a1".to_owned(),
            markdown: "Hello world".to_owned(),
        });

        // Live events with seq <= 13 are ignored as duplicates.
        assert_eq!(
            store.apply_agent_event(&key, SeqNo::new(13), &AgentUpdate::TitleChanged {
                title: "Ignored".to_owned(),
            },),
            AgentEventOutcome::IgnoredDuplicate
        );
        assert_eq!(
            store.apply_agent_event(&key, SeqNo::new(14), &AgentUpdate::TitleChanged {
                title: "Updated title".to_owned(),
            },),
            AgentEventOutcome::Applied
        );
        assert_eq!(store.snapshot(&key).expect("loaded").title, "Updated title");
    }

    #[test]
    fn stale_attempts_rejected_across_invalidation_and_failure_retry() {
        let mut store = AgentTabStore::new();
        let key = tab_key("pc1", 3);
        let a1 = store.ensure_viewed(&key, false).expect("attempt 1");

        // Invalidate machine while attempt 1 is in flight.
        store.invalidate_machine(&key.machine);
        assert_eq!(store.phase(&key), AgentTabLoadPhase::Unloaded);

        // Stale completion and stale failure for attempt 1 are ignored.
        assert_eq!(
            store.complete_load(&key, a1, SequencedAgentTabState {
                snapshot_seq: SeqNo::new(1),
                snapshot: idle_snapshot(key.tab_id),
            }),
            AgentLoadCompletion::IgnoredStale
        );
        assert!(!store.fail_load(&key, a1, "late failure"));

        // Start attempt 2; attempt ID must be strictly greater than attempt 1.
        let a2 = store.ensure_viewed(&key, false).expect("attempt 2");
        assert!(a2 > a1);
        assert!(!store.fail_load(&key, a1, "stale"));
        assert!(store.fail_load(&key, a2, "rpc timeout"));
        assert_eq!(store.phase(&key), AgentTabLoadPhase::Failed {
            reason: "rpc timeout".to_owned(),
        });

        // retry_failed = false does not restart; retry_failed = true allocates attempt 3.
        assert_eq!(store.ensure_viewed(&key, false), None);
        let a3 = store.ensure_viewed(&key, true).expect("attempt 3");
        assert!(a3 > a2);
        assert_eq!(
            store.complete_load(&key, a2, SequencedAgentTabState {
                snapshot_seq: SeqNo::new(2),
                snapshot: idle_snapshot(key.tab_id),
            }),
            AgentLoadCompletion::IgnoredStale
        );
        assert_eq!(
            store.complete_load(&key, a3, SequencedAgentTabState {
                snapshot_seq: SeqNo::new(2),
                snapshot: idle_snapshot(key.tab_id),
            }),
            AgentLoadCompletion::Loaded
        );
    }

    #[test]
    fn pending_buffer_overflow_resets_to_unloaded_and_requests_reload() {
        let mut store = AgentTabStore::new();
        let key = tab_key("pc1", 4);
        let a1 = store.ensure_viewed(&key, false).expect("attempt 1");

        for i in 1..=MAX_PENDING_AGENT_UPDATES {
            assert_eq!(
                store.apply_agent_event(&key, SeqNo::new(i as u64), &AgentUpdate::AssistantDelta {
                    entry_id: "a1".to_owned(),
                    markdown_delta: "x".to_owned(),
                },),
                AgentEventOutcome::Buffered
            );
        }
        assert_eq!(store.phase(&key), AgentTabLoadPhase::Loading {
            attempt: a1,
            pending_count: MAX_PENDING_AGENT_UPDATES,
            overflowed: false,
        });

        // One more delta crosses the cap and marks overflowed = true.
        assert_eq!(
            store.apply_agent_event(
                &key,
                SeqNo::new(MAX_PENDING_AGENT_UPDATES as u64 + 1),
                &AgentUpdate::AssistantDelta {
                    entry_id: "a1".to_owned(),
                    markdown_delta: "overflow".to_owned(),
                },
            ),
            AgentEventOutcome::Buffered
        );
        assert_eq!(store.phase(&key), AgentTabLoadPhase::Loading {
            attempt: a1,
            pending_count: MAX_PENDING_AGENT_UPDATES,
            overflowed: true,
        });

        assert_eq!(
            store.complete_load(&key, a1, SequencedAgentTabState {
                snapshot_seq: SeqNo::new(1),
                snapshot: working_snapshot(key.tab_id),
            }),
            AgentLoadCompletion::NeedsReload
        );
        assert_eq!(store.phase(&key), AgentTabLoadPhase::Unloaded);
    }

    #[test]
    fn reducer_mismatch_on_complete_load_or_live_event_resets_and_requests_reload() {
        let mut store = AgentTabStore::new();
        let key = tab_key("pc1", 5);

        // 1. Reducer failure during complete_load (TurnFinished on Idle snapshot).
        let a1 = store.ensure_viewed(&key, false).expect("attempt 1");
        assert_eq!(
            store.apply_agent_event(&key, SeqNo::new(5), &AgentUpdate::TurnFinished),
            AgentEventOutcome::Buffered
        );
        assert_eq!(
            store.complete_load(&key, a1, SequencedAgentTabState {
                snapshot_seq: SeqNo::new(4),
                snapshot: idle_snapshot(key.tab_id),
            }),
            AgentLoadCompletion::NeedsReload
        );
        assert_eq!(store.phase(&key), AgentTabLoadPhase::Unloaded);

        // 2. Mismatched tab_id in snapshot triggers NeedsReload.
        let a2 = store.ensure_viewed(&key, false).expect("attempt 2");
        assert_eq!(
            store.complete_load(&key, a2, SequencedAgentTabState {
                snapshot_seq: SeqNo::new(4),
                snapshot: idle_snapshot(TabId::from_bytes([99; 16])),
            }),
            AgentLoadCompletion::NeedsReload
        );
        assert_eq!(store.phase(&key), AgentTabLoadPhase::Unloaded);

        // 3. Reducer failure on live event while Loaded (TurnStarted while already Working).
        let a3 = store.ensure_viewed(&key, false).expect("attempt 3");
        assert_eq!(
            store.complete_load(&key, a3, SequencedAgentTabState {
                snapshot_seq: SeqNo::new(10),
                snapshot: working_snapshot(key.tab_id),
            }),
            AgentLoadCompletion::Loaded
        );
        assert_eq!(
            store.apply_agent_event(&key, SeqNo::new(11), &AgentUpdate::TurnStarted {
                entry_id: "p2".to_owned(),
                blocks: vec![PromptBlock::Text {
                    text: "concurrent".to_owned(),
                }],
                submitted_at_utc: ts(10),
            },),
            AgentEventOutcome::NeedsReload
        );
        assert_eq!(store.phase(&key), AgentTabLoadPhase::Unloaded);
    }

    #[test]
    fn reconcile_effects_preserves_drafts_and_collapse_across_offline_reconnect_and_prunes_closed()
    {
        let (app, host, ws_id) = make_app_with_online_machine("pc1", 1, &[10, 20]);
        let key10 = TabKey {
            machine: host.clone(),
            tab_id: TabId::from_bytes([10; 16]),
        };
        let key20 = TabKey {
            machine: host.clone(),
            tab_id: TabId::from_bytes([20; 16]),
        };

        let mut store = AgentTabStore::new();
        let a10 = store.ensure_viewed(&key10, false).expect("a10");
        assert_eq!(
            store.complete_load(&key10, a10, SequencedAgentTabState {
                snapshot_seq: SeqNo::new(1),
                snapshot: idle_snapshot(key10.tab_id),
            }),
            AgentLoadCompletion::Loaded
        );
        store.composer_draft_mut(&key10).insert_str("unsent draft");
        let tc1 = AgentEntryKey::tool_call("tc-1");
        assert!(store.toggle_entry_expanded(&key10, &tc1));
        store.set_sticky_bottom(&key10, false);
        store.set_submitting_prompt(&key10, true);
        store.set_cancelling_turn(&key10, true);

        let a20 = store.ensure_viewed(&key20, false).expect("a20");
        assert_eq!(
            store.complete_load(&key20, a20, SequencedAgentTabState {
                snapshot_seq: SeqNo::new(1),
                snapshot: idle_snapshot(key20.tab_id),
            }),
            AgentLoadCompletion::Loaded
        );

        // Machine goes offline: AppState emits both tabs in removed_tabs + host in offline_machines.
        let offline_effects = AppUpdateEffects {
            offline_machines: vec![host.clone()],
            removed_tabs: vec![key10.clone(), key20.clone()],
            ..AppUpdateEffects::default()
        };
        store.reconcile_effects(&offline_effects, &app);

        // Both sessions survive offline transition with drafts, expanded state, and sticky_bottom
        // preserved, while load_state resets to Unloaded and in-flight submit/cancel flags clear.
        assert_eq!(store.session_count(), 2);
        assert_eq!(store.phase(&key10), AgentTabLoadPhase::Unloaded);
        assert!(!store.submitting_prompt(&key10));
        assert!(!store.cancelling_turn(&key10));
        assert!(!store.sticky_bottom(&key10));
        assert!(store.is_entry_expanded(&key10, &tc1));
        assert_eq!(
            store.composer_draft(&key10).map(MultiLineTextState::text),
            Some("unsent draft")
        );
        // Attempt ID stays strictly monotonic after offline reset.
        let a10_next = store.ensure_viewed(&key10, false).expect("next attempt");
        assert!(a10_next > a10);

        // Machine reconnects with only tab 10 surviving (tab 20 vanished while offline).
        let (reconnected_app, ..) = make_app_with_online_machine("pc1", 1, &[10]);
        let reconnect_effects = AppUpdateEffects {
            reconnected_machines: vec![host.clone()],
            ..AppUpdateEffects::default()
        };
        store.reconcile_effects(&reconnect_effects, &reconnected_app);
        assert_eq!(store.session_count(), 1);
        assert!(store.session(&key20).is_none());
        assert_eq!(store.phase(&key10), AgentTabLoadPhase::Unloaded);
        assert_eq!(
            store.composer_draft(&key10).map(MultiLineTextState::text),
            Some("unsent draft")
        );
        assert!(store.is_entry_expanded(&key10, &tc1));

        // Explicit tab close on online machine removes the session immediately.
        let close_tab_effects = AppUpdateEffects {
            removed_tabs: vec![key10.clone()],
            ..AppUpdateEffects::default()
        };
        store.reconcile_effects(&close_tab_effects, &reconnected_app);
        assert_eq!(store.session_count(), 0);

        // Explicit workspace removal prunes tabs absent from the post-update snapshot.
        let _ = store.ensure_viewed(&key20, false);
        let close_ws_effects = AppUpdateEffects {
            removed_workspaces: vec![WorkspaceKey {
                machine: host,
                workspace_id: ws_id,
            }],
            ..AppUpdateEffects::default()
        };
        store.reconcile_effects(&close_ws_effects, &reconnected_app);
        assert!(store.session(&key20).is_none());
    }

    #[test]
    fn invalidate_machine_isolates_other_machines() {
        let mut store = AgentTabStore::new();
        let key_a = tab_key("host-a", 1);
        let key_b = tab_key("host-b", 1);

        let aa = store.ensure_viewed(&key_a, false).expect("attempt a");
        let ab = store.ensure_viewed(&key_b, false).expect("attempt b");
        assert_eq!(
            store.complete_load(&key_a, aa, SequencedAgentTabState {
                snapshot_seq: SeqNo::new(2),
                snapshot: idle_snapshot(key_a.tab_id),
            }),
            AgentLoadCompletion::Loaded
        );
        assert_eq!(
            store.complete_load(&key_b, ab, SequencedAgentTabState {
                snapshot_seq: SeqNo::new(3),
                snapshot: idle_snapshot(key_b.tab_id),
            }),
            AgentLoadCompletion::Loaded
        );
        store.set_submitting_prompt(&key_a, true);
        store.set_submitting_prompt(&key_b, true);

        store.invalidate_machine(&key_a.machine);

        assert_eq!(store.phase(&key_a), AgentTabLoadPhase::Unloaded);
        assert!(!store.submitting_prompt(&key_a));
        assert_eq!(store.phase(&key_b), AgentTabLoadPhase::Loaded {
            applied_seq: SeqNo::new(3),
        });
        assert!(store.submitting_prompt(&key_b));
    }

    #[test]
    fn thought_and_tool_call_with_identical_ids_expand_independently() {
        let mut store = AgentTabStore::new();
        let key = tab_key("pc1", 8);

        let thought_entry = AgentTimelineEntry::Thought {
            entry_id: "entry-2".to_owned(),
            text: "Thinking".to_owned(),
            is_complete: true,
        };
        let tool_entry = AgentTimelineEntry::ToolCall {
            tool_call_id: "entry-2".to_owned(),
            title: "Run check".to_owned(),
            detail: Some("ok".to_owned()),
            status: ToolCallStatus::Completed,
        };
        let prompt_entry = AgentTimelineEntry::UserPrompt {
            entry_id: "entry-1".to_owned(),
            blocks: vec![PromptBlock::Text {
                text: "hi".to_owned(),
            }],
            submitted_at_utc: ts(0),
        };
        let assistant_entry = AgentTimelineEntry::AssistantMessage {
            entry_id: "entry-3".to_owned(),
            markdown: "hello".to_owned(),
        };

        let thought_key =
            AgentEntryKey::for_entry(&thought_entry).expect("thought entry should have key");
        let tool_key = AgentEntryKey::for_entry(&tool_entry).expect("tool entry should have key");
        assert_eq!(thought_key, AgentEntryKey::thought("entry-2"));
        assert_eq!(tool_key, AgentEntryKey::tool_call("entry-2"));
        assert_ne!(thought_key, tool_key);
        assert_eq!(AgentEntryKey::for_entry(&prompt_entry), None);
        assert_eq!(AgentEntryKey::for_entry(&assistant_entry), None);

        // Expanding the thought must not expand the tool call with the same raw ID.
        assert!(store.toggle_entry_expanded(&key, &thought_key));
        assert!(store.is_entry_expanded(&key, &thought_key));
        assert!(!store.is_entry_expanded(&key, &tool_key));

        // Expanding the tool call and collapsing the thought leaves only the tool call expanded.
        assert!(store.toggle_entry_expanded(&key, &tool_key));
        assert!(store.is_entry_expanded(&key, &thought_key));
        assert!(store.is_entry_expanded(&key, &tool_key));

        store.set_entry_expanded(&key, &thought_key, false);
        assert!(!store.is_entry_expanded(&key, &thought_key));
        assert!(store.is_entry_expanded(&key, &tool_key));

        // Collapsing the tool call leaves both collapsed.
        assert!(!store.toggle_entry_expanded(&key, &tool_key));
        assert!(!store.is_entry_expanded(&key, &thought_key));
        assert!(!store.is_entry_expanded(&key, &tool_key));
    }

    #[test]
    fn project_agent_turns_handles_idle_working_done_needs_input_multi_turn_and_orphans() {
        let tid = TabId::from_bytes([42; 16]);

        // 1. Fresh Idle tab -> empty turns.
        assert!(project_agent_turns(&idle_snapshot(tid)).is_empty());

        // 2. Active single turn -> show_work_completed_rule == false.
        let working = AgentTabSnapshot {
            tab_id: tid,
            title: "Task".to_owned(),
            status: ActivityStatus::Working,
            prompt_count: 1,
            entries: vec![
                AgentTimelineEntry::UserPrompt {
                    entry_id: "p1".to_owned(),
                    blocks: vec![PromptBlock::Text {
                        text: "Do thing".to_owned(),
                    }],
                    submitted_at_utc: ts(0),
                },
                AgentTimelineEntry::Thought {
                    entry_id: "t1".to_owned(),
                    text: "Thinking".to_owned(),
                    is_complete: false,
                },
            ],
        };
        let working_turns = project_agent_turns(&working);
        assert_eq!(working_turns.len(), 1);
        assert!(working_turns[0].prompt.is_some());
        assert_eq!(working_turns[0].steps.len(), 1);
        assert!(!working_turns[0].show_work_completed_rule);

        // 3. Multi-turn with second turn still Working -> first completed, second active.
        let multi_working = AgentTabSnapshot {
            tab_id: tid,
            title: "Task".to_owned(),
            status: ActivityStatus::Working,
            prompt_count: 2,
            entries: vec![
                AgentTimelineEntry::UserPrompt {
                    entry_id: "p1".to_owned(),
                    blocks: vec![PromptBlock::Text {
                        text: "One".to_owned(),
                    }],
                    submitted_at_utc: ts(0),
                },
                AgentTimelineEntry::AssistantMessage {
                    entry_id: "a1".to_owned(),
                    markdown: "Done one".to_owned(),
                },
                AgentTimelineEntry::UserPrompt {
                    entry_id: "p2".to_owned(),
                    blocks: vec![PromptBlock::Text {
                        text: "Two".to_owned(),
                    }],
                    submitted_at_utc: ts(10),
                },
                AgentTimelineEntry::ToolCall {
                    tool_call_id: "tc1".to_owned(),
                    title: "Run cargo test".to_owned(),
                    detail: None,
                    status: ToolCallStatus::InProgress,
                },
            ],
        };
        let turns = project_agent_turns(&multi_working);
        assert_eq!(turns.len(), 2);
        assert!(turns[0].show_work_completed_rule);
        assert!(!turns[1].show_work_completed_rule);

        // 4. Multi-turn with Done status -> both completed.
        let mut multi_done = multi_working.clone();
        multi_done.status = ActivityStatus::Done;
        let done_turns = project_agent_turns(&multi_done);
        assert_eq!(done_turns.len(), 2);
        assert!(done_turns[0].show_work_completed_rule);
        assert!(done_turns[1].show_work_completed_rule);

        // 5. NeedsInput status -> final turn not completed.
        let mut needs_input = multi_working;
        needs_input.status = ActivityStatus::NeedsInput;
        let ni_turns = project_agent_turns(&needs_input);
        assert!(ni_turns[0].show_work_completed_rule);
        assert!(!ni_turns[1].show_work_completed_rule);

        // 6. Cancelled turn immediately after prompt (0 steps) with Done -> completed.
        let cancelled_early = AgentTabSnapshot {
            tab_id: tid,
            title: "Cancel".to_owned(),
            status: ActivityStatus::Done,
            prompt_count: 1,
            entries: vec![AgentTimelineEntry::UserPrompt {
                entry_id: "p1".to_owned(),
                blocks: vec![PromptBlock::Text {
                    text: "Cancel".to_owned(),
                }],
                submitted_at_utc: ts(0),
            }],
        };
        let cancelled_turns = project_agent_turns(&cancelled_early);
        assert_eq!(cancelled_turns.len(), 1);
        assert!(cancelled_turns[0].steps.is_empty());
        assert!(cancelled_turns[0].show_work_completed_rule);

        // 7. Defensive orphan leading step before any prompt.
        let orphan = AgentTabSnapshot {
            tab_id: tid,
            title: "Orphan".to_owned(),
            status: ActivityStatus::Done,
            prompt_count: 1,
            entries: vec![
                AgentTimelineEntry::AssistantMessage {
                    entry_id: "a0".to_owned(),
                    markdown: "Orphan".to_owned(),
                },
                AgentTimelineEntry::UserPrompt {
                    entry_id: "p1".to_owned(),
                    blocks: vec![PromptBlock::Text {
                        text: "Next".to_owned(),
                    }],
                    submitted_at_utc: ts(5),
                },
            ],
        };
        let orphan_turns = project_agent_turns(&orphan);
        assert_eq!(orphan_turns.len(), 2);
        assert!(orphan_turns[0].prompt.is_none());
        assert_eq!(orphan_turns[0].steps.len(), 1);
        assert!(orphan_turns[0].show_work_completed_rule);
        assert!(orphan_turns[1].prompt.is_some());
        assert!(orphan_turns[1].show_work_completed_rule);
    }

    #[derive(Clone, Debug)]
    enum TransitionOp {
        EnsureViewed {
            retry_failed: bool,
        },
        CompleteLoad {
            attempt_offset: i8,
            snapshot_seq: u64,
            turn_active: bool,
        },
        FailLoad {
            attempt_offset: i8,
        },
        LiveTurnStart {
            seq: u64,
        },
        LiveAssistantDelta {
            seq: u64,
            text: String,
        },
        LiveTurnFinish {
            seq: u64,
        },
        InvalidateMachine,
        ToggleExpand {
            is_tool: bool,
            idx: u8,
        },
        AppendDraft(String),
    }

    fn op_strategy() -> impl Strategy<Value = TransitionOp> {
        prop_oneof![
            any::<bool>().prop_map(|retry_failed| TransitionOp::EnsureViewed { retry_failed }),
            (-1i8..=2i8, 0u64..20u64, any::<bool>()).prop_map(
                |(attempt_offset, snapshot_seq, turn_active)| TransitionOp::CompleteLoad {
                    attempt_offset,
                    snapshot_seq,
                    turn_active,
                }
            ),
            (-1i8..=2i8).prop_map(|attempt_offset| TransitionOp::FailLoad { attempt_offset }),
            (0u64..25u64).prop_map(|seq| TransitionOp::LiveTurnStart { seq }),
            (0u64..25u64, "[a-z]{1,6}")
                .prop_map(|(seq, text)| TransitionOp::LiveAssistantDelta { seq, text }),
            (0u64..25u64).prop_map(|seq| TransitionOp::LiveTurnFinish { seq }),
            Just(TransitionOp::InvalidateMachine),
            (any::<bool>(), 0u8..4u8)
                .prop_map(|(is_tool, idx)| TransitionOp::ToggleExpand { is_tool, idx }),
            "[a-z ]{1,5}".prop_map(TransitionOp::AppendDraft),
        ]
    }

    proptest! {
        #[test]
        fn randomized_store_transitions_preserve_monotonicity_drafts_and_expand_state(
            ops in prop::collection::vec(op_strategy(), 1..80)
        ) {
            let mut store = AgentTabStore::new();
            let key = tab_key("pc1", 7);
            let mut highest_attempt: u64 = 0;
            let mut expected_draft = String::new();
            let mut expected_expanded: BTreeSet<AgentEntryKey> = BTreeSet::new();
            let mut prompt_counter: u64 = 0;

            for op in ops {
                match op {
                    TransitionOp::EnsureViewed { retry_failed } => {
                        if let Some(attempt) = store.ensure_viewed(&key, retry_failed) {
                            prop_assert!(attempt.get() > highest_attempt);
                            highest_attempt = attempt.get();
                        }
                    },
                    TransitionOp::CompleteLoad {
                        attempt_offset,
                        snapshot_seq,
                        turn_active,
                    } => {
                        let raw_attempt = highest_attempt
                            .saturating_add_signed(i64::from(attempt_offset))
                            .max(1);
                        let attempt = AgentLoadAttemptId(raw_attempt);
                        let was_active = matches!(
                            store.phase(&key),
                            AgentTabLoadPhase::Loading { attempt: a, .. } if a == attempt
                        );
                        let snapshot = if turn_active {
                            working_snapshot(key.tab_id)
                        } else {
                            idle_snapshot(key.tab_id)
                        };
                        let outcome = store.complete_load(&key, attempt, SequencedAgentTabState {
                            snapshot_seq: SeqNo::new(snapshot_seq),
                            snapshot,
                        });
                        if !was_active {
                            prop_assert_eq!(outcome, AgentLoadCompletion::IgnoredStale);
                        } else {
                            match outcome {
                                AgentLoadCompletion::Loaded => {
                                    if let AgentTabLoadPhase::Loaded { applied_seq } = store.phase(&key) {
                                        prop_assert!(applied_seq.get() >= snapshot_seq);
                                    } else {
                                        prop_assert!(false, "expected Loaded phase");
                                    }
                                },
                                AgentLoadCompletion::NeedsReload => {
                                    prop_assert_eq!(store.phase(&key), AgentTabLoadPhase::Unloaded);
                                },
                                AgentLoadCompletion::IgnoredStale => {
                                    prop_assert!(false, "active attempt cannot be stale");
                                },
                            }
                        }
                    },
                    TransitionOp::FailLoad { attempt_offset } => {
                        let raw_attempt = highest_attempt
                            .saturating_add_signed(i64::from(attempt_offset))
                            .max(1);
                        let attempt = AgentLoadAttemptId(raw_attempt);
                        let was_active = matches!(
                            store.phase(&key),
                            AgentTabLoadPhase::Loading { attempt: a, .. } if a == attempt
                        );
                        let changed = store.fail_load(&key, attempt, "err");
                        prop_assert_eq!(changed, was_active);
                    },
                    TransitionOp::LiveTurnStart { seq } => {
                        prompt_counter += 1;
                        let update = AgentUpdate::TurnStarted {
                            entry_id: format!("p-{prompt_counter}"),
                            blocks: vec![PromptBlock::Text {
                                text: "prompt".to_owned(),
                            }],
                            submitted_at_utc: ts(prompt_counter as i64),
                        };
                        let _ = store.apply_agent_event(&key, SeqNo::new(seq), &update);
                    },
                    TransitionOp::LiveAssistantDelta { seq, text } => {
                        let update = AgentUpdate::AssistantDelta {
                            entry_id: "a-live".to_owned(),
                            markdown_delta: text,
                        };
                        let _ = store.apply_agent_event(&key, SeqNo::new(seq), &update);
                    },
                    TransitionOp::LiveTurnFinish { seq } => {
                        let _ = store.apply_agent_event(&key, SeqNo::new(seq), &AgentUpdate::TurnFinished);
                    },
                    TransitionOp::InvalidateMachine => {
                        store.invalidate_machine(&key.machine);
                        prop_assert_eq!(store.phase(&key), AgentTabLoadPhase::Unloaded);
                        prop_assert!(!store.submitting_prompt(&key));
                        prop_assert!(!store.cancelling_turn(&key));
                    },
                    TransitionOp::ToggleExpand { is_tool, idx } => {
                        let raw = format!("entry-{idx}");
                        let entry_key = if is_tool {
                            AgentEntryKey::tool_call(raw)
                        } else {
                            AgentEntryKey::thought(raw)
                        };
                        let now_expanded = store.toggle_entry_expanded(&key, &entry_key);
                        if expected_expanded.remove(&entry_key) {
                            prop_assert!(!now_expanded);
                        } else {
                            let _ = expected_expanded.insert(entry_key);
                            prop_assert!(now_expanded);
                        }
                    },
                    TransitionOp::AppendDraft(text) => {
                        store.composer_draft_mut(&key).insert_str(&text);
                        expected_draft.push_str(&text);
                    },
                }

                // Invariants after every transition: draft and expand state never silently vanish.
                let actual_draft = store
                    .composer_draft(&key)
                    .map_or("", MultiLineTextState::text);
                prop_assert_eq!(actual_draft, expected_draft.as_str());
                for idx in 0u8..4u8 {
                    let raw = format!("entry-{idx}");
                    let thought_key = AgentEntryKey::thought(raw.clone());
                    let tool_key = AgentEntryKey::tool_call(raw);
                    prop_assert_eq!(
                        store.is_entry_expanded(&key, &thought_key),
                        expected_expanded.contains(&thought_key)
                    );
                    prop_assert_eq!(
                        store.is_entry_expanded(&key, &tool_key),
                        expected_expanded.contains(&tool_key)
                    );
                }
                if let Some(snap) = store.snapshot(&key) {
                    let turns = project_agent_turns(snap);
                    if snap.entries.is_empty() {
                        prop_assert!(turns.is_empty());
                    } else if let Some((last, earlier)) = turns.split_last() {
                        for turn in earlier {
                            prop_assert!(turn.show_work_completed_rule);
                        }
                        prop_assert_eq!(
                            last.show_work_completed_rule,
                            snap.status == ActivityStatus::Done
                        );
                    }
                }
            }
        }
    }
}
