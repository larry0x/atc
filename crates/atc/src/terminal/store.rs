//! Pure, sans-GPUI per-tab terminal session store, bounded early-chunk buffering, and viewport
//! geometry / scroll conversion helpers.
//!
//! Because `BridgeChannels::terminal_output` runs concurrently with RPC completion futures on the
//! GPUI thread, initial `0x02` scrollback or live output frames tagged with a freshly allocated
//! [`TerminalAttachmentGeneration`] can arrive before `CreateTerminalTab` or `AttachTerminalTab`
//! resolves in [`crate::app::AtcWindow`]. [`TerminalSessionStore`] buffers those early chunks
//! under bounded per-`(tab, generation)` caps and replays them deterministically in arrival order
//! the instant the generation is bound, while discarding strictly stale generations.

use {
    crate::{
        app::{AppState, AppUpdateEffects, MachineReplica, TabKey},
        bridge::{TerminalAttachmentGeneration, TerminalOutputChunk},
        components::theme::TerminalPalette,
        terminal::{
            attachment::{AttachAttemptId, TerminalTabAttachment, TerminalWindowSize},
            engine::{TerminalEngine, TerminalGridSize, TerminalSelectionSide},
        },
    },
    std::{
        collections::{BTreeMap, VecDeque},
        time::Duration,
    },
};

/// Maximum queued early `0x02` chunks retained per `(TabKey, TerminalAttachmentGeneration)` while
/// waiting for `CreateTerminalTab` or `AttachTerminalTab` completion.
pub const MAX_EARLY_CHUNKS_PER_GENERATION: usize = 256;

/// Maximum queued early `0x02` payload bytes (`4` MiB) retained per
/// `(TabKey, TerminalAttachmentGeneration)`.
pub const MAX_EARLY_BYTES_PER_GENERATION: usize = 4 * 1_024 * 1_024;

/// Maximum distinct future attachment generations buffered per `TabKey`.
const MAX_EARLY_GENERATIONS_PER_TAB: usize = 4;

/// Upper magnitude bound on signed scroll lines emitted from a single scroll event.
pub const MAX_SCROLL_LINES_PER_EVENT: i32 = 10_000;

/// Maximum coalesced payload byte length per queued `0x03` terminal input chunk (`4 KiB`).
pub const TERMINAL_INPUT_COALESCE_CAP_BYTES: usize = 4_096;

/// Last-resort total buffered byte ceiling (`1 MiB`) for a single tab's pending `0x03` input queue.
pub const MAX_TERMINAL_INPUT_QUEUE_BYTES: usize = 1_024 * 1_024;

/// Bounded exponential retry delay after [`crate::bridge::BridgeCallError::TerminalInputQueueFull`]:
/// `5ms`, `10ms`, `20ms`, `40ms`, capped at `50ms`.
pub const fn input_queue_retry_delay(attempt: u32) -> Duration {
    let millis = match attempt {
        0 => 5,
        1 => 10,
        2 => 20,
        3 => 40,
        _ => 50,
    };
    Duration::from_millis(millis)
}

/// Failure returned by [`TerminalInputQueue::enqueue`] when an input payload cannot be atomically
/// accepted within [`MAX_TERMINAL_INPUT_QUEUE_BYTES`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TerminalInputEnqueueError {
    /// A single payload exceeds [`MAX_TERMINAL_INPUT_QUEUE_BYTES`] (`1 MiB`).
    PayloadTooLarge,
    /// Enqueuing this payload on top of already-queued bytes would exceed
    /// [`MAX_TERMINAL_INPUT_QUEUE_BYTES`].
    QueueFull,
}

impl TerminalInputEnqueueError {
    /// Returns a concise user-facing passive `Error` banner message explaining why input was
    /// rejected.
    pub const fn banner_message(self) -> &'static str {
        match self {
            Self::PayloadTooLarge => "Paste exceeds 1 MiB terminal input limit",
            Self::QueueFull => "Terminal input buffer is full; please wait and retry",
        }
    }
}

/// Pure ordered FIFO queue of pending `0x03` PTY input chunks for one Terminal tab.
///
/// Preserves strict byte ordering while coalescing newly enqueued bytes onto a waiting back chunk
/// up to [`TERMINAL_INPUT_COALESCE_CAP_BYTES`] (`4,096` bytes) and splitting larger accepted
/// payloads into `<= 4,096`-byte chunks. Never mutates the front chunk when `chunks.len() == 1`,
/// guaranteeing that an active `peek_front()` -> async send -> `pop_front()` retry loop can never
/// lose or duplicate bytes typed while a send is in flight.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TerminalInputQueue {
    chunks: VecDeque<Vec<u8>>,
    total_bytes: usize,
}

impl TerminalInputQueue {
    /// Creates an empty [`TerminalInputQueue`].
    pub const fn new() -> Self {
        Self {
            chunks: VecDeque::new(),
            total_bytes: 0,
        }
    }

    /// Atomically enqueues non-empty PTY input `bytes`, splitting payloads larger than
    /// [`TERMINAL_INPUT_COALESCE_CAP_BYTES`] into `<= 4,096`-byte chunks and coalescing small
    /// payloads onto a waiting back chunk behind the front chunk.
    ///
    /// Returns `Err(TerminalInputEnqueueError::PayloadTooLarge)` if `bytes.len()` alone exceeds
    /// [`MAX_TERMINAL_INPUT_QUEUE_BYTES`], or `Err(TerminalInputEnqueueError::QueueFull)` if
    /// adding `bytes` to existing queued bytes would exceed [`MAX_TERMINAL_INPUT_QUEUE_BYTES`],
    /// leaving existing queued chunks untouched so bracketed pastes are never partially enqueued.
    pub fn enqueue(&mut self, bytes: &[u8]) -> Result<(), TerminalInputEnqueueError> {
        if bytes.is_empty() {
            return Ok(());
        }
        if bytes.len() > MAX_TERMINAL_INPUT_QUEUE_BYTES {
            return Err(TerminalInputEnqueueError::PayloadTooLarge);
        }
        let Some(next_total) = self.total_bytes.checked_add(bytes.len()) else {
            return Err(TerminalInputEnqueueError::QueueFull);
        };
        if next_total > MAX_TERMINAL_INPUT_QUEUE_BYTES {
            return Err(TerminalInputEnqueueError::QueueFull);
        }

        let mut remaining = bytes;
        if self.chunks.len() >= 2
            && let Some(back) = self.chunks.back_mut()
            && back.len() < TERMINAL_INPUT_COALESCE_CAP_BYTES
        {
            let space = TERMINAL_INPUT_COALESCE_CAP_BYTES - back.len();
            let take = remaining.len().min(space);
            back.extend_from_slice(&remaining[..take]);
            remaining = &remaining[take..];
        }

        while !remaining.is_empty() {
            let take = remaining.len().min(TERMINAL_INPUT_COALESCE_CAP_BYTES);
            self.chunks.push_back(remaining[..take].to_vec());
            remaining = &remaining[take..];
        }

        self.total_bytes = next_total;
        Ok(())
    }

    /// Peeks the front chunk to transmit next without removing it, allowing lossless retry on
    /// backpressure.
    pub fn peek_front(&self) -> Option<&[u8]> {
        self.chunks.front().map(Vec::as_slice)
    }

    /// Removes and returns the front chunk after transmission succeeds.
    pub fn pop_front(&mut self) -> Option<Vec<u8>> {
        let popped = self.chunks.pop_front()?;
        self.total_bytes = self.total_bytes.saturating_sub(popped.len());
        Some(popped)
    }

    /// Returns `true` when zero bytes are queued.
    pub fn is_empty(&self) -> bool {
        self.chunks.is_empty()
    }

    /// Returns the total queued byte count across all chunks.
    pub const fn total_bytes(&self) -> usize {
        self.total_bytes
    }

    /// Returns the number of queued chunks.
    pub fn chunk_count(&self) -> usize {
        self.chunks.len()
    }

    /// Discards all queued chunks and resets byte accounting to zero.
    pub fn clear(&mut self) {
        self.chunks.clear();
        self.total_bytes = 0;
    }
}

/// Stateful fractional-line scroll accumulator for smooth trackpad pixel scrolling and discrete
/// wheel scrolling.
///
/// Trackpads on 120Hz macOS and Wayland displays commonly emit sub-line `1px`–`2px` pixel deltas;
/// accumulating fractional lines across events emits one terminal scroll line per `cell_h_px` of
/// travel instead of over-scrolling on every tick, while discrete wheel notches (`is_lines == true`)
/// still emit immediately. Reversing scroll direction discards any opposite-sign fractional
/// remainder for immediate responsiveness.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct TerminalScrollAccumulator {
    remainder_lines: f32,
}

impl TerminalScrollAccumulator {
    /// Creates a fresh [`TerminalScrollAccumulator`] with zero remainder.
    pub const fn new() -> Self {
        Self {
            remainder_lines: 0.0,
        }
    }

    /// Clears any accumulated fractional scroll remainder (for example when switching active tabs).
    pub const fn reset(&mut self) {
        self.remainder_lines = 0.0;
    }

    /// Accumulates one vertical scroll delta (`is_lines == true` for discrete wheel steps,
    /// `false` for pixel trackpad deltas) and returns the signed whole line count to scroll.
    ///
    /// Positive return values scroll up into scrollback history; negative values scroll down toward
    /// the live bottom.
    pub fn accumulate(&mut self, delta_y: f32, cell_h_px: f32, is_lines: bool) -> i32 {
        if !delta_y.is_finite() || delta_y == 0.0 {
            return 0;
        }

        let delta_lines = if is_lines {
            delta_y
        } else {
            if !cell_h_px.is_finite() || cell_h_px <= 0.0 {
                return 0;
            }
            delta_y / cell_h_px
        };
        if !delta_lines.is_finite() || delta_lines == 0.0 {
            return 0;
        }

        if self.remainder_lines != 0.0 && self.remainder_lines.signum() != delta_lines.signum() {
            self.remainder_lines = 0.0;
        }

        let max = MAX_SCROLL_LINES_PER_EVENT as f32;
        self.remainder_lines += delta_lines;
        if !self.remainder_lines.is_finite() {
            self.remainder_lines = 0.0;
            return delta_lines.clamp(-max, max) as i32;
        }

        let whole = self.remainder_lines.trunc();
        self.remainder_lines -= whole;
        if !self.remainder_lines.is_finite() {
            self.remainder_lines = 0.0;
        }

        whole.clamp(-max, max) as i32
    }
}

/// Live emulation, attachment, title, and flow-control state for one Terminal tab.
pub struct TerminalTabSession {
    engine: TerminalEngine,
    attachment: TerminalTabAttachment,
    local_title: Option<String>,
    last_consumed_offset: u64,
}

impl TerminalTabSession {
    fn new_detached() -> Self {
        Self {
            engine: TerminalEngine::new(TerminalGridSize::default()),
            attachment: TerminalTabAttachment::new_detached(),
            local_title: None,
            last_consumed_offset: 0,
        }
    }

    fn new_attached(
        generation: TerminalAttachmentGeneration,
        initial_size: TerminalWindowSize,
    ) -> Self {
        Self {
            engine: TerminalEngine::new(initial_size.grid),
            attachment: TerminalTabAttachment::new_attached(generation, initial_size),
            local_title: None,
            last_consumed_offset: 0,
        }
    }

    /// Returns a shared reference to the underlying headless [`TerminalEngine`].
    pub const fn engine(&self) -> &TerminalEngine {
        &self.engine
    }

    /// Returns a mutable reference to the underlying headless [`TerminalEngine`].
    pub const fn engine_mut(&mut self) -> &mut TerminalEngine {
        &mut self.engine
    }

    /// Returns a shared reference to the Policy 4A [`TerminalTabAttachment`] state machine.
    pub const fn attachment(&self) -> &TerminalTabAttachment {
        &self.attachment
    }

    /// Returns a mutable reference to the Policy 4A [`TerminalTabAttachment`] state machine.
    pub const fn attachment_mut(&mut self) -> &mut TerminalTabAttachment {
        &mut self.attachment
    }

    /// Returns the most recent local `OSC 0`/`2` title emitted by the PTY stream, if any.
    pub fn local_title(&self) -> Option<&str> {
        self.local_title.as_deref()
    }

    /// Returns the highest monotonic stream byte offset consumed by this session.
    pub const fn last_consumed_offset(&self) -> u64 {
        self.last_consumed_offset
    }

    fn feed_chunk(
        &mut self,
        chunk: &TerminalOutputChunk,
        palette: &TerminalPalette,
        pty_write_out: &mut Vec<u8>,
    ) {
        let events = self.engine.feed(&chunk.data, palette);
        if let Some(title) = events.title {
            self.local_title = Some(title);
        } else if events.reset_title {
            self.local_title = None;
        }
        if !events.pty_write.is_empty() {
            pty_write_out.extend_from_slice(&events.pty_write);
        }
        let chunk_end = chunk.stream_offset.saturating_add(chunk.data.len() as u64);
        self.last_consumed_offset = self.last_consumed_offset.max(chunk_end);
    }
}

/// Combined side effects produced by replaying buffered early chunks when binding a generation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TerminalFeedSummary {
    /// Combined PTY query replies (`DSR`, `DA`, `OSC` color queries) to transmit over `0x03`.
    pub pty_write: Vec<u8>,
    /// Highest consumed byte offset if at least one early chunk was replayed (`None` otherwise).
    pub consumed_offset: Option<u64>,
    /// Attachment generation bound to the session.
    pub generation: TerminalAttachmentGeneration,
}

/// Disposition returned by [`TerminalSessionStore::ingest_output_chunk`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OutputIngestOutcome {
    /// Chunk matched the active attached generation and was fed into the emulator immediately.
    Fed {
        pty_write: Vec<u8>,
        consumed_offset: u64,
        generation: TerminalAttachmentGeneration,
    },
    /// Chunk arrived before its generation was bound and was queued in the bounded early buffer.
    Buffered,
    /// Chunk belonged to a strictly older superseded generation and was dropped.
    IgnoredStale,
}

#[derive(Clone, Debug, Default)]
struct EarlyChunkBuffer {
    chunks: VecDeque<TerminalOutputChunk>,
    total_bytes: usize,
    max_evicted_end_offset: u64,
}

impl EarlyChunkBuffer {
    fn push(&mut self, mut chunk: TerminalOutputChunk) {
        // Clamp an individual oversized chunk to the tail `MAX_EARLY_BYTES_PER_GENERATION` bytes
        // while advancing `stream_offset` so `0x04` flow-control progress stays exact.
        if chunk.data.len() > MAX_EARLY_BYTES_PER_GENERATION {
            let trim = chunk.data.len() - MAX_EARLY_BYTES_PER_GENERATION;
            let _ = chunk.data.drain(..trim);
            chunk.stream_offset = chunk.stream_offset.saturating_add(trim as u64);
            chunk.gap_detected = true;
            self.clear_for_eviction();
        }

        while self.chunks.len() >= MAX_EARLY_CHUNKS_PER_GENERATION
            || self.total_bytes.saturating_add(chunk.data.len()) > MAX_EARLY_BYTES_PER_GENERATION
        {
            let Some(evicted) = self.chunks.pop_front() else {
                break;
            };
            self.total_bytes = self.total_bytes.saturating_sub(evicted.data.len());
            let evicted_end = evicted
                .stream_offset
                .saturating_add(evicted.data.len() as u64);
            self.max_evicted_end_offset = self.max_evicted_end_offset.max(evicted_end);
        }

        self.total_bytes = self.total_bytes.saturating_add(chunk.data.len());
        self.chunks.push_back(chunk);
    }

    fn clear_for_eviction(&mut self) {
        while let Some(evicted) = self.chunks.pop_front() {
            let evicted_end = evicted
                .stream_offset
                .saturating_add(evicted.data.len() as u64);
            self.max_evicted_end_offset = self.max_evicted_end_offset.max(evicted_end);
        }
        self.total_bytes = 0;
    }
}

/// Pure, sans-GPUI store managing all client-side [`TerminalTabSession`] instances and bounded
/// early `0x02` chunk queues across configured machines.
#[derive(Default)]
pub struct TerminalSessionStore {
    sessions: BTreeMap<TabKey, TerminalTabSession>,
    early_chunks: BTreeMap<TabKey, BTreeMap<TerminalAttachmentGeneration, EarlyChunkBuffer>>,
}

impl TerminalSessionStore {
    /// Creates an empty [`TerminalSessionStore`].
    pub const fn new() -> Self {
        Self {
            sessions: BTreeMap::new(),
            early_chunks: BTreeMap::new(),
        }
    }

    /// Looks up a live [`TerminalTabSession`] by [`TabKey`].
    pub fn session(&self, tab_key: &TabKey) -> Option<&TerminalTabSession> {
        self.sessions.get(tab_key)
    }

    /// Looks up a mutable [`TerminalTabSession`] by [`TabKey`].
    pub fn session_mut(&mut self, tab_key: &TabKey) -> Option<&mut TerminalTabSession> {
        self.sessions.get_mut(tab_key)
    }

    /// Returns the number of tracked [`TerminalTabSession`] entries.
    pub fn session_count(&self) -> usize {
        self.sessions.len()
    }

    /// Binds a freshly created Terminal tab returned by `CreateTerminalTab` directly into
    /// [`crate::terminal::TerminalAttachmentPhase::Attached`] with `generation` and
    /// `initial_size`, replaying any buffered early chunks matching `generation` and discarding
    /// strictly older early generations.
    pub fn register_created_tab(
        &mut self,
        tab_key: TabKey,
        generation: TerminalAttachmentGeneration,
        initial_size: TerminalWindowSize,
        palette: &TerminalPalette,
    ) -> TerminalFeedSummary {
        let mut session = TerminalTabSession::new_attached(generation, initial_size);
        let summary = self.drain_and_feed_early_chunks(&tab_key, generation, &mut session, palette);
        let _ = self.sessions.insert(tab_key, session);
        summary
    }

    /// Records that `tab_key` is being viewed, creating a `Detached` session if absent and
    /// calling [`TerminalTabAttachment::on_viewed`].
    ///
    /// Returns `Some(attempt)` strictly when the caller should dispatch `AttachTerminalTab`.
    pub fn ensure_viewed(&mut self, tab_key: &TabKey) -> Option<AttachAttemptId> {
        let session = self
            .sessions
            .entry(tab_key.clone())
            .or_insert_with(TerminalTabSession::new_detached);
        session.attachment.on_viewed()
    }

    /// Completes an in-flight `AttachTerminalTab` RPC for `(tab_key, attempt)` with `generation`.
    ///
    /// If accepted by [`TerminalTabAttachment::on_attached`], resets the session's emulator
    /// (preserving its current [`TerminalGridSize`]), clears `local_title` and
    /// `last_consumed_offset`, replays any buffered early chunks matching `generation`, discards
    /// strictly older early generations, and returns `Some(TerminalFeedSummary)`.
    pub fn complete_attach(
        &mut self,
        tab_key: &TabKey,
        attempt: AttachAttemptId,
        generation: TerminalAttachmentGeneration,
        palette: &TerminalPalette,
    ) -> Option<TerminalFeedSummary> {
        let mut session = self.sessions.remove(tab_key)?;
        if !session.attachment.on_attached(attempt, generation) {
            let _ = self.sessions.insert(tab_key.clone(), session);
            return None;
        }
        let preserved_size = session.engine.grid_size();
        session.engine = TerminalEngine::new(preserved_size);
        session.local_title = None;
        session.last_consumed_offset = 0;

        let summary = self.drain_and_feed_early_chunks(tab_key, generation, &mut session, palette);
        let _ = self.sessions.insert(tab_key.clone(), session);
        Some(summary)
    }

    /// Records that an in-flight `AttachTerminalTab` RPC for `(tab_key, attempt)` failed.
    pub fn fail_attach(
        &mut self,
        tab_key: &TabKey,
        attempt: AttachAttemptId,
        reason: impl Into<String>,
    ) -> bool {
        let Some(session) = self.sessions.get_mut(tab_key) else {
            return false;
        };
        session.attachment.on_attach_failed(attempt, reason)
    }

    /// Ingests one incoming `0x02` [`TerminalOutputChunk`] from `BridgeChannels::terminal_output`.
    ///
    /// - If the tab is currently `Attached` with matching `attachment_generation`, feeds `data`
    ///   directly into the emulator, updates `local_title`, advances `last_consumed_offset` (even
    ///   when `gap_detected` is `true` so `0x04` flow control stays unblocked), and returns
    ///   [`OutputIngestOutcome::Fed`].
    /// - If the tab is `Attached` with a strictly newer generation (`chunk.gen < active.gen`),
    ///   drops the chunk and returns [`OutputIngestOutcome::IgnoredStale`].
    /// - Otherwise (unregistered, `Detached`, `Attaching`, `Failed`, or `chunk.gen > active.gen`),
    ///   buffers the chunk under bounded caps and returns [`OutputIngestOutcome::Buffered`].
    pub fn ingest_output_chunk(
        &mut self,
        chunk: TerminalOutputChunk,
        palette: &TerminalPalette,
    ) -> OutputIngestOutcome {
        let tab_key = TabKey {
            machine: chunk.machine.clone(),
            tab_id: chunk.tab_id,
        };

        if let Some(session) = self.sessions.get_mut(&tab_key)
            && let Some(active_gen) = session.attachment.generation()
        {
            if chunk.attachment_generation == active_gen {
                let mut pty_write = Vec::new();
                session.feed_chunk(&chunk, palette, &mut pty_write);
                return OutputIngestOutcome::Fed {
                    pty_write,
                    consumed_offset: session.last_consumed_offset,
                    generation: active_gen,
                };
            }
            if chunk.attachment_generation < active_gen {
                return OutputIngestOutcome::IgnoredStale;
            }
        }

        self.buffer_early_chunk(tab_key, chunk);
        OutputIngestOutcome::Buffered
    }

    /// Reconciles live terminal sessions and early chunk buffers against [`AppUpdateEffects`] and
    /// the post-update [`AppState`].
    ///
    /// - Removes sessions and early chunks for explicitly removed tabs and removed workspaces on
    ///   online machines (checking `state` snapshots so unaffected tabs remain intact).
    /// - For machines in `effects.offline_machines`, disconnects sessions (`on_disconnected()`,
    ///   preserving monotonic `AttachAttemptId` counters), clears early chunks, resets
    ///   `last_consumed_offset = 0`, and clears `local_title`.
    /// - For machines in `effects.reconnected_machines`, prunes any session absent from the
    ///   reconnected snapshot (if online) and disconnects surviving sessions cleanly so viewing
    ///   them triggers a fresh attach and scrollback replay.
    pub fn reconcile_effects(&mut self, effects: &AppUpdateEffects, state: &AppState) {
        // 1. Remove explicitly closed tabs on machines that did NOT just go offline (a machine
        //    transitioning offline emits all its prior tabs in `removed_tabs`, which we instead
        //    disconnect below so monotonic attempt counters survive reconnect).
        for tab_key in &effects.removed_tabs {
            if effects.offline_machines.contains(&tab_key.machine) {
                continue;
            }
            let _ = self.sessions.remove(tab_key);
            let _ = self.early_chunks.remove(tab_key);
        }

        // 2. Remove sessions and early chunks belonging to removed workspaces on online machines.
        if !effects.removed_workspaces.is_empty() {
            let retain_for_removed_ws = |key: &TabKey| {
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
            };
            self.sessions.retain(|key, _| retain_for_removed_ws(key));
            self.early_chunks
                .retain(|key, _| retain_for_removed_ws(key));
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

        // 4. Disconnect sessions and discard early chunks for offline and reconnected machines.
        if !effects.offline_machines.is_empty() || !effects.reconnected_machines.is_empty() {
            let is_affected = |key: &TabKey| {
                effects.offline_machines.contains(&key.machine)
                    || effects.reconnected_machines.contains(&key.machine)
            };
            for (key, session) in &mut self.sessions {
                if is_affected(key) {
                    session.attachment.on_disconnected();
                    session.last_consumed_offset = 0;
                    session.local_title = None;
                }
            }
            self.early_chunks.retain(|key, _| !is_affected(key));
        }
    }

    /// Returns the live local `OSC 0`/`2` title for `tab_key` if set and non-empty, otherwise
    /// returns `fallback`.
    pub fn display_title<'a>(&'a self, tab_key: &TabKey, fallback: &'a str) -> &'a str {
        self.sessions
            .get(tab_key)
            .and_then(TerminalTabSession::local_title)
            .filter(|title| !title.is_empty())
            .unwrap_or(fallback)
    }

    fn buffer_early_chunk(&mut self, tab_key: TabKey, chunk: TerminalOutputChunk) {
        let gen_map = self.early_chunks.entry(tab_key).or_default();
        let entry = gen_map.entry(chunk.attachment_generation).or_default();
        entry.push(chunk);

        while gen_map.len() > MAX_EARLY_GENERATIONS_PER_TAB {
            let Some(&oldest_gen) = gen_map.keys().next() else {
                break;
            };
            let _ = gen_map.remove(&oldest_gen);
        }
    }

    fn drain_and_feed_early_chunks(
        &mut self,
        tab_key: &TabKey,
        generation: TerminalAttachmentGeneration,
        session: &mut TerminalTabSession,
        palette: &TerminalPalette,
    ) -> TerminalFeedSummary {
        let mut pty_write = Vec::new();
        let mut fed_any = false;

        if let Some(gen_map) = self.early_chunks.get_mut(tab_key) {
            let matching = gen_map.remove(&generation);
            gen_map.retain(|&buffered_gen, _| buffered_gen > generation);
            if gen_map.is_empty() {
                let _ = self.early_chunks.remove(tab_key);
            }

            if let Some(buffer) = matching {
                if buffer.max_evicted_end_offset > 0 {
                    session.last_consumed_offset = session
                        .last_consumed_offset
                        .max(buffer.max_evicted_end_offset);
                    fed_any = true;
                }
                for chunk in &buffer.chunks {
                    session.feed_chunk(chunk, palette, &mut pty_write);
                    fed_any = true;
                }
            }
        }

        TerminalFeedSummary {
            pty_write,
            consumed_offset: fed_any.then_some(session.last_consumed_offset),
            generation,
        }
    }
}

/// Computes clamped usable pixel dimensions `(pixel_w, pixel_h)` for `ResizeTerminalTab` after
/// subtracting horizontal and vertical padding on both sides.
pub fn calculate_terminal_pixel_size(
    viewport_w_px: f32,
    viewport_h_px: f32,
    padding_x_px: f32,
    padding_y_px: f32,
) -> (u16, u16) {
    (
        compute_usable_axis_pixels(viewport_w_px, padding_x_px),
        compute_usable_axis_pixels(viewport_h_px, padding_y_px),
    )
}

fn compute_usable_axis_pixels(viewport_px: f32, padding_each_side_px: f32) -> u16 {
    if !viewport_px.is_finite() || !padding_each_side_px.is_finite() || viewport_px <= 0.0 {
        return 0;
    }
    let usable = (viewport_px - 2.0 * padding_each_side_px.max(0.0)).floor();
    if !usable.is_finite() || usable <= 0.0 {
        0
    } else if usable >= f32::from(u16::MAX) {
        u16::MAX
    } else {
        usable as u16
    }
}

/// Maps local pointer coordinates `(local_x_px, local_y_px)` relative to the terminal canvas
/// top-left origin into clamped 0-indexed viewport coordinates `(row, col, side)` within
/// `[0, size.rows - 1] × [0, size.cols - 1]` and left/right cell half.
pub fn viewport_point_to_cell(
    local_x_px: f32,
    local_y_px: f32,
    padding_x_px: f32,
    padding_y_px: f32,
    cell_w_px: f32,
    cell_h_px: f32,
    size: TerminalGridSize,
) -> (usize, usize, TerminalSelectionSide) {
    if !cell_w_px.is_finite() || cell_w_px <= 0.0 || !cell_h_px.is_finite() || cell_h_px <= 0.0 {
        return (0, 0, TerminalSelectionSide::Left);
    }

    let max_row = usize::from(size.rows).saturating_sub(1);
    let max_col = usize::from(size.cols).saturating_sub(1);
    let pad_x = if padding_x_px.is_finite() {
        padding_x_px.max(0.0)
    } else {
        0.0
    };
    let pad_y = if padding_y_px.is_finite() {
        padding_y_px.max(0.0)
    } else {
        0.0
    };
    let x = if local_x_px.is_finite() {
        local_x_px
    } else {
        0.0
    };
    let y = if local_y_px.is_finite() {
        local_y_px
    } else {
        0.0
    };

    let rel_x = x - pad_x;
    let rel_y = y - pad_y;

    let row = if rel_y <= 0.0 {
        0
    } else {
        let raw_row = (rel_y / cell_h_px).floor();
        if !raw_row.is_finite() || raw_row <= 0.0 {
            0
        } else if raw_row >= max_row as f32 {
            max_row
        } else {
            raw_row as usize
        }
    };

    let content_w = (max_col + 1) as f32 * cell_w_px;
    let (col, side) = if rel_x < 0.0 {
        (0, TerminalSelectionSide::Left)
    } else if rel_x >= content_w {
        (max_col, TerminalSelectionSide::Right)
    } else {
        let cell_f = rel_x / cell_w_px;
        let col = if !cell_f.is_finite() || cell_f <= 0.0 {
            0
        } else if cell_f >= max_col as f32 {
            max_col
        } else {
            cell_f.floor() as usize
        };
        let frac = (cell_f - col as f32).clamp(0.0, 1.0);
        let side = if frac >= 0.5 {
            TerminalSelectionSide::Right
        } else {
            TerminalSelectionSide::Left
        };
        (col, side)
    };

    (row, col, side)
}

/// Converts a vertical scroll delta (`is_lines == true` for discrete wheel steps, `false` for
/// pixel trackpad deltas) into signed terminal scroll lines without dropping small non-zero
/// gestures or overflowing `i32`.
///
/// Positive return values scroll up into scrollback history; negative values scroll down toward
/// the live bottom.
pub fn scroll_delta_to_lines(delta_y_px: f32, cell_h_px: f32, is_lines: bool) -> i32 {
    if !delta_y_px.is_finite() || delta_y_px == 0.0 {
        return 0;
    }

    let raw_lines = if is_lines {
        delta_y_px
    } else {
        if !cell_h_px.is_finite() || cell_h_px <= 0.0 {
            return 0;
        }
        delta_y_px / cell_h_px
    };

    if !raw_lines.is_finite() || raw_lines == 0.0 {
        return 0;
    }

    let max = MAX_SCROLL_LINES_PER_EVENT as f32;
    let rounded = raw_lines.round();
    if rounded == 0.0 {
        if raw_lines > 0.0 {
            1
        } else {
            -1
        }
    } else {
        rounded.clamp(-max, max) as i32
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            bridge::{BridgeUpdate, BridgeUpdateSeq, SequencedBridgeUpdate, ServerHelloMeta},
            components::theme::Theme,
            config::{MachineConfig, MachineEndpoint, ThemeName},
        },
        atc_protocol::{
            BootId, DaemonEvent, DaemonSnapshot, HomeSubPath, MachineName, PROTOCOL_VERSION, SeqNo,
            TabDetails, TabId, TabRecord, UtcTimestamp, WorkspaceId, WorkspaceRecord,
        },
        std::time::{Duration, Instant},
    };

    fn palette() -> TerminalPalette {
        *Theme::for_name(ThemeName::Dark).terminal()
    }

    fn machine_name(name: &str) -> Result<MachineName, atc_protocol::ProtocolError> {
        MachineName::try_new(name)
    }

    fn machine_cfg(
        name: &str,
        endpoint: &str,
    ) -> Result<MachineConfig, Box<dyn core::error::Error>> {
        Ok(MachineConfig {
            name: MachineName::try_new(name)?,
            endpoint: MachineEndpoint::parse(endpoint)?,
        })
    }

    fn gen_id(raw: u64) -> TerminalAttachmentGeneration {
        TerminalAttachmentGeneration::new_for_test(raw)
    }

    fn chunk(
        machine: &MachineName,
        tab_id: TabId,
        generation: u64,
        offset: u64,
        data: &[u8],
    ) -> TerminalOutputChunk {
        TerminalOutputChunk {
            machine: machine.clone(),
            tab_id,
            attachment_generation: gen_id(generation),
            stream_offset: offset,
            data: data.to_vec(),
            gap_detected: false,
        }
    }

    #[test]
    fn early_chunks_replay_in_order_on_complete_attach_and_register_created_tab_and_discard_stale()
    -> Result<(), atc_protocol::ProtocolError> {
        let pal = palette();
        let host = machine_name("host-a")?;
        let tab_attach = TabId::from_bytes([1; 16]);
        let tab_create = TabId::from_bytes([2; 16]);
        let key_attach = TabKey {
            machine: host.clone(),
            tab_id: tab_attach,
        };
        let key_create = TabKey {
            machine: host.clone(),
            tab_id: tab_create,
        };

        let mut store = TerminalSessionStore::new();

        // 1. Pre-existing tab: view starts attaching; chunks for old gen 1 and target gen 2 arrive
        //    before `complete_attach` runs.
        let Some(attempt) = store.ensure_viewed(&key_attach) else {
            panic!("expected attach attempt");
        };
        assert_eq!(
            store.ingest_output_chunk(chunk(&host, tab_attach, 1, 0, b"stale-old"), &pal),
            OutputIngestOutcome::Buffered
        );
        assert_eq!(
            store.ingest_output_chunk(
                chunk(&host, tab_attach, 2, 0, b"\x1b]2;early-title\x07hel"),
                &pal
            ),
            OutputIngestOutcome::Buffered
        );
        assert_eq!(
            store.ingest_output_chunk(chunk(&host, tab_attach, 2, 22, b"lo\x1b[6n"), &pal),
            OutputIngestOutcome::Buffered
        );

        let Some(summary) = store.complete_attach(&key_attach, attempt, gen_id(2), &pal) else {
            panic!("expected attach completion");
        };
        assert_eq!(summary.generation, gen_id(2));
        assert_eq!(summary.consumed_offset, Some(28));
        assert_eq!(summary.pty_write, b"\x1b[1;6R");
        assert_eq!(store.display_title(&key_attach, "Terminal"), "early-title");
        let Some(session) = store.session(&key_attach) else {
            panic!("expected session");
        };
        let snap = session.engine().extract_render_snapshot(&pal, true);
        assert_eq!(snap.text_rows[0].runs[0].text, "hello");

        // Strictly older gen 1 arriving after gen 2 is bound is ignored as stale.
        assert_eq!(
            store.ingest_output_chunk(chunk(&host, tab_attach, 1, 10, b"late-stale"), &pal),
            OutputIngestOutcome::IgnoredStale
        );
        // Strictly newer gen 3 arriving before a subsequent re-attach is buffered cleanly.
        assert_eq!(
            store.ingest_output_chunk(chunk(&host, tab_attach, 3, 0, b"future-gen"), &pal),
            OutputIngestOutcome::Buffered
        );

        // 2. Newly created tab: chunks arrive before `register_created_tab` runs on GPUI thread.
        assert_eq!(
            store.ingest_output_chunk(chunk(&host, tab_create, 4, 0, b"old-discarded"), &pal),
            OutputIngestOutcome::Buffered
        );
        assert_eq!(
            store.ingest_output_chunk(chunk(&host, tab_create, 5, 0, b"prompt> "), &pal),
            OutputIngestOutcome::Buffered
        );
        assert_eq!(
            store.ingest_output_chunk(chunk(&host, tab_create, 5, 8, b"ls"), &pal),
            OutputIngestOutcome::Buffered
        );

        let created_summary = store.register_created_tab(
            key_create.clone(),
            gen_id(5),
            TerminalWindowSize::new(TerminalGridSize::new(80, 24), 640, 384),
            &pal,
        );
        assert_eq!(created_summary.generation, gen_id(5));
        assert_eq!(created_summary.consumed_offset, Some(10));
        let Some(created_session) = store.session(&key_create) else {
            panic!("expected created session");
        };
        assert!(
            !created_session
                .attachment()
                .needs_resize(TerminalWindowSize::new(
                    TerminalGridSize::new(80, 24),
                    640,
                    384
                ))
        );
        assert!(
            created_session
                .attachment()
                .needs_resize(TerminalWindowSize::new(
                    TerminalGridSize::new(80, 24),
                    642,
                    384
                ))
        );
        let created_snap = created_session.engine().extract_render_snapshot(&pal, true);
        assert_eq!(created_snap.text_rows[0].runs[0].text, "prompt> ls");

        // Gap-detected live chunk still feeds and advances consumed_offset for 0x04 flow control.
        let mut gap_chunk = chunk(&host, tab_create, 5, 100, b" after-gap");
        gap_chunk.gap_detected = true;
        let outcome = store.ingest_output_chunk(gap_chunk, &pal);
        assert_eq!(outcome, OutputIngestOutcome::Fed {
            pty_write: Vec::new(),
            consumed_offset: 110,
            generation: gen_id(5),
        });
        Ok(())
    }

    #[test]
    fn early_chunk_buffer_enforces_chunk_count_and_byte_caps()
    -> Result<(), atc_protocol::ProtocolError> {
        let pal = palette();
        let host = machine_name("host-a")?;
        let tab_id = TabId::from_bytes([9; 16]);
        let key = TabKey {
            machine: host.clone(),
            tab_id,
        };
        let mut store = TerminalSessionStore::new();

        // Push more than MAX_EARLY_CHUNKS_PER_GENERATION small chunks.
        let total_chunks = MAX_EARLY_CHUNKS_PER_GENERATION + 25;
        for idx in 0..total_chunks {
            let offset = (idx as u64) * 2;
            let _ = store.ingest_output_chunk(chunk(&host, tab_id, 1, offset, b"ab"), &pal);
        }
        let buffered = &store.early_chunks[&key][&gen_id(1)];
        assert_eq!(buffered.chunks.len(), MAX_EARLY_CHUNKS_PER_GENERATION);
        assert_eq!(buffered.total_bytes, MAX_EARLY_CHUNKS_PER_GENERATION * 2);

        // Push a chunk exceeding MAX_EARLY_BYTES_PER_GENERATION: capped cleanly while preserving end offset.
        let oversized_len = MAX_EARLY_BYTES_PER_GENERATION + 64;
        let oversized = TerminalOutputChunk {
            machine: host,
            tab_id,
            attachment_generation: gen_id(2),
            stream_offset: 1_000,
            data: vec![b'x'; oversized_len],
            gap_detected: false,
        };
        let _ = store.ingest_output_chunk(oversized, &pal);
        let capped = &store.early_chunks[&key][&gen_id(2)];
        assert_eq!(capped.chunks.len(), 1);
        assert_eq!(capped.total_bytes, MAX_EARLY_BYTES_PER_GENERATION);
        let only = &capped.chunks[0];
        assert!(only.gap_detected);
        assert_eq!(
            only.stream_offset + only.data.len() as u64,
            1_000 + oversized_len as u64
        );
        Ok(())
    }

    #[test]
    fn complete_attach_resets_prior_engine_state_on_reconnect_before_replaying_scrollback()
    -> Result<(), atc_protocol::ProtocolError> {
        let pal = palette();
        let host = machine_name("host-a")?;
        let tab_id = TabId::from_bytes([3; 16]);
        let key = TabKey {
            machine: host.clone(),
            tab_id,
        };
        let mut store = TerminalSessionStore::new();

        // Initial session resized to 40x10 with content and title.
        let _ = store.register_created_tab(
            key.clone(),
            gen_id(1),
            TerminalWindowSize::from_grid(TerminalGridSize::new(40, 10)),
            &pal,
        );
        let _ = store.ingest_output_chunk(
            chunk(&host, tab_id, 1, 0, b"\x1b]2;before-drop\x07OLD-CONTENT"),
            &pal,
        );
        assert_eq!(store.display_title(&key, "Terminal"), "before-drop");

        // Disconnect via reconcile_effects -> detached, title cleared, offset reset.
        let empty_app = AppState::from_machines(&[]);
        store.reconcile_effects(
            &AppUpdateEffects {
                offline_machines: vec![host.clone()],
                ..AppUpdateEffects::default()
            },
            &empty_app,
        );
        assert_eq!(store.display_title(&key, "Terminal"), "Terminal");
        assert!(
            store
                .session(&key)
                .is_some_and(|s| s.attachment().is_detached() && s.last_consumed_offset() == 0)
        );

        // Re-view and re-attach with gen 2 scrollback; prior "OLD-CONTENT" must be wiped and size preserved.
        let Some(attempt) = store.ensure_viewed(&key) else {
            panic!("expected reattach attempt");
        };
        let _ = store.ingest_output_chunk(chunk(&host, tab_id, 2, 0, b"FRESH"), &pal);
        let Some(summary) = store.complete_attach(&key, attempt, gen_id(2), &pal) else {
            panic!("expected reattach completion");
        };
        assert_eq!(summary.consumed_offset, Some(5));
        let Some(session) = store.session(&key) else {
            panic!("expected session");
        };
        assert_eq!(session.engine().grid_size(), TerminalGridSize::new(40, 10));
        let snap = session.engine().extract_render_snapshot(&pal, true);
        assert_eq!(snap.text_rows.len(), 1);
        assert_eq!(snap.text_rows[0].runs[0].text, "FRESH");
        Ok(())
    }

    #[test]
    fn reconcile_effects_purges_removed_tabs_workspaces_and_disconnects_offline_reconnected()
    -> Result<(), Box<dyn core::error::Error>> {
        let pal = palette();
        let host_a = machine_name("host-a")?;
        let host_b = machine_name("host-b")?;
        let mut app = AppState::from_machines(&[
            machine_cfg("host-a", "unix:///tmp/a.sock")?,
            machine_cfg("host-b", "tcp://100.64.0.2:7640")?,
        ]);
        let t0 = Instant::now();
        let stamp = UtcTimestamp::from_unix_millis(1_798_600_000_000)?;
        let ws_a1 = WorkspaceId::from_bytes([1; 16]);
        let ws_a2 = WorkspaceId::from_bytes([2; 16]);
        let ws_b1 = WorkspaceId::from_bytes([3; 16]);
        let tab_a1 = TabId::from_bytes([11; 16]);
        let tab_a2 = TabId::from_bytes([12; 16]);
        let tab_b1 = TabId::from_bytes([21; 16]);

        let _ = app.apply_bridge_update(
            &SequencedBridgeUpdate {
                seq: BridgeUpdateSeq::new(1),
                update: BridgeUpdate::BecameOnline {
                    machine: host_a.clone(),
                    hello: ServerHelloMeta {
                        protocol_version: PROTOCOL_VERSION,
                        server_machine_name: host_a.clone(),
                        boot_id: BootId::try_new("boot-a")?,
                    },
                    seq: SeqNo::new(1),
                    snapshot: DaemonSnapshot {
                        configured_harnesses: Vec::new(),
                        workspaces: vec![
                            WorkspaceRecord {
                                workspace_id: ws_a1,
                                sub_path: HomeSubPath::try_new("ws-a1")?,
                                git_summary: None,
                                created_at_utc: stamp.clone(),
                                updated_at_utc: stamp.clone(),
                            },
                            WorkspaceRecord {
                                workspace_id: ws_a2,
                                sub_path: HomeSubPath::try_new("ws-a2")?,
                                git_summary: None,
                                created_at_utc: stamp.clone(),
                                updated_at_utc: stamp.clone(),
                            },
                        ],
                        tabs: vec![
                            TabRecord {
                                tab_id: tab_a1,
                                workspace_id: ws_a1,
                                title: "Terminal".to_owned(),
                                details: TabDetails::Terminal,
                                created_at_utc: stamp.clone(),
                                updated_at_utc: stamp.clone(),
                            },
                            TabRecord {
                                tab_id: tab_a2,
                                workspace_id: ws_a2,
                                title: "Terminal".to_owned(),
                                details: TabDetails::Terminal,
                                created_at_utc: stamp.clone(),
                                updated_at_utc: stamp.clone(),
                            },
                        ],
                    },
                    reboot_detected: false,
                },
            },
            t0,
        );
        let _ = app.apply_bridge_update(
            &SequencedBridgeUpdate {
                seq: BridgeUpdateSeq::new(2),
                update: BridgeUpdate::BecameOnline {
                    machine: host_b.clone(),
                    hello: ServerHelloMeta {
                        protocol_version: PROTOCOL_VERSION,
                        server_machine_name: host_b.clone(),
                        boot_id: BootId::try_new("boot-b")?,
                    },
                    seq: SeqNo::new(1),
                    snapshot: DaemonSnapshot {
                        configured_harnesses: Vec::new(),
                        workspaces: vec![WorkspaceRecord {
                            workspace_id: ws_b1,
                            sub_path: HomeSubPath::try_new("ws-b1")?,
                            git_summary: None,
                            created_at_utc: stamp.clone(),
                            updated_at_utc: stamp.clone(),
                        }],
                        tabs: vec![TabRecord {
                            tab_id: tab_b1,
                            workspace_id: ws_b1,
                            title: "Terminal".to_owned(),
                            details: TabDetails::Terminal,
                            created_at_utc: stamp.clone(),
                            updated_at_utc: stamp,
                        }],
                    },
                    reboot_detected: false,
                },
            },
            t0,
        );

        let key_a1 = TabKey {
            machine: host_a.clone(),
            tab_id: tab_a1,
        };
        let key_a2 = TabKey {
            machine: host_a.clone(),
            tab_id: tab_a2,
        };
        let key_b1 = TabKey {
            machine: host_b.clone(),
            tab_id: tab_b1,
        };

        let mut store = TerminalSessionStore::new();
        let _ = store.register_created_tab(
            key_a1.clone(),
            gen_id(1),
            TerminalWindowSize::default(),
            &pal,
        );
        let _ = store.register_created_tab(
            key_a2.clone(),
            gen_id(2),
            TerminalWindowSize::default(),
            &pal,
        );
        let _ = store.register_created_tab(
            key_b1.clone(),
            gen_id(3),
            TerminalWindowSize::default(),
            &pal,
        );
        let _ =
            store.ingest_output_chunk(chunk(&host_a, tab_a2, 2, 0, b"\x1b]0;live-a2\x07"), &pal);

        // 1. Removing tab_a1 removes strictly tab_a1 while leaving tab_a2 and tab_b1 intact.
        let remove_effects = app.apply_bridge_update(
            &SequencedBridgeUpdate {
                seq: BridgeUpdateSeq::new(3),
                update: BridgeUpdate::DaemonEventApplied {
                    machine: host_a.clone(),
                    seq: SeqNo::new(2),
                    event: DaemonEvent::TabRemoved { tab_id: tab_a1 },
                },
            },
            t0,
        );
        store.reconcile_effects(&remove_effects, &app);
        assert!(store.session(&key_a1).is_none());
        assert!(store.session(&key_a2).is_some());
        assert!(store.session(&key_b1).is_some());

        // 1b. Removing ws_a1 purges any stale session/early chunks absent from host-a's snapshot
        //     while preserving live tab_a2 on unaffected ws_a2 and tab_b1 on host-b.
        let stale_ws_tab = TabId::from_bytes([19; 16]);
        let key_stale_ws = TabKey {
            machine: host_a.clone(),
            tab_id: stale_ws_tab,
        };
        let _ = store.register_created_tab(
            key_stale_ws.clone(),
            gen_id(9),
            TerminalWindowSize::default(),
            &pal,
        );
        let _ = store.ingest_output_chunk(chunk(&host_a, stale_ws_tab, 10, 0, b"buffered"), &pal);
        let ws_remove_effects = app.apply_bridge_update(
            &SequencedBridgeUpdate {
                seq: BridgeUpdateSeq::new(4),
                update: BridgeUpdate::DaemonEventApplied {
                    machine: host_a.clone(),
                    seq: SeqNo::new(3),
                    event: DaemonEvent::WorkspaceRemoved {
                        workspace_id: ws_a1,
                    },
                },
            },
            t0,
        );
        store.reconcile_effects(&ws_remove_effects, &app);
        assert!(store.session(&key_stale_ws).is_none());
        assert!(!store.early_chunks.contains_key(&key_stale_ws));
        assert!(store.session(&key_a2).is_some());
        assert!(store.session(&key_b1).is_some());

        // 2. Going offline on host-a disconnects tab_a2 (clearing title/offset) without deleting it
        //    and without affecting host-b.
        let offline_effects = app.apply_bridge_update(
            &SequencedBridgeUpdate {
                seq: BridgeUpdateSeq::new(5),
                update: BridgeUpdate::WentOffline {
                    machine: host_a.clone(),
                    attempt: 1,
                    next_retry_at: t0 + Duration::from_secs(1),
                    reason: "eof".to_owned(),
                },
            },
            t0,
        );
        store.reconcile_effects(&offline_effects, &app);
        assert!(store.session(&key_a2).is_some_and(|s| {
            s.attachment().is_detached()
                && s.local_title().is_none()
                && s.last_consumed_offset() == 0
        }));
        assert!(
            store
                .session(&key_b1)
                .is_some_and(|s| s.attachment().is_attached())
        );

        // 3. Reconnecting host-a after a simulated reboot (empty tabs) prunes tab_a2 cleanly.
        let reboot_effects = app.apply_bridge_update(
            &SequencedBridgeUpdate {
                seq: BridgeUpdateSeq::new(6),
                update: BridgeUpdate::BecameOnline {
                    machine: host_a,
                    hello: ServerHelloMeta {
                        protocol_version: PROTOCOL_VERSION,
                        server_machine_name: machine_name("host-a")?,
                        boot_id: BootId::try_new("boot-a-2")?,
                    },
                    seq: SeqNo::new(1),
                    snapshot: DaemonSnapshot::default(),
                    reboot_detected: true,
                },
            },
            t0,
        );
        store.reconcile_effects(&reboot_effects, &app);
        assert!(store.session(&key_a2).is_none());
        assert!(
            store
                .session(&key_b1)
                .is_some_and(|s| s.attachment().is_attached())
        );
        Ok(())
    }

    #[test]
    fn display_title_prefers_non_empty_osc_override_and_resets_on_reset_title()
    -> Result<(), atc_protocol::ProtocolError> {
        let pal = palette();
        let host = machine_name("host-a")?;
        let tab_id = TabId::from_bytes([7; 16]);
        let key = TabKey {
            machine: host.clone(),
            tab_id,
        };
        let mut store = TerminalSessionStore::new();

        assert_eq!(store.display_title(&key, "Terminal"), "Terminal");

        let _ =
            store.register_created_tab(key.clone(), gen_id(1), TerminalWindowSize::default(), &pal);
        assert_eq!(store.display_title(&key, "Terminal"), "Terminal");

        // Push unset title, set OSC 2 title, then empty title falls back, then ResetTitle clears.
        let _ = store.ingest_output_chunk(
            chunk(&host, tab_id, 1, 0, b"\x1b[22;0t\x1b]2;nvim lib.rs\x07"),
            &pal,
        );
        assert_eq!(store.display_title(&key, "Terminal"), "nvim lib.rs");

        let _ = store.ingest_output_chunk(chunk(&host, tab_id, 1, 22, b"\x1b]0;\x07"), &pal);
        assert_eq!(store.display_title(&key, "Terminal"), "Terminal");

        let _ = store.ingest_output_chunk(chunk(&host, tab_id, 1, 27, b"\x1b]0;htop\x07"), &pal);
        assert_eq!(store.display_title(&key, "Terminal"), "htop");

        let _ = store.ingest_output_chunk(chunk(&host, tab_id, 1, 36, b"\x1b[23;0t"), &pal);
        assert_eq!(store.display_title(&key, "Terminal"), "Terminal");
        Ok(())
    }

    #[test]
    fn viewport_point_to_cell_maps_interior_padding_halves_and_clamps_out_of_bounds() {
        let size = TerminalGridSize::new(10, 5);
        // Padding = 8px, cell = 10x20px -> grid spans x in [8, 108), y in [8, 108).

        // Left padding clamps to (0, 0, Left).
        assert_eq!(
            viewport_point_to_cell(2.0, 2.0, 8.0, 8.0, 10.0, 20.0, size),
            (0, 0, TerminalSelectionSide::Left)
        );
        assert_eq!(
            viewport_point_to_cell(-50.0, -50.0, 8.0, 8.0, 10.0, 20.0, size),
            (0, 0, TerminalSelectionSide::Left)
        );

        // Interior cell (row 2, col 3): left half vs midpoint/right half.
        assert_eq!(
            viewport_point_to_cell(8.0 + 32.0, 8.0 + 45.0, 8.0, 8.0, 10.0, 20.0, size),
            (2, 3, TerminalSelectionSide::Left)
        );
        assert_eq!(
            viewport_point_to_cell(8.0 + 35.0, 8.0 + 45.0, 8.0, 8.0, 10.0, 20.0, size),
            (2, 3, TerminalSelectionSide::Right)
        );
        assert_eq!(
            viewport_point_to_cell(8.0 + 39.9, 8.0 + 59.9, 8.0, 8.0, 10.0, 20.0, size),
            (2, 3, TerminalSelectionSide::Right)
        );

        // Past bottom-right edge clamps to (rows - 1, cols - 1, Right).
        assert_eq!(
            viewport_point_to_cell(500.0, 500.0, 8.0, 8.0, 10.0, 20.0, size),
            (4, 9, TerminalSelectionSide::Right)
        );

        // Non-finite or degenerate cell metrics return safe origin without panicking.
        assert_eq!(
            viewport_point_to_cell(f32::NAN, f32::INFINITY, 8.0, 8.0, 10.0, 20.0, size),
            (0, 0, TerminalSelectionSide::Left)
        );
        assert_eq!(
            viewport_point_to_cell(20.0, 20.0, 8.0, 8.0, 0.0, 20.0, size),
            (0, 0, TerminalSelectionSide::Left)
        );
    }

    #[test]
    fn scroll_delta_to_lines_handles_lines_pixels_small_gestures_and_extremes() {
        // Discrete line deltas.
        assert_eq!(scroll_delta_to_lines(3.0, 16.0, true), 3);
        assert_eq!(scroll_delta_to_lines(-2.0, 16.0, true), -2);
        assert_eq!(scroll_delta_to_lines(0.25, 16.0, true), 1);
        assert_eq!(scroll_delta_to_lines(-0.25, 16.0, true), -1);

        // Pixel trackpad deltas.
        assert_eq!(scroll_delta_to_lines(32.0, 16.0, false), 2);
        assert_eq!(scroll_delta_to_lines(-48.0, 16.0, false), -3);
        assert_eq!(scroll_delta_to_lines(3.0, 16.0, false), 1);
        assert_eq!(scroll_delta_to_lines(-3.0, 16.0, false), -1);

        // Zero, NaN, infinity, and degenerate cell heights.
        assert_eq!(scroll_delta_to_lines(0.0, 16.0, true), 0);
        assert_eq!(scroll_delta_to_lines(0.0, 16.0, false), 0);
        assert_eq!(scroll_delta_to_lines(f32::NAN, 16.0, false), 0);
        assert_eq!(scroll_delta_to_lines(f32::INFINITY, 16.0, true), 0);
        assert_eq!(scroll_delta_to_lines(f32::NEG_INFINITY, 16.0, false), 0);
        assert_eq!(scroll_delta_to_lines(32.0, 0.0, false), 0);
        assert_eq!(scroll_delta_to_lines(32.0, -16.0, false), 0);

        // Huge finite deltas clamp cleanly without overflowing i32.
        assert_eq!(
            scroll_delta_to_lines(1e20, 16.0, false),
            MAX_SCROLL_LINES_PER_EVENT
        );
        assert_eq!(
            scroll_delta_to_lines(-1e20, 16.0, true),
            -MAX_SCROLL_LINES_PER_EVENT
        );
    }

    #[test]
    fn terminal_scroll_accumulator_handles_trackpad_streams_reversals_wheel_notches_and_extremes() {
        let mut acc = TerminalScrollAccumulator::new();

        // 1px trackpad stream at cell_h = 18.0: first 17 ticks emit 0, 18th tick emits 1.
        let mut emitted = 0;
        for tick in 0..17 {
            let lines = acc.accumulate(1.0, 18.0, false);
            assert_eq!(lines, 0, "sub-line tick {tick} must not over-scroll");
            emitted += lines;
        }
        assert_eq!(emitted, 0);
        assert_eq!(acc.accumulate(1.0, 18.0, false), 1);

        // 180 ticks of 1px at cell_h = 18.0 emit 10 lines total (not 180).
        acc.reset();
        let total: i32 = (0..180).map(|_| acc.accumulate(1.0, 18.0, false)).sum();
        assert_eq!(total, 10);

        // Direction reversal clears opposite-sign remainder immediately for crisp response.
        acc.reset();
        assert_eq!(acc.accumulate(12.0, 16.0, false), 0); // +0.75 remainder
        assert_eq!(acc.accumulate(-16.0, 16.0, false), -1); // resets +0.75 -> emits -1 immediately
        assert_eq!(acc.accumulate(-8.0, 16.0, false), 0); // -0.5 remainder
        assert_eq!(acc.accumulate(-8.0, 16.0, false), -1); // reaches -1.0

        // Discrete wheel notches emit immediately on the first tick.
        acc.reset();
        assert_eq!(acc.accumulate(1.0, 16.0, true), 1);
        assert_eq!(acc.accumulate(3.0, 16.0, true), 3);
        assert_eq!(acc.accumulate(-2.0, 16.0, true), -2);

        // Non-finite, zero, and degenerate cell_h inputs emit 0 without corrupting remainder.
        acc.reset();
        assert_eq!(acc.accumulate(8.0, 16.0, false), 0); // +0.5 remainder
        assert_eq!(acc.accumulate(0.0, 16.0, false), 0);
        assert_eq!(acc.accumulate(f32::NAN, 16.0, false), 0);
        assert_eq!(acc.accumulate(f32::INFINITY, 16.0, true), 0);
        assert_eq!(acc.accumulate(f32::NEG_INFINITY, 16.0, false), 0);
        assert_eq!(acc.accumulate(16.0, 0.0, false), 0);
        assert_eq!(acc.accumulate(16.0, -16.0, false), 0);
        assert_eq!(acc.accumulate(16.0, f32::NAN, false), 0);
        // Preserved +0.5 remainder completes cleanly on next +8.0px tick.
        assert_eq!(acc.accumulate(8.0, 16.0, false), 1);

        // Clamping on huge finite deltas without overflowing i32 or poisoning remainder.
        assert_eq!(
            acc.accumulate(1e20, 16.0, false),
            MAX_SCROLL_LINES_PER_EVENT
        );
        assert_eq!(
            acc.accumulate(-1e20, 16.0, true),
            -MAX_SCROLL_LINES_PER_EVENT
        );
        assert_eq!(acc.accumulate(16.0, 16.0, false), 1);
    }

    #[test]
    fn terminal_input_queue_preserves_fifo_coalesces_retries_caps_and_clears() {
        let mut queue = TerminalInputQueue::new();
        assert!(queue.is_empty());
        assert_eq!(queue.peek_front(), None);
        assert_eq!(queue.total_bytes(), 0);

        // Empty slice is a no-op.
        assert_eq!(queue.enqueue(b""), Ok(()));
        assert!(queue.is_empty());

        // First chunk sits at front; subsequent chunks coalesce onto chunk #2 (never mutating the
        // potentially in-flight front chunk) up to TERMINAL_INPUT_COALESCE_CAP_BYTES.
        assert_eq!(queue.enqueue(b"a"), Ok(()));
        assert_eq!(queue.enqueue(b"b"), Ok(()));
        assert_eq!(queue.enqueue(b"cd"), Ok(()));
        assert_eq!(queue.chunk_count(), 2);
        assert_eq!(queue.peek_front(), Some(&b"a"[..]));
        assert_eq!(queue.total_bytes(), 4);

        // Simulated retry on TerminalInputQueueFull: peeking does not consume the front chunk,
        // and additional input typed while retrying coalesces behind it without loss.
        assert_eq!(queue.peek_front(), Some(&b"a"[..]));
        assert_eq!(queue.enqueue(b"ef"), Ok(()));
        assert_eq!(queue.peek_front(), Some(&b"a"[..]));
        assert_eq!(queue.pop_front().as_deref(), Some(&b"a"[..]));
        assert_eq!(queue.peek_front(), Some(&b"bcdef"[..]));
        assert_eq!(queue.pop_front().as_deref(), Some(&b"bcdef"[..]));
        assert!(queue.is_empty());

        // Multi-chunk splitting of a 10 KiB paste into <= 4096-byte FIFO chunks preserving exact bytes.
        let ten_kib: Vec<u8> = (0..(10 * 1_024)).map(|i| (i % 251) as u8).collect();
        assert_eq!(queue.enqueue(&ten_kib), Ok(()));
        assert_eq!(queue.chunk_count(), 3);
        let mut reassembled = Vec::with_capacity(ten_kib.len());
        let mut chunk_lens = Vec::new();
        while let Some(part) = queue.pop_front() {
            assert!(part.len() <= TERMINAL_INPUT_COALESCE_CAP_BYTES);
            chunk_lens.push(part.len());
            reassembled.extend_from_slice(&part);
        }
        assert_eq!(chunk_lens, vec![4_096, 4_096, 2_048]);
        assert_eq!(reassembled, ten_kib);
        assert!(queue.is_empty());

        // Coalescing respects the 4096-byte chunk cap and splits large payloads cleanly.
        assert_eq!(queue.enqueue(b"head"), Ok(()));
        let fill = vec![b'x'; TERMINAL_INPUT_COALESCE_CAP_BYTES - 2];
        assert_eq!(queue.enqueue(&fill), Ok(()));
        assert_eq!(queue.enqueue(b"1234"), Ok(()));
        assert_eq!(queue.chunk_count(), 3);
        assert_eq!(queue.pop_front().as_deref(), Some(&b"head"[..]));
        let Some(second) = queue.pop_front() else {
            panic!("expected coalesced second chunk");
        };
        assert_eq!(second.len(), TERMINAL_INPUT_COALESCE_CAP_BYTES);
        assert!(second.ends_with(b"12"));
        assert_eq!(queue.pop_front().as_deref(), Some(&b"34"[..]));
        assert!(queue.is_empty());

        // Atomic PayloadTooLarge (> 1 MiB) leaves an empty queue untouched.
        let oversized = vec![b'p'; MAX_TERMINAL_INPUT_QUEUE_BYTES + 1];
        assert_eq!(
            queue.enqueue(&oversized),
            Err(TerminalInputEnqueueError::PayloadTooLarge)
        );
        assert!(queue.is_empty());
        assert_eq!(queue.total_bytes(), 0);
        assert_eq!(
            TerminalInputEnqueueError::PayloadTooLarge.banner_message(),
            "Paste exceeds 1 MiB terminal input limit"
        );

        // Atomic QueueFull when a smaller payload would overflow an already-loaded queue leaves
        // existing queued bytes intact.
        let half_meg = vec![b'z'; MAX_TERMINAL_INPUT_QUEUE_BYTES / 2];
        assert_eq!(queue.enqueue(&half_meg), Ok(()));
        assert_eq!(queue.enqueue(&half_meg), Ok(()));
        assert_eq!(queue.total_bytes(), MAX_TERMINAL_INPUT_QUEUE_BYTES);
        assert_eq!(
            queue.enqueue(b"!"),
            Err(TerminalInputEnqueueError::QueueFull)
        );
        assert_eq!(queue.total_bytes(), MAX_TERMINAL_INPUT_QUEUE_BYTES);
        assert_eq!(
            TerminalInputEnqueueError::QueueFull.banner_message(),
            "Terminal input buffer is full; please wait and retry"
        );

        queue.clear();
        assert!(queue.is_empty());
        assert_eq!(queue.total_bytes(), 0);

        // Retry backoff schedule: 5ms, 10ms, 20ms, 40ms, capped at 50ms.
        assert_eq!(input_queue_retry_delay(0), Duration::from_millis(5));
        assert_eq!(input_queue_retry_delay(1), Duration::from_millis(10));
        assert_eq!(input_queue_retry_delay(2), Duration::from_millis(20));
        assert_eq!(input_queue_retry_delay(3), Duration::from_millis(40));
        assert_eq!(input_queue_retry_delay(4), Duration::from_millis(50));
        assert_eq!(input_queue_retry_delay(99), Duration::from_millis(50));
    }

    #[test]
    fn calculate_terminal_pixel_size_clamps_padding_and_degenerate_values() {
        assert_eq!(
            calculate_terminal_pixel_size(800.0, 600.0, 8.0, 8.0),
            (784, 584)
        );
        assert_eq!(calculate_terminal_pixel_size(10.0, 10.0, 8.0, 8.0), (0, 0));
        assert_eq!(
            calculate_terminal_pixel_size(f32::NAN, f32::INFINITY, 8.0, 8.0),
            (0, 0)
        );
        assert_eq!(
            calculate_terminal_pixel_size(100_000.0, 100_000.0, 0.0, 0.0),
            (u16::MAX, u16::MAX)
        );
    }
}
