use {
    crate::terminal::stream::{EXITED_REPLAY_RESET_SUFFIX, ReplaySanitizer},
    core::time::Duration,
    std::{collections::VecDeque, time::Instant},
};

/// Default per-client `0x04` flow-control window (`256` kibibytes) for `0x02` terminal output.
pub const DEFAULT_FLOW_WINDOW_BYTES: usize = 256 * 1_024;

/// Default maximum payload byte length (`16` kibibytes) of one emitted `0x02` output chunk so
/// higher-priority `0x01` JSON control frames interleave cleanly.
pub const DEFAULT_OUTPUT_CHUNK_BYTES: usize = 16 * 1_024;

/// Default per-subscription in-memory byte queue cap (`512` kibibytes) before spilling excess live
/// output to on-disk `RingLog` refill.
pub const DEFAULT_IN_MEMORY_QUEUE_CAP_BYTES: usize = 512 * 1_024;

/// Initial retry delay after a transient `RingLog` spill-refill error.
pub const INITIAL_SPILL_BACKOFF: Duration = Duration::from_millis(25);

/// Maximum exponential retry delay after repeated `RingLog` spill-refill errors.
pub const MAX_SPILL_BACKOFF: Duration = Duration::from_secs(1);

/// Tunable bounds and backoff parameters for [`TerminalSubscription`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TerminalAttachConfig {
    pub flow_window_bytes: usize,
    pub max_output_chunk_bytes: usize,
    pub in_memory_queue_cap_bytes: usize,
    pub initial_spill_backoff: Duration,
    pub max_spill_backoff: Duration,
}

impl Default for TerminalAttachConfig {
    fn default() -> Self {
        Self {
            flow_window_bytes: DEFAULT_FLOW_WINDOW_BYTES,
            max_output_chunk_bytes: DEFAULT_OUTPUT_CHUNK_BYTES,
            in_memory_queue_cap_bytes: DEFAULT_IN_MEMORY_QUEUE_CAP_BYTES,
            initial_spill_backoff: INITIAL_SPILL_BACKOFF,
            max_spill_backoff: MAX_SPILL_BACKOFF,
        }
    }
}

impl TerminalAttachConfig {
    fn normalized(self) -> Self {
        let initial = self.initial_spill_backoff.max(Duration::from_millis(1));
        let max = self.max_spill_backoff.max(initial);
        Self {
            flow_window_bytes: self.flow_window_bytes.max(1),
            max_output_chunk_bytes: self.max_output_chunk_bytes.max(1),
            in_memory_queue_cap_bytes: self.in_memory_queue_cap_bytes.max(1),
            initial_spill_backoff: initial,
            max_spill_backoff: max,
        }
    }
}

/// Explicit disk-spill refill state of a [`TerminalSubscription`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpillState {
    /// Caught up to the live PTY stream; no `RingLog` refill is pending.
    None,
    /// Historical replay or spilled live output starting at raw offset `next_raw_offset` is ready
    /// to be refilled from `RingLog` once the in-memory queue has headroom.
    Ready { next_raw_offset: u64 },
    /// A transient `RingLog` read error occurred; refill is deferred until `retry_at` with
    /// bounded exponential backoff so the coordinator event loop never busy-spins.
    Backoff {
        next_raw_offset: u64,
        retry_at: Instant,
        next_delay: Duration,
    },
}

/// Result of ingesting a `RingLog` slice via [`TerminalSubscription::ingest_ring_slice`].
///
/// Allows the coordinator event loop to distinguish a forward refill or catch-up from a stale
/// zero-progress read (which should trigger [`TerminalSubscription::record_spill_read_error`] to
/// avoid busy-spinning).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IngestOutcome {
    pub raw_bytes_advanced: u64,
    pub caught_up: bool,
}

/// One flow-controlled `0x02` terminal output frame ready to transmit to an attached client.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutputFrameChunk {
    /// Monotonic wire stream offset for this client attachment (`0x04` ack coordinate space).
    pub stream_offset: u64,
    /// Bytes to send in `ServerFrame::TerminalOutput`.
    pub data: Vec<u8>,
}

/// Pure per-client, per-tab terminal output streaming state machine.
///
/// Enforces three core invariants:
/// 1. **Exact `0x04` flow-control windowing**: emitted `0x02` frames advance a contiguous
///    `sent_wire_offset`, and `sent_wire_offset - acked_wire_offset <= flow_window_bytes` always
///    holds even when replay sanitization changes byte counts or `RingLog` rotates past a very
///    slow client.
/// 2. **Exact raw sanitization watermark $o_{\text{san}}$**: every raw `RingLog` byte at offset
///    $o < o_{\text{san}}$ (historical/reattach scrollback) passes through [`ReplaySanitizer`],
///    while every raw byte at offset $o \ge o_{\text{san}}$ (live-attached output) passes through
///    **verbatim**, including live output that spilled to `RingLog` and is later refilled from disk.
/// 3. **Bounded memory with non-spinning `SpillState` backoff**: when a slow client's in-memory
///    queue reaches `in_memory_queue_cap_bytes`, subsequent live bytes spill to `RingLog` via
///    [`SpillState::Ready`] and retry transient read failures via [`SpillState::Backoff`].
#[derive(Debug)]
pub struct TerminalSubscription {
    config: TerminalAttachConfig,
    sanitization_watermark: u64,
    child_exited_at_attach: bool,
    sanitizer: Option<ReplaySanitizer>,
    live_raw_end_offset: u64,
    spill: SpillState,
    queued_bytes: VecDeque<u8>,
    sent_wire_offset: u64,
    acked_wire_offset: u64,
}

impl TerminalSubscription {
    /// Initializes a subscription attaching to a Terminal tab whose retained `RingLog` spans
    /// `[initial_replay_start, sanitization_watermark)` at attach time.
    ///
    /// - When `initial_replay_start < sanitization_watermark`, the subscription starts in
    ///   [`SpillState::Ready`] at `initial_replay_start` with an active [`ReplaySanitizer`] so
    ///   historical bytes stream incrementally under the `0x04` flow window.
    /// - When `initial_replay_start >= sanitization_watermark` (empty historical replay), the
    ///   subscription starts caught up in [`SpillState::None`], queuing
    ///   [`EXITED_REPLAY_RESET_SUFFIX`] immediately if `child_exited_at_attach` is `true`.
    pub fn new(
        config: TerminalAttachConfig,
        initial_replay_start: u64,
        sanitization_watermark: u64,
        child_exited_at_attach: bool,
    ) -> Self {
        let config = config.normalized();
        let replay_start = initial_replay_start.min(sanitization_watermark);
        let mut queued_bytes = VecDeque::new();

        let (sanitizer, spill) = if replay_start < sanitization_watermark {
            (Some(ReplaySanitizer::new()), SpillState::Ready {
                next_raw_offset: replay_start,
            })
        } else {
            if child_exited_at_attach {
                queued_bytes.extend(EXITED_REPLAY_RESET_SUFFIX);
            }
            (None, SpillState::None)
        };

        Self {
            config,
            sanitization_watermark,
            child_exited_at_attach,
            sanitizer,
            live_raw_end_offset: sanitization_watermark,
            spill,
            queued_bytes,
            sent_wire_offset: 0,
            acked_wire_offset: 0,
        }
    }

    pub const fn sanitization_watermark(&self) -> u64 {
        self.sanitization_watermark
    }

    pub const fn spill_state(&self) -> SpillState {
        self.spill
    }

    pub const fn live_raw_end_offset(&self) -> u64 {
        self.live_raw_end_offset
    }

    pub const fn sent_wire_offset(&self) -> u64 {
        self.sent_wire_offset
    }

    pub const fn acked_wire_offset(&self) -> u64 {
        self.acked_wire_offset
    }

    pub fn queued_len(&self) -> usize {
        self.queued_bytes.len()
    }

    /// Remaining byte headroom in the in-memory queue before reaching `in_memory_queue_cap_bytes`.
    pub fn queue_headroom(&self) -> usize {
        self.config
            .in_memory_queue_cap_bytes
            .saturating_sub(self.queued_bytes.len())
    }

    /// Number of transmitted `0x02` wire bytes currently unacknowledged by the client.
    pub const fn in_flight_bytes(&self) -> u64 {
        self.sent_wire_offset.saturating_sub(self.acked_wire_offset)
    }

    /// Remaining byte allowance inside the `0x04` flow-control window.
    pub fn available_flow_window(&self) -> usize {
        let in_flight = usize::try_from(self.in_flight_bytes()).unwrap_or(usize::MAX);
        self.config.flow_window_bytes.saturating_sub(in_flight)
    }

    /// Returns `true` when at least one `0x02` frame can be popped right now.
    pub fn has_emittable_output(&self) -> bool {
        !self.queued_bytes.is_empty() && self.available_flow_window() > 0
    }

    /// Returns the raw `RingLog` offset to refill now, or `None` if caught up, out of in-memory
    /// headroom, or currently waiting on [`SpillState::Backoff`].
    pub fn spill_refill_offset(&self, now: Instant) -> Option<u64> {
        if self.queue_headroom() == 0 {
            return None;
        }
        match self.spill {
            SpillState::None => None,
            SpillState::Ready { next_raw_offset } => Some(next_raw_offset),
            SpillState::Backoff {
                next_raw_offset,
                retry_at,
                ..
            } if now >= retry_at => Some(next_raw_offset),
            SpillState::Backoff { .. } => None,
        }
    }

    /// Returns the next backoff retry timer deadline to arm in `tokio::select!`, or `None` when
    /// not waiting in [`SpillState::Backoff`] or when the in-memory queue currently has zero headroom.
    pub fn next_backoff_deadline(&self) -> Option<Instant> {
        if self.queue_headroom() == 0 {
            return None;
        }
        match self.spill {
            SpillState::Backoff { retry_at, .. } => Some(retry_at),
            SpillState::None | SpillState::Ready { .. } => None,
        }
    }

    /// Records a transient `RingLog` refill error, transitioning into exponential [`SpillState::Backoff`].
    pub fn record_spill_read_error(&mut self, now: Instant) {
        match self.spill {
            SpillState::None => {},
            SpillState::Ready { next_raw_offset } => {
                let delay = self.config.initial_spill_backoff;
                let next_delay = delay.saturating_mul(2).min(self.config.max_spill_backoff);
                self.spill = SpillState::Backoff {
                    next_raw_offset,
                    retry_at: now + delay,
                    next_delay,
                };
            },
            SpillState::Backoff {
                next_raw_offset,
                next_delay,
                ..
            } => {
                let delay = next_delay;
                let doubled = delay.saturating_mul(2).min(self.config.max_spill_backoff);
                self.spill = SpillState::Backoff {
                    next_raw_offset,
                    retry_at: now + delay,
                    next_delay: doubled,
                };
            },
        }
    }

    /// Ingests up to `queue_headroom()` bytes from a raw `RingLog` slice covering
    /// `[slice_start, slice_start + raw_bytes.len())`.
    ///
    /// - Respects `in_memory_queue_cap_bytes`: when `queue_headroom() == 0`, returns immediately
    ///   without consuming bytes; otherwise stops advancing raw bytes as soon as `queued_bytes`
    ///   reaches `in_memory_queue_cap_bytes` (leaving remaining raw bytes in [`SpillState::Ready`]
    ///   for the next refill). Live-region refill strictly keeps `queued_len() <= in_memory_queue_cap_bytes`;
    ///   historical refill stops immediately once `queued_len() >= in_memory_queue_cap_bytes`, so
    ///   `queued_len() <= in_memory_queue_cap_bytes + MAX_REPLAY_SANITIZER_BURST_BYTES` holds
    ///   unconditionally (moving already-buffered escape bytes out of `ReplaySanitizer` without
    ///   increasing net memory or risking deadlock on small caps).
    /// - Bytes with raw offset $o < o_{\text{san}}$ are sanitized through [`ReplaySanitizer`].
    /// - Crossing $o_{\text{san}}$ finalizes [`ReplaySanitizer`] (appending
    ///   [`EXITED_REPLAY_RESET_SUFFIX`] if `child_exited_at_attach` is `true`).
    /// - Bytes with raw offset $o \ge o_{\text{san}}$ are queued **verbatim**.
    /// - Handles `RingLog` rotation gaps (`slice_start > next_raw_offset`) by closing any open
    ///   control strings via [`ReplaySanitizer::finish_at_gap`] even for a live child so post-gap
    ///   live output is never hidden inside an unclosed OSC or DCS sequence.
    pub fn ingest_ring_slice(&mut self, slice_start: u64, raw_bytes: &[u8]) -> IngestOutcome {
        let next_raw_offset = match self.spill {
            SpillState::None => {
                return IngestOutcome {
                    raw_bytes_advanced: 0,
                    caught_up: true,
                };
            },
            SpillState::Ready { next_raw_offset }
            | SpillState::Backoff {
                next_raw_offset, ..
            } => next_raw_offset,
        };

        let slice_end = slice_start.saturating_add(raw_bytes.len() as u64);
        self.live_raw_end_offset = self.live_raw_end_offset.max(slice_end);

        if self.queue_headroom() == 0 {
            return IngestOutcome {
                raw_bytes_advanced: 0,
                caught_up: false,
            };
        }

        // If `RingLog` rotated past `next_raw_offset`, close any open escape/control-string state
        // via `finish_at_gap` (regardless of whether the child is still running) so lost
        // terminators cannot leave an OSC/DCS string open and swallow subsequent live output.
        if slice_start > next_raw_offset && self.sanitizer.is_some() {
            if slice_start < self.sanitization_watermark {
                if let Some(old_san) = self.sanitizer.replace(ReplaySanitizer::new()) {
                    let mut tail = Vec::new();
                    old_san.finish_at_gap(false, &mut tail);
                    self.queued_bytes.extend(tail);
                }
            } else if let Some(san) = self.sanitizer.take() {
                let mut tail = Vec::new();
                san.finish_at_gap(self.child_exited_at_attach, &mut tail);
                self.queued_bytes.extend(tail);
            }
        }

        let effective_start = slice_start.max(next_raw_offset);
        let effective_bytes = if effective_start >= slice_end {
            &[]
        } else {
            let skip = usize::try_from(effective_start - slice_start).unwrap_or(raw_bytes.len());
            &raw_bytes[skip.min(raw_bytes.len())..]
        };

        let mut consumed_len = 0_usize;

        // 1. Historical region: raw offsets $o < o_{\text{san}}$ pass through `ReplaySanitizer`,
        //    stopping as soon as `queued_bytes` reaches `in_memory_queue_cap_bytes`.
        if effective_start < self.sanitization_watermark {
            let hist_avail = usize::try_from(
                (self.sanitization_watermark - effective_start).min(effective_bytes.len() as u64),
            )
            .unwrap_or(effective_bytes.len());

            if let Some(san) = &mut self.sanitizer {
                let mut step_out = Vec::new();
                for &byte in &effective_bytes[..hist_avail] {
                    if self.queued_bytes.len() >= self.config.in_memory_queue_cap_bytes {
                        break;
                    }
                    step_out.clear();
                    san.push(core::slice::from_ref(&byte), &mut step_out);
                    if !step_out.is_empty() {
                        self.queued_bytes.extend(&step_out);
                    }
                    consumed_len += 1;
                }
            } else {
                consumed_len = hist_avail;
            }

            let hist_end = effective_start.saturating_add(consumed_len as u64);
            if hist_end >= self.sanitization_watermark
                && let Some(san) = self.sanitizer.take()
            {
                let mut tail = Vec::new();
                san.finish(self.child_exited_at_attach, &mut tail);
                self.queued_bytes.extend(tail);
            }
        } else if let Some(san) = self.sanitizer.take() {
            let mut tail = Vec::new();
            san.finish(self.child_exited_at_attach, &mut tail);
            self.queued_bytes.extend(tail);
        }

        // 2. Live-attached overflow region: raw offsets $o \ge o_{\text{san}}$ pass verbatim,
        //    strictly bounded by `queue_headroom()`.
        let after_hist_offset = effective_start.saturating_add(consumed_len as u64);
        if after_hist_offset >= self.sanitization_watermark && consumed_len < effective_bytes.len()
        {
            let live_take = (effective_bytes.len() - consumed_len).min(self.queue_headroom());
            if live_take > 0 {
                self.queued_bytes
                    .extend(&effective_bytes[consumed_len..consumed_len + live_take]);
                consumed_len += live_take;
            }
        }

        let effective_end = effective_start.saturating_add(consumed_len as u64);
        let raw_bytes_advanced = effective_end.saturating_sub(next_raw_offset);

        // 3. Advance spill cursor (and clear any prior backoff on forward progress or catch-up).
        if effective_end >= self.live_raw_end_offset {
            if effective_end >= self.sanitization_watermark
                && let Some(san) = self.sanitizer.take()
            {
                let mut tail = Vec::new();
                san.finish(self.child_exited_at_attach, &mut tail);
                self.queued_bytes.extend(tail);
            }
            self.spill = SpillState::None;
            IngestOutcome {
                raw_bytes_advanced,
                caught_up: true,
            }
        } else {
            self.spill = SpillState::Ready {
                next_raw_offset: effective_end,
            };
            IngestOutcome {
                raw_bytes_advanced,
                caught_up: false,
            }
        }
    }

    /// Advances the historical sanitization watermark $o_{\text{san}}$ when `atcd serve`
    /// reattaches to a `pty-holder` whose `RingLog` advanced offline up to `new_ring_end_offset`.
    ///
    /// Every unread offline byte at raw offset $o < \text{new\_ring\_end\_offset}$ is routed
    /// through [`ReplaySanitizer`] (preventing offline queries such as `\x1b[6n` from triggering
    /// spurious terminal replies on reconnect), while subsequent live output at
    /// $o \ge \text{new\_ring\_end\_offset}$ passes verbatim.
    pub fn notify_holder_reattached(&mut self, new_ring_end_offset: u64, child_exited: bool) {
        self.child_exited_at_attach = self.child_exited_at_attach || child_exited;
        if new_ring_end_offset > self.live_raw_end_offset {
            let prev_live_end = self.live_raw_end_offset;
            self.sanitization_watermark = self.sanitization_watermark.max(new_ring_end_offset);
            let _ = self.sanitizer.get_or_insert_with(ReplaySanitizer::new);
            if matches!(self.spill, SpillState::None) {
                self.spill = SpillState::Ready {
                    next_raw_offset: prev_live_end,
                };
            }
            self.live_raw_end_offset = new_ring_end_offset;
        }
    }

    /// Accepts a live `HolderEvent::Output { stream_offset, data }` chunk from `pty-holder`.
    ///
    /// - While spilling or replaying (`!matches!(self.spill, SpillState::None)`), updates
    ///   `live_raw_end_offset` so the disk refill catches up through these bytes in exact order.
    /// - When caught up and contiguous within `in_memory_queue_cap_bytes`, queues bytes verbatim.
    /// - When a gap (`stream_offset > live_raw_end_offset`) or queue overflow occurs, transitions
    ///   to [`SpillState::Ready`] so zero bytes are lost and RAM remains bounded.
    pub fn on_live_output(&mut self, stream_offset: u64, data: &[u8]) {
        let chunk_end = stream_offset.saturating_add(data.len() as u64);
        let prev_live_end = self.live_raw_end_offset;
        self.live_raw_end_offset = prev_live_end.max(chunk_end);

        if data.is_empty() || !matches!(self.spill, SpillState::None) {
            return;
        }

        // Gap between previously seen end offset and this live chunk: recover via `RingLog` refill.
        if stream_offset > prev_live_end {
            self.spill = SpillState::Ready {
                next_raw_offset: prev_live_end,
            };
            return;
        }

        // Already completely delivered/covered.
        if chunk_end <= prev_live_end {
            return;
        }

        let skip = usize::try_from(prev_live_end - stream_offset).unwrap_or(data.len());
        let fresh = &data[skip.min(data.len())..];
        let fresh_start = prev_live_end;

        if self.queued_bytes.len().saturating_add(fresh.len())
            > self.config.in_memory_queue_cap_bytes
        {
            self.spill = SpillState::Ready {
                next_raw_offset: fresh_start,
            };
            return;
        }

        if fresh_start < self.sanitization_watermark {
            // Defensive guard: route any pre-watermark bytes through the watermark-aware ingester.
            self.spill = SpillState::Ready {
                next_raw_offset: fresh_start,
            };
            self.ingest_ring_slice(fresh_start, fresh);
        } else {
            self.queued_bytes.extend(fresh);
        }
    }

    /// Applies a `0x04` [`atc_protocol::ClientFrame::TerminalAck`] offset from the client.
    ///
    /// Ignores stale offsets below `acked_wire_offset` and clamps future offsets to
    /// `sent_wire_offset` so a peer cannot inflate its flow-control window.
    pub fn on_client_ack(&mut self, consumed_offset: u64) {
        let clamped = consumed_offset.min(self.sent_wire_offset);
        if clamped > self.acked_wire_offset {
            self.acked_wire_offset = clamped;
        }
    }

    /// Pops the next flow-controlled `0x02` output chunk bounded by both `available_flow_window()`
    /// and `max_output_chunk_bytes`.
    pub fn pop_next_output_chunk(&mut self) -> Option<OutputFrameChunk> {
        let window = self.available_flow_window();
        if window == 0 || self.queued_bytes.is_empty() {
            return None;
        }

        let take_len = self
            .queued_bytes
            .len()
            .min(window)
            .min(self.config.max_output_chunk_bytes);
        let data: Vec<u8> = self.queued_bytes.drain(..take_len).collect();
        let stream_offset = self.sent_wire_offset;
        self.sent_wire_offset = self.sent_wire_offset.saturating_add(take_len as u64);

        Some(OutputFrameChunk {
            stream_offset,
            data,
        })
    }
}

#[cfg(test)]
mod tests {
    use {super::*, crate::terminal::stream::sanitize_replay_bytes, proptest::prelude::*};

    #[test]
    fn default_256kib_flow_window_pauses_emission_clamps_acks_and_resumes() {
        let mut sub = TerminalSubscription::new(TerminalAttachConfig::default(), 0, 0, false);
        assert_eq!(sub.available_flow_window(), DEFAULT_FLOW_WINDOW_BYTES);
        assert_eq!(sub.spill_state(), SpillState::None);

        // Push 300 KiB of live output (fits inside 512 KiB in-memory cap, exceeds 256 KiB flow window).
        let payload = vec![b'A'; 300 * 1_024];
        sub.on_live_output(0, &payload);
        assert_eq!(sub.spill_state(), SpillState::None);

        let mut emitted = Vec::new();
        let mut expected_off = 0_u64;
        while let Some(chunk) = sub.pop_next_output_chunk() {
            assert_eq!(chunk.stream_offset, expected_off);
            assert!(chunk.data.len() <= DEFAULT_OUTPUT_CHUNK_BYTES);
            expected_off += chunk.data.len() as u64;
            emitted.extend_from_slice(&chunk.data);
        }

        assert_eq!(emitted.len(), DEFAULT_FLOW_WINDOW_BYTES);
        assert_eq!(sub.in_flight_bytes(), DEFAULT_FLOW_WINDOW_BYTES as u64);
        assert_eq!(sub.available_flow_window(), 0);
        assert!(!sub.has_emittable_output());
        assert_eq!(sub.pop_next_output_chunk(), None);

        // Stale ack (`0`) does nothing; valid ack (`64 KiB`) opens `64 KiB` window.
        sub.on_client_ack(0);
        assert_eq!(sub.available_flow_window(), 0);
        sub.on_client_ack(64 * 1_024);
        assert_eq!(sub.available_flow_window(), 64 * 1_024);

        while let Some(chunk) = sub.pop_next_output_chunk() {
            assert_eq!(chunk.stream_offset, expected_off);
            expected_off += chunk.data.len() as u64;
            emitted.extend_from_slice(&chunk.data);
        }
        assert_eq!(emitted, payload);

        // Future/inflated ack (`u64::MAX`) clamps strictly to `sent_wire_offset`.
        sub.on_client_ack(u64::MAX);
        assert_eq!(sub.acked_wire_offset(), sub.sent_wire_offset());
        assert_eq!(sub.in_flight_bytes(), 0);
        assert_eq!(sub.available_flow_window(), DEFAULT_FLOW_WINDOW_BYTES);
    }

    #[test]
    fn spill_state_backoff_doubles_exponentially_caps_and_avoids_busy_spin() {
        let cfg = TerminalAttachConfig {
            flow_window_bytes: 64,
            max_output_chunk_bytes: 32,
            in_memory_queue_cap_bytes: 64,
            initial_spill_backoff: Duration::from_millis(25),
            max_spill_backoff: Duration::from_millis(100),
        };
        let mut sub = TerminalSubscription::new(cfg, 0, 0, false);

        // Fill 64-byte queue, then overflow with 32 bytes -> spills at raw offset `64`.
        sub.on_live_output(0, &[b'a'; 64]);
        assert_eq!(sub.spill_state(), SpillState::None);
        sub.on_live_output(64, &[b'b'; 32]);
        assert_eq!(sub.spill_state(), SpillState::Ready {
            next_raw_offset: 64,
        });

        let t0 = Instant::now();
        // Zero headroom -> neither refill offset nor backoff timer fires.
        assert_eq!(sub.queue_headroom(), 0);
        assert_eq!(sub.spill_refill_offset(t0), None);

        // Drain 32 bytes to open headroom.
        let c1 = sub.pop_next_output_chunk().expect("32 bytes available");
        assert_eq!(c1.data, vec![b'a'; 32]);
        assert_eq!(sub.spill_refill_offset(t0), Some(64));

        // Failure 1 -> 25 ms backoff.
        sub.record_spill_read_error(t0);
        assert_eq!(sub.spill_refill_offset(t0), None);
        assert_eq!(
            sub.spill_refill_offset(t0 + Duration::from_millis(24)),
            None
        );
        assert_eq!(
            sub.next_backoff_deadline(),
            Some(t0 + Duration::from_millis(25))
        );
        assert_eq!(
            sub.spill_refill_offset(t0 + Duration::from_millis(25)),
            Some(64)
        );

        // Failure 2 -> 50 ms backoff.
        let t1 = t0 + Duration::from_millis(25);
        sub.record_spill_read_error(t1);
        assert_eq!(
            sub.next_backoff_deadline(),
            Some(t1 + Duration::from_millis(50))
        );

        // Failure 3 -> 100 ms (capped).
        let t2 = t1 + Duration::from_millis(50);
        sub.record_spill_read_error(t2);
        assert_eq!(
            sub.next_backoff_deadline(),
            Some(t2 + Duration::from_millis(100))
        );

        // Failure 4 -> remains capped at 100 ms.
        let t3 = t2 + Duration::from_millis(100);
        sub.record_spill_read_error(t3);
        assert_eq!(
            sub.next_backoff_deadline(),
            Some(t3 + Duration::from_millis(100))
        );

        // Successful refill resets backoff completely and returns to `SpillState::None`.
        sub.ingest_ring_slice(64, &[b'b'; 32]);
        assert_eq!(sub.spill_state(), SpillState::None);
        assert_eq!(sub.next_backoff_deadline(), None);
    }

    #[test]
    fn watermark_sanitizes_historical_bytes_and_preserves_spilled_live_queries_verbatim() {
        let historical = b"HIST:\x1b[6n\x1b[c\x1b]10;?\x07OK";
        let live_burst_1 = b"LIVE1:\x1b[6n\x1b[>0c";
        let live_burst_2 = b"LIVE2:\x1b]11;?\x1b\\END";

        let o_san = historical.len() as u64;
        let cfg = TerminalAttachConfig {
            flow_window_bytes: 16,
            max_output_chunk_bytes: 8,
            in_memory_queue_cap_bytes: 16,
            ..TerminalAttachConfig::default()
        };
        let mut sub = TerminalSubscription::new(cfg, 0, o_san, false);

        // Simulate `RingLog` containing historical + both live bursts while client refills in tiny chunks.
        let mut disk_ring = Vec::new();
        disk_ring.extend_from_slice(historical);
        disk_ring.extend_from_slice(live_burst_1);
        disk_ring.extend_from_slice(live_burst_2);

        sub.on_live_output(o_san, live_burst_1);
        sub.on_live_output(o_san + live_burst_1.len() as u64, live_burst_2);

        let now = Instant::now();
        let mut received = Vec::new();
        let mut expected_wire = 0_u64;
        for _ in 0..128 {
            if let Some(off) = sub.spill_refill_offset(now) {
                let start = usize::try_from(off).expect("fits usize");
                let end = (start + sub.queue_headroom().max(1)).min(disk_ring.len());
                sub.ingest_ring_slice(off, &disk_ring[start..end]);
            }
            while let Some(chunk) = sub.pop_next_output_chunk() {
                assert_eq!(chunk.stream_offset, expected_wire);
                expected_wire += chunk.data.len() as u64;
                received.extend_from_slice(&chunk.data);
                sub.on_client_ack(expected_wire);
            }
            if sub.spill_state() == SpillState::None && sub.queued_len() == 0 {
                break;
            }
        }

        let mut expected = sanitize_replay_bytes(historical, false);
        expected.extend_from_slice(live_burst_1);
        expected.extend_from_slice(live_burst_2);
        assert_eq!(received, expected);
        assert_eq!(sub.spill_state(), SpillState::None);
    }

    #[test]
    fn empty_exited_tab_emits_reset_suffix_and_rotation_gap_never_deadlocks_flow_control() {
        // 1. Attaching to an exited tab with 0 bytes of scrollback emits the reset suffix once.
        let mut exited_sub = TerminalSubscription::new(TerminalAttachConfig::default(), 0, 0, true);
        let chunk = exited_sub
            .pop_next_output_chunk()
            .expect("reset suffix should be queued");
        assert_eq!(chunk.stream_offset, 0);
        assert_eq!(chunk.data, EXITED_REPLAY_RESET_SUFFIX);
        assert_eq!(exited_sub.pop_next_output_chunk(), None);

        // 2. Rotation gap (`slice_start = 10_000_000 > next_raw_offset = 64`) keeps wire offsets
        //    contiguous so `0x04` flow control never stalls, and `ingest_ring_slice` enforces the
        //    64-byte queue cap on oversized slices.
        let cfg = TerminalAttachConfig {
            flow_window_bytes: 64,
            max_output_chunk_bytes: 32,
            in_memory_queue_cap_bytes: 64,
            ..TerminalAttachConfig::default()
        };
        let mut gap_sub = TerminalSubscription::new(cfg, 0, 200, false);
        let first_outcome = gap_sub.ingest_ring_slice(0, &[b'H'; 100]);
        assert_eq!(first_outcome, IngestOutcome {
            raw_bytes_advanced: 64,
            caught_up: false,
        });
        assert_eq!(gap_sub.queued_len(), 64);
        assert_eq!(gap_sub.spill_state(), SpillState::Ready {
            next_raw_offset: 64,
        });
        while let Some(c) = gap_sub.pop_next_output_chunk() {
            gap_sub.on_client_ack(c.stream_offset + c.data.len() as u64);
        }
        assert_eq!(gap_sub.sent_wire_offset(), 64);

        // Simulate RingLog having rotated far ahead to `10_000_000` (past `o_san = 200`).
        gap_sub.ingest_ring_slice(10_000_000, b"POST_GAP");
        let after_gap = gap_sub
            .pop_next_output_chunk()
            .expect("post-gap bytes must remain emittable within 64-byte flow window");
        assert_eq!(after_gap.stream_offset, 64);
        assert_eq!(after_gap.data, b"POST_GAP");
        assert_eq!(gap_sub.in_flight_bytes(), 8);
    }

    #[test]
    fn rotation_gap_past_watermark_closes_open_osc_so_live_output_stays_visible() {
        #[derive(Default)]
        struct PrintableCollector {
            text: String,
        }
        impl vte::Perform for PrintableCollector {
            fn print(&mut self, c: char) {
                self.text.push(c);
            }
        }

        let cfg = TerminalAttachConfig {
            flow_window_bytes: 256,
            max_output_chunk_bytes: 256,
            in_memory_queue_cap_bytes: 256,
            ..TerminalAttachConfig::default()
        };
        // Live child (`child_exited_at_attach == false`) with historical watermark `o_san = 100`.
        let mut sub = TerminalSubscription::new(cfg, 0, 100, false);

        // First refill ends mid-OSC (`InOscPassthrough`), leaving the OSC title unterminated.
        let open_osc = b"\x1b]2;my-window-title";
        sub.ingest_ring_slice(0, open_osc);

        // Rotation drops the OSC terminator and skips past `o_san = 100` directly into live bytes.
        sub.ingest_ring_slice(150, b"VISIBLE_LIVE_TEXT");

        let mut wire = Vec::new();
        while let Some(chunk) = sub.pop_next_output_chunk() {
            wire.extend_from_slice(&chunk.data);
            sub.on_client_ack(chunk.stream_offset + chunk.data.len() as u64);
        }

        let mut parser = vte::Parser::new();
        let mut collector = PrintableCollector::default();
        parser.advance(&mut collector, &wire);
        assert_eq!(
            collector.text, "VISIBLE_LIVE_TEXT",
            "rotation gap must close open OSC via ST so post-gap live output is not swallowed"
        );
        assert!(
            !wire
                .windows(EXITED_REPLAY_RESET_SUFFIX.len())
                .any(|w| w == EXITED_REPLAY_RESET_SUFFIX),
            "live child rotation gap must not emit exited-child alt-screen reset suffix"
        );
    }

    #[test]
    fn holder_reattach_sanitizes_offline_scrollback_and_passes_subsequent_live_bytes_verbatim() {
        let mut sub = TerminalSubscription::new(TerminalAttachConfig::default(), 0, 0, false);

        // Initial live output before holder disconnect.
        let before = b"BEFORE:";
        sub.on_live_output(0, before);
        let c1 = sub.pop_next_output_chunk().expect("before chunk");
        assert_eq!(c1.data, before);
        sub.on_client_ack(c1.stream_offset + c1.data.len() as u64);

        // Holder was disconnected while shell produced offline output containing `\x1b[6n` query.
        let offline = b"OFFLINE:\x1b[6n\x1b[cDONE";
        let after_reattach = b":LIVE:\x1b[6n";
        let o_before = before.len() as u64;
        let o_reattach = o_before + offline.len() as u64;

        sub.notify_holder_reattached(o_reattach, false);
        assert_eq!(sub.sanitization_watermark(), o_reattach);
        assert_eq!(sub.spill_state(), SpillState::Ready {
            next_raw_offset: o_before,
        });

        let mut disk = Vec::new();
        disk.extend_from_slice(before);
        disk.extend_from_slice(offline);
        disk.extend_from_slice(after_reattach);

        sub.on_live_output(o_reattach, after_reattach);
        let outcome = sub.ingest_ring_slice(o_before, &disk[before.len()..]);
        assert!(outcome.caught_up);

        let mut out = Vec::new();
        while let Some(chunk) = sub.pop_next_output_chunk() {
            out.extend_from_slice(&chunk.data);
            sub.on_client_ack(chunk.stream_offset + chunk.data.len() as u64);
        }

        let mut expected = sanitize_replay_bytes(offline, false);
        expected.extend_from_slice(after_reattach);
        assert_eq!(out, expected);
    }

    #[derive(Default)]
    struct VteQueryOracle {
        queries: Vec<String>,
    }

    impl vte::Perform for VteQueryOracle {
        fn csi_dispatch(
            &mut self,
            params: &vte::Params,
            intermediates: &[u8],
            ignore: bool,
            action: char,
        ) {
            if ignore {
                return;
            }
            let first = params
                .iter()
                .next()
                .and_then(|sub| sub.first().copied())
                .unwrap_or(0);
            match action {
                'c' if matches!(intermediates, [] | [b'>'] | [b'=']) && first == 0 => {
                    self.queries.push(format!("DA({intermediates:?})"));
                },
                'n' if matches!(intermediates, [] | [b'?']) && matches!(first, 5 | 6) => {
                    self.queries.push(format!("DSR({intermediates:?},{first})"));
                },
                _ => {},
            }
        }

        fn esc_dispatch(&mut self, intermediates: &[u8], ignore: bool, byte: u8) {
            if !ignore && intermediates.is_empty() && byte == b'Z' {
                self.queries.push("DECID".to_owned());
            }
        }

        fn osc_dispatch(&mut self, params: &[&[u8]], _bell_terminated: bool) {
            if matches!(params.first(), Some(&b"10" | &b"11"))
                && params.iter().skip(1).any(|part| part.trim_ascii() == b"?")
            {
                self.queries.push("OSC_10_11".to_owned());
            }
        }
    }

    fn vt_token_strategy() -> impl Strategy<Value = Vec<u8>> {
        prop_oneof![
            Just(b"hello ".to_vec()),
            Just(b"\x1b[32mcolor\x1b[0m".to_vec()),
            Just(b"\x1b[6n".to_vec()),
            Just(b"\x1b[?6n".to_vec()),
            Just(b"\x1b[5n".to_vec()),
            Just(b"\x1b[c".to_vec()),
            Just(b"\x1b[0c".to_vec()),
            Just(b"\x1b[>0c".to_vec()),
            Just(b"\x1b[=0c".to_vec()),
            Just(b"\x1bZ".to_vec()),
            Just(b"\x1b]10;?\x07".to_vec()),
            Just(b"\x1b]11;?\x1b\\".to_vec()),
            Just(b"\x1b]2;title\x07".to_vec()),
            Just(b"\x1b[6".to_vec()),
            Just(b"\x1b".to_vec()),
            prop::collection::vec(any::<u8>(), 1..=8),
        ]
    }

    proptest! {
        #[test]
        fn proptest_watermark_sanitizes_history_preserves_live_verbatim_and_respects_flow_window(
            hist_tokens in prop::collection::vec(vt_token_strategy(), 0..24),
            live_tokens in prop::collection::vec(vt_token_strategy(), 0..24),
            child_exited_at_attach in any::<bool>(),
            flow_window in 8_usize..=128,
            chunk_cap in 4_usize..=64,
            queue_cap in 8_usize..=128,
            refill_step in 1_usize..=48,
            inject_errors in prop::collection::vec(any::<bool>(), 1..=16),
        ) {
            let historical: Vec<u8> = hist_tokens.into_iter().flatten().collect();
            let live: Vec<u8> = live_tokens.into_iter().flatten().collect();
            let o_san = historical.len() as u64;

            let mut disk_ring = Vec::with_capacity(historical.len() + live.len());
            disk_ring.extend_from_slice(&historical);
            disk_ring.extend_from_slice(&live);

            let cfg = TerminalAttachConfig {
                flow_window_bytes: flow_window,
                max_output_chunk_bytes: chunk_cap,
                in_memory_queue_cap_bytes: queue_cap,
                initial_spill_backoff: Duration::from_millis(5),
                max_spill_backoff: Duration::from_millis(20),
            };
            let mut sub = TerminalSubscription::new(cfg, 0, o_san, child_exited_at_attach);

            let mut now = Instant::now();
            let mut live_pushed = 0_usize;
            let mut err_idx = 0_usize;
            let mut emitted = Vec::new();
            let mut expected_wire = 0_u64;

            // Interleave live bursts, transient spill read errors, bounded RingLog refills,
            // and `0x04` client acks until completely drained.
            for step in 0..4_096 {
                if live_pushed < live.len() && step % 2 == 0 {
                    let end = (live_pushed + refill_step).min(live.len());
                    sub.on_live_output(o_san + live_pushed as u64, &live[live_pushed..end]);
                    live_pushed = end;
                }

                if let Some(off) = sub.spill_refill_offset(now) {
                    let trigger_err = inject_errors[err_idx % inject_errors.len()] && err_idx < 6;
                    err_idx += 1;
                    if trigger_err {
                        sub.record_spill_read_error(now);
                        if let Some(dl) = sub.next_backoff_deadline() {
                            prop_assert!(dl > now);
                            now = dl;
                        }
                    } else {
                        let start = usize::try_from(off).expect("fits usize");
                        let available_on_disk = historical.len() + live_pushed;
                        // Deliberately pass the full available disk slice (often exceeding
                        // `queue_cap`) to verify `ingest_ring_slice` enforces the queue cap:
                        // strictly `<= queue_cap` for live refill and strictly
                        // `<= queue_cap + MAX_REPLAY_SANITIZER_BURST_BYTES` during historical refill.
                        sub.ingest_ring_slice(off, &disk_ring[start..available_on_disk]);
                        if off >= o_san {
                            prop_assert!(sub.queued_len() <= queue_cap);
                        } else {
                            prop_assert!(
                                sub.queued_len()
                                    <= queue_cap
                                        + crate::terminal::stream::MAX_REPLAY_SANITIZER_BURST_BYTES
                            );
                        }
                    }
                } else if let Some(dl) = sub.next_backoff_deadline() {
                    now = dl;
                }

                while let Some(chunk) = sub.pop_next_output_chunk() {
                    prop_assert_eq!(chunk.stream_offset, expected_wire);
                    prop_assert!(chunk.data.len() <= chunk_cap);
                    prop_assert!(sub.in_flight_bytes() <= flow_window as u64);
                    expected_wire += chunk.data.len() as u64;
                    emitted.extend_from_slice(&chunk.data);
                }

                // Acknowledge delivered bytes in alternating partial/full steps.
                if sub.in_flight_bytes() > 0 {
                    let ack_to = if step % 3 == 0 {
                        sub.acked_wire_offset() + sub.in_flight_bytes().div_ceil(2)
                    } else {
                        sub.sent_wire_offset()
                    };
                    sub.on_client_ack(ack_to);
                    prop_assert!(sub.acked_wire_offset() <= sub.sent_wire_offset());
                }

                if live_pushed == live.len()
                    && sub.spill_state() == SpillState::None
                    && sub.queued_len() == 0
                {
                    break;
                }
            }

            prop_assert_eq!(live_pushed, live.len());
            prop_assert_eq!(sub.spill_state(), SpillState::None);
            prop_assert_eq!(sub.queued_len(), 0);

            let expected_hist = sanitize_replay_bytes(&historical, child_exited_at_attach);
            let mut expected_total = expected_hist.clone();
            expected_total.extend_from_slice(&live);

            // 1. Exact byte-for-byte equivalence: sanitized history + verbatim live stream!
            prop_assert_eq!(emitted, expected_total);

            // 2. Differential `vte::Parser` oracle: historical replay prefix emits ZERO queries!
            let mut parser = vte::Parser::new();
            let mut oracle = VteQueryOracle::default();
            parser.advance(&mut oracle, &expected_hist);
            prop_assert!(
                oracle.queries.is_empty(),
                "historical replay emitted terminal query(ies): {:?}",
                oracle.queries
            );
        }
    }
}
