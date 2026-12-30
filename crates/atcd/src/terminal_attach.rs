use std::collections::VecDeque;

/// Default per-subscription `0x04` flow-control window $W_{\text{max}} = 262{,}144$ (`256` kibibytes).
pub const DEFAULT_TERMINAL_FLOW_WINDOW_BYTES: u64 = 256 * 1_024;

/// Maximum terminal output payload bytes emitted in a single `0x02` frame (`16` kibibytes)
/// so `0x01` JSON control frames interleave promptly without head-of-line blocking.
pub const MAX_TERMINAL_OUTPUT_FRAME_DATA_LEN: usize = 16 * 1_024;

/// Default per-subscription in-memory live output buffer cap (`4` mebibytes) before spilling
/// cleanly to on-disk `RingLog` recovery (`scrollback/<tab_id>/{a.log,b.log}`).
pub const DEFAULT_MAX_SUBSCRIPTION_LIVE_BUFFER_BYTES: usize = 4 * 1_048_576;

/// One contiguous `0x02` terminal output slice ready to encode as `ServerFrame::TerminalOutput`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TerminalOutputChunk {
    pub stream_offset: u64,
    pub data: Vec<u8>,
}

/// Pure per-client terminal attachment state machine managing sanitized `RingLog` replay,
/// live PTY output stitching, `0x04` flow-control windowing, and bounded-memory spill recovery.
///
/// Invariants:
/// 1. Every emitted [`TerminalOutputChunk`] advances `next_stream_offset` by `data.len() as u64`,
///    so consecutive `0x02` frames sent on this subscription form a strictly contiguous stream
///    regardless of how many query bytes `ReplaySanitizer` stripped or whether `EXITED_REPLAY_RESET_SUFFIX`
///    was appended.
/// 2. `acked_stream_offset <= next_stream_offset` and `next_stream_offset - acked_stream_offset <= flow_window_bytes`
///    always hold.
/// 3. In-memory live buffering never exceeds `max_live_buffer_bytes`; if a slow client pauses `0x04`
///    acknowledgments while live output continues, `spilled_from_raw_offset` records the exact raw
///    `RingLog` offset where in-memory buffering stopped so subsequent drains recover directly from
///    `RingLog` on disk without stalling `pty-holder` or other attached clients.
#[derive(Clone, Debug)]
pub struct TerminalSubscription {
    next_stream_offset: u64,
    acked_stream_offset: u64,
    flow_window_bytes: u64,
    max_live_buffer_bytes: usize,
    pending_replay: Vec<u8>,
    replay_pos: usize,
    pending_live: VecDeque<u8>,
    next_expected_live_raw_offset: u64,
    spilled_from_raw_offset: Option<u64>,
}

impl TerminalSubscription {
    /// Creates a new subscription anchored at `initial_stream_offset`, streaming `sanitized_replay`
    /// followed seamlessly by live `pty-holder` output starting at `handoff_raw_offset`.
    pub fn new(
        initial_stream_offset: u64,
        sanitized_replay: Vec<u8>,
        handoff_raw_offset: u64,
        flow_window_bytes: u64,
        max_live_buffer_bytes: usize,
    ) -> Self {
        Self {
            next_stream_offset: initial_stream_offset,
            acked_stream_offset: initial_stream_offset,
            flow_window_bytes: flow_window_bytes.max(1),
            max_live_buffer_bytes: max_live_buffer_bytes.max(1),
            pending_replay: sanitized_replay,
            replay_pos: 0,
            pending_live: VecDeque::new(),
            next_expected_live_raw_offset: handoff_raw_offset,
            spilled_from_raw_offset: None,
        }
    }

    #[cfg(test)]
    pub const fn acked_stream_offset(&self) -> u64 {
        self.acked_stream_offset
    }

    pub const fn in_flight_bytes(&self) -> u64 {
        self.next_stream_offset
            .saturating_sub(self.acked_stream_offset)
    }

    pub fn available_window_bytes(&self) -> usize {
        let rem = self
            .flow_window_bytes
            .saturating_sub(self.in_flight_bytes());
        usize::try_from(rem).unwrap_or(usize::MAX)
    }

    pub fn needs_ring_refill(&self) -> bool {
        self.replay_pos >= self.pending_replay.len()
            && self.pending_live.is_empty()
            && self.spilled_from_raw_offset.is_some()
    }

    pub fn has_ready_output(&self) -> bool {
        self.available_window_bytes() > 0
            && (self.has_buffered_bytes() || self.spilled_from_raw_offset.is_some())
    }

    fn has_buffered_bytes(&self) -> bool {
        self.replay_pos < self.pending_replay.len() || !self.pending_live.is_empty()
    }

    /// Processes a client `0x04` `TerminalAck { consumed_offset }` frame.
    ///
    /// Duplicate or stale acknowledgments (`<= acked_stream_offset`) are ignored, and future offsets
    /// beyond `next_stream_offset` clamp to `next_stream_offset` so `acked_stream_offset <= next_stream_offset`
    /// never breaks.
    pub fn observe_ack(&mut self, consumed_offset: u64) {
        if consumed_offset > self.acked_stream_offset {
            self.acked_stream_offset = consumed_offset.min(self.next_stream_offset);
        }
    }

    /// Appends a live `HolderEvent::Output { stream_offset, data }` chunk received from `pty-holder`.
    pub fn push_live_output(&mut self, raw_stream_offset: u64, data: &[u8]) {
        if data.is_empty() {
            return;
        }
        let chunk_end = raw_stream_offset.saturating_add(data.len() as u64);
        if chunk_end <= self.next_expected_live_raw_offset {
            return;
        }

        let (effective_raw_start, slice) = if raw_stream_offset < self.next_expected_live_raw_offset
        {
            let skip = usize::try_from(self.next_expected_live_raw_offset - raw_stream_offset)
                .unwrap_or(data.len());
            (self.next_expected_live_raw_offset, &data[skip..])
        } else {
            (raw_stream_offset, data)
        };

        if effective_raw_start > self.next_expected_live_raw_offset {
            let gap_start = self.next_expected_live_raw_offset;
            let _ = self.spilled_from_raw_offset.get_or_insert(gap_start);
            self.next_expected_live_raw_offset = chunk_end;
            return;
        }

        self.next_expected_live_raw_offset = chunk_end;

        if self.spilled_from_raw_offset.is_some() {
            return;
        }

        let avail_buf = self
            .max_live_buffer_bytes
            .saturating_sub(self.pending_live.len());
        if slice.len() <= avail_buf {
            self.pending_live.extend(slice);
        } else {
            if avail_buf > 0 {
                self.pending_live.extend(&slice[..avail_buf]);
            }
            let spilled_at = effective_raw_start.saturating_add(avail_buf as u64);
            self.spilled_from_raw_offset = Some(spilled_at);
        }
    }

    /// Records that `atcd serve` reconnected to `holders/<tab_id>.sock` where the holder's current
    /// `RingLog` end offset is `new_ring_end_offset`, scheduling `RingLog` catch-up if output was
    /// emitted during the disconnect window.
    pub fn notify_holder_reconnected(&mut self, new_ring_end_offset: u64) {
        if new_ring_end_offset > self.next_expected_live_raw_offset {
            let gap_start = self.next_expected_live_raw_offset;
            let _ = self.spilled_from_raw_offset.get_or_insert(gap_start);
            self.next_expected_live_raw_offset = new_ring_end_offset;
        }
    }

    /// Refills `pending_live` from an on-disk `RetainedScrollback` window (`retained_start_offset..retained_end_offset`)
    /// once earlier buffered bytes have drained and `spilled_from_raw_offset` is active.
    pub fn refill_from_retained(
        &mut self,
        retained_start_offset: u64,
        retained_end_offset: u64,
        retained_bytes: &[u8],
        tab_live_end_offset: u64,
    ) {
        if !self.needs_ring_refill() {
            return;
        }
        let Some(spilled_raw) = self.spilled_from_raw_offset else {
            return;
        };

        let target_end = tab_live_end_offset.min(retained_end_offset);
        let resume_raw = spilled_raw.max(retained_start_offset);
        if resume_raw >= target_end || retained_bytes.is_empty() {
            self.spilled_from_raw_offset = None;
            return;
        }

        let start_idx =
            usize::try_from(resume_raw - retained_start_offset).unwrap_or(retained_bytes.len());
        let end_idx = usize::try_from(target_end - retained_start_offset)
            .unwrap_or(retained_bytes.len())
            .min(retained_bytes.len());
        if start_idx >= end_idx {
            self.spilled_from_raw_offset = None;
            return;
        }

        let available = &retained_bytes[start_idx..end_idx];
        let take = available.len().min(self.max_live_buffer_bytes);
        if take == 0 {
            self.spilled_from_raw_offset = None;
            return;
        }

        self.pending_live.extend(&available[..take]);
        let next_raw = resume_raw.saturating_add(take as u64);
        if next_raw >= target_end {
            self.spilled_from_raw_offset = None;
            if target_end > self.next_expected_live_raw_offset {
                self.next_expected_live_raw_offset = target_end;
            }
        } else {
            self.spilled_from_raw_offset = Some(next_raw);
        }
    }

    /// Pops the next contiguous `0x02` output chunk permitted by `flow_window_bytes` and `max_frame_data_len`.
    pub fn pop_next_output_chunk(
        &mut self,
        max_frame_data_len: usize,
    ) -> Option<TerminalOutputChunk> {
        let window_avail = self.available_window_bytes();
        if window_avail == 0 {
            return None;
        }
        let limit = window_avail.min(max_frame_data_len.max(1));

        let mut out = Vec::new();
        if self.replay_pos < self.pending_replay.len() {
            let rem_replay = self.pending_replay.len() - self.replay_pos;
            let take = rem_replay.min(limit);
            out.extend_from_slice(&self.pending_replay[self.replay_pos..self.replay_pos + take]);
            self.replay_pos += take;
            if self.replay_pos == self.pending_replay.len() {
                self.pending_replay = Vec::new();
                self.replay_pos = 0;
            }
        }

        if out.len() < limit && !self.pending_live.is_empty() {
            let take = (limit - out.len()).min(self.pending_live.len());
            out.reserve(take);
            let (front, back) = self.pending_live.as_slices();
            if take <= front.len() {
                out.extend_from_slice(&front[..take]);
            } else {
                out.extend_from_slice(front);
                out.extend_from_slice(&back[..take - front.len()]);
            }
            self.pending_live.drain(..take);
        }

        if out.is_empty() {
            return None;
        }

        let stream_offset = self.next_stream_offset;
        self.next_stream_offset = self.next_stream_offset.saturating_add(out.len() as u64);
        Some(TerminalOutputChunk {
            stream_offset,
            data: out,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enforces_flow_control_window_and_stitches_sanitized_replay_with_live_chunks() {
        // Suppose raw RingLog had 20 bytes (100..120), ReplaySanitizer stripped 4 query bytes
        // leaving 16 bytes `b"REPLAY_SANITIZED"`, and live output begins at raw offset 120.
        let mut sub = TerminalSubscription::new(100, b"REPLAY_SANITIZED".to_vec(), 120, 10, 1_024);

        // Push overlapping (116..124 -> trims 116..120) and subsequent live output (124..130).
        sub.push_live_output(116, b"OLD!_LIVE1");
        sub.push_live_output(126, b"_LIVE2");

        // Window is 10 bytes, max frame chunk is 6 bytes: first pop yields 6 bytes, second yields 4 bytes, third blocks!
        let c1 = sub.pop_next_output_chunk(6).expect("chunk 1");
        assert_eq!(c1.stream_offset, 100);
        assert_eq!(c1.data, b"REPLAY");
        assert_eq!(sub.in_flight_bytes(), 6);

        let c2 = sub.pop_next_output_chunk(6).expect("chunk 2");
        assert_eq!(c2.stream_offset, 106);
        assert_eq!(c2.data, b"_SAN");
        assert_eq!(sub.in_flight_bytes(), 10);
        assert_eq!(sub.available_window_bytes(), 0);
        assert_eq!(sub.pop_next_output_chunk(6), None);

        // Duplicate/stale ack <= 100 does nothing; acking 106 opens 6 bytes of window.
        sub.observe_ack(95);
        assert_eq!(sub.pop_next_output_chunk(6), None);

        sub.observe_ack(106);
        assert_eq!(sub.available_window_bytes(), 6);

        // Next 6 bytes finish the remaining 6 bytes of `REPLAY_SANITIZED` ("ITIZED").
        let c3 = sub.pop_next_output_chunk(8).expect("chunk 3");
        assert_eq!(c3.stream_offset, 110);
        assert_eq!(c3.data, b"ITIZED");
        assert_eq!(sub.in_flight_bytes(), 10);
        assert_eq!(sub.pop_next_output_chunk(8), None);

        // Over-large ack clamps safely to `next_stream_offset` (116) and drains live "_LIVE1_LIVE2" (12 bytes).
        sub.observe_ack(999_999);
        assert_eq!(sub.acked_stream_offset(), 116);
        assert_eq!(sub.available_window_bytes(), 10);

        let c4 = sub.pop_next_output_chunk(16).expect("chunk 4");
        assert_eq!(c4.stream_offset, 116);
        assert_eq!(c4.data, b"_LIVE1_LIV");

        sub.observe_ack(126);
        let c5 = sub.pop_next_output_chunk(16).expect("chunk 5");
        assert_eq!(c5.stream_offset, 126);
        assert_eq!(c5.data, b"E2");
        assert_eq!(sub.pop_next_output_chunk(16), None);
    }

    #[test]
    fn spills_bounded_live_buffer_to_ringlog_and_recovers_losslessly_or_after_rotation() {
        // Cap live in-memory buffer at 8 bytes and flow window at 64 bytes.
        let mut sub = TerminalSubscription::new(0, Vec::new(), 0, 64, 8);

        // Push 20 bytes `"0123456789ABCDEFGHIJ"` across three chunks while client hasn't drained yet.
        sub.push_live_output(0, b"01234");
        sub.push_live_output(5, b"56789ABCDE");
        sub.push_live_output(15, b"FGHIJ");

        // Only 8 bytes `"01234567"` were buffered in RAM; offset 8..20 spilled cleanly.
        let first = sub.pop_next_output_chunk(64).expect("buffered head");
        assert_eq!(first.stream_offset, 0);
        assert_eq!(first.data, b"01234567");
        assert!(sub.needs_ring_refill());
        assert_eq!(sub.pop_next_output_chunk(64), None);

        // 1. Lossless refill when RingLog still retains `0..20`: recovers `8..16`, then `16..20`!
        let disk_bytes = b"0123456789ABCDEFGHIJ";
        sub.refill_from_retained(0, 20, disk_bytes, 20);
        let second = sub.pop_next_output_chunk(64).expect("refill 1");
        assert_eq!(second.stream_offset, 8);
        assert_eq!(second.data, b"89ABCDEF");
        assert!(sub.needs_ring_refill());

        sub.refill_from_retained(0, 20, disk_bytes, 20);
        let third = sub.pop_next_output_chunk(64).expect("refill 2");
        assert_eq!(third.stream_offset, 16);
        assert_eq!(third.data, b"GHIJ");
        assert!(!sub.needs_ring_refill());

        // Subsequent live output at offset 20 continues seamlessly without spilling.
        sub.observe_ack(20);
        sub.push_live_output(20, b"KL");
        let fourth = sub.pop_next_output_chunk(64).expect("live tail");
        assert_eq!(fourth.stream_offset, 20);
        assert_eq!(fourth.data, b"KL");

        // 2. Rotated RingLog refill when paused client fell behind evicted prefix (e.g. RingLog retains `100..106`).
        sub.notify_holder_reconnected(106);
        assert!(sub.needs_ring_refill());
        sub.refill_from_retained(100, 106, b"TAIL!!", 106);
        let rotated = sub.pop_next_output_chunk(64).expect("rotated catchup");
        // Notice `stream_offset` stays strictly contiguous (`22`) for `0x04` ack continuity!
        assert_eq!(rotated.stream_offset, 22);
        assert_eq!(rotated.data, b"TAIL!!");
        assert!(!sub.needs_ring_refill());
    }
}
