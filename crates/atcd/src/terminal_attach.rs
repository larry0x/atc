use {
    crate::{error::DaemonError, ring_log::RetainedScrollback},
    std::collections::VecDeque,
};

/// Default per-subscription `0x02` flow-control window $W_{\text{max}} = 262{,}144$ (`256` kibibytes).
pub const DEFAULT_TERMINAL_FLOW_WINDOW_BYTES: u64 = 262_144;

/// Default maximum in-memory live PTY output buffer (`4` mebibytes) per client subscription before
/// spilling additional live output to the on-disk [`crate::ring_log::RingLog`].
pub const DEFAULT_MAX_SUBSCRIPTION_LIVE_BUFFER_BYTES: usize = 4 * 1_048_576;

/// Maximum PTY payload byte slice (`16` kibibytes) emitted in a single `0x02` `TerminalOutput` frame.
pub const MAX_TERMINAL_OUTPUT_FRAME_DATA_LEN: usize = 16_384;

/// Pure per-client terminal attachment flow-control and `RingLog` spill/refill state machine.
///
/// Invariants:
/// - `initial_wire_offset <= acked_wire_offset <= next_wire_offset` always holds.
/// - `next_wire_offset - acked_wire_offset <= flow_window_bytes` always holds.
/// - `live_buf.len() <= max_live_buffer_bytes` always holds; overflow bytes remain on disk in
///   `RingLog` (`spilled_from_ring_offset`) and refill automatically once `0x04` `TerminalAck`s advance.
/// - Outbound `0x02` chunks carry strictly contiguous wire `stream_offset`s starting at `initial_wire_offset`.
#[derive(Clone, Debug)]
pub struct TerminalSubscription {
    initial_wire_offset: u64,
    next_wire_offset: u64,
    acked_wire_offset: u64,
    flow_window_bytes: u64,
    max_live_buffer_bytes: usize,
    replay_buf: VecDeque<u8>,
    live_buf: VecDeque<u8>,
    buffered_ring_end: u64,
    latest_known_ring_end: u64,
    spilled_from_ring_offset: Option<u64>,
}

impl TerminalSubscription {
    /// Creates a subscription starting with `sanitized_replay` covering raw `RingLog` range
    /// `[ring_start_offset .. ring_end_offset]`.
    pub fn new(ring_start_offset: u64, ring_end_offset: u64, sanitized_replay: Vec<u8>) -> Self {
        Self::with_limits(
            ring_start_offset,
            ring_end_offset,
            sanitized_replay,
            DEFAULT_TERMINAL_FLOW_WINDOW_BYTES,
            DEFAULT_MAX_SUBSCRIPTION_LIVE_BUFFER_BYTES,
        )
    }

    /// Creates a subscription with explicit `flow_window_bytes` and `max_live_buffer_bytes` (for deterministic unit tests).
    pub fn with_limits(
        ring_start_offset: u64,
        ring_end_offset: u64,
        sanitized_replay: Vec<u8>,
        flow_window_bytes: u64,
        max_live_buffer_bytes: usize,
    ) -> Self {
        let effective_end = ring_end_offset.max(ring_start_offset);
        Self {
            initial_wire_offset: ring_start_offset,
            next_wire_offset: ring_start_offset,
            acked_wire_offset: ring_start_offset,
            flow_window_bytes: flow_window_bytes.max(1),
            max_live_buffer_bytes: max_live_buffer_bytes.max(1),
            replay_buf: VecDeque::from(sanitized_replay),
            live_buf: VecDeque::new(),
            buffered_ring_end: effective_end,
            latest_known_ring_end: effective_end,
            spilled_from_ring_offset: None,
        }
    }

    pub const fn initial_offset(&self) -> u64 {
        self.initial_wire_offset
    }

    pub const fn next_wire_offset(&self) -> u64 {
        self.next_wire_offset
    }

    pub const fn acked_wire_offset(&self) -> u64 {
        self.acked_wire_offset
    }

    pub const fn is_spilled(&self) -> bool {
        self.spilled_from_ring_offset.is_some()
    }

    pub fn available_flow_window(&self) -> u64 {
        let in_flight = self.next_wire_offset.saturating_sub(self.acked_wire_offset);
        self.flow_window_bytes.saturating_sub(in_flight)
    }

    /// Applies an incoming `0x04` `TerminalAck`, clamping monotonically to `[acked_wire_offset ..= next_wire_offset]`.
    pub fn record_ack(&mut self, consumed_offset: u64) {
        let clamped = consumed_offset.min(self.next_wire_offset);
        if clamped > self.acked_wire_offset {
            self.acked_wire_offset = clamped;
        }
    }

    /// Appends a live PTY chunk `[ring_stream_offset .. ring_stream_offset + data.len()]`,
    /// deduplicating any overlap with initial replay and spilling to `RingLog` once `live_buf` reaches capacity.
    pub fn push_live_output(&mut self, ring_stream_offset: u64, data: &[u8]) {
        if data.is_empty() {
            return;
        }
        let chunk_end = ring_stream_offset.saturating_add(data.len() as u64);
        self.latest_known_ring_end = self.latest_known_ring_end.max(chunk_end);

        if self.spilled_from_ring_offset.is_some() {
            return;
        }

        if chunk_end <= self.buffered_ring_end {
            return;
        }

        if ring_stream_offset > self.buffered_ring_end {
            // An offline gap occurred before this chunk; refill seamlessly from `RingLog`.
            self.spilled_from_ring_offset = Some(self.buffered_ring_end);
            return;
        }

        let skip = usize::try_from(self.buffered_ring_end - ring_stream_offset).unwrap_or(0);
        let slice = &data[skip..];
        let room = self
            .max_live_buffer_bytes
            .saturating_sub(self.live_buf.len());
        let fit = slice.len().min(room);
        if fit > 0 {
            self.live_buf.extend(&slice[..fit]);
            self.buffered_ring_end = self.buffered_ring_end.saturating_add(fit as u64);
        }
        if fit < slice.len() {
            self.spilled_from_ring_offset = Some(self.buffered_ring_end);
        }
    }

    /// Marks any offline output written by `pty-holder` up to `new_ring_end_offset` for `RingLog` refill.
    pub fn notify_holder_reattached(&mut self, new_ring_end_offset: u64) {
        if new_ring_end_offset > self.latest_known_ring_end {
            self.latest_known_ring_end = new_ring_end_offset;
        }
        if self.latest_known_ring_end > self.buffered_ring_end
            && self.spilled_from_ring_offset.is_none()
        {
            self.spilled_from_ring_offset = Some(self.buffered_ring_end);
        }
    }

    /// Returns `true` when spilled bytes exist on disk and `live_buf` has room and flow window to refill.
    pub fn needs_ring_refill(&self) -> bool {
        self.spilled_from_ring_offset.is_some()
            && self.available_flow_window() > 0
            && self.live_buf.len() <= self.max_live_buffer_bytes / 2
    }

    /// Refills `live_buf` from the tab's on-disk `RingLog` when previously spilled.
    pub fn refill_from_ring_if_needed<F>(&mut self, mut read_retained: F) -> Result<(), DaemonError>
    where
        F: FnMut(Option<u64>) -> Result<RetainedScrollback, DaemonError>,
    {
        let Some(spill_start) = self.spilled_from_ring_offset else {
            return Ok(());
        };
        if self.live_buf.len() > self.max_live_buffer_bytes / 2 {
            return Ok(());
        }
        let room = self
            .max_live_buffer_bytes
            .saturating_sub(self.live_buf.len());
        if room == 0 {
            return Ok(());
        }

        let retained = read_retained(Some(self.latest_known_ring_end))?;
        self.latest_known_ring_end = self.latest_known_ring_end.max(retained.end_offset);

        // If the client stalled across > 8 MiB of output and `RingLog` rotated past `spill_start`,
        // advance cleanly to the earliest retained byte on disk.
        let effective_start = spill_start.max(retained.start_offset);
        if retained.end_offset <= effective_start {
            self.buffered_ring_end = effective_start;
            if effective_start >= self.latest_known_ring_end {
                self.spilled_from_ring_offset = None;
            } else {
                self.spilled_from_ring_offset = Some(effective_start);
            }
            return Ok(());
        }

        let rel_start = usize::try_from(effective_start - retained.start_offset).unwrap_or(0);
        let available = &retained.bytes[rel_start..];
        let take = available.len().min(room);
        self.live_buf.extend(&available[..take]);
        let new_buffered_end = effective_start.saturating_add(take as u64);
        self.buffered_ring_end = new_buffered_end;

        if new_buffered_end >= self.latest_known_ring_end {
            self.spilled_from_ring_offset = None;
        } else {
            self.spilled_from_ring_offset = Some(new_buffered_end);
        }
        Ok(())
    }

    /// Returns `true` if `pop_outbound_chunk` can emit bytes right now (or after a pending `RingLog` refill).
    pub fn has_sendable_chunk(&self) -> bool {
        self.available_flow_window() > 0
            && (!self.replay_buf.is_empty()
                || !self.live_buf.is_empty()
                || self.spilled_from_ring_offset.is_some())
    }

    /// Pops up to `max_frame_data_len` bytes allowed by `available_flow_window()`, returning
    /// `(wire_stream_offset, payload_bytes)` and advancing `next_wire_offset`.
    pub fn pop_outbound_chunk(&mut self, max_frame_data_len: usize) -> Option<(u64, Vec<u8>)> {
        let avail_window = self.available_flow_window();
        if avail_window == 0 || max_frame_data_len == 0 {
            return None;
        }
        let limit = max_frame_data_len.min(usize::try_from(avail_window).unwrap_or(usize::MAX));

        let mut out = Vec::new();
        if !self.replay_buf.is_empty() {
            let take = limit.min(self.replay_buf.len());
            out.extend(self.replay_buf.drain(..take));
        }
        if out.len() < limit && !self.live_buf.is_empty() {
            let rem = limit - out.len();
            let take = rem.min(self.live_buf.len());
            out.extend(self.live_buf.drain(..take));
        }

        if out.is_empty() {
            return None;
        }
        let stream_offset = self.next_wire_offset;
        self.next_wire_offset = self.next_wire_offset.saturating_add(out.len() as u64);
        Some((stream_offset, out))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enforces_flow_window_clamps_acks_stitches_sanitized_replay_and_spills_to_ring_log()
    -> Result<(), DaemonError> {
        // Suppose raw RingLog had `[100 .. 110)` (10 bytes), and replay sanitization stripped a
        // 4-byte query `\x1b[6n`, leaving 6 sanitized replay bytes `"HELLO\n"`.
        let mut disk_bytes = b"0123456789".to_vec();
        let mut sub = TerminalSubscription::with_limits(
            100,
            110,
            b"HELLO\n".to_vec(),
            10, // 10-byte flow window
            12, // 12-byte in-memory live buffer cap
        );
        assert_eq!(sub.initial_offset(), 100);

        // Duplicate/overlapping chunk `[105 .. 115)` only appends `[110 .. 115)` (`"WORLD"`).
        disk_bytes.extend_from_slice(b"WORLD");
        sub.push_live_output(105, b"56789WORLD");

        // Next live chunk `[115 .. 130)` (`"-SPILL-PAYLOAD!"`, 15 bytes) fills remaining 7 bytes
        // of the 12-byte live buffer and spills the rest to disk!
        disk_bytes.extend_from_slice(b"-SPILL-PAYLOAD!");
        sub.push_live_output(115, b"-SPILL-PAYLOAD!");
        assert!(sub.is_spilled());

        // Emit up to the 10-byte flow window in 8-byte frames:
        let (off1, c1) = sub.pop_outbound_chunk(8).expect("first chunk");
        assert_eq!(off1, 100);
        assert_eq!(c1, b"HELLO\nWO");
        let (off2, c2) = sub
            .pop_outbound_chunk(8)
            .expect("second chunk capped by window");
        assert_eq!(off2, 108);
        assert_eq!(c2, b"RL");
        assert_eq!(sub.available_flow_window(), 0);
        assert_eq!(sub.pop_outbound_chunk(8), None);

        // Out-of-range or backward ACKs are clamped safely.
        sub.record_ack(50);
        assert_eq!(sub.acked_wire_offset(), 100);
        sub.record_ack(999_999);
        assert_eq!(sub.acked_wire_offset(), 110);
        assert_eq!(sub.available_flow_window(), 10);

        // Drain the rest via RingLog refill with strictly contiguous wire offsets!
        let mut assembled = Vec::new();
        assembled.extend_from_slice(&c1);
        assembled.extend_from_slice(&c2);

        while sub.has_sendable_chunk() {
            sub.refill_from_ring_if_needed(|max_end| {
                let total_end = 100 + disk_bytes.len() as u64;
                let end = max_end.unwrap_or(total_end).min(total_end);
                let keep = usize::try_from(end - 100).unwrap_or(disk_bytes.len());
                Ok(RetainedScrollback {
                    start_offset: 100,
                    end_offset: 100 + keep as u64,
                    bytes: disk_bytes[..keep].to_vec(),
                })
            })?;
            if let Some((off, chunk)) = sub.pop_outbound_chunk(8) {
                assert_eq!(off, 100 + assembled.len() as u64);
                assembled.extend_from_slice(&chunk);
                sub.record_ack(off + chunk.len() as u64);
            } else {
                break;
            }
        }

        assert!(!sub.is_spilled());
        assert_eq!(assembled, b"HELLO\nWORLD-SPILL-PAYLOAD!");
        Ok(())
    }
}
