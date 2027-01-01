/// Default initial and reset fallback title of an open `Terminal` tab (`docs/spec.md` Section `5.4.2`).
pub const DEFAULT_TERMINAL_TAB_TITLE: &str = "Terminal";

/// Alternate-screen exit and SGR attribute reset appended to replay bytes when the child process has exited.
pub const EXITED_REPLAY_RESET_SUFFIX: &[u8] = b"\x1b[?1049l\x1b[0m";

/// Maximum Unicode scalar values retained in a sanitized `OSC 0` / `OSC 2` window title.
pub const MAX_TERMINAL_TITLE_CHARS: usize = 256;

const MAX_CSI_SEQ_BUF_LEN: usize = 128;
const MAX_OSC_QUERY_BUF_LEN: usize = 4_096;

/// Upper bound on bytes [`ReplaySanitizer`] can emit in a single step plus finalization
/// (at most one buffered `MAX_OSC_QUERY_BUF_LEN` sequence, its terminator/re-dispatched byte,
/// and [`EXITED_REPLAY_RESET_SUFFIX`]).
pub const MAX_REPLAY_SANITIZER_BURST_BYTES: usize =
    MAX_OSC_QUERY_BUF_LEN + 4 + EXITED_REPLAY_RESET_SUFFIX.len();

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SanitizerState {
    Ground,
    AfterEsc,
    AfterEscIntermediate,
    InCsi,
    InOversizedCsi,
    InOscParam,
    InOscQueryCandidate,
    InOscQueryCandidateEsc,
    InIgnoredOsc,
    InIgnoredOscEsc,
    InOscPassthrough,
    InOscPassthroughEsc,
    InStString,
    InStStringEsc,
}

/// Pure streaming terminal replay sanitizer (`docs/spec.md` Section `3.3`).
///
/// Strips terminal query escape sequences across arbitrary chunk boundaries so replaying historical
/// `RingLog` scrollback into an attaching client's `alacritty_terminal` never triggers spurious
/// client stdin responses:
/// - Device Attributes (`DA1` `\x1b[c` / `\x1b[0c` / `\x1bZ`, `DA2` `\x1b[>c` / `\x1b[>0c`, `DA3` `\x1b[=c` / `\x1b[=0c`)
/// - Device Status & Cursor Position Reports (`DSR` `\x1b[5n` / `\x1b[?5n`, `CPR` `\x1b[6n` / `\x1b[?6n`)
/// - `OSC 10` and `OSC 11` foreground/background color queries (`\x1b]10;?\x07`, `\x1b]11;?\x1b\\`, etc.)
///
/// When `child_exited` is `true`, [`ReplaySanitizer::finish`] drops any trailing unterminated escape
/// sequence fragment and appends [`EXITED_REPLAY_RESET_SUFFIX`] (`\x1b[?1049l\x1b[0m`).
#[derive(Clone, Debug)]
pub struct ReplaySanitizer {
    state: SanitizerState,
    seq_buf: Vec<u8>,
}

impl Default for ReplaySanitizer {
    fn default() -> Self {
        Self::new()
    }
}

impl ReplaySanitizer {
    pub fn new() -> Self {
        Self {
            state: SanitizerState::Ground,
            seq_buf: Vec::with_capacity(64),
        }
    }

    /// Processes the next chunk of historical PTY bytes and appends sanitized bytes to `out`.
    pub fn push(&mut self, chunk: &[u8], out: &mut Vec<u8>) {
        for &byte in chunk {
            self.step(byte, out);
        }
    }

    /// Finalizes replay sanitization across a contiguous stream boundary, flushing any pending
    /// non-query bytes when the process is still running or closing open sequences and appending
    /// `\x1b[?1049l\x1b[0m` when `child_exited` is `true`.
    pub fn finish(mut self, child_exited: bool, out: &mut Vec<u8>) {
        if child_exited {
            self.finish_at_gap(true, out);
        } else {
            match self.state {
                SanitizerState::InOscQueryCandidateEsc => {
                    if !is_partial_osc_color_query(&self.seq_buf) {
                        out.extend_from_slice(&self.seq_buf);
                        out.push(0x1b);
                    }
                    self.seq_buf.clear();
                },
                SanitizerState::InOscPassthroughEsc | SanitizerState::InStStringEsc => {
                    out.push(0x1b);
                },
                _ if !self.seq_buf.is_empty() && !is_partial_osc_color_query(&self.seq_buf) => {
                    out.extend_from_slice(&self.seq_buf);
                    self.seq_buf.clear();
                },
                _ => {},
            }
        }
    }

    /// Finalizes replay sanitization across a discontinuity (such as a `RingLog` rotation gap or
    /// child exit) where the terminator of an already-emitted escape or control string may have
    /// been lost.
    ///
    /// Always closes any open `OSC` / `DCS` / `SOS` / `PM` / `APC` control string with `7`-bit
    /// `ST` (`\x1b\\`), cancels any already-flushed oversized CSI with `CAN` (`0x18`), and
    /// discards incomplete buffered escape prefixes so subsequent live bytes cannot be swallowed.
    /// Appends [`EXITED_REPLAY_RESET_SUFFIX`] solely when `append_exited_reset` is `true`.
    pub fn finish_at_gap(mut self, append_exited_reset: bool, out: &mut Vec<u8>) {
        match self.state {
            SanitizerState::InOversizedCsi => {
                out.push(0x18);
            },
            SanitizerState::InOscPassthrough
            | SanitizerState::InOscPassthroughEsc
            | SanitizerState::InStString
            | SanitizerState::InStStringEsc => {
                out.extend_from_slice(b"\x1b\\");
            },
            _ => {},
        }
        self.seq_buf.clear();
        if append_exited_reset {
            out.extend_from_slice(EXITED_REPLAY_RESET_SUFFIX);
        }
    }

    fn step(&mut self, byte: u8, out: &mut Vec<u8>) {
        match self.state {
            SanitizerState::Ground => {
                if byte == 0x1b {
                    self.seq_buf.clear();
                    self.seq_buf.push(0x1b);
                    self.state = SanitizerState::AfterEsc;
                } else {
                    out.push(byte);
                }
            },

            SanitizerState::AfterEsc => match byte {
                b'[' => {
                    self.seq_buf.push(b'[');
                    self.state = SanitizerState::InCsi;
                },
                b']' => {
                    self.seq_buf.push(b']');
                    self.state = SanitizerState::InOscParam;
                },
                // ST-terminated DEC/ECMA-48 control strings (`DCS`, `SOS`, `PM`, `APC`).
                b'P' | b'X' | b'^' | b'_' => {
                    out.extend_from_slice(&self.seq_buf);
                    out.push(byte);
                    self.seq_buf.clear();
                    self.state = SanitizerState::InStString;
                },
                // VT100 `DECID` (`ESC Z`), obsolete 2-byte alias for primary Device Attributes (`DA1`).
                b'Z' => {
                    self.seq_buf.clear();
                    self.state = SanitizerState::Ground;
                },
                0x20..=0x2f => {
                    self.seq_buf.push(byte);
                    self.state = SanitizerState::AfterEscIntermediate;
                },
                // Per DEC VT500 / `vte` UTF-8 mode, ordinary C0 controls execute immediately
                // without leaving `Escape`, while `DEL` (`0x7f`) and high bytes (`0x80..=0xff`)
                // are ignored without leaving `Escape`.
                b if is_vt_executable_c0(b) => {
                    out.push(b);
                },
                0x7f..=0xff => {},
                0x18 | 0x1a => {
                    self.seq_buf.clear();
                    out.push(byte);
                    self.state = SanitizerState::Ground;
                },
                0x1b => {
                    // A new `ESC` cancels the unfinished `ESC` in DEC VT500; discard the previous
                    // `ESC` so stripping a subsequent query cannot leave a dangling `ESC` in `out`.
                    self.seq_buf.clear();
                    self.seq_buf.push(0x1b);
                },
                other => {
                    out.extend_from_slice(&self.seq_buf);
                    out.push(other);
                    self.seq_buf.clear();
                    self.state = SanitizerState::Ground;
                },
            },

            SanitizerState::AfterEscIntermediate => match byte {
                0x20..=0x2f => {
                    if self.seq_buf.len() < MAX_CSI_SEQ_BUF_LEN {
                        self.seq_buf.push(byte);
                    }
                },
                b if is_vt_executable_c0(b) => {
                    out.push(b);
                },
                0x7f..=0xff => {},
                0x18 | 0x1a => {
                    self.seq_buf.clear();
                    out.push(byte);
                    self.state = SanitizerState::Ground;
                },
                0x1b => {
                    // Discard the cancelled `ESC <intermediate>` prefix before starting the new `ESC`.
                    self.seq_buf.clear();
                    self.seq_buf.push(0x1b);
                    self.state = SanitizerState::AfterEsc;
                },
                other => {
                    out.extend_from_slice(&self.seq_buf);
                    out.push(other);
                    self.seq_buf.clear();
                    self.state = SanitizerState::Ground;
                },
            },

            SanitizerState::InCsi => {
                if byte == 0x1b {
                    // In DEC VT500 / `vte`, `ESC` aborts any unfinished CSI sequence with no effect;
                    // discard `seq_buf` so stripping a subsequent query cannot splice the unfinished
                    // CSI prefix onto bytes following the query (e.g. `\x1b[6\x1b[cn` -> `n`).
                    self.seq_buf.clear();
                    self.seq_buf.push(0x1b);
                    self.state = SanitizerState::AfterEsc;
                } else if byte == 0x18 || byte == 0x1a {
                    self.seq_buf.clear();
                    out.push(byte);
                    self.state = SanitizerState::Ground;
                } else if is_vt_executable_c0(byte) {
                    // Terminal parsers (`vte` / `alacritty_terminal`) execute ordinary C0 controls
                    // (such as `BEL` `0x07`, `BS`, `CR`, `LF`) in-place without ending the CSI sequence.
                    out.push(byte);
                } else if byte == 0x7f || byte >= 0x80 {
                    // `DEL` (`0x7f`) and high bytes (`0x80..=0xff`) are ignored inside CSI in `vte`
                    // UTF-8 mode without ending the CSI sequence.
                } else if (0x20..=0x3f).contains(&byte) {
                    self.seq_buf.push(byte);
                    if self.seq_buf.len() > MAX_CSI_SEQ_BUF_LEN {
                        out.extend_from_slice(&self.seq_buf);
                        self.seq_buf.clear();
                        self.state = SanitizerState::InOversizedCsi;
                    }
                } else if (0x40..=0x7e).contains(&byte) {
                    self.seq_buf.push(byte);
                    if !is_csi_terminal_query(&self.seq_buf) {
                        out.extend_from_slice(&self.seq_buf);
                    }
                    self.seq_buf.clear();
                    self.state = SanitizerState::Ground;
                } else {
                    out.extend_from_slice(&self.seq_buf);
                    out.push(byte);
                    self.seq_buf.clear();
                    self.state = SanitizerState::Ground;
                }
            },

            SanitizerState::InOversizedCsi => {
                if byte == 0x1b {
                    // Cancel the already-flushed oversized CSI prefix in the downstream parser before
                    // starting the new escape sequence.
                    out.push(0x18);
                    self.seq_buf.clear();
                    self.seq_buf.push(0x1b);
                    self.state = SanitizerState::AfterEsc;
                } else if byte == 0x18 || byte == 0x1a {
                    out.push(byte);
                    self.state = SanitizerState::Ground;
                } else if is_vt_executable_c0(byte) || (0x20..=0x3f).contains(&byte) {
                    out.push(byte);
                } else if byte == 0x7f || byte >= 0x80 {
                    // Ignored inside CSI in `vte` UTF-8 mode.
                } else if (0x40..=0x7e).contains(&byte) {
                    if matches!(byte, b'c' | b'n') {
                        // Replace query final byte with `CAN` (`0x18`) so the oversized CSI is cancelled
                        // cleanly without triggering a Device Attributes or DSR/CPR reply.
                        out.push(0x18);
                    } else {
                        out.push(byte);
                    }
                    self.state = SanitizerState::Ground;
                } else {
                    out.push(byte);
                    self.state = SanitizerState::Ground;
                }
            },

            SanitizerState::InOscParam => {
                if byte == 0x1b {
                    // Discard the aborted unfinished OSC parameter prefix so stripping a following
                    // query cannot splice `\x1b]1` onto `0;?\x07`.
                    self.seq_buf.clear();
                    self.seq_buf.push(0x1b);
                    self.state = SanitizerState::AfterEsc;
                } else if matches!(byte, 0x07 | 0x18 | 0x1a) {
                    self.seq_buf.clear();
                    self.state = SanitizerState::Ground;
                } else if byte == b';' {
                    self.seq_buf.push(b';');
                    let code = &self.seq_buf[2..self.seq_buf.len() - 1];
                    if code == b"10" || code == b"11" {
                        self.state = SanitizerState::InOscQueryCandidate;
                    } else {
                        // Non-10/11 OSC (such as OSC 0/2 title, OSC 8 hyperlink, OSC 52 clipboard):
                        // flush header immediately and stream payload in `InOscPassthrough` so an
                        // `ESC`-aborted OSC is still closed cleanly if the next sequence is stripped.
                        out.extend_from_slice(&self.seq_buf);
                        self.seq_buf.clear();
                        self.state = SanitizerState::InOscPassthrough;
                    }
                } else if byte.is_ascii_digit() && self.seq_buf.len() < 6 {
                    self.seq_buf.push(byte);
                } else {
                    out.extend_from_slice(&self.seq_buf);
                    out.push(byte);
                    self.seq_buf.clear();
                    self.state = SanitizerState::InOscPassthrough;
                }
            },

            SanitizerState::InOscQueryCandidate => match byte {
                0x07 => {
                    if !is_osc_color_query_buf(&self.seq_buf) {
                        out.extend_from_slice(&self.seq_buf);
                        out.push(0x07);
                    }
                    self.seq_buf.clear();
                    self.state = SanitizerState::Ground;
                },
                0x1b => {
                    self.state = SanitizerState::InOscQueryCandidateEsc;
                },
                0x18 | 0x1a => {
                    self.seq_buf.clear();
                    out.push(byte);
                    self.state = SanitizerState::Ground;
                },
                other => {
                    self.seq_buf.push(other);
                    if self.seq_buf.len() > MAX_OSC_QUERY_BUF_LEN {
                        // Drop oversized (> 4 KiB) OSC 10/11 sequences cleanly until their OSC
                        // terminator so trailing `;?` arguments past the buffer cap cannot escape.
                        self.seq_buf.clear();
                        self.state = SanitizerState::InIgnoredOsc;
                    }
                },
            },

            SanitizerState::InOscQueryCandidateEsc => match byte {
                b'\\' => {
                    if !is_osc_color_query_buf(&self.seq_buf) {
                        out.extend_from_slice(&self.seq_buf);
                        out.extend_from_slice(b"\x1b\\");
                    }
                    self.seq_buf.clear();
                    self.state = SanitizerState::Ground;
                },
                other => {
                    if !is_osc_color_query_buf(&self.seq_buf) {
                        out.extend_from_slice(&self.seq_buf);
                        out.extend_from_slice(b"\x1b\\");
                    }
                    self.seq_buf.clear();
                    self.seq_buf.push(0x1b);
                    self.state = SanitizerState::AfterEsc;
                    self.step(other, out);
                },
            },

            SanitizerState::InIgnoredOsc => match byte {
                0x07 | 0x18 | 0x1a => {
                    self.state = SanitizerState::Ground;
                },
                0x1b => {
                    self.state = SanitizerState::InIgnoredOscEsc;
                },
                _ => {},
            },

            SanitizerState::InIgnoredOscEsc => match byte {
                b'\\' => {
                    self.state = SanitizerState::Ground;
                },
                other => {
                    self.seq_buf.clear();
                    self.seq_buf.push(0x1b);
                    self.state = SanitizerState::AfterEsc;
                    self.step(other, out);
                },
            },

            SanitizerState::InOscPassthrough => match byte {
                0x07 | 0x18 | 0x1a => {
                    out.push(byte);
                    self.state = SanitizerState::Ground;
                },
                0x1b => {
                    self.state = SanitizerState::InOscPassthroughEsc;
                },
                other => {
                    out.push(other);
                },
            },

            SanitizerState::InOscPassthroughEsc => match byte {
                b'\\' => {
                    out.extend_from_slice(b"\x1b\\");
                    self.state = SanitizerState::Ground;
                },
                other => {
                    // Close the open OSC in `out` with 7-bit ST so stripping a following query
                    // cannot leave the OSC string open in the downstream parser.
                    out.extend_from_slice(b"\x1b\\");
                    self.seq_buf.clear();
                    self.seq_buf.push(0x1b);
                    self.state = SanitizerState::AfterEsc;
                    self.step(other, out);
                },
            },

            SanitizerState::InStString => match byte {
                0x18 | 0x1a => {
                    out.push(byte);
                    self.state = SanitizerState::Ground;
                },
                0x1b => {
                    self.state = SanitizerState::InStStringEsc;
                },
                other => {
                    out.push(other);
                },
            },

            SanitizerState::InStStringEsc => match byte {
                b'\\' => {
                    out.extend_from_slice(b"\x1b\\");
                    self.state = SanitizerState::Ground;
                },
                other => {
                    out.extend_from_slice(b"\x1b\\");
                    self.seq_buf.clear();
                    self.seq_buf.push(0x1b);
                    self.state = SanitizerState::AfterEsc;
                    self.step(other, out);
                },
            },
        }
    }
}

/// Convenience pure helper sanitizing a complete historical scrollback slice in one call.
pub fn sanitize_replay_bytes(raw: &[u8], child_exited: bool) -> Vec<u8> {
    let mut out = Vec::with_capacity(raw.len() + EXITED_REPLAY_RESET_SUFFIX.len());
    let mut sanitizer = ReplaySanitizer::new();
    sanitizer.push(raw, &mut out);
    sanitizer.finish(child_exited, &mut out);
    out
}

const fn is_vt_executable_c0(byte: u8) -> bool {
    matches!(byte, 0x00..=0x17 | 0x19 | 0x1c..=0x1f)
}

fn is_csi_terminal_query(seq: &[u8]) -> bool {
    if seq.len() < 3 || &seq[..2] != b"\x1b[" {
        return false;
    }
    let final_byte = seq[seq.len() - 1];
    let body = &seq[2..seq.len() - 1];

    match final_byte {
        // Device Attributes: `DA1` (`CSI Ps c`), `DA2` (`CSI > Ps c`), `DA3` (`CSI = Ps c`)
        // where the primary parameter `Ps` is omitted or `0` (preserving `CSI ? ... c` cursor styles
        // and `DA2` responses like `CSI > 1 ; 10 ; 0 c`).
        b'c' => {
            let params = if let Some(rest) = body.strip_prefix(b">") {
                rest
            } else if let Some(rest) = body.strip_prefix(b"=") {
                rest
            } else if body.first().is_some_and(|b| (0x3c..=0x3f).contains(b)) {
                return false;
            } else {
                body
            };

            if !params
                .iter()
                .all(|b| b.is_ascii_digit() || matches!(*b, b';' | b':'))
            {
                return false;
            }
            let first_param = params
                .split(|&b| matches!(b, b';' | b':'))
                .next()
                .unwrap_or(&[]);
            first_param.is_empty() || first_param.iter().all(|&b| b == b'0')
        },

        // Device Status Report (`CSI 5 n` / `CSI ? 5 n`) and Cursor Position Report (`CSI 6 n` / `CSI ? 6 n`).
        b'n' => {
            let params = body.strip_prefix(b"?").unwrap_or(body);
            if params.is_empty()
                || !params
                    .iter()
                    .all(|b| b.is_ascii_digit() || matches!(*b, b';' | b':'))
            {
                return false;
            }
            let first_param = params
                .split(|&b| matches!(b, b';' | b':'))
                .next()
                .unwrap_or(&[]);
            if first_param.is_empty() {
                return false;
            }
            let trimmed_zeros = match first_param.iter().position(|&b| b != b'0') {
                Some(idx) => &first_param[idx..],
                None => b"0",
            };
            matches!(trimmed_zeros, b"5" | b"6")
        },

        _ => false,
    }
}

fn is_osc_color_query_buf(seq_without_terminator: &[u8]) -> bool {
    let Some(semi_pos) = seq_without_terminator.iter().position(|&b| b == b';') else {
        return false;
    };
    let prefix = &seq_without_terminator[..semi_pos];
    if prefix != b"\x1b]10" && prefix != b"\x1b]11" {
        return false;
    }
    let payload = &seq_without_terminator[semi_pos + 1..];
    payload
        .split(|&b| b == b';')
        .any(|arg| arg.trim_ascii() == b"?")
}

fn is_partial_osc_color_query(seq: &[u8]) -> bool {
    is_osc_color_query_buf(seq)
}

/// Streaming `OSC 0` and `OSC 2` window-title scanner (`docs/spec.md` Section `5.4.2`) backed by `vte::Parser`.
///
/// Recognizes both `BEL` (`0x07`) and `7`-bit `ST` (`ESC \` `0x1b 0x5c`) terminators across
/// arbitrary chunk boundaries, strips control characters, falls back to `"Terminal"` on empty
/// titles, and deduplicates consecutive identical titles.
pub struct OscTitleScanner {
    parser: vte::Parser,
    current_title: String,
}

impl Default for OscTitleScanner {
    fn default() -> Self {
        Self::new()
    }
}

impl OscTitleScanner {
    pub fn new() -> Self {
        Self::with_initial_title(DEFAULT_TERMINAL_TAB_TITLE)
    }

    pub fn with_initial_title(initial_title: &str) -> Self {
        Self {
            parser: vte::Parser::new(),
            current_title: sanitize_terminal_title(initial_title.as_bytes()),
        }
    }

    /// Returns the most recently observed (or initial) sanitized terminal title.
    pub fn current_title(&self) -> &str {
        &self.current_title
    }

    /// Scans `chunk` for `OSC 0` / `OSC 2` window-title updates, returning each newly changed title
    /// in order of appearance.
    pub fn push(&mut self, chunk: &[u8]) -> Vec<String> {
        let mut updates = Vec::new();
        let mut collector = OscTitleCollector {
            current_title: &mut self.current_title,
            updates: &mut updates,
        };
        self.parser.advance(&mut collector, chunk);
        updates
    }
}

struct OscTitleCollector<'a> {
    current_title: &'a mut String,
    updates: &'a mut Vec<String>,
}

impl vte::Perform for OscTitleCollector<'_> {
    fn osc_dispatch(&mut self, params: &[&[u8]], _bell_terminated: bool) {
        let Some(&code) = params.first() else {
            return;
        };
        if code != b"0" && code != b"2" {
            return;
        }

        let mut raw_title = Vec::new();
        for (idx, part) in params.iter().skip(1).enumerate() {
            if idx > 0 {
                raw_title.push(b';');
            }
            raw_title.extend_from_slice(part);
        }

        let candidate = sanitize_terminal_title(&raw_title);
        if candidate != *self.current_title {
            self.current_title.clone_from(&candidate);
            self.updates.push(candidate);
        }
    }
}

/// Pure title normalizer stripping Unicode control characters, trimming whitespace, capping at
/// [`MAX_TERMINAL_TITLE_CHARS`], and falling back to [`DEFAULT_TERMINAL_TAB_TITLE`] when empty.
pub fn sanitize_terminal_title(raw_bytes: &[u8]) -> String {
    let lossy = String::from_utf8_lossy(raw_bytes);
    let cleaned: String = lossy
        .chars()
        .filter(|ch| !ch.is_control())
        .collect::<String>();
    let trimmed = cleaned.trim();
    if trimmed.is_empty() {
        return DEFAULT_TERMINAL_TAB_TITLE.to_owned();
    }
    trimmed.chars().take(MAX_TERMINAL_TITLE_CHARS).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_sanitizer_strips_da_cpr_dsr_and_osc_10_11_across_single_byte_chunks() {
        let mut raw = Vec::new();
        raw.extend_from_slice(b"\x1b[32mHello ");
        // DA1, DA2, DA3, DECID
        raw.extend_from_slice(b"\x1b[c\x1b[0c\x1b[>c\x1b[>0c\x1b[=0c\x1bZ");
        // Keep Linux cursor appearance `CSI ? 8 c` and UTF-8 bytes containing `0x9c` (`Ü` = C3 9C)!
        raw.extend_from_slice("\x1b[?8cÜmlaut ".as_bytes());
        // CPR & DSR queries
        raw.extend_from_slice(b"\x1b[6n\x1b[06n\x1b[?6n\x1b[5n\x1b[?5n");
        // OSC 10 & 11 queries (both BEL and ST `ESC \`), while preserving OSC 10 color set & OSC 2 title!
        raw.extend_from_slice(b"\x1b]10;?\x07\x1b]11;?\x1b\\\x1b]10;#ff00aa;?\x07");
        raw.extend_from_slice(b"\x1b]10;#112233\x07\x1b]2;zsh\x07World!\x1b[0m\n");

        let expected_live =
            b"\x1b[32mHello \x1b[?8c\xc3\x9cmlaut \x1b]10;#112233\x07\x1b]2;zsh\x07World!\x1b[0m\n";

        // 1. Whole-buffer pass (`child_exited = false`).
        assert_eq!(sanitize_replay_bytes(&raw, false), expected_live);

        // 2. 1-byte-at-a-time streaming pass (`child_exited = false`) verifying every chunk boundary!
        let mut byte_by_byte = Vec::new();
        let mut streaming = ReplaySanitizer::new();
        for b in &raw {
            streaming.push(core::slice::from_ref(b), &mut byte_by_byte);
        }
        streaming.finish(false, &mut byte_by_byte);
        assert_eq!(byte_by_byte, expected_live);

        // 3. Exited child (`child_exited = true`) drops trailing incomplete escape and appends `\x1b[?1049l\x1b[0m`.
        let mut crashed_raw = raw;
        crashed_raw.extend_from_slice(b"\x1b]11;?");
        let sanitized_exited = sanitize_replay_bytes(&crashed_raw, true);
        let mut expected_exited = expected_live.to_vec();
        expected_exited.extend_from_slice(EXITED_REPLAY_RESET_SUFFIX);
        assert_eq!(sanitized_exited, expected_exited);

        // 4. Embedded C0 controls (`BEL` `0x07`, `CR` `0x0d`) and `DEL` (`0x7f`) inside Escape or CSI
        //    execute in-place without letting `ESC [ 6 BEL n` or `ESC BEL [ > 0 DEL c` pass through!
        let embedded_c0 = b"A\x1b[6\x07nB\x1b\x07[>0\x7fcC\x1b[3\r2mD";
        assert_eq!(
            sanitize_replay_bytes(embedded_c0, false),
            b"A\x07B\x07C\r\x1b[32mD"
        );

        // 5. Oversized CSI query (`> 128` parameter bytes ending in `n` or `c`) is cancelled with `CAN` (`0x18`).
        let mut oversized_query = b"\x1b[".to_vec();
        oversized_query.extend(core::iter::repeat_n(b'0', 200));
        oversized_query.extend_from_slice(b"6nOK");
        let sanitized_oversized = sanitize_replay_bytes(&oversized_query, false);
        assert!(!sanitized_oversized.ends_with(b"6nOK"));
        assert!(sanitized_oversized.ends_with(b"\x18OK"));
    }

    #[test]
    fn replay_sanitizer_never_splices_unfinished_escapes_or_open_strings_into_new_queries() {
        // Unfinished CSI cancelled by `ESC` followed by a stripped query must not synthesize `\x1b[6n`.
        assert_eq!(sanitize_replay_bytes(b"\x1b[6\x1b[cn", false), b"n");
        assert_eq!(sanitize_replay_bytes(b"\x1b[?5\x1bZn", false), b"n");

        // Consecutive `ESC` bytes or `ESC <intermediate>` before a stripped query must not leave a dangling `ESC`.
        assert_eq!(sanitize_replay_bytes(b"\x1b\x1b[c[6n", false), b"[6n");
        assert_eq!(sanitize_replay_bytes(b"\x1b\x1bZ[6n", false), b"[6n");
        assert_eq!(sanitize_replay_bytes(b"\x1b(\x1b[c0", false), b"0");
        assert_eq!(sanitize_replay_bytes(b"\x1b(Bhello", false), b"\x1b(Bhello");

        // Unfinished OSC parameter or candidate aborted by a stripped query must not synthesize `OSC 10/11` queries.
        assert_eq!(
            sanitize_replay_bytes(b"\x1b]1\x1b[c0;?\x07", false),
            b"0;?\x07"
        );
        assert_eq!(
            sanitize_replay_bytes(b"\x1b]10;\x1b[c?\x07", false),
            b"\x1b]10;\x1b\\?\x07"
        );

        // Non-query OSC or DCS terminated by an `ESC` that begins a stripped query must remain closed via `ST`.
        assert_eq!(
            sanitize_replay_bytes(b"\x1b]0;my title\x1b[cVisible", false),
            b"\x1b]0;my title\x1b\\Visible"
        );
        assert_eq!(
            sanitize_replay_bytes(b"\x1bPtmux-payload\x1b[cVisible", false),
            b"\x1bPtmux-payload\x1b\\Visible"
        );

        // High bytes (`0x80..=0xff`) inside Escape/CSI and colon subparameters must not bypass stripping.
        assert_eq!(sanitize_replay_bytes(b"A\x1b\x80ZB", false), b"AB");
        assert_eq!(sanitize_replay_bytes(b"A\x1b[6\x80nB", false), b"AB");
        assert_eq!(sanitize_replay_bytes(b"A\x1b[0:1cB", false), b"AB");

        // Oversized (> 4 KiB) OSC 10 smuggling a trailing `;?` query is dropped cleanly through its terminator.
        let mut oversized_osc = b"\x1b]10;".to_vec();
        oversized_osc.extend(b"#112233;".repeat(600));
        oversized_osc.extend_from_slice(b"?\x07After");
        assert_eq!(sanitize_replay_bytes(&oversized_osc, false), b"After");
    }

    #[test]
    fn osc_title_scanner_handles_bel_st_chunk_splits_utf8_dedup_and_non_title_oscs() {
        let stream = concat!(
            "normal output ",
            "\x1b]1;icon-only-ignored\x07",
            "\x1b]7;file://host/Users/alice\x07",
            "\x1b]0;  zsh — ~/workspace/atc  \x07",
            "\x1b]0;zsh — ~/workspace/atc\x07", // duplicate must not re-emit
            "\x1b]2;cargo test\x1b\\",          // 7-bit ST terminator
            "\x1b]10;?\x07",
            "\x1b]2;can-terminated\x18", // CAN exits OscString via `osc_end` in `vte` / VT500
            "\x1b]0;\x07",               // empty resets to "Terminal"
            "\x1b]2;Ünicode\n\tTitle\x07", // strips control chars, preserves UTF-8
        );

        // Feed 1 byte at a time to test every state transition across chunk splits.
        let mut scanner = OscTitleScanner::new();
        assert_eq!(scanner.current_title(), "Terminal");
        let mut collected = Vec::new();
        for &byte in stream.as_bytes() {
            collected.extend(scanner.push(core::slice::from_ref(&byte)));
        }

        assert_eq!(collected, vec![
            "zsh — ~/workspace/atc".to_owned(),
            "cargo test".to_owned(),
            "can-terminated".to_owned(),
            "Terminal".to_owned(),
            "ÜnicodeTitle".to_owned(),
        ]);
        assert_eq!(scanner.current_title(), "ÜnicodeTitle");

        // Long title exceeding `MAX_TERMINAL_TITLE_CHARS` is capped cleanly on a char boundary.
        let huge = format!("\x1b]2;{}\x07", "é".repeat(400));
        let capped = scanner.push(huge.as_bytes());
        assert_eq!(capped.len(), 1);
        assert_eq!(capped[0].chars().count(), MAX_TERMINAL_TITLE_CHARS);

        // Titles containing `;` are preserved intact across `vte::Parser` OSC parameter splitting.
        let semi = scanner.push(b"\x1b]2;vim;src/main.rs\x07");
        assert_eq!(semi, vec!["vim;src/main.rs".to_owned()]);

        // An incomplete trailing OSC without terminator must not emit prematurely.
        assert!(scanner.push(b"\x1b]2;unterminated-eof").is_empty());
        assert_eq!(scanner.current_title(), "vim;src/main.rs");
    }

    #[derive(Default)]
    struct VteQueryOracle {
        detected_queries: Vec<String>,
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
            let first_param = params
                .iter()
                .next()
                .and_then(|sub| sub.first().copied())
                .unwrap_or(0);
            match action {
                'c' if matches!(intermediates, [] | [b'>'] | [b'=']) && first_param == 0 => {
                    self.detected_queries
                        .push(format!("CSI DA ({intermediates:?}, {first_param})"));
                },
                'n' if matches!(intermediates, [] | [b'?']) && matches!(first_param, 5 | 6) => {
                    self.detected_queries
                        .push(format!("CSI DSR/CPR ({intermediates:?}, {first_param})"));
                },
                _ => {},
            }
        }

        fn esc_dispatch(&mut self, intermediates: &[u8], ignore: bool, byte: u8) {
            if !ignore && intermediates.is_empty() && byte == b'Z' {
                self.detected_queries.push("ESC Z (DECID)".to_owned());
            }
        }

        fn osc_dispatch(&mut self, params: &[&[u8]], _bell_terminated: bool) {
            let Some(&code) = params.first() else {
                return;
            };
            if (code == b"10" || code == b"11")
                && params.iter().skip(1).any(|arg| arg.trim_ascii() == b"?")
            {
                self.detected_queries
                    .push(format!("OSC {} query", String::from_utf8_lossy(code)));
            }
        }
    }

    fn vt_fuzz_byte() -> impl proptest::strategy::Strategy<Value = u8> {
        use proptest::prelude::*;
        const INTERESTING: &[u8] = &[
            0x1b, b'[', b']', b'P', b'Z', b'c', b'n', b'm', b'0', b'1', b'5', b'6', b';', b'?',
            b'>', b'=', b'\\', 0x07, 0x08, 0x0a, 0x0d, 0x18, 0x1a, 0x7f, b' ', b'A', b'x',
        ];
        prop_oneof![
            3 => proptest::sample::select(INTERESTING),
            1 => any::<u8>(),
        ]
    }

    proptest::proptest! {
        #[test]
        fn replay_sanitizer_chunk_splits_match_whole_buffer_and_never_emit_vte_queries(
            raw in proptest::collection::vec(vt_fuzz_byte(), 0..256),
            chunk_sizes in proptest::collection::vec(1_usize..=16, 1..32),
            child_exited in proptest::prelude::any::<bool>(),
        ) {
            let whole = sanitize_replay_bytes(&raw, child_exited);

            let mut streamed = Vec::new();
            let mut sanitizer = ReplaySanitizer::new();
            let mut offset = 0_usize;
            let mut idx = 0_usize;
            while offset < raw.len() {
                let step = chunk_sizes[idx % chunk_sizes.len()];
                let end = (offset + step).min(raw.len());
                sanitizer.push(&raw[offset..end], &mut streamed);
                offset = end;
                idx += 1;
            }
            sanitizer.finish(child_exited, &mut streamed);

            proptest::prop_assert_eq!(&streamed, &whole);

            let mut parser = vte::Parser::new();
            let mut oracle = VteQueryOracle::default();
            parser.advance(&mut oracle, &streamed);
            proptest::prop_assert!(
                oracle.detected_queries.is_empty(),
                "sanitized replay emitted terminal queries {:?} for input {:02x?}",
                oracle.detected_queries,
                raw
            );
        }

        #[test]
        fn osc_title_scanner_chunk_splits_match_whole_buffer(
            raw in proptest::collection::vec(vt_fuzz_byte(), 0..256),
            chunk_sizes in proptest::collection::vec(1_usize..=16, 1..32),
        ) {
            let mut whole_scanner = OscTitleScanner::new();
            let whole_updates = whole_scanner.push(&raw);

            let mut chunk_scanner = OscTitleScanner::new();
            let mut chunk_updates = Vec::new();
            let mut offset = 0_usize;
            let mut idx = 0_usize;
            while offset < raw.len() {
                let step = chunk_sizes[idx % chunk_sizes.len()];
                let end = (offset + step).min(raw.len());
                chunk_updates.extend(chunk_scanner.push(&raw[offset..end]));
                offset = end;
                idx += 1;
            }

            proptest::prop_assert_eq!(chunk_updates, whole_updates);
            proptest::prop_assert_eq!(chunk_scanner.current_title(), whole_scanner.current_title());
        }
    }
}
