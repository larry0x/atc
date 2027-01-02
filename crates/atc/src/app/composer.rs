//! Pure UTF-8 character-boundary-safe multi-line text buffer for the Agent chat composer.
//!
//! Preserves exact user prompt text (normalizing solely `\r\n` and `\r` line endings to `\n`)
//! without injecting wrappers or trimming user whitespace when submitting.

use core::ops::Range;

/// Outcome of applying one keyboard event to [`MultiLineTextState`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ComposerKeyOutcome {
    /// Keystroke did not modify text, cursor, selection, or trigger a command.
    Ignored,
    /// Buffer text changed (insert, newline, backspace, or delete).
    Edited,
    /// Cursor or selection changed without modifying text.
    CursorMoved,
    /// Unmodified `Enter` requested prompt submission (caller checks blank/submit state).
    Submit,
    /// Platform/Ctrl+C requested copying [`MultiLineTextState::selected_text`].
    Copy,
    /// Platform/Ctrl+X requested cutting via [`MultiLineTextState::take_selected_text`].
    Cut,
    /// Platform/Ctrl+V requested pasting clipboard text via [`MultiLineTextState::insert_str`].
    Paste,
    /// Platform/Ctrl+A selected the entire buffer.
    SelectAll,
}

/// Pure UTF-8 character-boundary-safe multi-line editing state for the Agent chat composer.
///
/// Invariants maintained after every operation:
/// - `cursor_byte` is a valid UTF-8 char boundary in `0..=text.len()`.
/// - `selection_anchor`, when `Some(anchor)`, is a valid UTF-8 char boundary in `0..=text.len()`
///   with `anchor != cursor_byte` (empty selections normalize to `None`).
/// - `text` never contains `'\r'` (all `\r\n` and `\r` sequences normalize to `'\n'`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MultiLineTextState {
    text: String,
    cursor_byte: usize,
    selection_anchor: Option<usize>,
}

impl MultiLineTextState {
    /// Creates a new [`MultiLineTextState`] initialized with `initial` (normalizing `\r\n` and
    /// `\r` to `\n`), with the cursor placed at the end and no active selection.
    pub fn new(initial: &str) -> Self {
        let text = normalize_line_endings(initial);
        let cursor_byte = text.len();
        Self {
            text,
            cursor_byte,
            selection_anchor: None,
        }
    }

    /// Returns the full current multi-line buffer contents.
    pub fn text(&self) -> &str {
        &self.text
    }

    /// Returns the current cursor byte offset within [`Self::text`].
    pub const fn cursor_byte(&self) -> usize {
        self.cursor_byte
    }

    /// Returns the normalized non-empty byte range of the active selection, if any.
    pub fn selection_range(&self) -> Option<Range<usize>> {
        let anchor = self.selection_anchor?;
        let start = anchor.min(self.cursor_byte);
        let end = anchor.max(self.cursor_byte);
        (start < end).then_some(start..end)
    }

    /// Returns the currently selected text slice, if a non-empty selection is active.
    pub fn selected_text(&self) -> Option<&str> {
        let range = self.selection_range()?;
        self.text.get(range)
    }

    /// Returns `true` when the buffer contains zero bytes.
    pub fn is_empty(&self) -> bool {
        self.text.is_empty()
    }

    /// Returns `true` when the buffer is empty or contains solely Unicode whitespace.
    pub fn is_blank(&self) -> bool {
        self.text.trim().is_empty()
    }

    /// Inserts `s` at the cursor (replacing any active selection and normalizing `\r\n`/`\r` to
    /// `\n`), advancing the cursor to the end of the inserted text.
    pub fn insert_str(&mut self, s: &str) {
        if s.is_empty() {
            return;
        }
        let normalized = normalize_line_endings(s);
        let _ = self.delete_selection();
        self.text.insert_str(self.cursor_byte, &normalized);
        self.cursor_byte += normalized.len();
        self.selection_anchor = None;
    }

    /// Inserts a literal newline (`'\n'`) at the cursor, replacing any active selection.
    pub fn insert_newline(&mut self) {
        self.insert_str("\n");
    }

    /// Deletes the active selection if present; otherwise deletes the Unicode scalar value
    /// immediately preceding the cursor. Returns `true` if the buffer changed.
    pub fn backspace(&mut self) -> bool {
        if self.delete_selection() {
            return true;
        }
        let Some((prev_byte, _)) = self.before_cursor().char_indices().next_back() else {
            return false;
        };
        self.text.drain(prev_byte..self.cursor_byte);
        self.cursor_byte = prev_byte;
        true
    }

    /// Deletes the active selection if present; otherwise deletes the Unicode scalar value
    /// immediately following the cursor. Returns `true` if the buffer changed.
    pub fn delete(&mut self) -> bool {
        if self.delete_selection() {
            return true;
        }
        let Some(next_char) = self.after_cursor().chars().next() else {
            return false;
        };
        let end_byte = self.cursor_byte + next_char.len_utf8();
        self.text.drain(self.cursor_byte..end_byte);
        true
    }

    /// Moves the cursor left by one Unicode scalar value (or collapses an active selection to its
    /// start when `extend_selection` is `false`). Returns `true` if cursor or selection changed.
    pub fn move_left(&mut self, extend_selection: bool) -> bool {
        if !extend_selection && let Some(range) = self.selection_range() {
            self.cursor_byte = range.start;
            self.selection_anchor = None;
            return true;
        }

        let old_cursor = self.cursor_byte;
        let old_anchor = self.selection_anchor;
        self.prepare_selection(extend_selection);
        if let Some((prev_byte, _)) = self.before_cursor().char_indices().next_back() {
            self.cursor_byte = prev_byte;
        }
        self.normalize_selection();
        self.cursor_byte != old_cursor || self.selection_anchor != old_anchor
    }

    /// Moves the cursor right by one Unicode scalar value (or collapses an active selection to its
    /// end when `extend_selection` is `false`). Returns `true` if cursor or selection changed.
    pub fn move_right(&mut self, extend_selection: bool) -> bool {
        if !extend_selection && let Some(range) = self.selection_range() {
            self.cursor_byte = range.end;
            self.selection_anchor = None;
            return true;
        }

        let old_cursor = self.cursor_byte;
        let old_anchor = self.selection_anchor;
        self.prepare_selection(extend_selection);
        if let Some(next_char) = self.after_cursor().chars().next() {
            self.cursor_byte += next_char.len_utf8();
        }
        self.normalize_selection();
        self.cursor_byte != old_cursor || self.selection_anchor != old_anchor
    }

    /// Moves the cursor up one line, preserving the character-column offset clamped to the
    /// destination line's character length. Returns `true` if cursor or selection changed.
    pub fn move_up(&mut self, extend_selection: bool) -> bool {
        let old_cursor = self.cursor_byte;
        let old_anchor = self.selection_anchor;

        if !extend_selection && let Some(range) = self.selection_range() {
            self.cursor_byte = range.start;
            self.selection_anchor = None;
        } else {
            self.prepare_selection(extend_selection);
        }

        let cur_start = self.current_line_start();
        if cur_start > 0 {
            let col_chars = self
                .text
                .get(cur_start..self.cursor_byte)
                .unwrap_or("")
                .chars()
                .count();
            let prev_end = cur_start - 1;
            let prev_start = self
                .text
                .get(..prev_end)
                .unwrap_or("")
                .rfind('\n')
                .map_or(0, |idx| idx + 1);
            let prev_line = self.text.get(prev_start..prev_end).unwrap_or("");
            self.cursor_byte = prev_start + byte_offset_for_char_col(prev_line, col_chars);
        }

        self.normalize_selection();
        self.cursor_byte != old_cursor || self.selection_anchor != old_anchor
    }

    /// Moves the cursor down one line, preserving the character-column offset clamped to the
    /// destination line's character length. Returns `true` if cursor or selection changed.
    pub fn move_down(&mut self, extend_selection: bool) -> bool {
        let old_cursor = self.cursor_byte;
        let old_anchor = self.selection_anchor;

        if !extend_selection && let Some(range) = self.selection_range() {
            self.cursor_byte = range.end;
            self.selection_anchor = None;
        } else {
            self.prepare_selection(extend_selection);
        }

        let cur_start = self.current_line_start();
        let cur_end = self.current_line_end();
        if cur_end < self.text.len() {
            let col_chars = self
                .text
                .get(cur_start..self.cursor_byte)
                .unwrap_or("")
                .chars()
                .count();
            let next_start = cur_end + 1;
            let next_end = self
                .text
                .get(next_start..)
                .unwrap_or("")
                .find('\n')
                .map_or(self.text.len(), |offset| next_start + offset);
            let next_line = self.text.get(next_start..next_end).unwrap_or("");
            self.cursor_byte = next_start + byte_offset_for_char_col(next_line, col_chars);
        }

        self.normalize_selection();
        self.cursor_byte != old_cursor || self.selection_anchor != old_anchor
    }

    /// Moves the cursor to the start of the current line.
    pub fn move_line_start(&mut self, extend_selection: bool) -> bool {
        let old_cursor = self.cursor_byte;
        let old_anchor = self.selection_anchor;
        self.prepare_selection(extend_selection);
        self.cursor_byte = self.current_line_start();
        self.normalize_selection();
        self.cursor_byte != old_cursor || self.selection_anchor != old_anchor
    }

    /// Moves the cursor to the end of the current line.
    pub fn move_line_end(&mut self, extend_selection: bool) -> bool {
        let old_cursor = self.cursor_byte;
        let old_anchor = self.selection_anchor;
        self.prepare_selection(extend_selection);
        self.cursor_byte = self.current_line_end();
        self.normalize_selection();
        self.cursor_byte != old_cursor || self.selection_anchor != old_anchor
    }

    /// Moves the cursor directly to `byte_offset` (clamped safely to a valid UTF-8 character
    /// boundary in `0..=text.len()`). When `extend_selection` is `true`, preserves or initializes
    /// the selection anchor so drag-selection and `Shift+Click` extend cleanly; when `false`,
    /// clears any active selection. Returns `true` if cursor or selection changed.
    pub fn set_cursor_byte(&mut self, byte_offset: usize, extend_selection: bool) -> bool {
        let old_cursor = self.cursor_byte;
        let old_anchor = self.selection_anchor;
        let clamped = clamp_to_char_boundary(&self.text, byte_offset);
        self.prepare_selection(extend_selection);
        self.cursor_byte = clamped;
        self.normalize_selection();
        self.cursor_byte != old_cursor || self.selection_anchor != old_anchor
    }

    /// Selects the entire buffer when non-empty (leaving selection empty when buffer is empty).
    pub fn select_all(&mut self) {
        if self.text.is_empty() {
            self.cursor_byte = 0;
            self.selection_anchor = None;
        } else {
            self.selection_anchor = Some(0);
            self.cursor_byte = self.text.len();
        }
    }

    /// Clears the active selection while leaving the cursor at its current byte offset.
    pub fn clear_selection(&mut self) {
        self.selection_anchor = None;
    }

    /// Cuts and returns the active selected text, collapsing the cursor to the selection start.
    pub fn take_selected_text(&mut self) -> Option<String> {
        let range = self.selection_range()?;
        let cut: String = self.text.drain(range.clone()).collect();
        self.cursor_byte = range.start;
        self.selection_anchor = None;
        Some(cut)
    }

    /// Clears all text, cursor position, and selection.
    pub fn clear(&mut self) {
        self.text.clear();
        self.cursor_byte = 0;
        self.selection_anchor = None;
    }

    /// Consumes and returns the exact verbatim prompt text when non-blank, clearing the buffer.
    ///
    /// Returns `None` without modifying the buffer when [`Self::is_blank`] is `true`. Never trims
    /// leading/trailing whitespace or injects prompt wrappers on non-blank submissions.
    pub fn take_for_submit(&mut self) -> Option<String> {
        if self.is_blank() {
            return None;
        }
        let verbatim = core::mem::take(&mut self.text);
        self.cursor_byte = 0;
        self.selection_anchor = None;
        Some(verbatim)
    }

    /// Applies one keystroke (`key`, optional `key_char`, and modifier flags) and returns its
    /// [`ComposerKeyOutcome`].
    ///
    /// - `Ctrl`/`Platform` + `a`/`c`/`x`/`v` return `SelectAll` (mutating selection), `Copy`,
    ///   `Cut`, or `Paste` (caller performs clipboard interaction); other `Ctrl`/`Platform` chords
    ///   return `Ignored`.
    /// - `Shift+Enter` inserts `'\n'` (`Edited`); unmodified `Enter` returns `Submit`.
    /// - Arrow keys and `home`/`end` respect `shift` for selection extension.
    pub fn apply_keystroke(
        &mut self,
        key: &str,
        key_char: Option<&str>,
        shift: bool,
        ctrl: bool,
        platform: bool,
    ) -> ComposerKeyOutcome {
        if ctrl || platform {
            if shift {
                return ComposerKeyOutcome::Ignored;
            }
            return match key {
                "a" | "A" => {
                    self.select_all();
                    ComposerKeyOutcome::SelectAll
                },
                "c" | "C" => ComposerKeyOutcome::Copy,
                "x" | "X" => ComposerKeyOutcome::Cut,
                "v" | "V" => ComposerKeyOutcome::Paste,
                _ => ComposerKeyOutcome::Ignored,
            };
        }

        match key {
            "enter" => {
                if shift {
                    self.insert_newline();
                    ComposerKeyOutcome::Edited
                } else {
                    ComposerKeyOutcome::Submit
                }
            },
            "backspace" => outcome_if(self.backspace(), ComposerKeyOutcome::Edited),
            "delete" => outcome_if(self.delete(), ComposerKeyOutcome::Edited),
            "left" => outcome_if(self.move_left(shift), ComposerKeyOutcome::CursorMoved),
            "right" => outcome_if(self.move_right(shift), ComposerKeyOutcome::CursorMoved),
            "up" => outcome_if(self.move_up(shift), ComposerKeyOutcome::CursorMoved),
            "down" => outcome_if(self.move_down(shift), ComposerKeyOutcome::CursorMoved),
            "home" => outcome_if(self.move_line_start(shift), ComposerKeyOutcome::CursorMoved),
            "end" => outcome_if(self.move_line_end(shift), ComposerKeyOutcome::CursorMoved),
            "escape" | "tab" => ComposerKeyOutcome::Ignored,
            _ => {
                let Some(raw) = key_char else {
                    return ComposerKeyOutcome::Ignored;
                };
                let normalized = normalize_line_endings(raw);
                let printable: String = normalized
                    .chars()
                    .filter(|&ch| ch == '\n' || !ch.is_control())
                    .collect();
                if printable.is_empty() {
                    return ComposerKeyOutcome::Ignored;
                }
                self.insert_str(&printable);
                ComposerKeyOutcome::Edited
            },
        }
    }

    fn before_cursor(&self) -> &str {
        self.text.get(..self.cursor_byte).unwrap_or("")
    }

    fn after_cursor(&self) -> &str {
        self.text.get(self.cursor_byte..).unwrap_or("")
    }

    fn current_line_start(&self) -> usize {
        self.before_cursor().rfind('\n').map_or(0, |idx| idx + 1)
    }

    fn current_line_end(&self) -> usize {
        self.after_cursor()
            .find('\n')
            .map_or(self.text.len(), |offset| self.cursor_byte + offset)
    }

    fn prepare_selection(&mut self, extend_selection: bool) {
        if extend_selection {
            if self.selection_anchor.is_none() {
                self.selection_anchor = Some(self.cursor_byte);
            }
        } else {
            self.selection_anchor = None;
        }
    }

    fn normalize_selection(&mut self) {
        if self.selection_anchor == Some(self.cursor_byte) {
            self.selection_anchor = None;
        }
    }

    fn delete_selection(&mut self) -> bool {
        let Some(range) = self.selection_range() else {
            return false;
        };
        self.text.drain(range.clone());
        self.cursor_byte = range.start;
        self.selection_anchor = None;
        true
    }
}

const fn outcome_if(changed: bool, when_changed: ComposerKeyOutcome) -> ComposerKeyOutcome {
    if changed {
        when_changed
    } else {
        ComposerKeyOutcome::Ignored
    }
}

fn normalize_line_endings(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\r' {
            if chars.peek() == Some(&'\n') {
                let _ = chars.next();
            }
            out.push('\n');
        } else {
            out.push(ch);
        }
    }
    out
}

fn byte_offset_for_char_col(line: &str, col_chars: usize) -> usize {
    line.char_indices()
        .nth(col_chars)
        .map_or(line.len(), |(idx, _)| idx)
}

fn clamp_to_char_boundary(text: &str, byte_offset: usize) -> usize {
    let mut index = byte_offset.min(text.len());
    while index > 0 && !text.is_char_boundary(index) {
        index -= 1;
    }
    index
}

#[cfg(test)]
mod tests {
    use {super::*, proptest::prelude::*};

    fn assert_invariants(state: &MultiLineTextState) {
        let text = state.text();
        assert!(!text.contains('\r'), "buffer must normalize CR to LF");
        assert!(state.cursor_byte() <= text.len());
        assert!(text.is_char_boundary(state.cursor_byte()));
        if let Some(anchor) = state.selection_anchor {
            assert!(anchor <= text.len());
            assert!(text.is_char_boundary(anchor));
            assert_ne!(anchor, state.cursor_byte());
        }
        if let Some(range) = state.selection_range() {
            assert!(range.start < range.end);
            assert!(text.is_char_boundary(range.start));
            assert!(text.is_char_boundary(range.end));
            assert_eq!(state.selected_text(), text.get(range));
        } else {
            assert_eq!(state.selected_text(), None);
        }
    }

    #[test]
    fn line_ending_normalization_and_verbatim_submit() {
        let mut state = MultiLineTextState::new("  first\r\nsecond\rthird  \n");
        assert_eq!(state.text(), "  first\nsecond\nthird  \n");
        assert_eq!(state.cursor_byte(), state.text().len());
        assert!(!state.is_empty());
        assert!(!state.is_blank());
        assert_invariants(&state);

        // Blank buffers must refuse submission without modifying text.
        let mut blank = MultiLineTextState::new("  \n\t \n");
        assert!(!blank.is_empty());
        assert!(blank.is_blank());
        assert_eq!(blank.take_for_submit(), None);
        assert_eq!(blank.text(), "  \n\t \n");

        // Non-blank submission preserves exact whitespace verbatim and clears buffer.
        assert_eq!(
            state.take_for_submit(),
            Some("  first\nsecond\nthird  \n".to_owned())
        );
        assert!(state.is_empty());
        assert_eq!(state.cursor_byte(), 0);
        assert_eq!(state.selection_range(), None);
    }

    #[test]
    fn multibyte_utf8_editing_selection_and_cut() {
        let mut state = MultiLineTextState::new("hi 🌍\n日本語!");
        assert_invariants(&state);

        // Backspace removes '!' then '語'.
        assert!(state.backspace());
        assert!(state.backspace());
        assert_eq!(state.text(), "hi 🌍\n日本");

        // Move left over '本' extending selection, then cut.
        assert!(state.move_left(true));
        assert_eq!(state.selected_text(), Some("本"));
        assert_eq!(state.take_selected_text(), Some("本".to_owned()));
        assert_eq!(state.text(), "hi 🌍\n日");
        assert_eq!(state.selection_range(), None);

        // Move to line start, select right over '日', replace with emoji.
        assert!(state.move_line_start(false));
        assert!(state.move_right(true));
        assert_eq!(state.selected_text(), Some("日"));
        state.insert_str("🚀\r\n✨");
        assert_eq!(state.text(), "hi 🌍\n🚀\n✨");
        assert_invariants(&state);
    }

    #[test]
    fn vertical_navigation_preserves_char_column_clamped_to_line_length() {
        let mut state = MultiLineTextState::new("abcdef\nxy\n123456");
        // Cursor at end of line 3 (col 6).
        assert!(state.move_up(false));
        // Line 2 has length 2 -> clamped to end of "xy".
        assert_eq!(state.text().get(..state.cursor_byte()), Some("abcdef\nxy"));

        // Moving up from col 2 on line 2 lands at col 2 on line 1 ("ab|cdef").
        assert!(state.move_up(false));
        assert_eq!(state.text().get(..state.cursor_byte()), Some("ab"));
        // Already on top line -> no-op.
        assert!(!state.move_up(false));

        // Move to end of line 1 ("abcdef|") and shift+down to extend selection onto line 2.
        assert!(state.move_line_end(false));
        assert!(state.move_down(true));
        assert_eq!(state.selected_text(), Some("\nxy"));

        // Moving left without shift collapses selection to its start.
        assert!(state.move_left(false));
        assert_eq!(state.selection_range(), None);
        assert_eq!(state.text().get(..state.cursor_byte()), Some("abcdef"));

        // Multi-byte Unicode column preservation across emoji and CJK lines.
        let mut uni = MultiLineTextState::new("🦀🔥🚀\naé日z");
        // Move to col 2 of line 1 ("🦀🔥|🚀").
        assert!(uni.move_up(false));
        assert!(uni.move_left(false));
        assert_eq!(uni.text().get(..uni.cursor_byte()), Some("🦀🔥"));
        // Move down to col 2 of line 2 ("aé|日z").
        assert!(uni.move_down(false));
        assert_eq!(uni.text().get(..uni.cursor_byte()), Some("🦀🔥🚀\naé"));
        assert_invariants(&uni);
    }

    #[test]
    fn keystroke_routing_distinguishes_enter_shift_enter_chords_and_control_chars() {
        let mut state = MultiLineTextState::default();

        assert_eq!(
            state.apply_keystroke("a", Some("hello"), false, false, false),
            ComposerKeyOutcome::Edited
        );
        assert_eq!(
            state.apply_keystroke("enter", None, true, false, false),
            ComposerKeyOutcome::Edited
        );
        assert_eq!(
            state.apply_keystroke("b", Some("world"), false, false, false),
            ComposerKeyOutcome::Edited
        );
        assert_eq!(state.text(), "hello\nworld");

        // Plain Enter submits without inserting a newline.
        assert_eq!(
            state.apply_keystroke("enter", None, false, false, false),
            ComposerKeyOutcome::Submit
        );
        assert_eq!(state.text(), "hello\nworld");

        // Ctrl/Platform chords.
        assert_eq!(
            state.apply_keystroke("a", Some("a"), false, false, true),
            ComposerKeyOutcome::SelectAll
        );
        assert_eq!(state.selected_text(), Some("hello\nworld"));
        assert_eq!(
            state.apply_keystroke("c", Some("c"), false, true, false),
            ComposerKeyOutcome::Copy
        );
        assert_eq!(
            state.apply_keystroke("x", Some("x"), false, false, true),
            ComposerKeyOutcome::Cut
        );
        assert_eq!(
            state.apply_keystroke("v", Some("v"), false, true, false),
            ComposerKeyOutcome::Paste
        );
        assert_eq!(
            state.apply_keystroke("z", Some("z"), false, false, true),
            ComposerKeyOutcome::Ignored
        );
        assert_eq!(
            state.apply_keystroke("enter", None, false, true, false),
            ComposerKeyOutcome::Ignored
        );

        // Shifted Ctrl/Platform chords must be ignored rather than triggering SelectAll/Copy/Cut/Paste.
        state.clear_selection();
        for (key, ctrl, platform) in [
            ("a", false, true),
            ("c", true, false),
            ("x", false, true),
            ("v", true, false),
        ] {
            assert_eq!(
                state.apply_keystroke(key, Some(key), true, ctrl, platform),
                ComposerKeyOutcome::Ignored
            );
        }
        assert_eq!(state.selection_range(), None);

        // Control chars other than `\n` are filtered out.
        state.clear_selection();
        assert_eq!(
            state.apply_keystroke("?", Some("\x00\x07\x1b"), false, false, false),
            ComposerKeyOutcome::Ignored
        );
        assert_eq!(
            state.apply_keystroke("escape", None, false, false, false),
            ComposerKeyOutcome::Ignored
        );
        assert_eq!(
            state.apply_keystroke("tab", Some("\t"), false, false, false),
            ComposerKeyOutcome::Ignored
        );
    }

    #[test]
    fn set_cursor_byte_clamps_utf8_extends_reverses_and_collapses_selection() {
        let mut state = MultiLineTextState::new("hi 🦀\n日本語");
        assert_invariants(&state);

        // Interior byte inside 4-byte emoji '🦀' (bytes 3..7) clamps safely to byte 3.
        assert!(state.set_cursor_byte(5, false));
        assert_eq!(state.cursor_byte(), 3);
        assert_eq!(state.selection_range(), None);
        assert_invariants(&state);

        // Setting identical offset without selection is a no-op returning false.
        assert!(!state.set_cursor_byte(3, false));

        // Extend forward across newline into '日' (interior byte 10 clamps to byte 8).
        assert!(state.set_cursor_byte(10, true));
        assert_eq!(state.cursor_byte(), 8);
        assert_eq!(state.selected_text(), Some("🦀\n"));
        assert_invariants(&state);

        // Reverse drag backward past anchor (3) to byte 0 selects "hi ".
        assert!(state.set_cursor_byte(0, true));
        assert_eq!(state.cursor_byte(), 0);
        assert_eq!(state.selected_text(), Some("hi "));
        assert_invariants(&state);

        // Dragging back onto anchor collapses selection cleanly to None.
        assert!(state.set_cursor_byte(3, true));
        assert_eq!(state.cursor_byte(), 3);
        assert_eq!(state.selection_range(), None);
        assert_invariants(&state);

        // Extend to past-EOF clamps to text.len(), then plain click clears selection.
        assert!(state.set_cursor_byte(999, true));
        assert_eq!(state.cursor_byte(), state.text().len());
        assert_eq!(state.selected_text(), Some("🦀\n日本語"));
        assert!(state.set_cursor_byte(state.text().len(), false));
        assert_eq!(state.selection_range(), None);
        assert_invariants(&state);
    }

    #[derive(Clone, Debug)]
    enum EditOp {
        Insert(String),
        Newline,
        Backspace,
        Delete,
        Left(bool),
        Right(bool),
        Up(bool),
        Down(bool),
        Home(bool),
        End(bool),
        SetCursor(usize, bool),
        SelectAll,
        ClearSelection,
        Cut,
        Submit,
    }

    fn edit_op_strategy() -> impl Strategy<Value = EditOp> {
        prop_oneof![
            "[a-zA-Z0-9 \n\r😀🦀日é]{0,6}".prop_map(EditOp::Insert),
            Just(EditOp::Newline),
            Just(EditOp::Backspace),
            Just(EditOp::Delete),
            any::<bool>().prop_map(EditOp::Left),
            any::<bool>().prop_map(EditOp::Right),
            any::<bool>().prop_map(EditOp::Up),
            any::<bool>().prop_map(EditOp::Down),
            any::<bool>().prop_map(EditOp::Home),
            any::<bool>().prop_map(EditOp::End),
            (0usize..48, any::<bool>()).prop_map(|(pos, ext)| EditOp::SetCursor(pos, ext)),
            Just(EditOp::SelectAll),
            Just(EditOp::ClearSelection),
            Just(EditOp::Cut),
            Just(EditOp::Submit),
        ]
    }

    proptest! {
        #[test]
        fn arbitrary_multibyte_edit_sequences_preserve_all_utf8_and_selection_invariants(
            initial in "[a-z0-9 \n\r😀🦀日é]{0,16}",
            ops in prop::collection::vec(edit_op_strategy(), 0..80),
        ) {
            let mut state = MultiLineTextState::new(&initial);
            assert_invariants(&state);

            for op in ops {
                match op {
                    EditOp::Insert(s) => state.insert_str(&s),
                    EditOp::Newline => state.insert_newline(),
                    EditOp::Backspace => { let _ = state.backspace(); },
                    EditOp::Delete => { let _ = state.delete(); },
                    EditOp::Left(ext) => { let _ = state.move_left(ext); },
                    EditOp::Right(ext) => { let _ = state.move_right(ext); },
                    EditOp::Up(ext) => { let _ = state.move_up(ext); },
                    EditOp::Down(ext) => { let _ = state.move_down(ext); },
                    EditOp::Home(ext) => { let _ = state.move_line_start(ext); },
                    EditOp::End(ext) => { let _ = state.move_line_end(ext); },
                    EditOp::SetCursor(pos, ext) => { let _ = state.set_cursor_byte(pos, ext); },
                    EditOp::SelectAll => state.select_all(),
                    EditOp::ClearSelection => state.clear_selection(),
                    EditOp::Cut => {
                        let expected = state.selected_text().map(str::to_owned);
                        let cut = state.take_selected_text();
                        prop_assert_eq!(cut, expected);
                    },
                    EditOp::Submit => {
                        let snapshot = state.text().to_owned();
                        let was_blank = state.is_blank();
                        let submitted = state.take_for_submit();
                        if was_blank {
                            prop_assert_eq!(submitted, None);
                            prop_assert_eq!(state.text(), snapshot);
                        } else {
                            prop_assert_eq!(submitted, Some(snapshot));
                            prop_assert!(state.is_empty());
                        }
                    },
                }
                assert_invariants(&state);
            }
        }
    }
}
