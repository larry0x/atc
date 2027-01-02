//! Pure, sans-GPUI terminal emulation engine wrapping `alacritty_terminal`.
//!
//! Owns a headless [`alacritty_terminal::Term`] and [`alacritty_terminal::vte::ansi::Processor`],
//! drains VT side-effect events (`OSC 0`/`2` titles, `PtyWrite` query replies, and bells),
//! manages scrollback and text selection, and extracts batched per-row background/text/cursor
//! snapshots resolved exclusively through [`TerminalPalette`].

use {
    crate::components::theme::{RgbaColor, TerminalPalette},
    alacritty_terminal::{
        Term,
        event::{Event, EventListener},
        grid::{Dimensions, Scroll},
        index::{Column, Point, Side},
        selection::{Selection, SelectionType},
        term::{
            Config, MIN_COLUMNS, MIN_SCREEN_LINES, TermMode,
            cell::Flags,
            color::{COUNT as COLOR_COUNT, Colors},
            point_to_viewport, viewport_to_point,
        },
        vte::ansi::{Color, CursorShape, NamedColor, Processor, Rgb},
    },
    core::mem,
    std::sync::{Arc, Mutex},
};

/// Default scrollback history depth retained per Terminal tab (`10,000` lines).
pub const DEFAULT_SCROLLBACK_HISTORY: usize = 10_000;

/// Minimum terminal grid width in columns, matching [`alacritty_terminal::term::MIN_COLUMNS`] (`2`)
/// so full-width Unicode glyphs always fit within a row and PTY dimensions match the emulator.
pub const MIN_TERMINAL_COLS: u16 = 2;

/// Minimum terminal grid height in rows, matching [`alacritty_terminal::term::MIN_SCREEN_LINES`] (`1`).
pub const MIN_TERMINAL_ROWS: u16 = 1;

/// Character-cell grid dimensions (`cols × rows`), always clamped to at least
/// [`MIN_TERMINAL_COLS`] × [`MIN_TERMINAL_ROWS`] (`2 × 1`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct TerminalGridSize {
    pub cols: u16,
    pub rows: u16,
}

impl TerminalGridSize {
    /// Constructs a [`TerminalGridSize`], clamping `cols >= MIN_TERMINAL_COLS` (`2`) and
    /// `rows >= MIN_TERMINAL_ROWS` (`1`).
    pub const fn new(cols: u16, rows: u16) -> Self {
        Self {
            cols: if cols < MIN_TERMINAL_COLS {
                MIN_TERMINAL_COLS
            } else {
                cols
            },
            rows: if rows < MIN_TERMINAL_ROWS {
                MIN_TERMINAL_ROWS
            } else {
                rows
            },
        }
    }
}

impl Default for TerminalGridSize {
    fn default() -> Self {
        Self { cols: 80, rows: 24 }
    }
}

/// Computes the character-cell grid dimensions that fit inside a pixel viewport.
///
/// `padding_x_px` is the horizontal inset applied on **each** side (left and right, subtracting
/// `2.0 * padding_x_px`), and `padding_y_px` is the vertical inset applied on **each** side (top
/// and bottom, subtracting `2.0 * padding_y_px`). Negative padding values are treated as `0.0`.
/// Non-finite (`NaN`, `±inf`), zero, or non-positive viewport/cell metrics safely fall back to
/// [`MIN_TERMINAL_COLS`] (`2`) and [`MIN_TERMINAL_ROWS`] (`1`), clamping columns to
/// `[MIN_TERMINAL_COLS, u16::MAX]` and rows to `[MIN_TERMINAL_ROWS, u16::MAX]`.
pub fn calculate_terminal_grid(
    viewport_w_px: f32,
    viewport_h_px: f32,
    cell_w_px: f32,
    cell_h_px: f32,
    padding_x_px: f32,
    padding_y_px: f32,
) -> TerminalGridSize {
    TerminalGridSize {
        cols: compute_axis_cells(viewport_w_px, cell_w_px, padding_x_px, MIN_TERMINAL_COLS),
        rows: compute_axis_cells(viewport_h_px, cell_h_px, padding_y_px, MIN_TERMINAL_ROWS),
    }
}

fn compute_axis_cells(
    viewport_px: f32,
    cell_px: f32,
    padding_each_side_px: f32,
    min_cells: u16,
) -> u16 {
    if !viewport_px.is_finite()
        || !cell_px.is_finite()
        || !padding_each_side_px.is_finite()
        || viewport_px <= 0.0
        || cell_px <= 0.0
    {
        return min_cells;
    }

    let padding = padding_each_side_px.max(0.0);
    let usable = viewport_px - 2.0 * padding;
    if !usable.is_finite() || usable <= 0.0 {
        return min_cells;
    }

    let cells = (usable / cell_px).floor();
    if !cells.is_finite() || cells < f32::from(min_cells) {
        min_cells
    } else if cells >= f32::from(u16::MAX) {
        u16::MAX
    } else {
        cells as u16
    }
}

/// Active mouse-reporting protocol requested by the running terminal application.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum TerminalMouseReporting {
    /// Mouse reporting is disabled (`?1000l`, `?1002l`, `?1003l`).
    #[default]
    None,
    /// Normal click tracking (`?1000h`): button press and release events.
    Normal,
    /// Button-event tracking (`?1002h`): press, release, and motion while a button is held.
    ButtonMotion,
    /// Any-event tracking (`?1003h`): press, release, and all pointer motion.
    AnyMotion,
}

/// Pure snapshot of active terminal mode flags queried by input and rendering logic.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct TerminalModeSnapshot {
    pub app_cursor: bool,
    pub app_keypad: bool,
    pub bracketed_paste: bool,
    pub alt_screen: bool,
    pub mouse_mode: TerminalMouseReporting,
    pub sgr_mouse: bool,
    pub show_cursor: bool,
    pub focus_in_out: bool,
}

impl Default for TerminalModeSnapshot {
    fn default() -> Self {
        Self {
            app_cursor: false,
            app_keypad: false,
            bracketed_paste: false,
            alt_screen: false,
            mouse_mode: TerminalMouseReporting::None,
            sgr_mouse: false,
            show_cursor: true,
            focus_in_out: false,
        }
    }
}

impl TerminalModeSnapshot {
    fn from_term_mode(mode: TermMode) -> Self {
        let mouse_mode = if mode.contains(TermMode::MOUSE_MOTION) {
            TerminalMouseReporting::AnyMotion
        } else if mode.contains(TermMode::MOUSE_DRAG) {
            TerminalMouseReporting::ButtonMotion
        } else if mode.contains(TermMode::MOUSE_REPORT_CLICK) {
            TerminalMouseReporting::Normal
        } else {
            TerminalMouseReporting::None
        };

        Self {
            app_cursor: mode.contains(TermMode::APP_CURSOR),
            app_keypad: mode.contains(TermMode::APP_KEYPAD),
            bracketed_paste: mode.contains(TermMode::BRACKETED_PASTE),
            alt_screen: mode.contains(TermMode::ALT_SCREEN),
            mouse_mode,
            sgr_mouse: mode.contains(TermMode::SGR_MOUSE),
            show_cursor: mode.contains(TermMode::SHOW_CURSOR),
            focus_in_out: mode.contains(TermMode::FOCUS_IN_OUT),
        }
    }
}

/// Side-effect events emitted by `alacritty_terminal` during a single [`TerminalEngine::feed`] call.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TerminalEngineEvents {
    /// Latest window title set via `OSC 0` or `OSC 2`.
    pub title: Option<String>,
    /// `true` when the terminal requested resetting the title to its default.
    pub reset_title: bool,
    /// Raw bytes generated in response to terminal queries (such as DSR `CSI 6 n` or DA).
    pub pty_write: Vec<u8>,
    /// `true` when the terminal emitted an ASCII bell (`0x07`).
    pub bell: bool,
}

/// Selection granularity passed to [`TerminalEngine::start_selection`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TerminalSelectionKind {
    /// Character-accurate drag selection.
    Simple,
    /// Word/semantic-token double-click selection.
    Semantic,
    /// Whole-line triple-click selection.
    Lines,
}

impl From<TerminalSelectionKind> for SelectionType {
    fn from(kind: TerminalSelectionKind) -> Self {
        match kind {
            TerminalSelectionKind::Simple => Self::Simple,
            TerminalSelectionKind::Semantic => Self::Semantic,
            TerminalSelectionKind::Lines => Self::Lines,
        }
    }
}

/// Cell-half anchor side passed to selection operations.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TerminalSelectionSide {
    Left,
    Right,
}

impl From<TerminalSelectionSide> for Side {
    fn from(side: TerminalSelectionSide) -> Self {
        match side {
            TerminalSelectionSide::Left => Self::Left,
            TerminalSelectionSide::Right => Self::Right,
        }
    }
}

/// Visible cursor geometry extracted for GPU rendering.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TerminalCursorShape {
    Block,
    Underline,
    Beam,
    HollowBlock,
}

/// Resolved cursor placement and palette colors for one render frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TerminalCursorRender {
    pub row: usize,
    pub col: usize,
    pub shape: TerminalCursorShape,
    pub color: RgbaColor,
    pub text_color: RgbaColor,
    pub wide: bool,
}

/// Contiguous horizontal background quad run on one viewport row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TerminalBgRun {
    pub row: usize,
    pub col_start: usize,
    pub col_len: usize,
    pub color: RgbaColor,
}

/// Contiguous styled text run on one viewport row for batched monospace shaping.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TerminalTextRun {
    pub col_start: usize,
    pub col_len: usize,
    pub text: String,
    pub fg: RgbaColor,
    pub bold: bool,
    pub italic: bool,
    pub underline: bool,
    pub strikethrough: bool,
}

/// Non-empty styled text runs belonging to one viewport row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TerminalTextRow {
    pub row: usize,
    pub runs: Vec<TerminalTextRun>,
}

/// Complete batched render snapshot extracted from [`TerminalEngine`] for a single frame.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TerminalRenderSnapshot {
    pub size: TerminalGridSize,
    pub background: RgbaColor,
    pub bg_runs: Vec<TerminalBgRun>,
    pub text_rows: Vec<TerminalTextRow>,
    pub cursor: Option<TerminalCursorRender>,
}

#[derive(Clone, Copy, Debug)]
struct TermDimensions {
    columns: usize,
    screen_lines: usize,
}

impl TermDimensions {
    /// Converts a [`TerminalGridSize`] into `alacritty_terminal` dimensions.
    ///
    /// `alacritty_terminal` requires at least [`MIN_COLUMNS`] (`2`) columns so wide characters
    /// cannot index past the row boundary during line wrapping, and at least [`MIN_SCREEN_LINES`]
    /// (`1`) visible row.
    fn from_grid_size(size: TerminalGridSize) -> Self {
        Self {
            columns: usize::from(size.cols).max(MIN_COLUMNS),
            screen_lines: usize::from(size.rows).max(MIN_SCREEN_LINES),
        }
    }
}

impl Dimensions for TermDimensions {
    fn total_lines(&self) -> usize {
        self.screen_lines
    }

    fn screen_lines(&self) -> usize {
        self.screen_lines
    }

    fn columns(&self) -> usize {
        self.columns
    }
}

type ColorFormatter = Arc<dyn Fn(Rgb) -> String + Sync + Send + 'static>;

enum PendingPtyReply {
    Raw(String),
    ColorRequest(usize, ColorFormatter),
}

#[derive(Default)]
struct PendingEngineEvents {
    title: Option<String>,
    reset_title: bool,
    replies: Vec<PendingPtyReply>,
    bell: bool,
}

#[derive(Clone, Default)]
struct EngineEventListener {
    events: Arc<Mutex<PendingEngineEvents>>,
}

impl EngineEventListener {
    fn drain(&self) -> PendingEngineEvents {
        let mut guard = match self.events.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        mem::take(&mut *guard)
    }
}

impl EventListener for EngineEventListener {
    fn send_event(&self, event: Event) {
        let mut guard = match self.events.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        match event {
            Event::Title(title) => {
                guard.title = Some(title);
                guard.reset_title = false;
            },
            Event::ResetTitle => {
                guard.title = None;
                guard.reset_title = true;
            },
            Event::PtyWrite(text) => {
                guard.replies.push(PendingPtyReply::Raw(text));
            },
            Event::ColorRequest(index, formatter) => {
                guard
                    .replies
                    .push(PendingPtyReply::ColorRequest(index, formatter));
            },
            Event::Bell => {
                guard.bell = true;
            },
            Event::MouseCursorDirty
            | Event::ClipboardStore(..)
            | Event::ClipboardLoad(..)
            | Event::TextAreaSizeRequest(_)
            | Event::CursorBlinkingChange
            | Event::Wakeup
            | Event::Exit
            | Event::ChildExit(_) => {},
        }
    }
}

/// Pure, sans-GPUI headless VT terminal emulator backed by `alacritty_terminal`.
pub struct TerminalEngine {
    term: Term<EngineEventListener>,
    processor: Processor,
    listener: EngineEventListener,
}

impl TerminalEngine {
    /// Creates a new headless terminal initialized with `size` and [`DEFAULT_SCROLLBACK_HISTORY`]
    /// (`10,000`) lines of scrollback history.
    ///
    /// Both [`TerminalGridSize::new`] and [`calculate_terminal_grid`] enforce
    /// `cols >= MIN_TERMINAL_COLS` (`2`) and `rows >= MIN_TERMINAL_ROWS` (`1`), matching
    /// `alacritty_terminal`'s minimum grid bounds so PTY resize dimensions and emulator dimensions
    /// always agree identically.
    pub fn new(size: TerminalGridSize) -> Self {
        let listener = EngineEventListener::default();
        let config = Config {
            scrolling_history: DEFAULT_SCROLLBACK_HISTORY,
            ..Config::default()
        };
        let dims = TermDimensions::from_grid_size(size);
        let term = Term::new(config, &dims, listener.clone());
        Self {
            term,
            processor: Processor::new(),
            listener,
        }
    }

    /// Feeds raw PTY output `bytes` through the VT parser and returns all drained side-effect events.
    ///
    /// Advances across OSC terminator boundaries (`BEL` `0x07`, 7-bit `ST` trailing `\\`, and
    /// 8-bit `ST` `0x9c`) so each `Event::ColorRequest` query (`OSC 4`/`10`/`11`/`12`) resolves
    /// against the terminal color table in effect at the exact point the query occurred, while
    /// preserving exact emission order relative to `Event::PtyWrite` responses (such as DSR
    /// `CSI 6 n` and DA).
    pub fn feed(&mut self, bytes: &[u8], palette: &TerminalPalette) -> TerminalEngineEvents {
        let mut merged = TerminalEngineEvents::default();
        let mut start = 0;

        while start < bytes.len() {
            let end = bytes[start..]
                .iter()
                .position(|&b| matches!(b, 0x07 | b'\\' | 0x9c))
                .map_or(bytes.len(), |offset| start + offset + 1);

            self.processor.advance(&mut self.term, &bytes[start..end]);
            self.drain_pending_events(palette, &mut merged);
            start = end;
        }

        if bytes.is_empty() {
            self.drain_pending_events(palette, &mut merged);
        }

        merged
    }

    fn drain_pending_events(&self, palette: &TerminalPalette, out: &mut TerminalEngineEvents) {
        let pending = self.listener.drain();
        if let Some(title) = pending.title {
            out.title = Some(title);
            out.reset_title = false;
        } else if pending.reset_title {
            out.title = None;
            out.reset_title = true;
        }
        out.bell |= pending.bell;

        if !pending.replies.is_empty() {
            let colors = self.term.colors();
            for reply in pending.replies {
                match reply {
                    PendingPtyReply::Raw(text) => out.pty_write.extend_from_slice(text.as_bytes()),
                    PendingPtyReply::ColorRequest(index, formatter) => {
                        let resolved = resolve_color_table_index(index, colors, palette);
                        let formatted = formatter(Rgb {
                            r: resolved.r(),
                            g: resolved.g(),
                            b: resolved.b(),
                        });
                        out.pty_write.extend_from_slice(formatted.as_bytes());
                    },
                }
            }
        }
    }

    /// Resizes the terminal grid to `size` (clamping `cols >= 2` and `rows >= 1` for
    /// `alacritty_terminal` wide-character safety).
    pub fn resize(&mut self, size: TerminalGridSize) {
        let dims = TermDimensions::from_grid_size(size);
        self.term.resize(dims);
    }

    /// Returns the active terminal grid dimensions.
    pub fn grid_size(&self) -> TerminalGridSize {
        TerminalGridSize {
            cols: u16::try_from(self.term.columns()).unwrap_or(u16::MAX),
            rows: u16::try_from(self.term.screen_lines()).unwrap_or(u16::MAX),
        }
    }

    /// Returns the number of lines currently scrolled up into scrollback history (`0` at live bottom).
    pub fn display_offset(&self) -> usize {
        self.term.grid().display_offset()
    }

    /// Returns the total number of scrollback history lines currently stored above the viewport.
    pub fn history_size(&self) -> usize {
        self.term.grid().history_size()
    }

    /// Scrolls the viewport by `delta` lines (positive scrolls up into history; negative scrolls
    /// down toward the live bottom).
    pub fn scroll_display(&mut self, delta: i32) {
        if delta != 0 {
            self.term.scroll_display(Scroll::Delta(delta));
        }
    }

    /// Jumps the viewport immediately back to the live bottom (`display_offset() == 0`).
    pub fn scroll_to_bottom(&mut self) {
        self.term.scroll_display(Scroll::Bottom);
    }

    /// Returns a pure snapshot of the terminal's active mode flags.
    pub fn mode_flags(&self) -> TerminalModeSnapshot {
        TerminalModeSnapshot::from_term_mode(*self.term.mode())
    }

    /// Starts a new text selection anchored at viewport coordinates `(row, col)` and cell `side`.
    pub fn start_selection(
        &mut self,
        row: usize,
        col: usize,
        side: TerminalSelectionSide,
        kind: TerminalSelectionKind,
    ) {
        let point = self.viewport_to_grid_point(row, col);
        self.term.selection = Some(Selection::new(kind.into(), point, side.into()));
    }

    /// Extends the active text selection endpoint to viewport coordinates `(row, col)` and `side`.
    pub fn update_selection(&mut self, row: usize, col: usize, side: TerminalSelectionSide) {
        let point = self.viewport_to_grid_point(row, col);
        if let Some(selection) = self.term.selection.as_mut() {
            selection.update(point, side.into());
        }
    }

    /// Clears any active text selection.
    pub fn clear_selection(&mut self) {
        self.term.selection = None;
    }

    /// Returns `true` when a non-empty text selection is currently active.
    pub fn has_selection(&self) -> bool {
        self.term
            .selection
            .as_ref()
            .is_some_and(|selection| !selection.is_empty())
    }

    /// Extracts the currently selected text as a [`String`], or `None` if no non-empty selection exists.
    pub fn selection_to_string(&self) -> Option<String> {
        self.term.selection_to_string()
    }

    /// Extracts a batched per-row background, text, and cursor snapshot resolved against `palette`.
    ///
    /// When `focused` is `false`, a solid [`TerminalCursorShape::Block`] cursor degrades to
    /// [`TerminalCursorShape::HollowBlock`] so the underlying glyph retains its normal foreground
    /// color instead of inverting to [`TerminalPalette::cursor_text`].
    pub fn extract_render_snapshot(
        &self,
        palette: &TerminalPalette,
        focused: bool,
    ) -> TerminalRenderSnapshot {
        let content = self.term.renderable_content();
        let size = self.grid_size();
        let cols = usize::from(size.cols);
        let rows = usize::from(size.rows);

        let default_bg = content.colors[NamedColor::Background]
            .map(|rgb| TerminalPalette::resolve_truecolor(rgb.r, rgb.g, rgb.b))
            .unwrap_or_else(|| palette.background());

        let cursor = self.extract_cursor(&content, palette, rows, cols, focused);
        let block_cursor = cursor.filter(|c| c.shape == TerminalCursorShape::Block);

        let mut bg_runs: Vec<TerminalBgRun> = Vec::new();
        let mut text_rows: Vec<TerminalTextRow> = Vec::new();

        let mut active_row: Option<usize> = None;
        let mut row_runs: Vec<TerminalTextRun> = Vec::new();
        let mut current_run: Option<TerminalTextRun> = None;
        let mut pending_spaces: usize = 0;
        let mut prev_wide_selected = false;

        for indexed in content.display_iter {
            let Some(viewport_point) = point_to_viewport(content.display_offset, indexed.point)
            else {
                continue;
            };
            let row = viewport_point.line;
            let col = viewport_point.column.0;
            if row >= rows || col >= cols {
                continue;
            }

            if active_row != Some(row) {
                flush_row(
                    &mut active_row,
                    &mut row_runs,
                    &mut current_run,
                    &mut pending_spaces,
                    &mut text_rows,
                );
                active_row = Some(row);
                prev_wide_selected = false;
            }

            let cell = indexed.cell;
            let flags = cell.flags;

            let raw_selected = content.selection.is_some_and(|range| {
                range.contains_cell(&indexed, content.cursor.point, content.cursor.shape)
            });
            let is_selected = if flags.contains(Flags::WIDE_CHAR_SPACER) {
                raw_selected || prev_wide_selected
            } else {
                raw_selected
            };
            prev_wide_selected = flags.contains(Flags::WIDE_CHAR) && is_selected;

            let (mut fg, mut bg) =
                resolve_cell_colors(cell.fg, cell.bg, flags, content.colors, palette);

            if is_selected {
                fg = palette.selection_foreground();
                bg = palette.selection_background();
            }

            if bg != default_bg {
                if let Some(last) = bg_runs.last_mut()
                    && last.row == row
                    && last.col_start + last.col_len == col
                    && last.color == bg
                {
                    last.col_len += 1;
                } else {
                    bg_runs.push(TerminalBgRun {
                        row,
                        col_start: col,
                        col_len: 1,
                        color: bg,
                    });
                }
            }

            if flags.intersects(Flags::WIDE_CHAR_SPACER | Flags::LEADING_WIDE_CHAR_SPACER) {
                continue;
            }

            if let Some(bc) = block_cursor
                && bc.row == row
                && bc.col == col
            {
                fg = bc.text_color;
            }

            let bold = flags.contains(Flags::BOLD);
            let italic = flags.contains(Flags::ITALIC);
            let underline = flags.intersects(Flags::ALL_UNDERLINES);
            let strikethrough = flags.contains(Flags::STRIKEOUT);
            let is_hidden = flags.contains(Flags::HIDDEN);
            let is_wide = flags.contains(Flags::WIDE_CHAR);
            let col_width = if is_wide {
                2.min(cols - col)
            } else {
                1
            };

            let effective_char = if is_hidden || cell.c == '\t' || cell.c == '\0' {
                ' '
            } else {
                cell.c
            };
            let zerowidth = if is_hidden {
                None
            } else {
                cell.zerowidth().filter(|zw| !zw.is_empty())
            };

            let is_visually_blank =
                effective_char == ' ' && zerowidth.is_none() && !underline && !strikethrough;

            let style = RunStyle {
                fg,
                bold,
                italic,
                underline,
                strikethrough,
            };

            if is_visually_blank {
                if !is_wide
                    && current_run.as_ref().is_some_and(|run| {
                        run.col_start + run.col_len + pending_spaces == col
                            && style.matches_run(run)
                    })
                {
                    pending_spaces += 1;
                } else {
                    flush_run(&mut current_run, &mut pending_spaces, &mut row_runs);
                }
                continue;
            }

            if is_wide {
                flush_run(&mut current_run, &mut pending_spaces, &mut row_runs);
                let mut text = String::with_capacity(4);
                text.push(effective_char);
                if let Some(extra) = zerowidth {
                    for &zw in extra {
                        text.push(zw);
                    }
                }
                row_runs.push(TerminalTextRun {
                    col_start: col,
                    col_len: col_width,
                    text,
                    fg,
                    bold,
                    italic,
                    underline,
                    strikethrough,
                });
                continue;
            }

            let can_extend = current_run.as_ref().is_some_and(|run| {
                run.col_start + run.col_len + pending_spaces == col && style.matches_run(run)
            });

            if can_extend && let Some(run) = current_run.as_mut() {
                if pending_spaces > 0 {
                    run.text.extend(core::iter::repeat_n(' ', pending_spaces));
                    run.col_len += pending_spaces;
                    pending_spaces = 0;
                }
                run.text.push(effective_char);
                if let Some(extra) = zerowidth {
                    for &zw in extra {
                        run.text.push(zw);
                    }
                }
                run.col_len += 1;
            } else {
                flush_run(&mut current_run, &mut pending_spaces, &mut row_runs);
                let mut text = String::with_capacity(8);
                text.push(effective_char);
                if let Some(extra) = zerowidth {
                    for &zw in extra {
                        text.push(zw);
                    }
                }
                current_run = Some(TerminalTextRun {
                    col_start: col,
                    col_len: 1,
                    text,
                    fg,
                    bold,
                    italic,
                    underline,
                    strikethrough,
                });
            }
        }

        flush_row(
            &mut active_row,
            &mut row_runs,
            &mut current_run,
            &mut pending_spaces,
            &mut text_rows,
        );

        TerminalRenderSnapshot {
            size,
            background: default_bg,
            bg_runs,
            text_rows,
            cursor,
        }
    }

    fn viewport_to_grid_point(&self, row: usize, col: usize) -> Point {
        let clamped_row = row.min(self.term.screen_lines().saturating_sub(1));
        let clamped_col = col.min(self.term.columns().saturating_sub(1));
        viewport_to_point(
            self.term.grid().display_offset(),
            Point::new(clamped_row, Column(clamped_col)),
        )
    }

    fn extract_cursor(
        &self,
        content: &alacritty_terminal::term::RenderableContent<'_>,
        palette: &TerminalPalette,
        rows: usize,
        cols: usize,
        focused: bool,
    ) -> Option<TerminalCursorRender> {
        if content.display_offset > 0 || !content.mode.contains(TermMode::SHOW_CURSOR) {
            return None;
        }
        let shape = match content.cursor.shape {
            CursorShape::Block if focused => TerminalCursorShape::Block,
            CursorShape::Block => TerminalCursorShape::HollowBlock,
            CursorShape::Underline => TerminalCursorShape::Underline,
            CursorShape::Beam => TerminalCursorShape::Beam,
            CursorShape::HollowBlock => TerminalCursorShape::HollowBlock,
            CursorShape::Hidden => return None,
        };
        let viewport_point = point_to_viewport(content.display_offset, content.cursor.point)?;
        let row = viewport_point.line;
        let col = viewport_point.column.0;
        if row >= rows || col >= cols {
            return None;
        }

        let color = content.colors[NamedColor::Cursor]
            .map(|rgb| TerminalPalette::resolve_truecolor(rgb.r, rgb.g, rgb.b))
            .unwrap_or_else(|| palette.cursor());
        let wide = self.term.grid()[content.cursor.point]
            .flags
            .contains(Flags::WIDE_CHAR);

        Some(TerminalCursorRender {
            row,
            col,
            shape,
            color,
            text_color: palette.cursor_text(),
            wide,
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct RunStyle {
    fg: RgbaColor,
    bold: bool,
    italic: bool,
    underline: bool,
    strikethrough: bool,
}

impl RunStyle {
    fn matches_run(self, run: &TerminalTextRun) -> bool {
        run.fg == self.fg
            && run.bold == self.bold
            && run.italic == self.italic
            && run.underline == self.underline
            && run.strikethrough == self.strikethrough
    }
}

fn flush_run(
    current_run: &mut Option<TerminalTextRun>,
    pending_spaces: &mut usize,
    row_runs: &mut Vec<TerminalTextRun>,
) {
    *pending_spaces = 0;
    if let Some(run) = current_run.take() {
        row_runs.push(run);
    }
}

fn flush_row(
    active_row: &mut Option<usize>,
    row_runs: &mut Vec<TerminalTextRun>,
    current_run: &mut Option<TerminalTextRun>,
    pending_spaces: &mut usize,
    text_rows: &mut Vec<TerminalTextRow>,
) {
    flush_run(current_run, pending_spaces, row_runs);
    if let Some(row) = active_row.take()
        && !row_runs.is_empty()
    {
        text_rows.push(TerminalTextRow {
            row,
            runs: mem::take(row_runs),
        });
    }
}

fn resolve_cell_colors(
    fg_color: Color,
    bg_color: Color,
    flags: Flags,
    colors: &Colors,
    palette: &TerminalPalette,
) -> (RgbaColor, RgbaColor) {
    let mut fg = resolve_vte_color(fg_color, colors, palette);
    let mut bg = resolve_vte_color(bg_color, colors, palette);

    if flags.contains(Flags::DIM) && !is_already_dim_color(fg_color) {
        fg = TerminalPalette::resolve_dim_color(fg);
    }

    if flags.contains(Flags::INVERSE) {
        mem::swap(&mut fg, &mut bg);
    }

    (fg, bg)
}

const fn is_already_dim_color(color: Color) -> bool {
    matches!(
        color,
        Color::Named(
            NamedColor::DimBlack
                | NamedColor::DimRed
                | NamedColor::DimGreen
                | NamedColor::DimYellow
                | NamedColor::DimBlue
                | NamedColor::DimMagenta
                | NamedColor::DimCyan
                | NamedColor::DimWhite
                | NamedColor::DimForeground
        )
    )
}

fn resolve_color_table_index(
    index: usize,
    colors: &Colors,
    palette: &TerminalPalette,
) -> RgbaColor {
    if index < COLOR_COUNT
        && let Some(rgb) = colors[index]
    {
        return TerminalPalette::resolve_truecolor(rgb.r, rgb.g, rgb.b);
    }

    if let Ok(ansi_idx) = u8::try_from(index) {
        return palette.resolve_ansi_index(ansi_idx);
    }

    match index {
        x if x == NamedColor::Foreground as usize || x == NamedColor::BrightForeground as usize => {
            palette.foreground()
        },
        x if x == NamedColor::Background as usize => palette.background(),
        x if x == NamedColor::Cursor as usize => palette.cursor(),
        x if x == NamedColor::DimBlack as usize => {
            TerminalPalette::resolve_dim_color(palette.resolve_ansi_index(0))
        },
        x if x == NamedColor::DimRed as usize => {
            TerminalPalette::resolve_dim_color(palette.resolve_ansi_index(1))
        },
        x if x == NamedColor::DimGreen as usize => {
            TerminalPalette::resolve_dim_color(palette.resolve_ansi_index(2))
        },
        x if x == NamedColor::DimYellow as usize => {
            TerminalPalette::resolve_dim_color(palette.resolve_ansi_index(3))
        },
        x if x == NamedColor::DimBlue as usize => {
            TerminalPalette::resolve_dim_color(palette.resolve_ansi_index(4))
        },
        x if x == NamedColor::DimMagenta as usize => {
            TerminalPalette::resolve_dim_color(palette.resolve_ansi_index(5))
        },
        x if x == NamedColor::DimCyan as usize => {
            TerminalPalette::resolve_dim_color(palette.resolve_ansi_index(6))
        },
        x if x == NamedColor::DimWhite as usize => {
            TerminalPalette::resolve_dim_color(palette.resolve_ansi_index(7))
        },
        x if x == NamedColor::DimForeground as usize => {
            TerminalPalette::resolve_dim_color(palette.foreground())
        },
        _ => palette.foreground(),
    }
}

fn resolve_vte_color(color: Color, colors: &Colors, palette: &TerminalPalette) -> RgbaColor {
    match color {
        Color::Spec(rgb) => TerminalPalette::resolve_truecolor(rgb.r, rgb.g, rgb.b),
        Color::Indexed(index) => colors[usize::from(index)]
            .map(|rgb| TerminalPalette::resolve_truecolor(rgb.r, rgb.g, rgb.b))
            .unwrap_or_else(|| palette.resolve_ansi_index(index)),
        Color::Named(named) => {
            if let Some(rgb) = colors[named] {
                return TerminalPalette::resolve_truecolor(rgb.r, rgb.g, rgb.b);
            }
            match named {
                NamedColor::Black => palette.resolve_ansi_index(0),
                NamedColor::Red => palette.resolve_ansi_index(1),
                NamedColor::Green => palette.resolve_ansi_index(2),
                NamedColor::Yellow => palette.resolve_ansi_index(3),
                NamedColor::Blue => palette.resolve_ansi_index(4),
                NamedColor::Magenta => palette.resolve_ansi_index(5),
                NamedColor::Cyan => palette.resolve_ansi_index(6),
                NamedColor::White => palette.resolve_ansi_index(7),
                NamedColor::BrightBlack => palette.resolve_ansi_index(8),
                NamedColor::BrightRed => palette.resolve_ansi_index(9),
                NamedColor::BrightGreen => palette.resolve_ansi_index(10),
                NamedColor::BrightYellow => palette.resolve_ansi_index(11),
                NamedColor::BrightBlue => palette.resolve_ansi_index(12),
                NamedColor::BrightMagenta => palette.resolve_ansi_index(13),
                NamedColor::BrightCyan => palette.resolve_ansi_index(14),
                NamedColor::BrightWhite => palette.resolve_ansi_index(15),
                NamedColor::Foreground | NamedColor::BrightForeground => palette.foreground(),
                NamedColor::Background => palette.background(),
                NamedColor::Cursor => palette.cursor(),
                NamedColor::DimBlack => {
                    TerminalPalette::resolve_dim_color(palette.resolve_ansi_index(0))
                },
                NamedColor::DimRed => {
                    TerminalPalette::resolve_dim_color(palette.resolve_ansi_index(1))
                },
                NamedColor::DimGreen => {
                    TerminalPalette::resolve_dim_color(palette.resolve_ansi_index(2))
                },
                NamedColor::DimYellow => {
                    TerminalPalette::resolve_dim_color(palette.resolve_ansi_index(3))
                },
                NamedColor::DimBlue => {
                    TerminalPalette::resolve_dim_color(palette.resolve_ansi_index(4))
                },
                NamedColor::DimMagenta => {
                    TerminalPalette::resolve_dim_color(palette.resolve_ansi_index(5))
                },
                NamedColor::DimCyan => {
                    TerminalPalette::resolve_dim_color(palette.resolve_ansi_index(6))
                },
                NamedColor::DimWhite => {
                    TerminalPalette::resolve_dim_color(palette.resolve_ansi_index(7))
                },
                NamedColor::DimForeground => {
                    TerminalPalette::resolve_dim_color(palette.foreground())
                },
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            components::theme::{AnsiColor, Theme},
            config::ThemeName,
        },
        proptest::prelude::*,
    };

    fn dark_palette() -> TerminalPalette {
        *Theme::for_name(ThemeName::Dark).terminal()
    }

    #[test]
    fn terminal_grid_size_clamps_to_alacritty_minimums() {
        assert_eq!(usize::from(MIN_TERMINAL_COLS), MIN_COLUMNS);
        assert_eq!(usize::from(MIN_TERMINAL_ROWS), MIN_SCREEN_LINES);

        assert_eq!(TerminalGridSize::new(0, 0), TerminalGridSize {
            cols: MIN_TERMINAL_COLS,
            rows: MIN_TERMINAL_ROWS,
        });
        assert_eq!(TerminalGridSize::new(1, 0), TerminalGridSize {
            cols: MIN_TERMINAL_COLS,
            rows: MIN_TERMINAL_ROWS,
        });
        assert_eq!(TerminalGridSize::new(0, 24), TerminalGridSize {
            cols: MIN_TERMINAL_COLS,
            rows: 24,
        });
        assert_eq!(TerminalGridSize::new(80, 0), TerminalGridSize {
            cols: 80,
            rows: MIN_TERMINAL_ROWS,
        });
        assert_eq!(TerminalGridSize::new(120, 40), TerminalGridSize {
            cols: 120,
            rows: 40,
        });
    }

    #[test]
    fn calculate_terminal_grid_handles_normal_degenerate_and_extreme_inputs() {
        // 800 - 2*12 = 776 / 8 = 97 cols; 600 - 2*10 = 580 / 20 = 29 rows.
        assert_eq!(
            calculate_terminal_grid(800.0, 600.0, 8.0, 20.0, 12.0, 10.0),
            TerminalGridSize { cols: 97, rows: 29 }
        );
        // Padding larger than viewport falls back to MIN_TERMINAL_COLS x MIN_TERMINAL_ROWS (2x1).
        assert_eq!(
            calculate_terminal_grid(20.0, 20.0, 8.0, 16.0, 15.0, 15.0),
            TerminalGridSize {
                cols: MIN_TERMINAL_COLS,
                rows: MIN_TERMINAL_ROWS,
            }
        );
        // Narrow 1-column viewport clamps up to MIN_TERMINAL_COLS (2), matching TerminalEngine.
        let narrow = calculate_terminal_grid(12.0, 20.0, 8.0, 16.0, 0.0, 0.0);
        assert_eq!(narrow, TerminalGridSize {
            cols: MIN_TERMINAL_COLS,
            rows: MIN_TERMINAL_ROWS,
        });
        assert_eq!(TerminalEngine::new(narrow).grid_size(), narrow);

        // Non-finite, zero, and negative inputs never panic and clamp to minimums.
        for bad in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY, 0.0, -50.0] {
            assert_eq!(
                calculate_terminal_grid(bad, 500.0, 8.0, 16.0, 4.0, 4.0).cols,
                MIN_TERMINAL_COLS
            );
            assert_eq!(
                calculate_terminal_grid(500.0, bad, 8.0, 16.0, 4.0, 4.0).rows,
                MIN_TERMINAL_ROWS
            );
            assert_eq!(
                calculate_terminal_grid(500.0, 500.0, bad, 16.0, 4.0, 4.0).cols,
                MIN_TERMINAL_COLS
            );
            assert_eq!(
                calculate_terminal_grid(500.0, 500.0, 8.0, bad, 4.0, 4.0).rows,
                MIN_TERMINAL_ROWS
            );
        }
        // Negative padding clamps to 0.0 (does not enlarge viewport).
        assert_eq!(
            calculate_terminal_grid(80.0, 40.0, 8.0, 20.0, -100.0, -100.0),
            TerminalGridSize { cols: 10, rows: 2 }
        );
        // Huge viewport / tiny cell clamps cleanly to u16::MAX.
        assert_eq!(
            calculate_terminal_grid(f32::MAX, f32::MAX, 1.0, 1.0, 0.0, 0.0),
            TerminalGridSize {
                cols: u16::MAX,
                rows: u16::MAX,
            }
        );
    }

    #[test]
    fn engine_drains_osc_title_reset_title_dsr_pty_write_and_bell() {
        let palette = dark_palette();
        let mut engine = TerminalEngine::new(TerminalGridSize::new(80, 24));

        // Push initial unset title (`CSI 22;0 t`), set title via OSC 0, emit BEL and DSR (`CSI 6 n`).
        let ev = engine.feed(b"\x1b[22;0t\x1b]0;shell - atc\x07\x07\x1b[6n", &palette);
        assert_eq!(ev.title.as_deref(), Some("shell - atc"));
        assert!(!ev.reset_title);
        assert!(ev.bell);
        assert_eq!(ev.pty_write, b"\x1b[1;1R");

        // Subsequent empty feed drains nothing.
        let ev2 = engine.feed(b"", &palette);
        assert_eq!(ev2, TerminalEngineEvents::default());

        // OSC 2 updates title cleanly, and popping the saved unset title (`CSI 23;0 t`) emits ResetTitle.
        let ev3 = engine.feed(b"\x1b]2;vim Cargo.toml\x1b\\", &palette);
        assert_eq!(ev3.title.as_deref(), Some("vim Cargo.toml"));
        assert!(!ev3.reset_title);

        let ev4 = engine.feed(b"\x1b[23;0t", &palette);
        assert_eq!(ev4.title, None);
        assert!(ev4.reset_title);

        // Primary Device Attributes (DA1 `CSI c`) emits a PtyWrite response.
        let ev5 = engine.feed(b"\x1b[c", &palette);
        assert!(ev5.pty_write.starts_with(b"\x1b[?"));
        assert!(ev5.pty_write.ends_with(b"c"));
    }

    #[test]
    fn engine_answers_osc_color_queries_across_themes_dynamic_overrides_and_interleaved_dsr() {
        fn expected_osc_reply(prefix: &str, color: RgbaColor, terminator: &str) -> String {
            format!(
                "\x1b]{prefix};rgb:{0:02x}{0:02x}/{1:02x}{1:02x}/{2:02x}{2:02x}{terminator}",
                color.r(),
                color.g(),
                color.b()
            )
        }

        // Verify OSC 10 (fg), OSC 11 (bg), OSC 12 (cursor), OSC 4;1 (ANSI red), and OSC 4;196
        // (256-color cube red) across Light, Dimmed, and Dark themes with both BEL and ST terminators.
        for theme in Theme::all_presets() {
            let palette = *theme.terminal();
            let mut engine = TerminalEngine::new(TerminalGridSize::new(80, 24));

            let bel_ev = engine.feed(
                b"\x1b]10;?\x07\x1b]11;?\x07\x1b]12;?\x07\x1b]4;1;?\x07\x1b]4;196;?\x07",
                &palette,
            );
            let expected_bel = [
                expected_osc_reply("10", palette.foreground(), "\x07"),
                expected_osc_reply("11", palette.background(), "\x07"),
                expected_osc_reply("12", palette.cursor(), "\x07"),
                expected_osc_reply("4;1", palette.ansi(AnsiColor::Red), "\x07"),
                expected_osc_reply("4;196", palette.resolve_ansi_index(196), "\x07"),
            ]
            .concat();
            assert_eq!(
                String::from_utf8_lossy(&bel_ev.pty_write),
                expected_bel,
                "BEL OSC color replies mismatch for {:?}",
                theme.name()
            );

            let st_ev = engine.feed(b"\x1b]10;?\x1b\\\x1b]11;?\x1b\\", &palette);
            let expected_st = [
                expected_osc_reply("10", palette.foreground(), "\x1b\\"),
                expected_osc_reply("11", palette.background(), "\x1b\\"),
            ]
            .concat();
            assert_eq!(
                String::from_utf8_lossy(&st_ev.pty_write),
                expected_st,
                "ST OSC color replies mismatch for {:?}",
                theme.name()
            );
        }

        // Dynamic override via `OSC 11;rgb:1111/2222/3333` followed by `OSC 11;?` returns updated color.
        let palette = dark_palette();
        let mut engine = TerminalEngine::new(TerminalGridSize::new(80, 24));
        let override_ev = engine.feed(b"\x1b]11;rgb:1111/2222/3333\x07\x1b]11;?\x07", &palette);
        assert_eq!(override_ev.pty_write, b"\x1b]11;rgb:1111/2222/3333\x07");

        // Interleaved DSR (`CSI 6 n`) and `OSC 11;?` preserve exact emission order in both directions.
        let mut ordered = TerminalEngine::new(TerminalGridSize::new(80, 24));
        let dsr_then_osc = ordered.feed(b"\x1b[6n\x1b]11;?\x07", &palette);
        let bg_reply = expected_osc_reply("11", palette.background(), "\x07");
        assert_eq!(
            String::from_utf8_lossy(&dsr_then_osc.pty_write),
            format!("\x1b[1;1R{bg_reply}")
        );

        let osc_then_dsr = ordered.feed(b"\x1b]11;?\x07\x1b[6n", &palette);
        assert_eq!(
            String::from_utf8_lossy(&osc_then_dsr.pty_write),
            format!("{bg_reply}\x1b[1;1R")
        );

        // Single-buffer query -> change -> query (BEL): first reply reports the theme's original
        // background and second reply reports the newly set dynamic color.
        let mut qcq_bel = TerminalEngine::new(TerminalGridSize::new(80, 24));
        let qcq_bel_ev = qcq_bel.feed(
            b"\x1b]11;?\x07\x1b]11;rgb:1111/2222/3333\x07\x1b]11;?\x07",
            &palette,
        );
        assert_eq!(
            String::from_utf8_lossy(&qcq_bel_ev.pty_write),
            format!("{bg_reply}\x1b]11;rgb:1111/2222/3333\x07")
        );

        // Single-buffer query -> change -> query -> reset (OSC 111) -> query (ST): replies report
        // original theme bg, dynamic override, and restored theme bg in exact order.
        let mut qcq_st = TerminalEngine::new(TerminalGridSize::new(80, 24));
        let st_bg_reply = expected_osc_reply("11", palette.background(), "\x1b\\");
        let qcq_st_ev = qcq_st.feed(
            b"\x1b]11;?\x1b\\\x1b]11;rgb:aaaa/bbbb/cccc\x1b\\\x1b]11;?\x1b\\\x1b]111\x1b\\\x1b]11;?\x1b\\",
            &palette,
        );
        assert_eq!(
            String::from_utf8_lossy(&qcq_st_ev.pty_write),
            format!("{st_bg_reply}\x1b]11;rgb:aaaa/bbbb/cccc\x1b\\{st_bg_reply}")
        );

        // Interleaved OSC 0 title + ResetTitle across OSC terminator boundaries merges latest state.
        let mut title_merge = TerminalEngine::new(TerminalGridSize::new(80, 24));
        let set_then_reset = title_merge.feed(b"\x1b[22;0t\x1b]0;first\x07\x1b[23;0t", &palette);
        assert_eq!(set_then_reset.title, None);
        assert!(set_then_reset.reset_title);

        let reset_then_set = title_merge.feed(
            b"\x1b[22;0t\x1b]0;first\x07\x1b[23;0t\x1b]0;second\x07",
            &palette,
        );
        assert_eq!(reset_then_set.title.as_deref(), Some("second"));
        assert!(!reset_then_set.reset_title);
    }

    #[test]
    fn resize_and_out_of_bounds_selection_and_wide_char_selection_bg_work_cleanly() {
        let palette = dark_palette();
        let mut engine = TerminalEngine::new(TerminalGridSize::new(20, 4));
        let _ = engine.feed("你好 world".as_bytes(), &palette);

        // Select just the first wide character (`你`, cols 0..2); both columns must receive
        // selection_background as a coalesced 2-column bg run.
        engine.start_selection(
            0,
            0,
            TerminalSelectionSide::Left,
            TerminalSelectionKind::Simple,
        );
        engine.update_selection(0, 0, TerminalSelectionSide::Right);
        assert_eq!(engine.selection_to_string().as_deref(), Some("你"));
        let snap = engine.extract_render_snapshot(&palette, true);
        assert!(snap.bg_runs.iter().any(|run| {
            run.row == 0
                && run.col_start == 0
                && run.col_len == 2
                && run.color == palette.selection_background()
        }));

        // Out-of-bounds drag coordinates clamp cleanly without panicking.
        engine.update_selection(999, 999, TerminalSelectionSide::Right);
        assert!(engine.has_selection());

        // Resize updates grid dimensions and clears width-invalidated selection cleanly.
        engine.resize(TerminalGridSize::new(30, 8));
        assert_eq!(engine.grid_size(), TerminalGridSize { cols: 30, rows: 8 });
        let resized = engine.extract_render_snapshot(&palette, true);
        assert_eq!(resized.size, TerminalGridSize { cols: 30, rows: 8 });
    }

    #[test]
    fn engine_tracks_mode_flags_from_vt_sequences() {
        let palette = dark_palette();
        let mut engine = TerminalEngine::new(TerminalGridSize::new(80, 24));
        let initial = engine.mode_flags();
        assert!(initial.show_cursor);
        assert!(!initial.app_cursor);
        assert!(!initial.app_keypad);
        assert!(!initial.bracketed_paste);
        assert!(!initial.alt_screen);
        assert_eq!(initial.mouse_mode, TerminalMouseReporting::None);
        assert!(!initial.sgr_mouse);
        assert!(!initial.focus_in_out);

        let _ = engine.feed(
            b"\x1b[?1h\x1b=\x1b[?2004h\x1b[?1049h\x1b[?1002h\x1b[?1006h\x1b[?1004h\x1b[?25l",
            &palette,
        );
        let active = engine.mode_flags();
        assert!(active.app_cursor);
        assert!(active.app_keypad);
        assert!(active.bracketed_paste);
        assert!(active.alt_screen);
        assert_eq!(active.mouse_mode, TerminalMouseReporting::ButtonMotion);
        assert!(active.sgr_mouse);
        assert!(active.focus_in_out);
        assert!(!active.show_cursor);

        // Switching to AnyMotion (?1003h) supersedes ButtonMotion.
        let _ = engine.feed(b"\x1b[?1003h", &palette);
        assert_eq!(
            engine.mode_flags().mouse_mode,
            TerminalMouseReporting::AnyMotion
        );

        // Disabling mouse reporting returns to None.
        let _ = engine.feed(b"\x1b[?1003l", &palette);
        assert_eq!(engine.mode_flags().mouse_mode, TerminalMouseReporting::None);
    }

    #[test]
    fn extract_render_snapshot_coalesces_runs_and_resolves_colors_flags_and_cursor() {
        let palette = dark_palette();
        let mut engine = TerminalEngine::new(TerminalGridSize::new(40, 5));

        // Row 0: "hello world" (default fg), then red bg "AB", then truecolor fg "TC".
        // Row 1: bold+dim, italic+underline+strikethrough, inverse, hidden.
        let _ = engine.feed(
            b"hello world\x1b[41mAB\x1b[0m\x1b[38;2;10;20;30mTC\x1b[0m\r\n\
              \x1b[1;2mBD\x1b[0m\x1b[3;4;9mIUS\x1b[0m\x1b[7mINV\x1b[0m\x1b[8mSEC\x1b[0m",
            &palette,
        );

        let snap = engine.extract_render_snapshot(&palette, true);
        assert_eq!(snap.size, TerminalGridSize { cols: 40, rows: 5 });
        assert_eq!(snap.background, palette.background());

        // Cursor sits at row 1, col 11 (after BD[2]+IUS[3]+INV[3]+SEC[3]).
        let cursor = snap.cursor;
        assert_eq!(
            cursor,
            Some(TerminalCursorRender {
                row: 1,
                col: 11,
                shape: TerminalCursorShape::Block,
                color: palette.cursor(),
                text_color: palette.cursor_text(),
                wide: false,
            })
        );

        // Background runs: row 0 cols 11..13 (red bg) and row 1 cols 5..8 (inverse bg = fg).
        assert_eq!(snap.bg_runs, vec![
            TerminalBgRun {
                row: 0,
                col_start: 11,
                col_len: 2,
                color: palette.ansi(AnsiColor::Red),
            },
            TerminalBgRun {
                row: 1,
                col_start: 5,
                col_len: 3,
                color: palette.foreground(),
            },
        ]);

        // Row 0 text runs: "hello worldAB" coalesced (same fg + style!) followed by "TC" (truecolor).
        assert_eq!(snap.text_rows.len(), 2);
        assert_eq!(snap.text_rows[0].row, 0);
        assert_eq!(snap.text_rows[0].runs.len(), 2);
        assert_eq!(snap.text_rows[0].runs[0], TerminalTextRun {
            col_start: 0,
            col_len: 13,
            text: "hello worldAB".to_owned(),
            fg: palette.foreground(),
            bold: false,
            italic: false,
            underline: false,
            strikethrough: false,
        });
        assert_eq!(snap.text_rows[0].runs[1], TerminalTextRun {
            col_start: 13,
            col_len: 2,
            text: "TC".to_owned(),
            fg: TerminalPalette::resolve_truecolor(10, 20, 30),
            bold: false,
            italic: false,
            underline: false,
            strikethrough: false,
        });

        // Row 1 text runs: BD (bold + dimmed fg), IUS (italic + underline + strike), INV (bg as fg).
        // "SEC" has Flags::HIDDEN so it emits NO visible text run!
        assert_eq!(snap.text_rows[1].row, 1);
        assert_eq!(snap.text_rows[1].runs, vec![
            TerminalTextRun {
                col_start: 0,
                col_len: 2,
                text: "BD".to_owned(),
                fg: TerminalPalette::resolve_dim_color(palette.foreground()),
                bold: true,
                italic: false,
                underline: false,
                strikethrough: false,
            },
            TerminalTextRun {
                col_start: 2,
                col_len: 3,
                text: "IUS".to_owned(),
                fg: palette.foreground(),
                bold: false,
                italic: true,
                underline: true,
                strikethrough: true,
            },
            TerminalTextRun {
                col_start: 5,
                col_len: 3,
                text: "INV".to_owned(),
                fg: palette.background(),
                bold: false,
                italic: false,
                underline: false,
                strikethrough: false,
            },
        ]);
    }

    #[test]
    fn extract_render_snapshot_handles_cjk_wide_chars_and_combining_marks() {
        let palette = dark_palette();
        let mut engine = TerminalEngine::new(TerminalGridSize::new(20, 4));
        // "A你好B" + combining acute accent on 'e' ("e\u{0301}").
        let _ = engine.feed("A你好Be\u{0301}\r\n".as_bytes(), &palette);
        let snap = engine.extract_render_snapshot(&palette, true);

        assert_eq!(snap.text_rows.len(), 1);
        let runs = &snap.text_rows[0].runs;
        assert_eq!(runs.len(), 4);
        assert_eq!(
            (runs[0].col_start, runs[0].col_len, runs[0].text.as_str()),
            (0, 1, "A")
        );
        assert_eq!(
            (runs[1].col_start, runs[1].col_len, runs[1].text.as_str()),
            (1, 2, "你")
        );
        assert_eq!(
            (runs[2].col_start, runs[2].col_len, runs[2].text.as_str()),
            (3, 2, "好")
        );
        assert_eq!(
            (runs[3].col_start, runs[3].col_len, runs[3].text.as_str()),
            (5, 2, "Be\u{0301}")
        );
    }

    #[test]
    fn scrollback_hides_cursor_and_selection_extracts_simple_semantic_and_lines() {
        let palette = dark_palette();
        let mut engine = TerminalEngine::new(TerminalGridSize::new(30, 3));
        for i in 0..8 {
            let line = format!("line-{i:02} alpha_beta gamma\r\n");
            let _ = engine.feed(line.as_bytes(), &palette);
        }

        assert!(engine.history_size() >= 5);
        assert_eq!(engine.display_offset(), 0);
        assert!(
            engine
                .extract_render_snapshot(&palette, true)
                .cursor
                .is_some()
        );

        // Scroll up into history -> cursor must be hidden (None).
        engine.scroll_display(3);
        assert_eq!(engine.display_offset(), 3);
        assert!(
            engine
                .extract_render_snapshot(&palette, true)
                .cursor
                .is_none()
        );

        // Semantic selection on "alpha_beta" (row 0, col 10).
        engine.start_selection(
            0,
            10,
            TerminalSelectionSide::Left,
            TerminalSelectionKind::Semantic,
        );
        assert!(engine.has_selection());
        assert_eq!(engine.selection_to_string().as_deref(), Some("alpha_beta"));

        // Selected cells receive selection_background & selection_foreground in snapshot.
        let snap = engine.extract_render_snapshot(&palette, true);
        assert!(
            snap.bg_runs
                .iter()
                .any(|run| run.row == 0 && run.color == palette.selection_background())
        );

        // Lines selection selects the full row.
        engine.start_selection(
            0,
            2,
            TerminalSelectionSide::Left,
            TerminalSelectionKind::Lines,
        );
        assert!(
            engine
                .selection_to_string()
                .is_some_and(|s| s.contains("alpha_beta gamma"))
        );

        // Simple selection across explicit columns.
        engine.start_selection(
            0,
            0,
            TerminalSelectionSide::Left,
            TerminalSelectionKind::Simple,
        );
        engine.update_selection(0, 6, TerminalSelectionSide::Right);
        assert!(engine.has_selection());
        assert_eq!(
            engine
                .selection_to_string()
                .as_deref()
                .map(|s| s.starts_with("line-")),
            Some(true)
        );

        engine.clear_selection();
        assert!(!engine.has_selection());
        assert_eq!(engine.selection_to_string(), None);

        engine.scroll_to_bottom();
        assert_eq!(engine.display_offset(), 0);
        assert!(
            engine
                .extract_render_snapshot(&palette, true)
                .cursor
                .is_some()
        );
    }

    #[test]
    fn cursor_is_hidden_when_show_cursor_disabled_and_block_cursor_uses_cursor_text_color() {
        let palette = *Theme::for_name(ThemeName::Dimmed).terminal();
        let mut engine = TerminalEngine::new(TerminalGridSize::new(20, 3));
        // Write "abc" then move cursor left onto 'b' (row 0, col 1).
        let _ = engine.feed(b"abc\x1b[2D", &palette);
        let snap = engine.extract_render_snapshot(&palette, true);
        assert_eq!(
            snap.cursor.map(|c| (c.row, c.col, c.shape)),
            Some((0, 1, TerminalCursorShape::Block))
        );
        // 'b' under the focused block cursor must render with `palette.cursor_text()`.
        assert!(snap.text_rows[0].runs.iter().any(|run| {
            run.col_start == 1 && run.text == "b" && run.fg == palette.cursor_text()
        }));

        // When unfocused, the Block cursor becomes HollowBlock and preserves normal character fg.
        let unfocused = engine.extract_render_snapshot(&palette, false);
        assert_eq!(
            unfocused.cursor.map(|c| (c.row, c.col, c.shape)),
            Some((0, 1, TerminalCursorShape::HollowBlock))
        );
        assert_eq!(unfocused.text_rows[0].runs.len(), 1);
        assert_eq!(unfocused.text_rows[0].runs[0].text, "abc");
        assert_eq!(unfocused.text_rows[0].runs[0].fg, palette.foreground());

        // Hide cursor via DECTCEM (?25l).
        let _ = engine.feed(b"\x1b[?25l", &palette);
        let hidden = engine.extract_render_snapshot(&palette, true);
        assert!(hidden.cursor.is_none());
    }

    #[test]
    fn narrow_1_col_grid_clamps_to_min_columns_and_handles_cjk_without_panicking() {
        let palette = dark_palette();
        let mut engine = TerminalEngine::new(TerminalGridSize::new(1, 1));
        assert_eq!(engine.grid_size(), TerminalGridSize { cols: 2, rows: 1 });
        let _ = engine.feed("你好世界".as_bytes(), &palette);
        let snap = engine.extract_render_snapshot(&palette, true);
        assert_eq!(snap.size, TerminalGridSize { cols: 2, rows: 1 });
    }

    #[test]
    fn final_mouse_up_selection_update_preserves_empty_single_click_and_captures_full_drag_extent()
    {
        let palette = dark_palette();
        let mut engine = TerminalEngine::new(TerminalGridSize::new(20, 4));
        let _ = engine.feed(b"hello world", &palette);

        // Plain single-click release at the same anchor cell/side must remain empty (no spurious copy).
        engine.start_selection(
            0,
            2,
            TerminalSelectionSide::Left,
            TerminalSelectionKind::Simple,
        );
        engine.update_selection(0, 2, TerminalSelectionSide::Left);
        assert!(!engine.has_selection());
        assert_eq!(engine.selection_to_string(), None);

        // Releasing at the final drag coordinate (past the last move event) captures full "hello".
        engine.start_selection(
            0,
            0,
            TerminalSelectionSide::Left,
            TerminalSelectionKind::Simple,
        );
        engine.update_selection(0, 4, TerminalSelectionSide::Right);
        assert!(engine.has_selection());
        assert_eq!(engine.selection_to_string().as_deref(), Some("hello"));
    }

    proptest! {
        #[test]
        fn prop_calculate_terminal_grid_always_within_valid_bounds(
            vw in prop::num::f32::ANY,
            vh in prop::num::f32::ANY,
            cw in prop::num::f32::ANY,
            ch in prop::num::f32::ANY,
            px in prop::num::f32::ANY,
            py in prop::num::f32::ANY,
        ) {
            let grid = calculate_terminal_grid(vw, vh, cw, ch, px, py);
            prop_assert!(grid.cols >= MIN_TERMINAL_COLS);
            prop_assert!(grid.rows >= MIN_TERMINAL_ROWS);
        }

        #[test]
        fn prop_calculate_terminal_grid_monotonic_in_viewport_size(
            vw1 in 0.0f32..5000.0,
            delta_w in 0.0f32..5000.0,
            vh1 in 0.0f32..5000.0,
            delta_h in 0.0f32..5000.0,
            cw in 1.0f32..64.0,
            ch in 1.0f32..64.0,
            px in 0.0f32..100.0,
            py in 0.0f32..100.0,
        ) {
            let g1 = calculate_terminal_grid(vw1, vh1, cw, ch, px, py);
            let g2 = calculate_terminal_grid(vw1 + delta_w, vh1 + delta_h, cw, ch, px, py);
            prop_assert!(g2.cols >= g1.cols);
            prop_assert!(g2.rows >= g1.rows);
        }

        #[test]
        fn prop_engine_feed_and_snapshot_invariants_hold_for_arbitrary_bytes(
            cols in 1u16..40,
            rows in 1u16..15,
            bytes in prop::collection::vec(any::<u8>(), 0..512),
        ) {
            let palette = dark_palette();
            let mut engine = TerminalEngine::new(TerminalGridSize::new(cols, rows));
            let _ = engine.feed(&bytes, &palette);
            let snap = engine.extract_render_snapshot(&palette, true);

            let max_cols = usize::from(snap.size.cols);
            let max_rows = usize::from(snap.size.rows);

            for bg in &snap.bg_runs {
                prop_assert!(bg.row < max_rows);
                prop_assert!(bg.col_len >= 1);
                prop_assert!(bg.col_start + bg.col_len <= max_cols);
                prop_assert_ne!(bg.color, snap.background);
            }

            let mut prev_row: Option<usize> = None;
            for text_row in &snap.text_rows {
                prop_assert!(text_row.row < max_rows);
                prop_assert!(!text_row.runs.is_empty());
                if let Some(prev) = prev_row {
                    prop_assert!(text_row.row > prev);
                }
                prev_row = Some(text_row.row);

                let mut prev_end = 0usize;
                for run in &text_row.runs {
                    prop_assert!(run.col_len >= 1);
                    prop_assert!(run.col_start >= prev_end);
                    prop_assert!(run.col_start + run.col_len <= max_cols);
                    prop_assert!(!run.text.is_empty());
                    prev_end = run.col_start + run.col_len;
                }
            }

            if let Some(cursor) = snap.cursor {
                prop_assert!(cursor.row < max_rows);
                prop_assert!(cursor.col < max_cols);
            }
        }
    }
}
