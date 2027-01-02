//! Terminal emulation engine, keyboard/mouse/paste encoders, attachment and session-store state
//! machines, and custom GPUI GPU cell renderer [`TerminalCanvasElement`] for `atc`.
//!
//! `attachment`, `engine`, `input`, and `store` operate exclusively on plain values and
//! [`crate::components::theme::TerminalPalette`] without importing `gpui`, performing
//! socket/filesystem I/O, or spawning tasks. `view` paints [`TerminalRenderSnapshot`] via direct
//! GPUI quads and batched `shape_line` runs with zero per-cell `div` nodes.

pub mod attachment;
pub mod engine;
pub mod input;
pub mod store;
pub mod view;

pub use {
    attachment::{
        AttachAttemptId, TerminalAttachmentPhase, TerminalTabAttachment, TerminalWindowSize,
    },
    engine::{
        DEFAULT_SCROLLBACK_HISTORY, MIN_TERMINAL_COLS, MIN_TERMINAL_ROWS, TerminalBgRun,
        TerminalCursorRender, TerminalCursorShape, TerminalEngine, TerminalEngineEvents,
        TerminalGridSize, TerminalModeSnapshot, TerminalMouseReporting, TerminalRenderSnapshot,
        TerminalSelectionKind, TerminalSelectionSide, TerminalTextRow, TerminalTextRun,
        calculate_terminal_grid,
    },
    input::{
        TerminalKeyAction, TerminalKeyInput, TerminalMouseButton, TerminalMouseEvent,
        TerminalMouseEventKind, TerminalMouseModifiers, TerminalPlatform, encode_bracketed_paste,
        encode_key_input, encode_mouse_event,
    },
    store::{
        MAX_EARLY_BYTES_PER_GENERATION, MAX_EARLY_CHUNKS_PER_GENERATION,
        MAX_SCROLL_LINES_PER_EVENT, MAX_TERMINAL_INPUT_QUEUE_BYTES, OutputIngestOutcome,
        TERMINAL_INPUT_COALESCE_CAP_BYTES, TerminalFeedSummary, TerminalInputEnqueueError,
        TerminalInputQueue, TerminalScrollAccumulator, TerminalSessionStore, TerminalTabSession,
        calculate_terminal_pixel_size, input_queue_retry_delay, scroll_delta_to_lines,
        viewport_point_to_cell,
    },
    view::{TerminalCanvasElement, TerminalCanvasPrepaint, TerminalViewportMetrics},
};

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            bridge::TerminalAttachmentGeneration, components::theme::Theme, config::ThemeName,
        },
    };

    #[test]
    fn end_to_end_attachment_engine_and_input_pipeline() {
        let palette = *Theme::for_name(ThemeName::Dimmed).terminal();
        let size = calculate_terminal_grid(800.0, 480.0, 8.0, 16.0, 8.0, 8.0);
        assert_eq!(size, TerminalGridSize { cols: 98, rows: 29 });

        let mut attachment = TerminalTabAttachment::new_detached();
        let attempt = attachment.on_viewed();
        assert!(attempt.is_some());
        let gen1 = TerminalAttachmentGeneration::new_for_test(1);
        if let Some(attempt) = attempt {
            assert!(attachment.on_attached(attempt, gen1));
        }
        let window_size = TerminalWindowSize::new(size, 784, 464);
        assert!(attachment.needs_resize(window_size));
        attachment.record_resize_sent(window_size);
        assert!(!attachment.needs_resize(window_size));

        let mut engine = TerminalEngine::new(size);
        // Output with matching generation is accepted; stale generation is dropped.
        assert!(attachment.accepts_output(gen1));
        assert!(!attachment.accepts_output(TerminalAttachmentGeneration::new_for_test(99)));

        // Enable APP_CURSOR + bracketed paste + SGR mouse + title.
        let events = engine.feed(
            b"\x1b]2;htop\x07\x1b[?1h\x1b[?2004h\x1b[?1000h\x1b[?1006hready",
            &palette,
        );
        assert_eq!(events.title.as_deref(), Some("htop"));

        let modes = engine.mode_flags();
        let up = encode_key_input(
            &TerminalKeyInput {
                key: "up".to_owned(),
                key_char: None,
                control: false,
                alt: false,
                shift: false,
                platform: false,
            },
            TerminalPlatform::Linux,
            modes,
        );
        assert_eq!(up, TerminalKeyAction::SendPty(b"\x1bOA".to_vec()));

        let pasted = encode_bracketed_paste("echo hi\n", modes.bracketed_paste);
        assert_eq!(pasted, b"\x1b[200~echo hi\r\x1b[201~");

        let click = encode_mouse_event(
            TerminalMouseEvent {
                col: 3,
                row: 1,
                kind: TerminalMouseEventKind::Press(TerminalMouseButton::Left),
                modifiers: TerminalMouseModifiers::default(),
            },
            modes,
        );
        assert_eq!(click, Some(b"\x1b[<0;4;2M".to_vec()));

        let snap = engine.extract_render_snapshot(&palette, true);
        assert_eq!(snap.text_rows.len(), 1);
        assert_eq!(snap.text_rows[0].runs[0].text, "ready");
    }
}
