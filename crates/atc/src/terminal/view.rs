//! Custom GPUI GPU cell renderer [`Element`] for live terminal panes.
//!
//! Renders an entire [`TerminalRenderSnapshot`] inside a single GPUI element with zero per-cell
//! `div` nodes:
//! - Background fill and coalesced [`crate::terminal::TerminalBgRun`] rectangles are painted via
//!   direct GPU quads (`window.paint_quad(fill(...))`).
//! - The terminal cursor (`Block`, `HollowBlock`, `Underline`, `Beam`) is painted directly from
//!   sealed [`LayoutMetric`] / [`Stroke`] tokens.
//! - Each [`crate::terminal::TerminalTextRun`] is shaped once per frame via
//!   `window.text_system().shape_line(...)` and painted at its exact grid column coordinate.
//! - Viewport grid/pixel metrics are published into a `Cell<Option<TerminalViewportMetrics>>`
//!   during `prepaint`, and resize notifications are dispatched asynchronously via
//!   `window.defer(...)` so entity state is never re-borrowed synchronously mid-prepaint.

use {
    crate::{
        components::{LayoutMetric, Space, Stroke, TypeScale},
        terminal::{
            engine::{
                TerminalCursorShape, TerminalGridSize, TerminalRenderSnapshot,
                calculate_terminal_grid,
            },
            store::calculate_terminal_pixel_size,
        },
    },
    gpui::{
        App, BorderStyle, Bounds, ContentMask, CursorStyle, Element, ElementId, Font, FontFeatures,
        FontStyle, FontWeight, GlobalElementId, Hitbox, HitboxBehavior, InspectorElementId,
        LayoutId, Length, Pixels, ShapedLine, SharedString, StrikethroughStyle, Style, TextAlign,
        TextRun, UnderlineStyle, Window, fill, outline, point, relative, size,
    },
    std::{cell::Cell, rc::Rc},
};

/// Measured viewport geometry, cell dimensions, and grid size published by
/// [`TerminalCanvasElement::prepaint`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TerminalViewportMetrics {
    pub bounds: Bounds<Pixels>,
    pub cell_w: Pixels,
    pub cell_h: Pixels,
    pub pad: Pixels,
    pub grid_size: TerminalGridSize,
    pub pixel_w: u16,
    pub pixel_h: u16,
}

type ResizeHandler = Box<dyn FnOnce(TerminalViewportMetrics, &mut Window, &mut App) + 'static>;

/// Custom GPUI [`Element`] rendering a [`TerminalRenderSnapshot`] via direct GPU quads and
/// batched monospace [`ShapedLine`] runs with zero per-cell `div` nodes.
pub struct TerminalCanvasElement {
    snapshot: TerminalRenderSnapshot,
    mono_font_family: SharedString,
    focused: bool,
    mouse_reporting_active: bool,
    metrics_sink: Rc<Cell<Option<TerminalViewportMetrics>>>,
    on_resize: Option<ResizeHandler>,
}

impl TerminalCanvasElement {
    /// Creates a new [`TerminalCanvasElement`] for one frame's [`TerminalRenderSnapshot`].
    pub fn new(
        snapshot: TerminalRenderSnapshot,
        mono_font_family: SharedString,
        focused: bool,
        mouse_reporting_active: bool,
        metrics_sink: Rc<Cell<Option<TerminalViewportMetrics>>>,
    ) -> Self {
        Self {
            snapshot,
            mono_font_family,
            focused,
            mouse_reporting_active,
            metrics_sink,
            on_resize: None,
        }
    }

    /// Registers a deferred resize callback invoked via `window.defer(...)` whenever the measured
    /// terminal grid or usable pixel dimensions differ from the previous frame or snapshot size.
    pub fn on_resize(
        mut self,
        handler: impl FnOnce(TerminalViewportMetrics, &mut Window, &mut App) + 'static,
    ) -> Self {
        self.on_resize = Some(Box::new(handler));
        self
    }
}

struct ShapedTerminalRun {
    row: usize,
    col_start: usize,
    line: ShapedLine,
}

/// Prepaint state carried from [`TerminalCanvasElement::prepaint`] into [`Element::paint`].
pub struct TerminalCanvasPrepaint {
    hitbox: Hitbox,
    cell_w: Pixels,
    cell_h: Pixels,
    pad: Pixels,
    shaped_runs: Vec<ShapedTerminalRun>,
}

impl Element for TerminalCanvasElement {
    type PrepaintState = TerminalCanvasPrepaint;
    type RequestLayoutState = ();

    fn id(&self) -> Option<ElementId> {
        None
    }

    fn source_location(&self) -> Option<&'static core::panic::Location<'static>> {
        None
    }

    fn request_layout(
        &mut self,
        _id: Option<&GlobalElementId>,
        _inspector_id: Option<&InspectorElementId>,
        window: &mut Window,
        cx: &mut App,
    ) -> (LayoutId, Self::RequestLayoutState) {
        let mut style = Style::default();
        style.size.width = Length::Definite(relative(1.0));
        style.size.height = Length::Definite(relative(1.0));
        style.min_size.width = Space::Zero.px().into();
        style.min_size.height = Space::Zero.px().into();
        (window.request_layout(style, [], cx), ())
    }

    fn prepaint(
        &mut self,
        _id: Option<&GlobalElementId>,
        _inspector_id: Option<&InspectorElementId>,
        bounds: Bounds<Pixels>,
        _request_layout: &mut Self::RequestLayoutState,
        window: &mut Window,
        cx: &mut App,
    ) -> Self::PrepaintState {
        let font_size = TypeScale::Md.font_size();
        let cell_h = TypeScale::Md.line_height();
        let pad = Space::Space2.px();

        let base_font = Font {
            family: self.mono_font_family.clone(),
            features: FontFeatures::default(),
            fallbacks: None,
            weight: FontWeight::NORMAL,
            style: FontStyle::Normal,
        };
        let font_id = window.text_system().resolve_font(&base_font);
        let cell_w = window
            .text_system()
            .advance(font_id, font_size, 'm')
            .ok()
            .map(|adv| adv.width)
            .filter(|w| f32::from(*w).is_finite() && *w > Space::Zero.px())
            .unwrap_or_else(|| font_size * 0.6);

        let grid_size = calculate_terminal_grid(
            f32::from(bounds.size.width),
            f32::from(bounds.size.height),
            f32::from(cell_w),
            f32::from(cell_h),
            f32::from(pad),
            f32::from(pad),
        );
        let (pixel_w, pixel_h) = calculate_terminal_pixel_size(
            f32::from(bounds.size.width),
            f32::from(bounds.size.height),
            f32::from(pad),
            f32::from(pad),
        );

        let metrics = TerminalViewportMetrics {
            bounds,
            cell_w,
            cell_h,
            pad,
            grid_size,
            pixel_w,
            pixel_h,
        };
        let prev_metrics = self.metrics_sink.replace(Some(metrics));
        let metrics_changed = prev_metrics.is_none_or(|prev| {
            prev.grid_size != metrics.grid_size
                || prev.pixel_w != metrics.pixel_w
                || prev.pixel_h != metrics.pixel_h
        });
        let snapshot_mismatch = metrics.grid_size != self.snapshot.size;

        if (metrics_changed || snapshot_mismatch)
            && let Some(on_resize) = self.on_resize.take()
        {
            window.defer(cx, move |window, cx| {
                on_resize(metrics, window, cx);
            });
        }

        let mut shaped_runs = Vec::with_capacity(
            self.snapshot
                .text_rows
                .iter()
                .map(|row| row.runs.len())
                .sum(),
        );
        for row in &self.snapshot.text_rows {
            for run in &row.runs {
                if run.text.is_empty() {
                    continue;
                }
                // GPUI's `shape_line` asserts the input string contains no `\n`.
                let sanitized = if run.text.contains('\n') {
                    run.text.replace('\n', " ")
                } else {
                    run.text.clone()
                };
                let color = run.fg.to_hsla();
                let font = Font {
                    family: self.mono_font_family.clone(),
                    features: FontFeatures::default(),
                    fallbacks: None,
                    weight: if run.bold {
                        FontWeight::BOLD
                    } else {
                        FontWeight::NORMAL
                    },
                    style: if run.italic {
                        FontStyle::Italic
                    } else {
                        FontStyle::Normal
                    },
                };
                let text_run = TextRun {
                    len: sanitized.len(),
                    font,
                    color,
                    background_color: None,
                    underline: run.underline.then(|| UnderlineStyle {
                        thickness: Stroke::Thin.px(),
                        color: Some(color),
                        wavy: false,
                    }),
                    strikethrough: run.strikethrough.then(|| StrikethroughStyle {
                        thickness: Stroke::Thin.px(),
                        color: Some(color),
                    }),
                };
                let line = window.text_system().shape_line(
                    SharedString::from(sanitized),
                    font_size,
                    &[text_run],
                    None,
                );
                shaped_runs.push(ShapedTerminalRun {
                    row: row.row,
                    col_start: run.col_start,
                    line,
                });
            }
        }

        let hitbox = window.insert_hitbox(bounds, HitboxBehavior::Normal);

        TerminalCanvasPrepaint {
            hitbox,
            cell_w,
            cell_h,
            pad,
            shaped_runs,
        }
    }

    fn paint(
        &mut self,
        _id: Option<&GlobalElementId>,
        _inspector_id: Option<&InspectorElementId>,
        bounds: Bounds<Pixels>,
        _request_layout: &mut Self::RequestLayoutState,
        prepaint: &mut Self::PrepaintState,
        window: &mut Window,
        cx: &mut App,
    ) {
        let cursor_style = if self.mouse_reporting_active {
            CursorStyle::Arrow
        } else {
            CursorStyle::IBeam
        };
        window.set_cursor_style(cursor_style, &prepaint.hitbox);

        window.with_content_mask(Some(ContentMask { bounds }), |window| {
            // 1. Canvas background quad.
            window.paint_quad(fill(bounds, self.snapshot.background.to_hsla()));

            let origin_x = bounds.origin.x + prepaint.pad;
            let origin_y = bounds.origin.y + prepaint.pad;
            let cell_w = prepaint.cell_w;
            let cell_h = prepaint.cell_h;

            // 2. Coalesced non-default background / selection runs.
            for run in &self.snapshot.bg_runs {
                let run_bounds = Bounds::new(
                    point(
                        origin_x + cell_w * (run.col_start as f32),
                        origin_y + cell_h * (run.row as f32),
                    ),
                    size(cell_w * (run.col_len as f32), cell_h),
                );
                window.paint_quad(fill(run_bounds, run.color.to_hsla()));
            }

            // 3. Cursor quad (painted underneath glyphs so block cursor text stays legible).
            if let Some(cursor) = self.snapshot.cursor {
                let cursor_x = origin_x + cell_w * (cursor.col as f32);
                let cursor_y = origin_y + cell_h * (cursor.row as f32);
                let cursor_w = cell_w
                    * if cursor.wide {
                        2.0
                    } else {
                        1.0
                    };
                let cursor_color = cursor.color.to_hsla();
                let effective_shape = match cursor.shape {
                    TerminalCursorShape::Block if !self.focused => TerminalCursorShape::HollowBlock,
                    other => other,
                };

                match effective_shape {
                    TerminalCursorShape::Block => {
                        let cursor_bounds =
                            Bounds::new(point(cursor_x, cursor_y), size(cursor_w, cell_h));
                        window.paint_quad(fill(cursor_bounds, cursor_color));
                    },
                    TerminalCursorShape::HollowBlock => {
                        let cursor_bounds =
                            Bounds::new(point(cursor_x, cursor_y), size(cursor_w, cell_h));
                        window.paint_quad(outline(cursor_bounds, cursor_color, BorderStyle::Solid));
                    },
                    TerminalCursorShape::Underline => {
                        let bar_h = LayoutMetric::CaretW.px();
                        let cursor_bounds = Bounds::new(
                            point(cursor_x, cursor_y + cell_h - bar_h),
                            size(cursor_w, bar_h),
                        );
                        window.paint_quad(fill(cursor_bounds, cursor_color));
                    },
                    TerminalCursorShape::Beam => {
                        let bar_w = LayoutMetric::CaretW.px();
                        let cursor_bounds =
                            Bounds::new(point(cursor_x, cursor_y), size(bar_w, cell_h));
                        window.paint_quad(fill(cursor_bounds, cursor_color));
                    },
                }
            }

            // 4. Batched shaped monospace runs.
            for shaped in &prepaint.shaped_runs {
                let run_origin = point(
                    origin_x + cell_w * (shaped.col_start as f32),
                    origin_y + cell_h * (shaped.row as f32),
                );
                if let Err(err) =
                    shaped
                        .line
                        .paint(run_origin, cell_h, TextAlign::Left, None, window, cx)
                {
                    tracing::warn!("failed to paint terminal text run: {err}");
                }
            }
        });
    }
}
