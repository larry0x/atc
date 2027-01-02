//! Pure CommonMark + GFM (GitHub Flavored Markdown) parser shared by Agent user prompts and
//! assistant responses.
//!
//! Built directly on `pulldown-cmark` with zero optional features (`default-features = false`).
//! Produces a normalized block/inline AST with:
//! - coalesced adjacent [`MarkdownSpan`] runs sharing identical [`MarkdownInlineStyle`],
//! - zero empty-text [`MarkdownSpan`] entries,
//! - normalized `\n` line endings (never emitting `\r`), and
//! - exact fenced/indented [`MarkdownBlock::CodeBlock`] line vectors omitting a single trailing
//!   newline artifact so rendered line numbers match source lines 1-to-1.

use {
    atc_protocol::PromptBlock,
    pulldown_cmark::{Alignment, CodeBlockKind, Event, HeadingLevel, Options, Parser, Tag, TagEnd},
    std::{borrow::Cow, mem},
};

/// Parsed CommonMark + GFM Markdown document consisting of ordered top-level [`MarkdownBlock`]s.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MarkdownDocument {
    pub blocks: Vec<MarkdownBlock>,
}

/// Column alignment declared on a GFM Markdown table.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum MarkdownAlignment {
    None,
    Left,
    Center,
    Right,
}

/// Inline text formatting attributes carried by one [`MarkdownSpan`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct MarkdownInlineStyle {
    pub bold: bool,
    pub italic: bool,
    pub strikethrough: bool,
    pub code: bool,
    pub link_url: Option<String>,
}

/// One styled run of non-empty inline text inside a paragraph, heading, or table cell.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MarkdownSpan {
    pub text: String,
    pub style: MarkdownInlineStyle,
}

/// One item inside an ordered, unordered, or GFM task [`MarkdownBlock::List`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MarkdownListItem {
    pub checked: Option<bool>,
    pub blocks: Vec<MarkdownBlock>,
}

/// Top-level or nested Markdown block node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MarkdownBlock {
    Paragraph(Vec<MarkdownSpan>),
    Heading {
        level: u8,
        spans: Vec<MarkdownSpan>,
    },
    BlockQuote(Vec<MarkdownBlock>),
    List {
        ordered_start: Option<u64>,
        items: Vec<MarkdownListItem>,
    },
    CodeBlock {
        language: Option<String>,
        lines: Vec<String>,
    },
    Table {
        alignments: Vec<MarkdownAlignment>,
        header: Vec<Vec<MarkdownSpan>>,
        rows: Vec<Vec<Vec<MarkdownSpan>>>,
    },
    ThematicBreak,
}

/// Converts structured user [`PromptBlock`] slices into a single Markdown string suitable for
/// [`parse_markdown`].
///
/// Preserves single-block prompt text verbatim without adding trailing whitespace or newlines;
/// joins multiple blocks with a blank line (`"\n\n"`).
pub fn prompt_blocks_to_markdown(blocks: &[PromptBlock]) -> String {
    let mut out = String::new();
    for (idx, block) in blocks.iter().enumerate() {
        if idx > 0 {
            out.push_str("\n\n");
        }
        let PromptBlock::Text { text } = block;
        out.push_str(text);
    }
    out
}

/// Parses `input` as CommonMark + GFM (`TABLES | STRIKETHROUGH | TASKLISTS`) into a normalized
/// [`MarkdownDocument`].
pub fn parse_markdown(input: &str) -> MarkdownDocument {
    let options =
        Options::ENABLE_TABLES | Options::ENABLE_STRIKETHROUGH | Options::ENABLE_TASKLISTS;
    let parser = Parser::new_ext(input, options);
    let mut builder = DocBuilder::new();
    for event in parser {
        builder.handle_event(event);
    }
    builder.finish()
}

/// Extracts readable plain text from a parsed [`MarkdownDocument`] (for clipboard copy, search,
/// and accessibility).
pub fn markdown_document_plain_text(doc: &MarkdownDocument) -> String {
    blocks_plain_text(&doc.blocks, "\n\n")
}

fn blocks_plain_text(blocks: &[MarkdownBlock], separator: &str) -> String {
    let mut out = String::new();
    for block in blocks {
        let piece = block_plain_text(block);
        if piece.is_empty() {
            continue;
        }
        if !out.is_empty() {
            out.push_str(separator);
        }
        out.push_str(&piece);
    }
    out
}

fn block_plain_text(block: &MarkdownBlock) -> String {
    match block {
        MarkdownBlock::Paragraph(spans) | MarkdownBlock::Heading { spans, .. } => {
            spans_plain_text(spans)
        },
        MarkdownBlock::BlockQuote(inner) => blocks_plain_text(inner, "\n\n"),
        MarkdownBlock::List { items, .. } => {
            let mut out = String::new();
            for item in items {
                let item_text = blocks_plain_text(&item.blocks, "\n");
                if item_text.is_empty() {
                    continue;
                }
                if !out.is_empty() {
                    out.push('\n');
                }
                out.push_str(&item_text);
            }
            out
        },
        MarkdownBlock::CodeBlock { lines, .. } => lines.join("\n"),
        MarkdownBlock::Table { header, rows, .. } => {
            let mut out = String::new();
            if !header.is_empty() {
                push_table_row_plain_text(&mut out, header);
            }
            for row in rows {
                if !out.is_empty() {
                    out.push('\n');
                }
                push_table_row_plain_text(&mut out, row);
            }
            out
        },
        MarkdownBlock::ThematicBreak => "---".to_owned(),
    }
}

fn push_table_row_plain_text(out: &mut String, cells: &[Vec<MarkdownSpan>]) {
    for (idx, cell) in cells.iter().enumerate() {
        if idx > 0 {
            out.push('\t');
        }
        for span in cell {
            out.push_str(&span.text);
        }
    }
}

fn spans_plain_text(spans: &[MarkdownSpan]) -> String {
    let mut out = String::new();
    for span in spans {
        out.push_str(&span.text);
    }
    out
}

enum Container {
    Document {
        blocks: Vec<MarkdownBlock>,
    },
    Paragraph {
        spans: Vec<MarkdownSpan>,
    },
    Heading {
        level: u8,
        spans: Vec<MarkdownSpan>,
    },
    BlockQuote {
        blocks: Vec<MarkdownBlock>,
    },
    List {
        ordered_start: Option<u64>,
        items: Vec<MarkdownListItem>,
    },
    ListItem {
        checked: Option<bool>,
        blocks: Vec<MarkdownBlock>,
        pending_spans: Vec<MarkdownSpan>,
    },
    CodeBlock {
        language: Option<String>,
        raw: String,
    },
    HtmlBlock {
        raw: String,
    },
    Table {
        alignments: Vec<MarkdownAlignment>,
        header: Vec<Vec<MarkdownSpan>>,
        rows: Vec<Vec<Vec<MarkdownSpan>>>,
        current_row: Vec<Vec<MarkdownSpan>>,
    },
    TableCell {
        spans: Vec<MarkdownSpan>,
    },
}

struct ImageState {
    title: String,
    saw_text: bool,
}

struct DocBuilder {
    stack: Vec<Container>,
    bold_depth: usize,
    italic_depth: usize,
    strikethrough_depth: usize,
    link_urls: Vec<Option<String>>,
    images: Vec<ImageState>,
}

impl DocBuilder {
    fn new() -> Self {
        Self {
            stack: vec![Container::Document { blocks: Vec::new() }],
            bold_depth: 0,
            italic_depth: 0,
            strikethrough_depth: 0,
            link_urls: Vec::new(),
            images: Vec::new(),
        }
    }

    fn current_inline_style(&self, code: bool) -> MarkdownInlineStyle {
        MarkdownInlineStyle {
            bold: self.bold_depth > 0,
            italic: self.italic_depth > 0,
            strikethrough: self.strikethrough_depth > 0,
            code,
            link_url: self.link_urls.last().and_then(Clone::clone),
        }
    }

    fn handle_event(&mut self, event: Event<'_>) {
        match event {
            Event::Start(tag) => self.handle_start(tag),
            Event::End(tag_end) => self.handle_end(tag_end),
            Event::Text(text) => match self.stack.last_mut() {
                Some(Container::CodeBlock { raw, .. } | Container::HtmlBlock { raw }) => {
                    raw.push_str(&text);
                },
                _ => {
                    let normalized = normalize_line_endings(&text);
                    self.push_inline_text(&normalized, false);
                },
            },
            Event::Code(code) => {
                let normalized = normalize_line_endings(&code);
                self.push_inline_text(&normalized, true);
            },
            Event::Html(html) => {
                if let Some(Container::HtmlBlock { raw }) = self.stack.last_mut() {
                    raw.push_str(&html);
                } else {
                    let normalized = normalize_line_endings(&html);
                    self.push_inline_text(&normalized, false);
                }
            },
            Event::InlineHtml(html) => {
                let normalized = normalize_line_endings(&html);
                self.push_inline_text(&normalized, false);
            },
            Event::InlineMath(math) | Event::DisplayMath(math) => {
                let normalized = normalize_line_endings(&math);
                self.push_inline_text(&normalized, false);
            },
            Event::FootnoteReference(label) => {
                let normalized = normalize_line_endings(&label);
                self.push_inline_text(&normalized, false);
            },
            Event::SoftBreak => {
                self.push_inline_text(" ", false);
            },
            Event::HardBreak => {
                self.push_inline_text("\n", false);
            },
            Event::Rule => {
                self.flush_top_list_item_spans();
                self.push_block(MarkdownBlock::ThematicBreak);
            },
            Event::TaskListMarker(checked) => {
                for container in self.stack.iter_mut().rev() {
                    if let Container::ListItem { checked: slot, .. } = container {
                        if slot.is_none() {
                            *slot = Some(checked);
                        }
                        break;
                    }
                }
            },
        }
    }

    fn handle_start(&mut self, tag: Tag<'_>) {
        match tag {
            Tag::Paragraph => {
                self.flush_top_list_item_spans();
                self.stack.push(Container::Paragraph { spans: Vec::new() });
            },
            Tag::Heading { level, .. } => {
                self.flush_top_list_item_spans();
                self.stack.push(Container::Heading {
                    level: heading_level_to_u8(level),
                    spans: Vec::new(),
                });
            },
            Tag::BlockQuote(_) => {
                self.flush_top_list_item_spans();
                self.stack
                    .push(Container::BlockQuote { blocks: Vec::new() });
            },
            Tag::CodeBlock(kind) => {
                self.flush_top_list_item_spans();
                let language = match kind {
                    CodeBlockKind::Indented => None,
                    CodeBlockKind::Fenced(info) => info
                        .split_whitespace()
                        .next()
                        .filter(|token| !token.is_empty())
                        .map(str::to_owned),
                };
                self.stack.push(Container::CodeBlock {
                    language,
                    raw: String::new(),
                });
            },
            Tag::HtmlBlock => {
                self.flush_top_list_item_spans();
                self.stack.push(Container::HtmlBlock { raw: String::new() });
            },
            Tag::List(ordered_start) => {
                self.flush_top_list_item_spans();
                self.stack.push(Container::List {
                    ordered_start,
                    items: Vec::new(),
                });
            },
            Tag::Item => {
                self.stack.push(Container::ListItem {
                    checked: None,
                    blocks: Vec::new(),
                    pending_spans: Vec::new(),
                });
            },
            Tag::Table(alignments) => {
                self.flush_top_list_item_spans();
                self.stack.push(Container::Table {
                    alignments: alignments.into_iter().map(convert_alignment).collect(),
                    header: Vec::new(),
                    rows: Vec::new(),
                    current_row: Vec::new(),
                });
            },
            Tag::TableHead | Tag::TableRow => {
                if let Some(Container::Table { current_row, .. }) = self.stack.last_mut() {
                    current_row.clear();
                }
            },
            Tag::TableCell => {
                self.stack.push(Container::TableCell { spans: Vec::new() });
            },
            Tag::Strong => {
                self.bold_depth = self.bold_depth.saturating_add(1);
            },
            Tag::Emphasis => {
                self.italic_depth = self.italic_depth.saturating_add(1);
            },
            Tag::Strikethrough => {
                self.strikethrough_depth = self.strikethrough_depth.saturating_add(1);
            },
            Tag::Link { dest_url, .. } => {
                let url = (!dest_url.is_empty()).then(|| dest_url.into_string());
                self.link_urls.push(url);
            },
            Tag::Image { title, .. } => {
                self.images.push(ImageState {
                    title: title.into_string(),
                    saw_text: false,
                });
            },
            Tag::FootnoteDefinition(_)
            | Tag::DefinitionList
            | Tag::DefinitionListTitle
            | Tag::DefinitionListDefinition
            | Tag::Superscript
            | Tag::Subscript
            | Tag::MetadataBlock(_) => {},
        }
    }

    fn handle_end(&mut self, tag_end: TagEnd) {
        match tag_end {
            TagEnd::Paragraph => {
                if let Some(Container::Paragraph { spans }) = self.stack.pop()
                    && !spans.is_empty()
                {
                    self.push_block(MarkdownBlock::Paragraph(spans));
                }
            },
            TagEnd::Heading(_) => {
                if let Some(Container::Heading { level, spans }) = self.stack.pop() {
                    self.push_block(MarkdownBlock::Heading { level, spans });
                }
            },
            TagEnd::BlockQuote(_) => {
                if let Some(Container::BlockQuote { blocks }) = self.stack.pop() {
                    self.push_block(MarkdownBlock::BlockQuote(blocks));
                }
            },
            TagEnd::CodeBlock => {
                if let Some(Container::CodeBlock { language, raw }) = self.stack.pop() {
                    let lines = split_code_block_lines(&raw);
                    self.push_block(MarkdownBlock::CodeBlock { language, lines });
                }
            },
            TagEnd::HtmlBlock => {
                if let Some(Container::HtmlBlock { raw }) = self.stack.pop() {
                    let normalized = normalize_line_endings(&raw);
                    let trimmed = normalized.strip_suffix('\n').unwrap_or(&normalized);
                    if !trimmed.is_empty() {
                        self.push_block(MarkdownBlock::Paragraph(vec![MarkdownSpan {
                            text: trimmed.to_owned(),
                            style: MarkdownInlineStyle::default(),
                        }]));
                    }
                }
            },
            TagEnd::List(_) => {
                if let Some(Container::List {
                    ordered_start,
                    items,
                }) = self.stack.pop()
                {
                    self.push_block(MarkdownBlock::List {
                        ordered_start,
                        items,
                    });
                }
            },
            TagEnd::Item => {
                if let Some(Container::ListItem {
                    checked,
                    mut blocks,
                    pending_spans,
                }) = self.stack.pop()
                {
                    if !pending_spans.is_empty() {
                        blocks.push(MarkdownBlock::Paragraph(pending_spans));
                    }
                    let item = MarkdownListItem { checked, blocks };
                    if let Some(Container::List { items, .. }) = self.stack.last_mut() {
                        items.push(item);
                    } else {
                        self.push_block(MarkdownBlock::List {
                            ordered_start: None,
                            items: vec![item],
                        });
                    }
                }
            },
            TagEnd::TableHead => {
                if let Some(Container::Table {
                    header,
                    current_row,
                    ..
                }) = self.stack.last_mut()
                {
                    *header = mem::take(current_row);
                }
            },
            TagEnd::TableRow => {
                if let Some(Container::Table {
                    rows, current_row, ..
                }) = self.stack.last_mut()
                {
                    rows.push(mem::take(current_row));
                }
            },
            TagEnd::TableCell => {
                if let Some(Container::TableCell { spans }) = self.stack.pop()
                    && let Some(Container::Table { current_row, .. }) = self.stack.last_mut()
                {
                    current_row.push(spans);
                }
            },
            TagEnd::Table => {
                if let Some(Container::Table {
                    alignments,
                    header,
                    rows,
                    ..
                }) = self.stack.pop()
                {
                    self.push_block(MarkdownBlock::Table {
                        alignments,
                        header,
                        rows,
                    });
                }
            },
            TagEnd::Strong => {
                self.bold_depth = self.bold_depth.saturating_sub(1);
            },
            TagEnd::Emphasis => {
                self.italic_depth = self.italic_depth.saturating_sub(1);
            },
            TagEnd::Strikethrough => {
                self.strikethrough_depth = self.strikethrough_depth.saturating_sub(1);
            },
            TagEnd::Link => {
                let _ = self.link_urls.pop();
            },
            TagEnd::Image => {
                if let Some(image) = self.images.pop()
                    && !image.saw_text
                    && !image.title.is_empty()
                {
                    let normalized = normalize_line_endings(&image.title);
                    self.push_inline_text(&normalized, false);
                }
            },
            TagEnd::FootnoteDefinition
            | TagEnd::DefinitionList
            | TagEnd::DefinitionListTitle
            | TagEnd::DefinitionListDefinition
            | TagEnd::Superscript
            | TagEnd::Subscript
            | TagEnd::MetadataBlock(_) => {},
        }
    }

    fn flush_top_list_item_spans(&mut self) {
        if let Some(Container::ListItem {
            blocks,
            pending_spans,
            ..
        }) = self.stack.last_mut()
            && !pending_spans.is_empty()
        {
            blocks.push(MarkdownBlock::Paragraph(mem::take(pending_spans)));
        }
    }

    fn push_block(&mut self, block: MarkdownBlock) {
        match self.stack.last_mut() {
            Some(
                Container::Document { blocks }
                | Container::BlockQuote { blocks }
                | Container::ListItem { blocks, .. },
            ) => blocks.push(block),
            _ => {
                if let Some(Container::Document { blocks }) = self.stack.first_mut() {
                    blocks.push(block);
                }
            },
        }
    }

    fn push_inline_text(&mut self, text: &str, code: bool) {
        if text.is_empty() {
            return;
        }
        for image in &mut self.images {
            image.saw_text = true;
        }
        let style = self.current_inline_style(code);
        match self.stack.last_mut() {
            Some(
                Container::Paragraph { spans }
                | Container::Heading { spans, .. }
                | Container::TableCell { spans }
                | Container::ListItem {
                    pending_spans: spans,
                    ..
                },
            ) => push_span(spans, text, style),
            Some(Container::Document { blocks } | Container::BlockQuote { blocks }) => {
                if let Some(MarkdownBlock::Paragraph(spans)) = blocks.last_mut() {
                    push_span(spans, text, style);
                } else {
                    let mut spans = Vec::new();
                    push_span(&mut spans, text, style);
                    if !spans.is_empty() {
                        blocks.push(MarkdownBlock::Paragraph(spans));
                    }
                }
            },
            _ => {},
        }
    }

    fn finish(mut self) -> MarkdownDocument {
        while self.stack.len() > 1 {
            let Some(frame) = self.stack.pop() else {
                break;
            };
            match frame {
                Container::Document { .. } => {},
                Container::Paragraph { spans } => {
                    if !spans.is_empty() {
                        self.push_block(MarkdownBlock::Paragraph(spans));
                    }
                },
                Container::Heading { level, spans } => {
                    self.push_block(MarkdownBlock::Heading { level, spans });
                },
                Container::BlockQuote { blocks } => {
                    self.push_block(MarkdownBlock::BlockQuote(blocks));
                },
                Container::List {
                    ordered_start,
                    items,
                } => {
                    self.push_block(MarkdownBlock::List {
                        ordered_start,
                        items,
                    });
                },
                Container::ListItem {
                    checked,
                    mut blocks,
                    pending_spans,
                } => {
                    if !pending_spans.is_empty() {
                        blocks.push(MarkdownBlock::Paragraph(pending_spans));
                    }
                    let item = MarkdownListItem { checked, blocks };
                    if let Some(Container::List { items, .. }) = self.stack.last_mut() {
                        items.push(item);
                    }
                },
                Container::CodeBlock { language, raw } => {
                    let lines = split_code_block_lines(&raw);
                    self.push_block(MarkdownBlock::CodeBlock { language, lines });
                },
                Container::HtmlBlock { raw } => {
                    let normalized = normalize_line_endings(&raw);
                    let trimmed = normalized.strip_suffix('\n').unwrap_or(&normalized);
                    if !trimmed.is_empty() {
                        self.push_block(MarkdownBlock::Paragraph(vec![MarkdownSpan {
                            text: trimmed.to_owned(),
                            style: MarkdownInlineStyle::default(),
                        }]));
                    }
                },
                Container::Table {
                    alignments,
                    header,
                    rows,
                    ..
                } => {
                    self.push_block(MarkdownBlock::Table {
                        alignments,
                        header,
                        rows,
                    });
                },
                Container::TableCell { spans } => {
                    if let Some(Container::Table { current_row, .. }) = self.stack.last_mut() {
                        current_row.push(spans);
                    }
                },
            }
        }

        match self.stack.pop() {
            Some(Container::Document { blocks }) => MarkdownDocument { blocks },
            _ => MarkdownDocument::default(),
        }
    }
}

fn push_span(spans: &mut Vec<MarkdownSpan>, text: &str, style: MarkdownInlineStyle) {
    if text.is_empty() {
        return;
    }
    if let Some(last) = spans.last_mut()
        && last.style == style
    {
        last.text.push_str(text);
    } else {
        spans.push(MarkdownSpan {
            text: text.to_owned(),
            style,
        });
    }
}

fn normalize_line_endings(raw: &str) -> Cow<'_, str> {
    if !raw.contains('\r') {
        return Cow::Borrowed(raw);
    }
    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars().peekable();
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
    Cow::Owned(out)
}

fn split_code_block_lines(raw: &str) -> Vec<String> {
    if raw.is_empty() {
        return Vec::new();
    }
    let normalized = normalize_line_endings(raw);
    let body = normalized.strip_suffix('\n').unwrap_or(&normalized);
    body.split('\n').map(str::to_owned).collect()
}

const fn heading_level_to_u8(level: HeadingLevel) -> u8 {
    match level {
        HeadingLevel::H1 => 1,
        HeadingLevel::H2 => 2,
        HeadingLevel::H3 => 3,
        HeadingLevel::H4 => 4,
        HeadingLevel::H5 => 5,
        HeadingLevel::H6 => 6,
    }
}

const fn convert_alignment(alignment: Alignment) -> MarkdownAlignment {
    match alignment {
        Alignment::None => MarkdownAlignment::None,
        Alignment::Left => MarkdownAlignment::Left,
        Alignment::Center => MarkdownAlignment::Center,
        Alignment::Right => MarkdownAlignment::Right,
    }
}

#[cfg(test)]
mod tests {
    use {super::*, proptest::prelude::*};

    fn assert_spans_invariants(spans: &[MarkdownSpan]) {
        for span in spans {
            assert!(!span.text.is_empty(), "empty span emitted: {spans:?}");
            assert!(
                !span.text.contains('\r'),
                "raw CR leaked into span text: {span:?}"
            );
        }
        for pair in spans.windows(2) {
            assert_ne!(
                pair[0].style, pair[1].style,
                "adjacent spans with identical style were not coalesced: {pair:?}"
            );
        }
    }

    fn assert_blocks_invariants(blocks: &[MarkdownBlock]) {
        for block in blocks {
            match block {
                MarkdownBlock::Paragraph(spans) => assert_spans_invariants(spans),
                MarkdownBlock::Heading { level, spans } => {
                    assert!((1..=6).contains(level), "invalid heading level {level}");
                    assert_spans_invariants(spans);
                },
                MarkdownBlock::BlockQuote(inner) => assert_blocks_invariants(inner),
                MarkdownBlock::List { items, .. } => {
                    for item in items {
                        assert_blocks_invariants(&item.blocks);
                    }
                },
                MarkdownBlock::CodeBlock { lines, .. } => {
                    for line in lines {
                        assert!(
                            !line.contains('\r') && !line.contains('\n'),
                            "code block line contains raw newline/CR: {line:?}"
                        );
                    }
                },
                MarkdownBlock::Table { header, rows, .. } => {
                    for cell in header {
                        assert_spans_invariants(cell);
                    }
                    for row in rows {
                        for cell in row {
                            assert_spans_invariants(cell);
                        }
                    }
                },
                MarkdownBlock::ThematicBreak => {},
            }
        }
    }

    fn plain_span(text: &str) -> MarkdownSpan {
        MarkdownSpan {
            text: text.to_owned(),
            style: MarkdownInlineStyle::default(),
        }
    }

    #[test]
    fn empty_and_whitespace_inputs_produce_empty_document() {
        assert_eq!(parse_markdown(""), MarkdownDocument::default());
        assert_eq!(parse_markdown("   \n\t\r\n  "), MarkdownDocument::default());
        assert_eq!(
            markdown_document_plain_text(&MarkdownDocument::default()),
            ""
        );
    }

    #[test]
    fn parses_paragraphs_breaks_and_coalesces_inline_styles() {
        let md = "Hello\nworld  \nnext line\n\n**bold** *italic* ~~strike~~ `code` [link](https://example.com) **[`combo`](https://a.test)**";
        let doc = parse_markdown(md);
        assert_blocks_invariants(&doc.blocks);
        assert_eq!(doc.blocks.len(), 2);

        // SoftBreak becomes " ", HardBreak becomes "\n", coalesced into a single plain span.
        assert_eq!(
            doc.blocks[0],
            MarkdownBlock::Paragraph(vec![plain_span("Hello world\nnext line")])
        );

        assert_eq!(
            doc.blocks[1],
            MarkdownBlock::Paragraph(vec![
                MarkdownSpan {
                    text: "bold".to_owned(),
                    style: MarkdownInlineStyle {
                        bold: true,
                        ..MarkdownInlineStyle::default()
                    },
                },
                plain_span(" "),
                MarkdownSpan {
                    text: "italic".to_owned(),
                    style: MarkdownInlineStyle {
                        italic: true,
                        ..MarkdownInlineStyle::default()
                    },
                },
                plain_span(" "),
                MarkdownSpan {
                    text: "strike".to_owned(),
                    style: MarkdownInlineStyle {
                        strikethrough: true,
                        ..MarkdownInlineStyle::default()
                    },
                },
                plain_span(" "),
                MarkdownSpan {
                    text: "code".to_owned(),
                    style: MarkdownInlineStyle {
                        code: true,
                        ..MarkdownInlineStyle::default()
                    },
                },
                plain_span(" "),
                MarkdownSpan {
                    text: "link".to_owned(),
                    style: MarkdownInlineStyle {
                        link_url: Some("https://example.com".to_owned()),
                        ..MarkdownInlineStyle::default()
                    },
                },
                plain_span(" "),
                MarkdownSpan {
                    text: "combo".to_owned(),
                    style: MarkdownInlineStyle {
                        bold: true,
                        code: true,
                        link_url: Some("https://a.test".to_owned()),
                        ..MarkdownInlineStyle::default()
                    },
                },
            ])
        );
    }

    #[test]
    fn nested_inline_emphasis_tracks_depth_without_premature_reset() {
        let doc = parse_markdown("**outer *mid* tail**");
        assert_blocks_invariants(&doc.blocks);
        assert_eq!(doc.blocks, vec![MarkdownBlock::Paragraph(vec![
            MarkdownSpan {
                text: "outer ".to_owned(),
                style: MarkdownInlineStyle {
                    bold: true,
                    ..MarkdownInlineStyle::default()
                },
            },
            MarkdownSpan {
                text: "mid".to_owned(),
                style: MarkdownInlineStyle {
                    bold: true,
                    italic: true,
                    ..MarkdownInlineStyle::default()
                },
            },
            MarkdownSpan {
                text: " tail".to_owned(),
                style: MarkdownInlineStyle {
                    bold: true,
                    ..MarkdownInlineStyle::default()
                },
            },
        ])]);
    }

    #[test]
    fn parses_all_six_heading_levels_and_thematic_break() {
        let md = "# H1\n## H2\n### H3\n#### H4\n##### H5\n###### H6\n\n---";
        let doc = parse_markdown(md);
        assert_blocks_invariants(&doc.blocks);
        assert_eq!(doc.blocks.len(), 7);
        for level in 1..=6u8 {
            assert_eq!(doc.blocks[usize::from(level - 1)], MarkdownBlock::Heading {
                level,
                spans: vec![plain_span(&format!("H{level}"))],
            });
        }
        assert_eq!(doc.blocks[6], MarkdownBlock::ThematicBreak);
    }

    #[test]
    fn parses_nested_blockquotes_and_lists_including_tight_loose_ordered_and_tasklists() {
        let md = "\
> Outer quote
> > Nested quote
>
> - [x] Done task
> - [ ] Open task
>
>   3. Third item
>   4. Fourth item";
        let doc = parse_markdown(md);
        assert_blocks_invariants(&doc.blocks);
        assert_eq!(doc.blocks, vec![MarkdownBlock::BlockQuote(vec![
            MarkdownBlock::Paragraph(vec![plain_span("Outer quote")]),
            MarkdownBlock::BlockQuote(vec![MarkdownBlock::Paragraph(vec![plain_span(
                "Nested quote"
            )])]),
            MarkdownBlock::List {
                ordered_start: None,
                items: vec![
                    MarkdownListItem {
                        checked: Some(true),
                        blocks: vec![MarkdownBlock::Paragraph(vec![plain_span("Done task")])],
                    },
                    MarkdownListItem {
                        checked: Some(false),
                        blocks: vec![
                            MarkdownBlock::Paragraph(vec![plain_span("Open task")]),
                            MarkdownBlock::List {
                                ordered_start: Some(3),
                                items: vec![
                                    MarkdownListItem {
                                        checked: None,
                                        blocks: vec![MarkdownBlock::Paragraph(vec![plain_span(
                                            "Third item"
                                        )])],
                                    },
                                    MarkdownListItem {
                                        checked: None,
                                        blocks: vec![MarkdownBlock::Paragraph(vec![plain_span(
                                            "Fourth item"
                                        )])],
                                    },
                                ],
                            },
                        ],
                    },
                ],
            },
        ])]);
    }

    #[test]
    fn parses_tight_nested_task_list_formatted_heading_and_autolink() {
        let md = "\
## **Bold** `code` <https://example.com>

- [x] parent
  - [ ] child
  - ```rs
    let x = 1;
    ```";
        let doc = parse_markdown(md);
        assert_blocks_invariants(&doc.blocks);
        assert_eq!(doc.blocks.len(), 2);
        assert_eq!(doc.blocks[0], MarkdownBlock::Heading {
            level: 2,
            spans: vec![
                MarkdownSpan {
                    text: "Bold".to_owned(),
                    style: MarkdownInlineStyle {
                        bold: true,
                        ..MarkdownInlineStyle::default()
                    },
                },
                plain_span(" "),
                MarkdownSpan {
                    text: "code".to_owned(),
                    style: MarkdownInlineStyle {
                        code: true,
                        ..MarkdownInlineStyle::default()
                    },
                },
                plain_span(" "),
                MarkdownSpan {
                    text: "https://example.com".to_owned(),
                    style: MarkdownInlineStyle {
                        link_url: Some("https://example.com".to_owned()),
                        ..MarkdownInlineStyle::default()
                    },
                },
            ],
        });
        assert_eq!(doc.blocks[1], MarkdownBlock::List {
            ordered_start: None,
            items: vec![MarkdownListItem {
                checked: Some(true),
                blocks: vec![
                    MarkdownBlock::Paragraph(vec![plain_span("parent")]),
                    MarkdownBlock::List {
                        ordered_start: None,
                        items: vec![
                            MarkdownListItem {
                                checked: Some(false),
                                blocks: vec![MarkdownBlock::Paragraph(vec![plain_span("child")])],
                            },
                            MarkdownListItem {
                                checked: None,
                                blocks: vec![MarkdownBlock::CodeBlock {
                                    language: Some("rs".to_owned()),
                                    lines: vec!["let x = 1;".to_owned()],
                                }],
                            },
                        ],
                    },
                ],
            }],
        });
    }

    #[test]
    fn parses_loose_task_list_correctly() {
        let md = "- [x] first\n\n- [ ] second\n";
        let doc = parse_markdown(md);
        assert_blocks_invariants(&doc.blocks);
        assert_eq!(doc.blocks, vec![MarkdownBlock::List {
            ordered_start: None,
            items: vec![
                MarkdownListItem {
                    checked: Some(true),
                    blocks: vec![MarkdownBlock::Paragraph(vec![plain_span("first")])],
                },
                MarkdownListItem {
                    checked: Some(false),
                    blocks: vec![MarkdownBlock::Paragraph(vec![plain_span("second")])],
                },
            ],
        }]);
    }

    #[test]
    fn parses_fenced_and_indented_code_blocks_with_exact_line_numbers() {
        let md = "\
```rust ignore
fn main() {

    println!(\"hi\");
}
```

```
```

```python
one_line()

```

    indented_a()
    indented_b()
";
        let doc = parse_markdown(md);
        assert_blocks_invariants(&doc.blocks);
        assert_eq!(doc.blocks, vec![
            MarkdownBlock::CodeBlock {
                language: Some("rust".to_owned()),
                lines: vec![
                    "fn main() {".to_owned(),
                    String::new(),
                    "    println!(\"hi\");".to_owned(),
                    "}".to_owned(),
                ],
            },
            MarkdownBlock::CodeBlock {
                language: None,
                lines: Vec::new(),
            },
            MarkdownBlock::CodeBlock {
                language: Some("python".to_owned()),
                lines: vec!["one_line()".to_owned(), String::new()],
            },
            MarkdownBlock::CodeBlock {
                language: None,
                lines: vec!["indented_a()".to_owned(), "indented_b()".to_owned()],
            },
        ]);
    }

    #[test]
    fn code_block_normalizes_crlf_and_cr_line_endings() {
        let md = "```sh\r\necho a\r\n\r\necho b\r\n```\r\n";
        let doc = parse_markdown(md);
        assert_blocks_invariants(&doc.blocks);
        assert_eq!(doc.blocks, vec![MarkdownBlock::CodeBlock {
            language: Some("sh".to_owned()),
            lines: vec!["echo a".to_owned(), String::new(), "echo b".to_owned()],
        }]);

        assert_eq!(split_code_block_lines(""), Vec::<String>::new());
        assert_eq!(split_code_block_lines("\n"), vec![String::new()]);
        assert_eq!(split_code_block_lines("a\rb\r"), vec!["a", "b"]);
        assert_eq!(split_code_block_lines("a\nb"), vec!["a", "b"]);
    }

    #[test]
    fn parses_gfm_tables_with_all_alignments_and_inline_formatting() {
        let md = "\
| Col | Left | Center | Right |
| --- | :--- | :----: | ----: |
| a | **b** | `c` | [d](https://d.test) |
| 1 | | 3 | 4 |";
        let doc = parse_markdown(md);
        assert_blocks_invariants(&doc.blocks);
        assert_eq!(doc.blocks, vec![MarkdownBlock::Table {
            alignments: vec![
                MarkdownAlignment::None,
                MarkdownAlignment::Left,
                MarkdownAlignment::Center,
                MarkdownAlignment::Right,
            ],
            header: vec![
                vec![plain_span("Col")],
                vec![plain_span("Left")],
                vec![plain_span("Center")],
                vec![plain_span("Right")],
            ],
            rows: vec![
                vec![
                    vec![plain_span("a")],
                    vec![MarkdownSpan {
                        text: "b".to_owned(),
                        style: MarkdownInlineStyle {
                            bold: true,
                            ..MarkdownInlineStyle::default()
                        },
                    }],
                    vec![MarkdownSpan {
                        text: "c".to_owned(),
                        style: MarkdownInlineStyle {
                            code: true,
                            ..MarkdownInlineStyle::default()
                        },
                    }],
                    vec![MarkdownSpan {
                        text: "d".to_owned(),
                        style: MarkdownInlineStyle {
                            link_url: Some("https://d.test".to_owned()),
                            ..MarkdownInlineStyle::default()
                        },
                    }],
                ],
                vec![
                    vec![plain_span("1")],
                    Vec::new(),
                    vec![plain_span("3")],
                    vec![plain_span("4")],
                ],
            ],
        }]);
    }

    #[test]
    fn preserves_inline_and_block_html_as_plain_text_and_emits_image_alt_text() {
        let md = "\
<div>block html</div>

Before <span>inline</span> after.

![alt **logo**](https://example.com/logo.png) and ![](https://example.com/x.png \"fallback title\") and ![](https://example.com/empty.png)";
        let doc = parse_markdown(md);
        assert_blocks_invariants(&doc.blocks);
        assert_eq!(doc.blocks.len(), 3);
        assert_eq!(
            doc.blocks[0],
            MarkdownBlock::Paragraph(vec![plain_span("<div>block html</div>")])
        );
        assert_eq!(
            doc.blocks[1],
            MarkdownBlock::Paragraph(vec![plain_span("Before <span>inline</span> after.")])
        );
        assert_eq!(
            doc.blocks[2],
            MarkdownBlock::Paragraph(vec![
                plain_span("alt "),
                MarkdownSpan {
                    text: "logo".to_owned(),
                    style: MarkdownInlineStyle {
                        bold: true,
                        ..MarkdownInlineStyle::default()
                    },
                },
                plain_span(" and fallback title and "),
            ])
        );
    }

    #[test]
    fn prompt_blocks_to_markdown_and_plain_text_extraction_are_deterministic() {
        assert_eq!(prompt_blocks_to_markdown(&[]), "");
        assert_eq!(
            prompt_blocks_to_markdown(&[PromptBlock::Text {
                text: "  verbatim prompt  ".to_owned(),
            }]),
            "  verbatim prompt  "
        );
        let multi = prompt_blocks_to_markdown(&[
            PromptBlock::Text {
                text: "# Title".to_owned(),
            },
            PromptBlock::Text {
                text: "Body **text**".to_owned(),
            },
        ]);
        assert_eq!(multi, "# Title\n\nBody **text**");
        let doc = parse_markdown(&multi);
        assert_eq!(markdown_document_plain_text(&doc), "Title\n\nBody text");

        let rich = parse_markdown(
            "# Heading\n\n- item 1\n- item 2\n\n```rs\nlet x = 1;\n```\n\n| A | B |\n| - | - |\n| 1 | 2 |\n\n---",
        );
        assert_eq!(
            markdown_document_plain_text(&rich),
            "Heading\n\nitem 1\nitem 2\n\nlet x = 1;\n\nA\tB\n1\t2\n\n---"
        );
    }

    proptest! {
        #[test]
        fn arbitrary_utf8_parses_without_panics_and_satisfies_invariants(input in ".*") {
            let doc = parse_markdown(&input);
            assert_blocks_invariants(&doc.blocks);
            let plain = markdown_document_plain_text(&doc);
            prop_assert!(!plain.contains('\r'));
        }

        #[test]
        fn arbitrary_markdown_syntax_mix_satisfies_invariants(
            tokens in prop::collection::vec(
                prop_oneof![
                    Just("# ".to_owned()),
                    Just("## ".to_owned()),
                    Just("> ".to_owned()),
                    Just("- [x] ".to_owned()),
                    Just("- [ ] ".to_owned()),
                    Just("1. ".to_owned()),
                    Just("**".to_owned()),
                    Just("*".to_owned()),
                    Just("~~".to_owned()),
                    Just("`".to_owned()),
                    Just("```rust\n".to_owned()),
                    Just("```\n".to_owned()),
                    Just("| a | b |\n| - | -: |\n| 1 | 2 |\n".to_owned()),
                    Just("[link](https://example.com)".to_owned()),
                    Just("![alt](img.png)".to_owned()),
                    Just("<div>raw</div>".to_owned()),
                    Just("---\n".to_owned()),
                    Just("  \n".to_owned()),
                    Just("\r\n".to_owned()),
                    Just("\n\n".to_owned()),
                    "[a-zA-Z0-9 _.,!?]{1,12}",
                ],
                0..40,
            )
        ) {
            let joined = tokens.concat();
            let doc = parse_markdown(&joined);
            assert_blocks_invariants(&doc.blocks);
            let plain = markdown_document_plain_text(&doc);
            prop_assert!(!plain.contains('\r'));
        }
    }
}
