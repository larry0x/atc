use {
    atc_protocol::{
        DiffHunk, DiffLine, DiffLineKind, FileDiff, MAX_EDITABLE_FILE_LEN, RelFilePath,
    },
    core::ops::Range,
    imara_diff::{Algorithm, Diff, InternedInput},
};

/// Initial byte prefix inspected for zero-valued (`0x00`) bytes when classifying binary diff sides
/// (`docs/spec.md` Section `5.4.4`).
pub const BINARY_PROBE_PREFIX_LEN: usize = 8_192;

/// Number of unchanged context lines included before and after each change block in unified hunks.
pub const UNIFIED_DIFF_CONTEXT_LINES: u32 = 3;

/// Bounded contents of one side (`old` or `new`) of a `ReadGitDiff` comparison.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DiffBlob {
    /// File does not exist on this side (for example, old side of an added/untracked file or new
    /// side of a deleted file).
    Missing,
    /// Side byte length $\ell > F_{\text{max}}$ (`8,388,608` bytes), rejected prior to full read.
    TooLarge { byte_len: u64 },
    /// Raw side bytes ($\ell \le F_{\text{max}}$ under normal callers; still checked defensively).
    Bytes(Vec<u8>),
}

/// Pure classifier returning `true` when `blob` must be treated as binary in `ReadGitDiff`:
/// - `DiffBlob::TooLarge { .. }` or byte length $\ell > F_{\text{max}}$,
/// - contains a zero-valued byte (`0x00`) within its initial `8,192` bytes (`0..8_192`), or
/// - contains invalid UTF-8 bytes.
pub fn is_binary_or_oversized_blob(blob: &DiffBlob) -> bool {
    match blob {
        DiffBlob::Missing => false,
        DiffBlob::TooLarge { .. } => true,
        DiffBlob::Bytes(bytes) => {
            if u64::try_from(bytes.len()).unwrap_or(u64::MAX) > MAX_EDITABLE_FILE_LEN {
                return true;
            }
            let probe_len = bytes.len().min(BINARY_PROBE_PREFIX_LEN);
            if bytes[..probe_len].contains(&0) {
                return true;
            }
            core::str::from_utf8(bytes).is_err()
        },
    }
}

/// Formats standard unified-diff header labels (`"a/<path>"`, `"b/<path>"`, or `"/dev/null"`).
pub fn diff_labels(
    old_rel_path: Option<&RelFilePath>,
    new_rel_path: Option<&RelFilePath>,
) -> (String, String) {
    let old_label = match old_rel_path {
        Some(path) => format!("a/{path}"),
        None => "/dev/null".to_owned(),
    };
    let new_label = match new_rel_path {
        Some(path) => format!("b/{path}"),
        None => "/dev/null".to_owned(),
    };
    (old_label, new_label)
}

/// Pure unified diff builder computing `3`-line-context [`DiffHunk`] records via `imara-diff`
/// Histogram diffing (`docs/spec.md` Section `5.4.4`).
///
/// Whenever either side satisfies [`is_binary_or_oversized_blob`], returns
/// `FileDiff { old_label, new_label, is_binary: true, hunks: Vec::new() }`.
pub fn build_file_diff(
    old_label: &str,
    new_label: &str,
    old_blob: &DiffBlob,
    new_blob: &DiffBlob,
) -> FileDiff {
    if is_binary_or_oversized_blob(old_blob) || is_binary_or_oversized_blob(new_blob) {
        return FileDiff {
            old_label: old_label.to_owned(),
            new_label: new_label.to_owned(),
            is_binary: true,
            hunks: Vec::new(),
        };
    }

    let old_text = blob_as_utf8(old_blob);
    let new_text = blob_as_utf8(new_blob);

    let input = InternedInput::new(old_text, new_text);
    let diff = Diff::compute(Algorithm::Histogram, &input);
    let raw_hunks: Vec<(Range<u32>, Range<u32>)> =
        diff.hunks().map(|hunk| (hunk.before, hunk.after)).collect();

    if raw_hunks.is_empty() {
        return FileDiff {
            old_label: old_label.to_owned(),
            new_label: new_label.to_owned(),
            is_binary: false,
            hunks: Vec::new(),
        };
    }

    let old_total = u32::try_from(input.before.len()).unwrap_or(u32::MAX);
    let new_total = u32::try_from(input.after.len()).unwrap_or(u32::MAX);
    let merge_gap = UNIFIED_DIFF_CONTEXT_LINES.saturating_mul(2);

    let mut hunks = Vec::new();
    let mut group_start = 0;
    while group_start < raw_hunks.len() {
        let mut group_end = group_start;
        while group_end + 1 < raw_hunks.len() {
            let prev_end = raw_hunks[group_end].0.end;
            let next_start = raw_hunks[group_end + 1].0.start;
            if next_start.saturating_sub(prev_end) <= merge_gap {
                group_end += 1;
            } else {
                break;
            }
        }

        hunks.push(build_unified_hunk(
            &input,
            &raw_hunks[group_start..=group_end],
            old_total,
            new_total,
        ));
        group_start = group_end + 1;
    }

    FileDiff {
        old_label: old_label.to_owned(),
        new_label: new_label.to_owned(),
        is_binary: false,
        hunks,
    }
}

fn blob_as_utf8(blob: &DiffBlob) -> &str {
    match blob {
        DiffBlob::Missing | DiffBlob::TooLarge { .. } => "",
        DiffBlob::Bytes(bytes) => core::str::from_utf8(bytes).unwrap_or(""),
    }
}

fn build_unified_hunk(
    input: &InternedInput<&str>,
    group: &[(Range<u32>, Range<u32>)],
    old_total: u32,
    new_total: u32,
) -> DiffHunk {
    let first = &group[0];
    let last = &group[group.len() - 1];

    let ctx_old_start = first.0.start.saturating_sub(UNIFIED_DIFF_CONTEXT_LINES);
    let ctx_new_start = first.1.start.saturating_sub(UNIFIED_DIFF_CONTEXT_LINES);
    let ctx_old_end = last
        .0
        .end
        .saturating_add(UNIFIED_DIFF_CONTEXT_LINES)
        .min(old_total);
    let ctx_new_end = last
        .1
        .end
        .saturating_add(UNIFIED_DIFF_CONTEXT_LINES)
        .min(new_total);

    let mut lines = Vec::new();

    // Leading context lines before the first change block.
    push_context_range(
        &mut lines,
        input,
        ctx_old_start,
        first.0.start,
        ctx_new_start,
    );

    for (idx, (before, after)) in group.iter().enumerate() {
        if idx > 0 {
            let prev = &group[idx - 1];
            push_context_range(&mut lines, input, prev.0.end, before.start, prev.1.end);
        }

        for old_idx in before.start..before.end {
            let (content, missing_trailing_newline) =
                line_content_and_newline(input, input.before[old_idx as usize]);
            lines.push(DiffLine {
                kind: DiffLineKind::Deletion,
                old_line_no: Some(old_idx.saturating_add(1)),
                new_line_no: None,
                content,
                missing_trailing_newline,
            });
        }
        for new_idx in after.start..after.end {
            let (content, missing_trailing_newline) =
                line_content_and_newline(input, input.after[new_idx as usize]);
            lines.push(DiffLine {
                kind: DiffLineKind::Addition,
                old_line_no: None,
                new_line_no: Some(new_idx.saturating_add(1)),
                content,
                missing_trailing_newline,
            });
        }
    }

    // Trailing context lines after the final change block.
    push_context_range(&mut lines, input, last.0.end, ctx_old_end, last.1.end);

    let old_lines = ctx_old_end.saturating_sub(ctx_old_start);
    let new_lines = ctx_new_end.saturating_sub(ctx_new_start);
    let old_start = if old_lines == 0 {
        ctx_old_start
    } else {
        ctx_old_start.saturating_add(1)
    };
    let new_start = if new_lines == 0 {
        ctx_new_start
    } else {
        ctx_new_start.saturating_add(1)
    };
    let header = format!("@@ -{old_start},{old_lines} +{new_start},{new_lines} @@");

    DiffHunk {
        header,
        old_start,
        old_lines,
        new_start,
        new_lines,
        lines,
    }
}

fn push_context_range(
    lines: &mut Vec<DiffLine>,
    input: &InternedInput<&str>,
    old_start: u32,
    old_end: u32,
    new_start: u32,
) {
    for (offset, old_idx) in (old_start..old_end).enumerate() {
        let off_u32 = u32::try_from(offset).unwrap_or(u32::MAX);
        let new_idx = new_start.saturating_add(off_u32);
        let (content, missing_trailing_newline) =
            line_content_and_newline(input, input.before[old_idx as usize]);
        lines.push(DiffLine {
            kind: DiffLineKind::Context,
            old_line_no: Some(old_idx.saturating_add(1)),
            new_line_no: Some(new_idx.saturating_add(1)),
            content,
            missing_trailing_newline,
        });
    }
}

fn line_content_and_newline(
    input: &InternedInput<&str>,
    token: imara_diff::Token,
) -> (String, bool) {
    let raw = input.interner[token];
    match raw.strip_suffix('\n') {
        Some(stripped) => (stripped.to_owned(), false),
        None => (raw.to_owned(), true),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Formats a `DiffLine` back into its exact raw line string (with or without trailing `'\n'`).
    fn render_diff_line_raw(line: &DiffLine) -> String {
        if line.missing_trailing_newline {
            line.content.clone()
        } else {
            format!("{}\n", line.content)
        }
    }

    /// Splits a UTF-8 document into exact raw lines preserving trailing `'\n'` on each line.
    fn split_raw_lines(text: &str) -> Vec<String> {
        if text.is_empty() {
            return Vec::new();
        }
        text.split_inclusive('\n').map(str::to_owned).collect()
    }

    /// Pure reference patch applier verifying that applying `hunks` to `old_text` reconstructs
    /// `new_text` byte-for-byte (including optional final newlines) and validates every hunk
    /// coordinate and line number invariant.
    fn apply_hunks_to_text(old_text: &str, hunks: &[DiffHunk]) -> Result<String, String> {
        let old_lines = split_raw_lines(old_text);
        let mut out = String::new();
        let mut old_cursor: usize = 0;

        for hunk in hunks {
            let expected_header = format!(
                "@@ -{},{} +{},{} @@",
                hunk.old_start, hunk.old_lines, hunk.new_start, hunk.new_lines
            );
            if hunk.header != expected_header {
                return Err(format!(
                    "header mismatch: expected {expected_header:?}, got {:?}",
                    hunk.header
                ));
            }

            let hunk_old_start_0 = if hunk.old_lines == 0 {
                hunk.old_start as usize
            } else {
                (hunk.old_start as usize)
                    .checked_sub(1)
                    .ok_or("old_start == 0")?
            };
            if hunk_old_start_0 < old_cursor {
                return Err(format!(
                    "overlapping hunks: cursor {old_cursor}, hunk start {hunk_old_start_0}"
                ));
            }
            for unchanged in &old_lines[old_cursor..hunk_old_start_0] {
                out.push_str(unchanged);
            }
            old_cursor = hunk_old_start_0;

            let mut old_seen: u32 = 0;
            let mut new_seen: u32 = 0;
            let mut expected_old_no = if hunk.old_lines == 0 {
                hunk.old_start + 1
            } else {
                hunk.old_start
            };
            let mut expected_new_no = if hunk.new_lines == 0 {
                hunk.new_start + 1
            } else {
                hunk.new_start
            };

            for line in &hunk.lines {
                let raw_line = render_diff_line_raw(line);
                match line.kind {
                    DiffLineKind::Context => {
                        if line.old_line_no != Some(expected_old_no)
                            || line.new_line_no != Some(expected_new_no)
                        {
                            return Err(format!("bad context line numbers in {line:?}"));
                        }
                        if old_lines.get(old_cursor).map(String::as_str) != Some(raw_line.as_str())
                        {
                            return Err(format!(
                                "context mismatch at old line {}: expected {:?}, got {:?}",
                                old_cursor + 1,
                                old_lines.get(old_cursor),
                                raw_line
                            ));
                        }
                        out.push_str(&raw_line);
                        old_cursor += 1;
                        old_seen += 1;
                        new_seen += 1;
                        expected_old_no += 1;
                        expected_new_no += 1;
                    },
                    DiffLineKind::Deletion => {
                        if line.old_line_no != Some(expected_old_no) || line.new_line_no.is_some() {
                            return Err(format!("bad deletion line numbers in {line:?}"));
                        }
                        if old_lines.get(old_cursor).map(String::as_str) != Some(raw_line.as_str())
                        {
                            return Err(format!(
                                "deletion mismatch at old line {}: expected {:?}, got {:?}",
                                old_cursor + 1,
                                old_lines.get(old_cursor),
                                raw_line
                            ));
                        }
                        old_cursor += 1;
                        old_seen += 1;
                        expected_old_no += 1;
                    },
                    DiffLineKind::Addition => {
                        if line.old_line_no.is_some() || line.new_line_no != Some(expected_new_no) {
                            return Err(format!("bad addition line numbers in {line:?}"));
                        }
                        out.push_str(&raw_line);
                        new_seen += 1;
                        expected_new_no += 1;
                    },
                }
            }

            if old_seen != hunk.old_lines || new_seen != hunk.new_lines {
                return Err(format!(
                    "hunk count mismatch: expected ({}, {}), saw ({old_seen}, {new_seen})",
                    hunk.old_lines, hunk.new_lines
                ));
            }
        }

        for remaining in &old_lines[old_cursor..] {
            out.push_str(remaining);
        }
        Ok(out)
    }

    #[test]
    fn binary_and_size_guards_enforce_exact_8192_byte_and_8_mib_boundaries()
    -> Result<(), Box<dyn core::error::Error>> {
        // 1. NUL at byte index 8,191 (last byte inside initial 8,192 bytes) -> binary.
        let mut nul_inside = vec![b'a'; BINARY_PROBE_PREFIX_LEN];
        nul_inside[BINARY_PROBE_PREFIX_LEN - 1] = 0x00;
        let diff_inside = build_file_diff(
            "a/f",
            "b/f",
            &DiffBlob::Bytes(nul_inside),
            &DiffBlob::Bytes(b"hello\n".to_vec()),
        );
        assert!(diff_inside.is_binary);
        assert!(diff_inside.hunks.is_empty());

        // 2. NUL at byte index 8,192 (first byte AFTER initial 8,192 bytes, valid UTF-8) -> NOT binary!
        let mut nul_outside = vec![b'a'; BINARY_PROBE_PREFIX_LEN + 1];
        nul_outside[BINARY_PROBE_PREFIX_LEN] = 0x00;
        assert!(!is_binary_or_oversized_blob(&DiffBlob::Bytes(
            nul_outside.clone()
        )));
        let diff_outside = build_file_diff(
            "a/f",
            "b/f",
            &DiffBlob::Bytes(nul_outside),
            &DiffBlob::Bytes(b"after\n".to_vec()),
        );
        assert!(!diff_outside.is_binary);
        assert_eq!(diff_outside.hunks.len(), 1);

        // 3. Invalid UTF-8 (even without NUL) -> binary.
        let diff_utf8 = build_file_diff(
            "a/f",
            "b/f",
            &DiffBlob::Bytes(b"ok\n".to_vec()),
            &DiffBlob::Bytes(vec![0xff, 0xfe, 0x80]),
        );
        assert!(diff_utf8.is_binary);
        assert!(diff_utf8.hunks.is_empty());

        // 4. Exact `F_max` is text; `F_max + 1` and `DiffBlob::TooLarge` are binary.
        let max_len = usize::try_from(MAX_EDITABLE_FILE_LEN)?;
        assert!(!is_binary_or_oversized_blob(&DiffBlob::Bytes(vec![
            b'x';
            max_len
        ])));
        assert!(is_binary_or_oversized_blob(&DiffBlob::Bytes(vec![
            b'x';
            max_len
                + 1
        ])));
        let diff_large = build_file_diff(
            "a/big",
            "b/big",
            &DiffBlob::TooLarge {
                byte_len: MAX_EDITABLE_FILE_LEN + 1,
            },
            &DiffBlob::Bytes(b"small\n".to_vec()),
        );
        assert!(diff_large.is_binary);
        assert!(diff_large.hunks.is_empty());
        Ok(())
    }

    #[test]
    fn build_file_diff_handles_identical_add_delete_and_multi_hunk_merging()
    -> Result<(), Box<dyn core::error::Error>> {
        // Labels helper.
        let rel = RelFilePath::try_new("src/lib.rs")?;
        assert_eq!(
            diff_labels(None, Some(&rel)),
            ("/dev/null".to_owned(), "b/src/lib.rs".to_owned())
        );
        assert_eq!(
            diff_labels(Some(&rel), None),
            ("a/src/lib.rs".to_owned(), "/dev/null".to_owned())
        );
        assert_eq!(
            diff_labels(Some(&rel), Some(&rel)),
            ("a/src/lib.rs".to_owned(), "b/src/lib.rs".to_owned())
        );

        // Identical files yield zero hunks.
        let same = build_file_diff(
            "a/f",
            "b/f",
            &DiffBlob::Bytes(b"one\ntwo\n".to_vec()),
            &DiffBlob::Bytes(b"one\ntwo\n".to_vec()),
        );
        assert!(!same.is_binary);
        assert!(same.hunks.is_empty());

        // Pure addition (Missing -> content): `@@ -0,0 +1,2 @@`.
        let added = build_file_diff(
            "/dev/null",
            "b/new.rs",
            &DiffBlob::Missing,
            &DiffBlob::Bytes(b"alpha\nbeta\n".to_vec()),
        );
        assert_eq!(added.hunks.len(), 1);
        assert_eq!(added.hunks[0].header, "@@ -0,0 +1,2 @@");
        assert_eq!(added.hunks[0].old_start, 0);
        assert_eq!(added.hunks[0].old_lines, 0);
        assert_eq!(added.hunks[0].new_start, 1);
        assert_eq!(added.hunks[0].new_lines, 2);

        // Pure deletion (content -> Missing): `@@ -1,2 +0,0 @@`.
        let deleted = build_file_diff(
            "a/old.rs",
            "/dev/null",
            &DiffBlob::Bytes(b"alpha\nbeta\n".to_vec()),
            &DiffBlob::Missing,
        );
        assert_eq!(deleted.hunks.len(), 1);
        assert_eq!(deleted.hunks[0].header, "@@ -1,2 +0,0 @@");
        assert_eq!(deleted.hunks[0].old_start, 1);
        assert_eq!(deleted.hunks[0].old_lines, 2);
        assert_eq!(deleted.hunks[0].new_start, 0);
        assert_eq!(deleted.hunks[0].new_lines, 0);

        // Two distant changes separated by > 6 unchanged lines produce two distinct hunks.
        let mut old_lines: Vec<String> = (1..=20).map(|i| format!("line-{i}")).collect();
        let mut new_lines = old_lines.clone();
        new_lines[1] = "line-2-edited".to_owned();
        new_lines[18] = "line-19-edited".to_owned();
        let old_text = format!("{}\n", old_lines.join("\n"));
        let new_text = format!("{}\n", new_lines.join("\n"));

        let multi = build_file_diff(
            "a/multi.txt",
            "b/multi.txt",
            &DiffBlob::Bytes(old_text.as_bytes().to_vec()),
            &DiffBlob::Bytes(new_text.as_bytes().to_vec()),
        );
        assert_eq!(multi.hunks.len(), 2);
        assert_eq!(
            apply_hunks_to_text(&old_text, &multi.hunks)
                .map_err(|e| format!("apply failed: {e}"))?,
            new_text
        );

        // Two changes separated by exactly 6 unchanged lines merge into one unified hunk.
        old_lines.truncate(12);
        let mut merged_new = old_lines.clone();
        merged_new[1] = "edited-top".to_owned();
        merged_new[8] = "edited-bottom".to_owned();
        let merged_old_text = format!("{}\n", old_lines.join("\n"));
        let merged_new_text = format!("{}\n", merged_new.join("\n"));
        let merged = build_file_diff(
            "a/merge.txt",
            "b/merge.txt",
            &DiffBlob::Bytes(merged_old_text.as_bytes().to_vec()),
            &DiffBlob::Bytes(merged_new_text.as_bytes().to_vec()),
        );
        assert_eq!(merged.hunks.len(), 1);
        assert_eq!(
            apply_hunks_to_text(&merged_old_text, &merged.hunks)
                .map_err(|e| format!("apply merged failed: {e}"))?,
            merged_new_text
        );

        // Final-newline-only changes distinguish `hello\n` vs `hello` via `missing_trailing_newline`.
        let drop_nl = build_file_diff(
            "a/nl.txt",
            "b/nl.txt",
            &DiffBlob::Bytes(b"hello\n".to_vec()),
            &DiffBlob::Bytes(b"hello".to_vec()),
        );
        assert_eq!(drop_nl.hunks.len(), 1);
        assert_eq!(drop_nl.hunks[0].lines, vec![
            DiffLine {
                kind: DiffLineKind::Deletion,
                old_line_no: Some(1),
                new_line_no: None,
                content: "hello".to_owned(),
                missing_trailing_newline: false,
            },
            DiffLine {
                kind: DiffLineKind::Addition,
                old_line_no: None,
                new_line_no: Some(1),
                content: "hello".to_owned(),
                missing_trailing_newline: true,
            },
        ]);
        assert_eq!(
            apply_hunks_to_text("hello\n", &drop_nl.hunks)
                .map_err(|e| format!("apply drop_nl failed: {e}"))?,
            "hello"
        );

        let add_nl = build_file_diff(
            "a/nl.txt",
            "b/nl.txt",
            &DiffBlob::Bytes(b"hello".to_vec()),
            &DiffBlob::Bytes(b"hello\n".to_vec()),
        );
        assert_eq!(add_nl.hunks.len(), 1);
        assert_eq!(add_nl.hunks[0].lines, vec![
            DiffLine {
                kind: DiffLineKind::Deletion,
                old_line_no: Some(1),
                new_line_no: None,
                content: "hello".to_owned(),
                missing_trailing_newline: true,
            },
            DiffLine {
                kind: DiffLineKind::Addition,
                old_line_no: None,
                new_line_no: Some(1),
                content: "hello".to_owned(),
                missing_trailing_newline: false,
            },
        ]);
        assert_eq!(
            apply_hunks_to_text("hello", &add_nl.hunks)
                .map_err(|e| format!("apply add_nl failed: {e}"))?,
            "hello\n"
        );
        Ok(())
    }

    proptest::proptest! {
        #[test]
        fn unified_diff_hunks_always_reconstruct_new_text_including_optional_final_newlines(
            old_lines in proptest::collection::vec("[a-z0-9 ]{0,12}", 0..40),
            old_trailing_nl in proptest::prelude::any::<bool>(),
            new_lines in proptest::collection::vec("[a-z0-9 ]{0,12}", 0..40),
            new_trailing_nl in proptest::prelude::any::<bool>(),
        ) {
            let mut old_text = old_lines.join("\n");
            if !old_lines.is_empty() && old_trailing_nl {
                old_text.push('\n');
            }
            let mut new_text = new_lines.join("\n");
            if !new_lines.is_empty() && new_trailing_nl {
                new_text.push('\n');
            }

            let diff = build_file_diff(
                "a/file.txt",
                "b/file.txt",
                &DiffBlob::Bytes(old_text.as_bytes().to_vec()),
                &DiffBlob::Bytes(new_text.as_bytes().to_vec()),
            );
            proptest::prop_assert!(!diff.is_binary);
            if old_text == new_text {
                proptest::prop_assert!(diff.hunks.is_empty());
            } else {
                proptest::prop_assert!(!diff.hunks.is_empty());
            }

            let reconstructed = apply_hunks_to_text(&old_text, &diff.hunks)
                .map_err(proptest::test_runner::TestCaseError::fail)?;
            proptest::prop_assert_eq!(reconstructed, new_text);
        }
    }
}
