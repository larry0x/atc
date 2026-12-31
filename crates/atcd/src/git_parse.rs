use {
    atc_protocol::{GitChangeEntry, GitChangeFlag, GitChanges, RelFilePath},
    std::collections::BTreeSet,
    thiserror::Error,
};

/// Ordered fallback local Git references checked offline when `refs/remotes/origin/HEAD`
/// does not resolve to an existing local reference (`docs/spec.md` Section `5.4.1`).
pub const FALLBACK_BASE_REFS: [&str; 4] = [
    "refs/remotes/origin/main",
    "refs/remotes/origin/master",
    "refs/heads/main",
    "refs/heads/master",
];

/// Pure parsing error for machine-readable `git` CLI output.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum GitParseError {
    #[error("invalid UTF-8 in git output while {context}")]
    InvalidUtf8 { context: &'static str },

    #[error("malformed git rev-list count output: {raw:?}")]
    MalformedRevListCount { raw: String },

    #[error("malformed git status porcelain v2 record: {detail}")]
    MalformedStatusRecord { detail: String },

    #[error("malformed git diff --raw -z record: {detail}")]
    MalformedRawDiffRecord { detail: String },

    #[error("invalid workspace-relative path {raw:?} in git output")]
    InvalidRelativePath { raw: String },
}

/// Candidate local Git references queried offline to resolve the default-branch base $R_{\text{base}}$.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LocalBaseRefCandidates<'a> {
    /// Symbolic target of `refs/remotes/origin/HEAD` when that target exists locally
    /// (for example `"refs/remotes/origin/main"` or `"refs/remotes/origin/develop"`).
    pub origin_head_target: Option<&'a str>,
    pub has_origin_main: bool,
    pub has_origin_master: bool,
    pub has_heads_main: bool,
    pub has_heads_master: bool,
}

/// Resolves the offline local default-branch base reference $R_{\text{base}}$ in exact
/// specification priority order (`docs/spec.md` Section `5.4.1`):
/// 1. symbolic target of `refs/remotes/origin/HEAD`,
/// 2. `refs/remotes/origin/main`,
/// 3. `refs/remotes/origin/master`,
/// 4. `refs/heads/main`,
/// 5. `refs/heads/master`.
pub fn select_default_base_ref<'a>(candidates: &LocalBaseRefCandidates<'a>) -> Option<&'a str> {
    if let Some(target) = candidates.origin_head_target {
        let trimmed = target.trim();
        if !trimmed.is_empty() {
            return Some(trimmed);
        }
    }
    if candidates.has_origin_main {
        return Some(FALLBACK_BASE_REFS[0]);
    }
    if candidates.has_origin_master {
        return Some(FALLBACK_BASE_REFS[1]);
    }
    if candidates.has_heads_main {
        return Some(FALLBACK_BASE_REFS[2]);
    }
    if candidates.has_heads_master {
        return Some(FALLBACK_BASE_REFS[3]);
    }
    None
}

/// Commit divergence counts $(n_{\text{ahead}}, n_{\text{behind}})$ of `HEAD` relative to
/// $R_{\text{base}}$.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AheadBehindCounts {
    pub ahead_of_default: u32,
    pub behind_default: u32,
}

/// Parses `git rev-list --left-right --count <R_base>...HEAD` output (`"<behind>\t<ahead>\n"`).
///
/// The left count corresponds to commits reachable from $R_{\text{base}}$ and not `HEAD`
/// (`behind_default`), while the right count corresponds to commits reachable from `HEAD` and
/// not $R_{\text{base}}$ (`ahead_of_default`).
pub fn parse_rev_list_left_right_count(raw: &str) -> Result<AheadBehindCounts, GitParseError> {
    let mut tokens = raw.split_whitespace();
    let (Some(left_raw), Some(right_raw), None) = (tokens.next(), tokens.next(), tokens.next())
    else {
        return Err(GitParseError::MalformedRevListCount {
            raw: raw.to_owned(),
        });
    };

    let behind_default =
        left_raw
            .parse::<u32>()
            .map_err(|_| GitParseError::MalformedRevListCount {
                raw: raw.to_owned(),
            })?;
    let ahead_of_default =
        right_raw
            .parse::<u32>()
            .map_err(|_| GitParseError::MalformedRevListCount {
                raw: raw.to_owned(),
            })?;

    Ok(AheadBehindCounts {
        ahead_of_default,
        behind_default,
    })
}

/// Parses zero-byte-delimited `git status --porcelain=v2 -z --branch --untracked-files=all`
/// output into [`GitChanges`] (`docs/spec.md` Section `5.4.4`).
///
/// - `show_prefix` is the repository-relative directory prefix of the workspace returned by
///   `git rev-parse --show-prefix` (`""` at repository root, or `"sub/dir/"` for a subdirectory
///   workspace). Entries residing outside `show_prefix` are skipped cleanly.
/// - `# branch.head (detached)` maps to `head_branch: None`; named and unborn branches map to
///   `head_branch: Some(branch_name)`.
/// - Both `staged` and `unstaged` are sorted deterministically by `(rel_path, flag, orig_path)`.
pub fn parse_status_porcelain_v2_z(
    raw: &[u8],
    show_prefix: &str,
) -> Result<GitChanges, GitParseError> {
    let normalized_prefix = normalize_show_prefix(show_prefix);
    let mut head_branch: Option<String> = None;
    let mut staged: Vec<GitChangeEntry> = Vec::new();
    let mut unstaged: Vec<GitChangeEntry> = Vec::new();

    let mut records = split_nul_records(raw);
    while let Some(rec_bytes) = records.next() {
        let record = core::str::from_utf8(rec_bytes).map_err(|_| GitParseError::InvalidUtf8 {
            context: "parsing git status --porcelain=v2 -z record",
        })?;
        if record.is_empty() {
            continue;
        }

        if let Some(header_rest) = record.strip_prefix("# ") {
            if let Some(branch_name) = header_rest.strip_prefix("branch.head ") {
                let trimmed = branch_name.trim();
                if !trimmed.is_empty() && trimmed != "(detached)" {
                    head_branch = Some(trimmed.to_owned());
                } else {
                    head_branch = None;
                }
            }
            continue;
        }

        if let Some(untracked_path) = record.strip_prefix("? ") {
            if let Some(rel_path) = strip_repo_prefix(untracked_path, normalized_prefix.as_deref())?
            {
                unstaged.push(GitChangeEntry {
                    rel_path,
                    orig_path: None,
                    flag: GitChangeFlag::A,
                });
            }
            continue;
        }

        if record.starts_with("! ") {
            continue;
        }

        if record.starts_with("1 ") {
            // Format: `1 <XY> <sub> <mH> <mI> <mW> <hH> <hI> <path>`
            let mut parts = record.splitn(9, ' ');
            let _tag = parts.next();
            let xy = parts
                .next()
                .ok_or_else(|| GitParseError::MalformedStatusRecord {
                    detail: format!("missing XY field in type-1 record {record:?}"),
                })?;
            let path_raw = parts
                .nth(6)
                .ok_or_else(|| GitParseError::MalformedStatusRecord {
                    detail: format!("missing path field in type-1 record {record:?}"),
                })?;
            let (x_code, y_code) = parse_xy_codes(xy, record)?;
            let Some(rel_path) = strip_repo_prefix(path_raw, normalized_prefix.as_deref())? else {
                continue;
            };
            if let Some(flag) = map_git_change_flag(x_code) {
                staged.push(GitChangeEntry {
                    rel_path: rel_path.clone(),
                    orig_path: None,
                    flag,
                });
            }
            if let Some(flag) = map_git_change_flag(y_code) {
                unstaged.push(GitChangeEntry {
                    rel_path,
                    orig_path: None,
                    flag,
                });
            }
            continue;
        }

        if record.starts_with("2 ") {
            // Format: `2 <XY> <sub> <mH> <mI> <mW> <hH> <hI> <X><score> <path>\0<origPath>\0`
            let mut parts = record.splitn(10, ' ');
            let _tag = parts.next();
            let xy = parts
                .next()
                .ok_or_else(|| GitParseError::MalformedStatusRecord {
                    detail: format!("missing XY field in type-2 record {record:?}"),
                })?;
            let path_raw = parts
                .nth(7)
                .ok_or_else(|| GitParseError::MalformedStatusRecord {
                    detail: format!("missing path field in type-2 record {record:?}"),
                })?;
            let orig_bytes =
                records
                    .next()
                    .ok_or_else(|| GitParseError::MalformedStatusRecord {
                        detail: format!("missing NUL-separated origPath after {record:?}"),
                    })?;
            let orig_raw =
                core::str::from_utf8(orig_bytes).map_err(|_| GitParseError::InvalidUtf8 {
                    context: "parsing git status rename origPath",
                })?;
            let (x_code, y_code) = parse_xy_codes(xy, record)?;

            let dest_rel = strip_repo_prefix(path_raw, normalized_prefix.as_deref())?;
            let orig_rel = strip_repo_prefix(orig_raw, normalized_prefix.as_deref())?;

            match dest_rel {
                Some(rel_path) => {
                    if let Some(flag) = map_git_change_flag(x_code) {
                        staged.push(GitChangeEntry {
                            rel_path: rel_path.clone(),
                            orig_path: if matches!(x_code, 'R' | 'C') {
                                orig_rel
                            } else {
                                None
                            },
                            flag,
                        });
                    }
                    if let Some(flag) = map_git_change_flag(y_code) {
                        unstaged.push(GitChangeEntry {
                            rel_path,
                            orig_path: None,
                            flag,
                        });
                    }
                },
                None => {
                    // Outward staged rename (`sub/file.rs -> other/file.rs`): the destination lies
                    // outside this subdirectory workspace, so this workspace sees a staged deletion
                    // of the source path (`X == 'R'`). Copies (`X == 'C'`) leave the source intact.
                    if x_code == 'R'
                        && let Some(removed_src) = orig_rel
                    {
                        staged.push(GitChangeEntry {
                            rel_path: removed_src,
                            orig_path: None,
                            flag: GitChangeFlag::D,
                        });
                    }
                },
            }
            continue;
        }

        if record.starts_with("u ") {
            // Unmerged entry during merge/rebase conflict:
            // `u <XY> <sub> <m1> <m2> <m3> <mW> <h1> <h2> <h3> <path>`
            let mut parts = record.splitn(11, ' ');
            let _tag = parts.next();
            let xy = parts
                .next()
                .ok_or_else(|| GitParseError::MalformedStatusRecord {
                    detail: format!("missing XY field in unmerged record {record:?}"),
                })?;
            let path_raw = parts
                .nth(8)
                .ok_or_else(|| GitParseError::MalformedStatusRecord {
                    detail: format!("missing path field in unmerged record {record:?}"),
                })?;
            let Some(rel_path) = strip_repo_prefix(path_raw, normalized_prefix.as_deref())? else {
                continue;
            };
            let flag = if xy == "DD" {
                GitChangeFlag::D
            } else {
                GitChangeFlag::M
            };
            unstaged.push(GitChangeEntry {
                rel_path,
                orig_path: None,
                flag,
            });
            continue;
        }

        return Err(GitParseError::MalformedStatusRecord {
            detail: format!("unrecognized porcelain v2 record prefix in {record:?}"),
        });
    }

    sort_git_change_entries(&mut staged);
    sort_git_change_entries(&mut unstaged);

    Ok(GitChanges {
        is_git_repo: true,
        head_branch,
        staged,
        unstaged,
    })
}

/// Parses zero-byte-delimited `git check-ignore --stdin -z` output into a deterministic set of
/// workspace-relative [`RelFilePath`] entries.
pub fn parse_check_ignore_z(raw: &[u8]) -> Result<BTreeSet<RelFilePath>, GitParseError> {
    let mut ignored = BTreeSet::new();
    for rec_bytes in split_nul_records(raw) {
        let raw_path = core::str::from_utf8(rec_bytes).map_err(|_| GitParseError::InvalidUtf8 {
            context: "parsing git check-ignore -z output",
        })?;
        let trimmed = raw_path
            .strip_prefix("./")
            .unwrap_or(raw_path)
            .trim_end_matches('/');
        if trimmed.is_empty() {
            continue;
        }
        let rel =
            RelFilePath::try_new(trimmed).map_err(|_| GitParseError::InvalidRelativePath {
                raw: raw_path.to_owned(),
            })?;
        ignored.insert(rel);
    }
    Ok(ignored)
}

/// One parsed staged change record from `git diff --cached -M --raw -z`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StagedRawDiffEntry {
    pub old_oid: String,
    pub new_oid: String,
    pub status_code: char,
    pub rel_path: RelFilePath,
    pub orig_rel_path: Option<RelFilePath>,
    pub orig_repo_path: Option<String>,
    pub new_repo_path: String,
}

/// Parses zero-byte-delimited `git diff --cached -M --raw -z` output so staged rename origins and
/// `HEAD`/index object hashes can be resolved deterministically in `ReadGitDiff`.
pub fn parse_staged_raw_diff_z(
    raw: &[u8],
    show_prefix: &str,
) -> Result<Vec<StagedRawDiffEntry>, GitParseError> {
    let normalized_prefix = normalize_show_prefix(show_prefix);
    let mut entries = Vec::new();
    let mut records = split_nul_records(raw);

    while let Some(header_bytes) = records.next() {
        let header =
            core::str::from_utf8(header_bytes).map_err(|_| GitParseError::InvalidUtf8 {
                context: "parsing git diff --raw -z header",
            })?;
        if header.is_empty() {
            continue;
        }
        let Some(rest) = header.strip_prefix(':') else {
            return Err(GitParseError::MalformedRawDiffRecord {
                detail: format!("expected leading ':' in raw diff header {header:?}"),
            });
        };
        let mut fields = rest.split_whitespace();
        let (_old_mode, _new_mode, Some(old_oid), Some(new_oid), Some(status_raw), None) = (
            fields.next(),
            fields.next(),
            fields.next(),
            fields.next(),
            fields.next(),
            fields.next(),
        ) else {
            return Err(GitParseError::MalformedRawDiffRecord {
                detail: format!("expected 5 fields in raw diff header {header:?}"),
            });
        };
        let status_code =
            status_raw
                .chars()
                .next()
                .ok_or_else(|| GitParseError::MalformedRawDiffRecord {
                    detail: format!("empty status code in raw diff header {header:?}"),
                })?;

        let first_path_bytes =
            records
                .next()
                .ok_or_else(|| GitParseError::MalformedRawDiffRecord {
                    detail: format!("missing path after raw diff header {header:?}"),
                })?;
        let first_path =
            core::str::from_utf8(first_path_bytes).map_err(|_| GitParseError::InvalidUtf8 {
                context: "parsing git diff --raw -z path",
            })?;

        let (orig_repo_path, new_repo_path) = if matches!(status_code, 'R' | 'C') {
            let second_path_bytes =
                records
                    .next()
                    .ok_or_else(|| GitParseError::MalformedRawDiffRecord {
                        detail: format!("missing destination path for rename/copy {header:?}"),
                    })?;
            let second_path = core::str::from_utf8(second_path_bytes).map_err(|_| {
                GitParseError::InvalidUtf8 {
                    context: "parsing git diff --raw -z rename destination path",
                }
            })?;
            (Some(first_path.to_owned()), second_path.to_owned())
        } else {
            (None, first_path.to_owned())
        };

        let dest_rel = strip_repo_prefix(&new_repo_path, normalized_prefix.as_deref())?;
        let orig_rel_path = match &orig_repo_path {
            Some(orig) => strip_repo_prefix(orig, normalized_prefix.as_deref())?,
            None => None,
        };

        match dest_rel {
            Some(rel_path) => {
                entries.push(StagedRawDiffEntry {
                    old_oid: old_oid.to_owned(),
                    new_oid: new_oid.to_owned(),
                    status_code,
                    rel_path,
                    orig_rel_path,
                    orig_repo_path,
                    new_repo_path,
                });
            },
            None => {
                // Outward staged rename (`sub/file.rs -> other/file.rs`): surface as a staged
                // deletion (`status_code: 'D'`) for the workspace-contained source file so
                // `ReadGitDiff` can still diff `HEAD:<source>` against `/dev/null`.
                if status_code == 'R'
                    && let (Some(removed_src), Some(orig_repo)) = (orig_rel_path, orig_repo_path)
                {
                    entries.push(StagedRawDiffEntry {
                        old_oid: old_oid.to_owned(),
                        new_oid: "0".repeat(old_oid.len().max(40)),
                        status_code: 'D',
                        rel_path: removed_src,
                        orig_rel_path: None,
                        orig_repo_path: None,
                        new_repo_path: orig_repo,
                    });
                }
            },
        }
    }

    Ok(entries)
}

fn split_nul_records(raw: &[u8]) -> impl Iterator<Item = &[u8]> {
    let trimmed = raw.strip_suffix(&[0]).unwrap_or(raw);
    let has_data = !trimmed.is_empty();
    trimmed.split(|&b| b == 0).filter(move |_| has_data)
}

fn normalize_show_prefix(show_prefix: &str) -> Option<String> {
    let trimmed = show_prefix.trim_matches('/');
    if trimmed.is_empty() {
        None
    } else {
        Some(format!("{trimmed}/"))
    }
}

fn strip_repo_prefix(
    repo_rel_path: &str,
    normalized_prefix: Option<&str>,
) -> Result<Option<RelFilePath>, GitParseError> {
    let trimmed_repo = repo_rel_path.trim_end_matches('/');
    let stripped = match normalized_prefix {
        Some(prefix) => match trimmed_repo.strip_prefix(prefix) {
            Some(tail) => tail,
            None => return Ok(None),
        },
        None => trimmed_repo,
    };
    if stripped.is_empty() {
        return Ok(None);
    }
    let rel = RelFilePath::try_new(stripped).map_err(|_| GitParseError::InvalidRelativePath {
        raw: repo_rel_path.to_owned(),
    })?;
    Ok(Some(rel))
}

fn parse_xy_codes(xy: &str, full_record: &str) -> Result<(char, char), GitParseError> {
    let mut chars = xy.chars();
    let (Some(x), Some(y), None) = (chars.next(), chars.next(), chars.next()) else {
        return Err(GitParseError::MalformedStatusRecord {
            detail: format!("XY field {xy:?} must be 2 characters in {full_record:?}"),
        });
    };
    Ok((x, y))
}

fn map_git_change_flag(code: char) -> Option<GitChangeFlag> {
    match code {
        '.' => None,
        'M' | 'T' => Some(GitChangeFlag::M),
        'A' | 'C' => Some(GitChangeFlag::A),
        'D' => Some(GitChangeFlag::D),
        'R' => Some(GitChangeFlag::R),
        _ => Some(GitChangeFlag::M),
    }
}

fn sort_git_change_entries(entries: &mut [GitChangeEntry]) {
    entries.sort_by(|lhs, rhs| {
        lhs.rel_path
            .cmp(&rhs.rel_path)
            .then_with(|| lhs.flag.cmp(&rhs.flag))
            .then_with(|| lhs.orig_path.cmp(&rhs.orig_path))
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn select_default_base_ref_follows_exact_five_level_priority() {
        // Priority 1: refs/remotes/origin/HEAD symbolic target wins over everything.
        assert_eq!(
            select_default_base_ref(&LocalBaseRefCandidates {
                origin_head_target: Some("refs/remotes/origin/develop\n"),
                has_origin_main: true,
                has_origin_master: true,
                has_heads_main: true,
                has_heads_master: true,
            }),
            Some("refs/remotes/origin/develop")
        );

        // Blank origin/HEAD target falls through to priority 2: refs/remotes/origin/main.
        assert_eq!(
            select_default_base_ref(&LocalBaseRefCandidates {
                origin_head_target: Some("   "),
                has_origin_main: true,
                has_origin_master: true,
                has_heads_main: true,
                has_heads_master: true,
            }),
            Some("refs/remotes/origin/main")
        );

        // Priority 3: refs/remotes/origin/master.
        assert_eq!(
            select_default_base_ref(&LocalBaseRefCandidates {
                origin_head_target: None,
                has_origin_main: false,
                has_origin_master: true,
                has_heads_main: true,
                has_heads_master: true,
            }),
            Some("refs/remotes/origin/master")
        );

        // Priority 4: refs/heads/main.
        assert_eq!(
            select_default_base_ref(&LocalBaseRefCandidates {
                origin_head_target: None,
                has_origin_main: false,
                has_origin_master: false,
                has_heads_main: true,
                has_heads_master: true,
            }),
            Some("refs/heads/main")
        );

        // Priority 5: refs/heads/master.
        assert_eq!(
            select_default_base_ref(&LocalBaseRefCandidates {
                origin_head_target: None,
                has_origin_main: false,
                has_origin_master: false,
                has_heads_main: false,
                has_heads_master: true,
            }),
            Some("refs/heads/master")
        );

        // None available.
        assert_eq!(
            select_default_base_ref(&LocalBaseRefCandidates::default()),
            None
        );
    }

    #[test]
    fn parse_rev_list_left_right_count_maps_behind_and_ahead_correctly() {
        // Left = behind_default (commits only in R_base), right = ahead_of_default (commits only in HEAD).
        assert_eq!(
            parse_rev_list_left_right_count("3\t7\n"),
            Ok(AheadBehindCounts {
                ahead_of_default: 7,
                behind_default: 3,
            })
        );
        assert_eq!(
            parse_rev_list_left_right_count("0 0"),
            Ok(AheadBehindCounts {
                ahead_of_default: 0,
                behind_default: 0,
            })
        );
        for bad in ["", "5", "1 2 3", "-1\t2", "abc\t0"] {
            assert!(
                parse_rev_list_left_right_count(bad).is_err(),
                "expected error for {bad:?}"
            );
        }
    }

    #[test]
    fn parse_status_porcelain_v2_z_handles_all_record_types_unicode_and_spaces()
    -> Result<(), Box<dyn core::error::Error>> {
        let mut raw = Vec::new();
        for rec in [
            "# branch.oid 0123456789abcdef0123456789abcdef01234567",
            "# branch.head feat/phase-3",
            "# branch.upstream origin/feat/phase-3",
            "# branch.ab +2 -1",
            // Ordinary staged+unstaged modification with spaces and Unicode in path.
            "1 MM N... 100644 100644 100644 1111111 2222222 docs/my spec 日本語.md",
            // Staged add only.
            "1 A. N... 000000 100644 100644 0000000 3333333 src/new file.rs",
            // Unstaged delete only.
            "1 .D N... 100644 100644 000000 4444444 4444444 old/deleted.txt",
            // Staged rename + unstaged modification (two NUL-terminated fields: path then origPath).
            "2 RM N... 100644 100644 100644 5555555 6666666 R100 src/renamed target.rs",
            "src/original source.rs",
            // Unmerged conflict.
            "u UU N... 100644 100644 100644 100644 111 222 333 conflict.rs",
            // Untracked file -> normalized to unstaged `A`.
            "? untracked dir/note with spaces.txt",
            // Ignored entry -> skipped.
            "! target/debug/atcd",
        ] {
            raw.extend_from_slice(rec.as_bytes());
            raw.push(0);
        }

        let changes = parse_status_porcelain_v2_z(&raw, "")?;
        assert!(changes.is_git_repo);
        assert_eq!(changes.head_branch.as_deref(), Some("feat/phase-3"));

        assert_eq!(changes.staged, vec![
            GitChangeEntry {
                rel_path: RelFilePath::try_new("docs/my spec 日本語.md")?,
                orig_path: None,
                flag: GitChangeFlag::M,
            },
            GitChangeEntry {
                rel_path: RelFilePath::try_new("src/new file.rs")?,
                orig_path: None,
                flag: GitChangeFlag::A,
            },
            GitChangeEntry {
                rel_path: RelFilePath::try_new("src/renamed target.rs")?,
                orig_path: Some(RelFilePath::try_new("src/original source.rs")?),
                flag: GitChangeFlag::R,
            },
        ]);

        assert_eq!(changes.unstaged, vec![
            GitChangeEntry {
                rel_path: RelFilePath::try_new("conflict.rs")?,
                orig_path: None,
                flag: GitChangeFlag::M,
            },
            GitChangeEntry {
                rel_path: RelFilePath::try_new("docs/my spec 日本語.md")?,
                orig_path: None,
                flag: GitChangeFlag::M,
            },
            GitChangeEntry {
                rel_path: RelFilePath::try_new("old/deleted.txt")?,
                orig_path: None,
                flag: GitChangeFlag::D,
            },
            GitChangeEntry {
                rel_path: RelFilePath::try_new("src/renamed target.rs")?,
                orig_path: None,
                flag: GitChangeFlag::M,
            },
            GitChangeEntry {
                rel_path: RelFilePath::try_new("untracked dir/note with spaces.txt")?,
                orig_path: None,
                flag: GitChangeFlag::A,
            },
        ]);
        Ok(())
    }

    #[test]
    fn parse_status_porcelain_v2_z_handles_unborn_detached_and_subdirectory_prefix()
    -> Result<(), Box<dyn core::error::Error>> {
        // 1. Unborn branch preserves branch name; detached HEAD yields `None`.
        let unborn_raw = b"# branch.oid (initial)\0# branch.head main\0? init.rs\0";
        let unborn = parse_status_porcelain_v2_z(unborn_raw, "")?;
        assert_eq!(unborn.head_branch.as_deref(), Some("main"));
        assert_eq!(unborn.unstaged.len(), 1);

        let detached_raw = b"# branch.oid abcdef\0# branch.head (detached)\0";
        let detached = parse_status_porcelain_v2_z(detached_raw, "")?;
        assert_eq!(detached.head_branch, None);
        assert!(detached.staged.is_empty());
        assert!(detached.unstaged.is_empty());

        // 2. Subdirectory workspace strips `show_prefix`, skips outside files, clears `orig_path`
        //    on inward renames, surfaces outward renames as staged deletions (`D`), and ignores
        //    outward copies (`C`) whose source remains intact.
        let mut sub_raw = Vec::new();
        for rec in [
            "# branch.head main",
            "1 M. N... 100644 100644 100644 aaa bbb Cargo.toml",
            "1 M. N... 100644 100644 100644 aaa bbb crates/atcd/src/lib.rs",
            "2 R. N... 100644 100644 100644 aaa bbb R100 crates/atcd/src/moved_in.rs",
            "other/old_outside.rs",
            "2 RM N... 100644 100644 100644 aaa bbb R100 other/moved_out.rs",
            "crates/atcd/src/removed_out.rs",
            "2 C. N... 100644 100644 100644 aaa bbb C100 other/copied_out.rs",
            "crates/atcd/src/kept_source.rs",
            "? crates/atcd/src/new.rs",
        ] {
            sub_raw.extend_from_slice(rec.as_bytes());
            sub_raw.push(0);
        }
        let sub = parse_status_porcelain_v2_z(&sub_raw, "crates/atcd/")?;
        assert_eq!(sub.staged, vec![
            GitChangeEntry {
                rel_path: RelFilePath::try_new("src/lib.rs")?,
                orig_path: None,
                flag: GitChangeFlag::M,
            },
            GitChangeEntry {
                rel_path: RelFilePath::try_new("src/moved_in.rs")?,
                orig_path: None,
                flag: GitChangeFlag::R,
            },
            GitChangeEntry {
                rel_path: RelFilePath::try_new("src/removed_out.rs")?,
                orig_path: None,
                flag: GitChangeFlag::D,
            },
        ]);
        assert_eq!(sub.unstaged, vec![GitChangeEntry {
            rel_path: RelFilePath::try_new("src/new.rs")?,
            orig_path: None,
            flag: GitChangeFlag::A,
        }]);
        Ok(())
    }

    #[test]
    fn parse_check_ignore_z_and_staged_raw_diff_z_parse_nul_records_cleanly()
    -> Result<(), Box<dyn core::error::Error>> {
        let ignored = parse_check_ignore_z(b"target/\0./.scratch/notes.md\0dist/app.js\0")?;
        assert_eq!(
            ignored,
            BTreeSet::from([
                RelFilePath::try_new(".scratch/notes.md")?,
                RelFilePath::try_new("dist/app.js")?,
                RelFilePath::try_new("target")?,
            ])
        );
        assert!(parse_check_ignore_z(b"")?.is_empty());

        let raw_diff = b":100644 100644 111111 222222 R100\0docs/old name.md\0docs/new name.md\0:100644 100644 333333 444444 M\0src/lib.rs\0";
        let entries = parse_staged_raw_diff_z(raw_diff, "")?;
        assert_eq!(entries, vec![
            StagedRawDiffEntry {
                old_oid: "111111".to_owned(),
                new_oid: "222222".to_owned(),
                status_code: 'R',
                rel_path: RelFilePath::try_new("docs/new name.md")?,
                orig_rel_path: Some(RelFilePath::try_new("docs/old name.md")?),
                orig_repo_path: Some("docs/old name.md".to_owned()),
                new_repo_path: "docs/new name.md".to_owned(),
            },
            StagedRawDiffEntry {
                old_oid: "333333".to_owned(),
                new_oid: "444444".to_owned(),
                status_code: 'M',
                rel_path: RelFilePath::try_new("src/lib.rs")?,
                orig_rel_path: None,
                orig_repo_path: None,
                new_repo_path: "src/lib.rs".to_owned(),
            },
        ]);

        // Outward rename in `parse_staged_raw_diff_z` surfaces as staged deletion (`D`) for the
        // source path inside `show_prefix`, while outward copies (`C`) are skipped.
        let sub_raw_diff = b":100644 100644 aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb R100\0sub/file.rs\0other/file.rs\0:100644 100644 cccccccccccccccccccccccccccccccccccccccc dddddddddddddddddddddddddddddddddddddddd C100\0sub/kept.rs\0other/copied.rs\0";
        let sub_entries = parse_staged_raw_diff_z(sub_raw_diff, "sub/")?;
        assert_eq!(sub_entries, vec![StagedRawDiffEntry {
            old_oid: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_owned(),
            new_oid: "0000000000000000000000000000000000000000".to_owned(),
            status_code: 'D',
            rel_path: RelFilePath::try_new("file.rs")?,
            orig_rel_path: None,
            orig_repo_path: None,
            new_repo_path: "sub/file.rs".to_owned(),
        }]);
        Ok(())
    }

    proptest::proptest! {
        #[test]
        fn rev_list_counts_round_trip_arbitrary_u32_pairs(
            behind in proptest::prelude::any::<u32>(),
            ahead in proptest::prelude::any::<u32>(),
        ) {
            let formatted = format!("{behind}\t{ahead}\n");
            let parsed = parse_rev_list_left_right_count(&formatted);
            proptest::prop_assert_eq!(parsed, Ok(AheadBehindCounts {
                ahead_of_default: ahead,
                behind_default: behind,
            }));
        }
    }
}
