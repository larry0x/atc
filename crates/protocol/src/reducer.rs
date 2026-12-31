use crate::{
    error::{ProtocolError, ReducerError},
    id::{SeqNo, TabId, WorkspaceId},
    records::{
        ActivityStatus, AgentTabMeta, AgentTabSnapshot, AgentTimelineEntry, AgentUpdate,
        DaemonSnapshot, PromptBlock, TabDetails, TabRecord,
    },
    rpc::DaemonEvent,
};

/// Mandatory initial title of a freshly created `Agent` tab while `prompt_count == 0`.
pub const NEW_AGENT_TAB_TITLE: &str = "New agent";

/// Maximum Unicode scalar value length of a fallback Agent tab title derived from the first user prompt.
pub const MAX_FALLBACK_AGENT_TITLE_CHARS: usize = 60;

/// Sequenced replica pairing an authoritative [`DaemonSnapshot`] with its latest applied [`SeqNo`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SequencedSnapshot {
    seq: SeqNo,
    snapshot: DaemonSnapshot,
}

impl SequencedSnapshot {
    /// Validates `snapshot` invariants and initializes a sequenced replica at `seq`.
    pub fn try_new(seq: SeqNo, snapshot: DaemonSnapshot) -> Result<Self, ProtocolError> {
        validate_snapshot(&snapshot)?;
        Ok(Self { seq, snapshot })
    }

    pub const fn seq(&self) -> SeqNo {
        self.seq
    }

    pub const fn snapshot(&self) -> &DaemonSnapshot {
        &self.snapshot
    }

    pub fn into_parts(self) -> (SeqNo, DaemonSnapshot) {
        (self.seq, self.snapshot)
    }

    /// Applies a sequenced [`DaemonEvent`], failing atomically without mutating state if
    /// `recv_seq != self.seq + 1` or if `event` violates snapshot invariants.
    pub fn apply(&mut self, recv_seq: SeqNo, event: &DaemonEvent) -> Result<(), ProtocolError> {
        apply_sequenced_event(&mut self.snapshot, &mut self.seq, recv_seq, event)
    }
}

/// Validates structural, uniqueness, referential-integrity, and activity-status invariants of `snapshot`.
pub fn validate_snapshot(snapshot: &DaemonSnapshot) -> Result<(), ProtocolError> {
    for (idx, ws) in snapshot.workspaces.iter().enumerate() {
        for earlier in &snapshot.workspaces[..idx] {
            if earlier.workspace_id == ws.workspace_id {
                return Err(ReducerError::DuplicateWorkspaceId {
                    workspace_id: ws.workspace_id,
                }
                .into());
            }
            if earlier.sub_path == ws.sub_path {
                return Err(ReducerError::DuplicateWorkspaceSubPath {
                    sub_path: ws.sub_path.clone(),
                }
                .into());
            }
        }
    }

    for (idx, tab) in snapshot.tabs.iter().enumerate() {
        for earlier in &snapshot.tabs[..idx] {
            if earlier.tab_id == tab.tab_id {
                return Err(ReducerError::DuplicateTabId { tab_id: tab.tab_id }.into());
            }
        }
        if !snapshot
            .workspaces
            .iter()
            .any(|ws| ws.workspace_id == tab.workspace_id)
        {
            return Err(ReducerError::WorkspaceNotFound {
                workspace_id: tab.workspace_id,
            }
            .into());
        }
        if let TabDetails::Agent(meta) = &tab.details {
            validate_agent_invariants(tab.tab_id, meta.prompt_count, meta.status, &tab.title)?;
        }
    }

    Ok(())
}

/// Verifies `recv_seq == *local_seq + 1`, applies `event` to `snapshot`, and advances `*local_seq`.
///
/// If sequence continuity or any domain invariant fails, neither `snapshot` nor `*local_seq` is modified.
pub fn apply_sequenced_event(
    snapshot: &mut DaemonSnapshot,
    local_seq: &mut SeqNo,
    recv_seq: SeqNo,
    event: &DaemonEvent,
) -> Result<(), ProtocolError> {
    if !recv_seq.is_immediately_after(*local_seq) {
        return Err(ReducerError::SequenceGap {
            expected: local_seq.next(),
            actual: recv_seq,
        }
        .into());
    }
    apply_event(snapshot, recv_seq, event)?;
    *local_seq = recv_seq;
    Ok(())
}

/// Pure deterministic reducer applying one [`DaemonEvent`] at sequence number `seq` to `snapshot`.
///
/// All preconditions are verified before mutating `snapshot` so failed applications leave `snapshot` intact.
pub fn apply_event(
    snapshot: &mut DaemonSnapshot,
    seq: SeqNo,
    event: &DaemonEvent,
) -> Result<(), ProtocolError> {
    match event {
        DaemonEvent::WorkspaceUpserted { workspace } => {
            if snapshot.workspaces.iter().any(|existing| {
                existing.workspace_id != workspace.workspace_id
                    && existing.sub_path == workspace.sub_path
            }) {
                return Err(ReducerError::DuplicateWorkspaceSubPath {
                    sub_path: workspace.sub_path.clone(),
                }
                .into());
            }

            if let Some(existing) = snapshot
                .workspaces
                .iter_mut()
                .find(|existing| existing.workspace_id == workspace.workspace_id)
            {
                if existing.sub_path != workspace.sub_path
                    || existing.created_at_utc != workspace.created_at_utc
                {
                    return Err(ReducerError::ImmutableWorkspacePathChanged {
                        workspace_id: workspace.workspace_id,
                    }
                    .into());
                }
                let max_updated = existing
                    .updated_at_utc
                    .clone()
                    .max(workspace.updated_at_utc.clone());
                *existing = workspace.clone();
                existing.updated_at_utc = max_updated;
            } else {
                snapshot.workspaces.push(workspace.clone());
            }
            Ok(())
        },

        DaemonEvent::WorkspaceRemoved { workspace_id } => {
            let open_tabs = snapshot
                .tabs
                .iter()
                .filter(|tab| tab.workspace_id == *workspace_id)
                .count();
            if open_tabs > 0 {
                return Err(ReducerError::WorkspaceHasOpenTabs {
                    workspace_id: *workspace_id,
                    open_tabs,
                }
                .into());
            }

            let Some(pos) = snapshot
                .workspaces
                .iter()
                .position(|ws| ws.workspace_id == *workspace_id)
            else {
                return Err(ReducerError::WorkspaceNotFound {
                    workspace_id: *workspace_id,
                }
                .into());
            };
            snapshot.workspaces.remove(pos);
            Ok(())
        },

        DaemonEvent::TabUpserted { tab } => {
            let Some(ws_idx) = snapshot
                .workspaces
                .iter()
                .position(|ws| ws.workspace_id == tab.workspace_id)
            else {
                return Err(ReducerError::WorkspaceNotFound {
                    workspace_id: tab.workspace_id,
                }
                .into());
            };

            if let TabDetails::Agent(meta) = &tab.details {
                validate_agent_invariants(tab.tab_id, meta.prompt_count, meta.status, &tab.title)?;
            }

            if let Some(existing) = snapshot
                .tabs
                .iter_mut()
                .find(|existing| existing.tab_id == tab.tab_id)
            {
                if existing.workspace_id != tab.workspace_id
                    || existing.created_at_utc != tab.created_at_utc
                {
                    return Err(
                        ReducerError::ImmutableTabIdentityChanged { tab_id: tab.tab_id }.into(),
                    );
                }
                let mut next_tab = tab.clone();
                if existing.updated_at_utc > next_tab.updated_at_utc {
                    next_tab.updated_at_utc = existing.updated_at_utc.clone();
                }
                match (&existing.details, &mut next_tab.details) {
                    (TabDetails::Terminal, TabDetails::Terminal) => {},
                    (TabDetails::Agent(old_meta), TabDetails::Agent(new_meta)) => {
                        if old_meta.harness != new_meta.harness {
                            return Err(ReducerError::ImmutableTabIdentityChanged {
                                tab_id: tab.tab_id,
                            }
                            .into());
                        }
                        if new_meta.prompt_count < old_meta.prompt_count {
                            return Err(ReducerError::InvalidPromptCountProgression {
                                tab_id: tab.tab_id,
                            }
                            .into());
                        }
                        if new_meta.status_updated_seq < old_meta.status_updated_seq
                            || (new_meta.status != old_meta.status
                                && new_meta.status_updated_seq <= old_meta.status_updated_seq)
                        {
                            return Err(ReducerError::InvalidStatusSequenceProgression {
                                tab_id: tab.tab_id,
                                previous: old_meta.status_updated_seq,
                                next: new_meta.status_updated_seq,
                            }
                            .into());
                        }
                        if old_meta.status_updated_at_utc > new_meta.status_updated_at_utc {
                            new_meta.status_updated_at_utc = old_meta.status_updated_at_utc.clone();
                        }
                    },
                    _ => {
                        return Err(ReducerError::ImmutableTabIdentityChanged {
                            tab_id: tab.tab_id,
                        }
                        .into());
                    },
                }
                let effective_updated = next_tab.updated_at_utc.clone();
                *existing = next_tab;

                let ws = &mut snapshot.workspaces[ws_idx];
                if effective_updated > ws.updated_at_utc {
                    ws.updated_at_utc = effective_updated;
                }
            } else {
                snapshot.tabs.push(tab.clone());
                let ws = &mut snapshot.workspaces[ws_idx];
                if tab.updated_at_utc > ws.updated_at_utc {
                    ws.updated_at_utc = tab.updated_at_utc.clone();
                }
            }
            Ok(())
        },

        DaemonEvent::TabRemoved { tab_id } => {
            let Some(pos) = snapshot.tabs.iter().position(|tab| tab.tab_id == *tab_id) else {
                return Err(ReducerError::TabNotFound { tab_id: *tab_id }.into());
            };
            snapshot.tabs.remove(pos);
            Ok(())
        },

        DaemonEvent::AgentUpdated {
            tab_id,
            updated_at_utc,
            update,
        } => {
            let Some(tab_idx) = snapshot.tabs.iter().position(|tab| tab.tab_id == *tab_id) else {
                return Err(ReducerError::TabNotFound { tab_id: *tab_id }.into());
            };
            let workspace_id = snapshot.tabs[tab_idx].workspace_id;
            let Some(ws_idx) = snapshot
                .workspaces
                .iter()
                .position(|ws| ws.workspace_id == workspace_id)
            else {
                return Err(ReducerError::WorkspaceNotFound { workspace_id }.into());
            };

            apply_update_to_tab_record(&mut snapshot.tabs[tab_idx], seq, updated_at_utc, update)?;

            let ws = &mut snapshot.workspaces[ws_idx];
            if *updated_at_utc > ws.updated_at_utc {
                ws.updated_at_utc = updated_at_utc.clone();
            }
            Ok(())
        },

        DaemonEvent::WorkspaceFilesChanged { workspace_id, .. } => {
            if !snapshot
                .workspaces
                .iter()
                .any(|ws| ws.workspace_id == *workspace_id)
            {
                return Err(ReducerError::WorkspaceNotFound {
                    workspace_id: *workspace_id,
                }
                .into());
            }
            Ok(())
        },
    }
}

fn apply_update_to_tab_record(
    tab: &mut TabRecord,
    seq: SeqNo,
    updated_at_utc: &crate::timestamp::UtcTimestamp,
    update: &AgentUpdate,
) -> Result<(), ProtocolError> {
    let tab_id = tab.tab_id;
    let TabDetails::Agent(meta) = &mut tab.details else {
        return Err(ReducerError::NotAnAgentTab { tab_id }.into());
    };
    validate_agent_invariants(tab_id, meta.prompt_count, meta.status, &tab.title)?;

    let (next_prompt_count, next_status, next_title) = compute_agent_header_transition(
        tab_id,
        meta.prompt_count,
        meta.status,
        &tab.title,
        update,
    )?;

    if let Some(title) = next_title {
        tab.title = title;
    }
    meta.prompt_count = next_prompt_count;
    if meta.status != next_status {
        meta.status = next_status;
        meta.status_updated_seq = seq;
        if *updated_at_utc > meta.status_updated_at_utc {
            meta.status_updated_at_utc = updated_at_utc.clone();
        }
    }
    if *updated_at_utc > tab.updated_at_utc {
        tab.updated_at_utc = updated_at_utc.clone();
    }
    Ok(())
}

/// Pure deterministic reducer applying one [`AgentUpdate`] to an open [`AgentTabSnapshot`].
///
/// Header transitions (`title`, `status`, `prompt_count`) share the identical validation and
/// fallback-title rules as [`apply_event`] so `DaemonSnapshot` and `AgentTabSnapshot` never diverge.
pub fn apply_agent_update(
    snapshot: &mut AgentTabSnapshot,
    update: &AgentUpdate,
) -> Result<(), ProtocolError> {
    validate_agent_invariants(
        snapshot.tab_id,
        snapshot.prompt_count,
        snapshot.status,
        &snapshot.title,
    )?;

    let (next_prompt_count, next_status, next_title) = compute_agent_header_transition(
        snapshot.tab_id,
        snapshot.prompt_count,
        snapshot.status,
        &snapshot.title,
        update,
    )?;

    if let Some(title) = next_title {
        snapshot.title = title;
    }
    snapshot.prompt_count = next_prompt_count;
    snapshot.status = next_status;

    match update {
        AgentUpdate::TurnStarted {
            entry_id,
            blocks,
            submitted_at_utc,
        } => {
            snapshot.entries.push(AgentTimelineEntry::UserPrompt {
                entry_id: entry_id.clone(),
                blocks: blocks.clone(),
                submitted_at_utc: submitted_at_utc.clone(),
            });
        },
        AgentUpdate::ThoughtDelta {
            entry_id,
            text_delta,
            is_complete,
        } => {
            let existing = snapshot.entries.iter_mut().rev().find_map(|entry| {
                if let AgentTimelineEntry::Thought {
                    entry_id: existing_id,
                    text,
                    is_complete: done,
                } = entry
                    && existing_id == entry_id
                {
                    Some((text, done))
                } else {
                    None
                }
            });
            if let Some((text, done)) = existing {
                text.push_str(text_delta);
                *done = *is_complete;
            } else {
                snapshot.entries.push(AgentTimelineEntry::Thought {
                    entry_id: entry_id.clone(),
                    text: text_delta.clone(),
                    is_complete: *is_complete,
                });
            }
        },
        AgentUpdate::AssistantDelta {
            entry_id,
            markdown_delta,
        } => {
            let existing = snapshot.entries.iter_mut().rev().find_map(|entry| {
                if let AgentTimelineEntry::AssistantMessage {
                    entry_id: existing_id,
                    markdown,
                } = entry
                    && existing_id == entry_id
                {
                    Some(markdown)
                } else {
                    None
                }
            });
            if let Some(markdown) = existing {
                markdown.push_str(markdown_delta);
            } else {
                snapshot.entries.push(AgentTimelineEntry::AssistantMessage {
                    entry_id: entry_id.clone(),
                    markdown: markdown_delta.clone(),
                });
            }
        },
        AgentUpdate::ToolCallUpserted {
            tool_call_id,
            title,
            detail,
            status,
        } => {
            let existing = snapshot.entries.iter_mut().find_map(|entry| {
                if let AgentTimelineEntry::ToolCall {
                    tool_call_id: existing_id,
                    title: existing_title,
                    detail: existing_detail,
                    status: existing_status,
                } = entry
                    && existing_id == tool_call_id
                {
                    Some((existing_title, existing_detail, existing_status))
                } else {
                    None
                }
            });
            if let Some((existing_title, existing_detail, existing_status)) = existing {
                *existing_title = title.clone();
                *existing_detail = detail.clone();
                *existing_status = *status;
            } else {
                snapshot.entries.push(AgentTimelineEntry::ToolCall {
                    tool_call_id: tool_call_id.clone(),
                    title: title.clone(),
                    detail: detail.clone(),
                    status: *status,
                });
            }
        },
        AgentUpdate::TitleChanged { .. }
        | AgentUpdate::TurnFinished
        | AgentUpdate::StatusChanged { .. } => {},
    }

    Ok(())
}

fn validate_agent_invariants(
    tab_id: TabId,
    prompt_count: u64,
    status: ActivityStatus,
    title: &str,
) -> Result<(), ReducerError> {
    if (prompt_count == 0) != (status == ActivityStatus::Idle) {
        return Err(ReducerError::InvalidActivityState {
            tab_id,
            prompt_count,
            status,
        });
    }
    if prompt_count == 0 && title != NEW_AGENT_TAB_TITLE {
        return Err(ReducerError::InvalidIdleAgentTitle { tab_id });
    }
    Ok(())
}

fn compute_agent_header_transition(
    tab_id: TabId,
    prompt_count: u64,
    status: ActivityStatus,
    current_title: &str,
    update: &AgentUpdate,
) -> Result<(u64, ActivityStatus, Option<String>), ReducerError> {
    match update {
        AgentUpdate::TurnStarted { blocks, .. } => {
            if status == ActivityStatus::Working {
                return Err(ReducerError::TurnAlreadyActive { tab_id });
            }
            let next_count = prompt_count
                .checked_add(1)
                .ok_or(ReducerError::InvalidPromptCountProgression { tab_id })?;
            let next_title = if prompt_count == 0 && current_title == NEW_AGENT_TAB_TITLE {
                derive_fallback_agent_title(blocks)
            } else {
                None
            };
            Ok((next_count, ActivityStatus::Working, next_title))
        },

        AgentUpdate::ThoughtDelta { .. }
        | AgentUpdate::AssistantDelta { .. }
        | AgentUpdate::ToolCallUpserted { .. } => {
            if prompt_count == 0 {
                return Err(ReducerError::InvalidActivityState {
                    tab_id,
                    prompt_count,
                    status,
                });
            }
            Ok((prompt_count, status, None))
        },

        AgentUpdate::TitleChanged { title } => {
            if prompt_count == 0 {
                return Err(ReducerError::InvalidIdleAgentTitle { tab_id });
            }
            Ok((prompt_count, status, sanitize_single_line_title(title)))
        },

        AgentUpdate::TurnFinished => {
            if prompt_count == 0 {
                return Err(ReducerError::InvalidActivityState {
                    tab_id,
                    prompt_count,
                    status,
                });
            }
            Ok((prompt_count, ActivityStatus::Done, None))
        },

        AgentUpdate::StatusChanged {
            status: target_status,
        } => {
            if (prompt_count == 0) != (*target_status == ActivityStatus::Idle) {
                return Err(ReducerError::InvalidActivityState {
                    tab_id,
                    prompt_count,
                    status: *target_status,
                });
            }
            Ok((prompt_count, *target_status, None))
        },
    }
}

/// Derives a single-line Unicode-safe fallback Agent tab title (up to `60` scalar values) from prompt blocks.
pub fn derive_fallback_agent_title(blocks: &[PromptBlock]) -> Option<String> {
    for block in blocks {
        let PromptBlock::Text { text } = block;
        if let Some(cleaned) = sanitize_single_line_title(text) {
            return Some(truncate_chars(&cleaned, MAX_FALLBACK_AGENT_TITLE_CHARS));
        }
    }
    None
}

fn sanitize_single_line_title(raw: &str) -> Option<String> {
    for line in raw.lines() {
        let filtered: String = line
            .chars()
            .filter(|ch| !ch.is_control() || ch.is_whitespace())
            .collect();
        let collapsed = filtered.split_whitespace().collect::<Vec<_>>().join(" ");
        if !collapsed.is_empty() {
            return Some(collapsed);
        }
    }
    None
}

fn truncate_chars(input: &str, max_chars: usize) -> String {
    if max_chars == 0 {
        return String::new();
    }
    let char_count = input.chars().count();
    if char_count <= max_chars {
        return input.to_owned();
    }
    let prefix_len = max_chars - 1;
    let mut out: String = input.chars().take(prefix_len).collect();
    out.push('…');
    out
}

/// Computes the deterministic rolled-up [`ActivityStatus`] of `workspace_id` across `tabs`.
///
/// Returns [`ActivityStatus::Idle`] when zero non-`Idle` `Agent` tabs belong to `workspace_id`;
/// otherwise returns the `status` of the non-`Idle` `Agent` tab in `workspace_id` with maximal
/// `(status_updated_seq, status_updated_at_utc, tab_id)`.
pub fn workspace_activity_status(workspace_id: WorkspaceId, tabs: &[TabRecord]) -> ActivityStatus {
    tabs.iter()
        .filter(|tab| tab.workspace_id == workspace_id)
        .filter_map(|tab| match &tab.details {
            TabDetails::Agent(meta) if meta.status != ActivityStatus::Idle => {
                Some((tab.tab_id, meta))
            },
            _ => None,
        })
        .max_by(|(lhs_id, lhs_meta), (rhs_id, rhs_meta)| {
            lhs_meta
                .status_updated_seq
                .cmp(&rhs_meta.status_updated_seq)
                .then_with(|| {
                    lhs_meta
                        .status_updated_at_utc
                        .cmp(&rhs_meta.status_updated_at_utc)
                })
                .then_with(|| lhs_id.cmp(rhs_id))
        })
        .map_or(ActivityStatus::Idle, |(_, AgentTabMeta { status, .. })| {
            *status
        })
}

impl DaemonSnapshot {
    /// Computes the deterministic rolled-up [`ActivityStatus`] of `workspace_id` in this snapshot.
    pub fn workspace_activity_status(&self, workspace_id: WorkspaceId) -> ActivityStatus {
        workspace_activity_status(workspace_id, &self.tabs)
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            path::{HomeSubPath, RelFilePath},
            records::{HarnessKind, ToolCallStatus, WorkspaceRecord},
            timestamp::UtcTimestamp,
        },
    };

    fn ts(ms: i64) -> Result<UtcTimestamp, ProtocolError> {
        UtcTimestamp::from_unix_millis(1_798_600_000_000 + ms)
    }

    fn make_workspace(
        id_byte: u8,
        sub_path: &str,
        created_ms: i64,
        updated_ms: i64,
    ) -> Result<WorkspaceRecord, ProtocolError> {
        Ok(WorkspaceRecord {
            workspace_id: WorkspaceId::from_bytes([id_byte; 16]),
            sub_path: HomeSubPath::try_new(sub_path)?,
            git_summary: None,
            created_at_utc: ts(created_ms)?,
            updated_at_utc: ts(updated_ms)?,
        })
    }

    fn make_idle_agent_tab(
        tab_byte: u8,
        ws_byte: u8,
        harness: HarnessKind,
        created_ms: i64,
    ) -> Result<TabRecord, ProtocolError> {
        let created = ts(created_ms)?;
        Ok(TabRecord {
            tab_id: TabId::from_bytes([tab_byte; 16]),
            workspace_id: WorkspaceId::from_bytes([ws_byte; 16]),
            title: NEW_AGENT_TAB_TITLE.to_owned(),
            details: TabDetails::Agent(AgentTabMeta {
                harness,
                acp_session_id: Some(format!("sess-{tab_byte}")),
                status: ActivityStatus::Idle,
                prompt_count: 0,
                status_updated_seq: SeqNo::ZERO,
                status_updated_at_utc: created.clone(),
            }),
            created_at_utc: created.clone(),
            updated_at_utc: created,
        })
    }

    #[test]
    fn sequence_continuity_enforces_exact_plus_one_and_preserves_state_on_gap()
    -> Result<(), ProtocolError> {
        let mut replica = SequencedSnapshot::try_new(SeqNo::new(10), DaemonSnapshot::default())?;
        let ws = make_workspace(1, "workspace/atc", 0, 0)?;

        // Duplicate sequence `10` and skipped sequence `12` must fail without mutating `replica`.
        assert_eq!(
            replica.apply(SeqNo::new(10), &DaemonEvent::WorkspaceUpserted {
                workspace: ws.clone(),
            },),
            Err(ProtocolError::Reducer(ReducerError::SequenceGap {
                expected: Some(SeqNo::new(11)),
                actual: SeqNo::new(10),
            }))
        );
        assert_eq!(replica.seq(), SeqNo::new(10));
        assert!(replica.snapshot().workspaces.is_empty());

        assert_eq!(
            replica.apply(SeqNo::new(12), &DaemonEvent::WorkspaceUpserted {
                workspace: ws.clone(),
            },),
            Err(ProtocolError::Reducer(ReducerError::SequenceGap {
                expected: Some(SeqNo::new(11)),
                actual: SeqNo::new(12),
            }))
        );
        assert_eq!(replica.seq(), SeqNo::new(10));
        assert!(replica.snapshot().workspaces.is_empty());

        // Exact `11` succeeds and advances `seq`.
        replica.apply(SeqNo::new(11), &DaemonEvent::WorkspaceUpserted {
            workspace: ws,
        })?;
        assert_eq!(replica.seq(), SeqNo::new(11));
        assert_eq!(replica.snapshot().workspaces.len(), 1);

        // `u64::MAX` overflow fails cleanly without wraparound.
        let mut max_replica =
            SequencedSnapshot::try_new(SeqNo::new(u64::MAX), DaemonSnapshot::default())?;
        assert_eq!(
            max_replica.apply(SeqNo::ZERO, &DaemonEvent::WorkspaceRemoved {
                workspace_id: WorkspaceId::from_bytes([1; 16]),
            },),
            Err(ProtocolError::Reducer(ReducerError::SequenceGap {
                expected: None,
                actual: SeqNo::ZERO,
            }))
        );
        Ok(())
    }

    #[test]
    fn enforces_workspace_immutability_duplicate_path_and_open_tab_close_guards()
    -> Result<(), ProtocolError> {
        let mut replica = SequencedSnapshot::try_new(SeqNo::ZERO, DaemonSnapshot::default())?;
        let ws1 = make_workspace(1, "workspace/atc", 0, 0)?;
        replica.apply(SeqNo::new(1), &DaemonEvent::WorkspaceUpserted {
            workspace: ws1.clone(),
        })?;

        // Changing immutable `sub_path` of an existing workspace is rejected atomically.
        let mutated_path = make_workspace(1, "workspace/other", 0, 100)?;
        assert_eq!(
            replica.apply(SeqNo::new(2), &DaemonEvent::WorkspaceUpserted {
                workspace: mutated_path,
            },),
            Err(ProtocolError::Reducer(
                ReducerError::ImmutableWorkspacePathChanged {
                    workspace_id: ws1.workspace_id,
                }
            ))
        );
        assert_eq!(replica.seq(), SeqNo::new(1));

        // Opening a second workspace with the same `sub_path` is rejected.
        let duplicate_subpath = make_workspace(2, "workspace/atc", 50, 50)?;
        assert_eq!(
            replica.apply(SeqNo::new(2), &DaemonEvent::WorkspaceUpserted {
                workspace: duplicate_subpath,
            },),
            Err(ProtocolError::Reducer(
                ReducerError::DuplicateWorkspaceSubPath {
                    sub_path: ws1.sub_path.clone(),
                }
            ))
        );

        // Add a terminal tab, then verify `WorkspaceRemoved` fails while `n_tabs(W) > 0`.
        let term_tab = TabRecord {
            tab_id: TabId::from_bytes([10; 16]),
            workspace_id: ws1.workspace_id,
            title: "Terminal".to_owned(),
            details: TabDetails::Terminal,
            created_at_utc: ts(100)?,
            updated_at_utc: ts(100)?,
        };
        replica.apply(SeqNo::new(2), &DaemonEvent::TabUpserted {
            tab: term_tab.clone(),
        })?;

        assert_eq!(
            replica.apply(SeqNo::new(3), &DaemonEvent::WorkspaceRemoved {
                workspace_id: ws1.workspace_id,
            },),
            Err(ProtocolError::Reducer(ReducerError::WorkspaceHasOpenTabs {
                workspace_id: ws1.workspace_id,
                open_tabs: 1,
            }))
        );

        // Once the tab is closed (`n_tabs(W) == 0`), `WorkspaceRemoved` succeeds.
        replica.apply(SeqNo::new(3), &DaemonEvent::TabRemoved {
            tab_id: term_tab.tab_id,
        })?;
        replica.apply(SeqNo::new(4), &DaemonEvent::WorkspaceRemoved {
            workspace_id: ws1.workspace_id,
        })?;
        assert!(replica.snapshot().workspaces.is_empty());
        Ok(())
    }

    #[test]
    fn agent_turn_lifecycle_keeps_daemon_snapshot_and_agent_tab_snapshot_in_lockstep()
    -> Result<(), ProtocolError> {
        let mut replica = SequencedSnapshot::try_new(SeqNo::ZERO, DaemonSnapshot::default())?;
        let ws = make_workspace(1, "workspace/atc", 0, 0)?;
        replica.apply(SeqNo::new(1), &DaemonEvent::WorkspaceUpserted {
            workspace: ws.clone(),
        })?;

        let tab = make_idle_agent_tab(20, 1, HarnessKind::Opencode, 10)?;
        let tab_id = tab.tab_id;
        replica.apply(SeqNo::new(2), &DaemonEvent::TabUpserted { tab })?;

        let mut agent_view = AgentTabSnapshot {
            tab_id,
            title: NEW_AGENT_TAB_TITLE.to_owned(),
            status: ActivityStatus::Idle,
            prompt_count: 0,
            entries: Vec::new(),
        };

        // Long Unicode first prompt tests 60-scalar-value fallback truncation without UTF-8 panic.
        let long_unicode_prompt = "   \n  Implement ↑123 ↓456 ahead/behind Git summary badges across multi-machine workspaces  \nsecond line";
        let updates = [
            (3_u64, 100_i64, AgentUpdate::TurnStarted {
                entry_id: "u1".to_owned(),
                blocks: vec![PromptBlock::Text {
                    text: long_unicode_prompt.to_owned(),
                }],
                submitted_at_utc: ts(100)?,
            }),
            (4, 110, AgentUpdate::ThoughtDelta {
                entry_id: "th1".to_owned(),
                text_delta: "Checking ".to_owned(),
                is_complete: false,
            }),
            (5, 120, AgentUpdate::ThoughtDelta {
                entry_id: "th1".to_owned(),
                text_delta: "references.".to_owned(),
                is_complete: true,
            }),
            (6, 130, AgentUpdate::ToolCallUpserted {
                tool_call_id: "tc1".to_owned(),
                title: "git rev-list".to_owned(),
                detail: None,
                status: ToolCallStatus::InProgress,
            }),
            (7, 140, AgentUpdate::ToolCallUpserted {
                tool_call_id: "tc1".to_owned(),
                title: "git rev-list".to_owned(),
                detail: Some("2\t0".to_owned()),
                status: ToolCallStatus::Completed,
            }),
            (8, 150, AgentUpdate::AssistantDelta {
                entry_id: "a1".to_owned(),
                markdown_delta: "Implemented ".to_owned(),
            }),
            (9, 160, AgentUpdate::AssistantDelta {
                entry_id: "a1".to_owned(),
                markdown_delta: "cleanly.".to_owned(),
            }),
            (10, 170, AgentUpdate::TitleChanged {
                title: "Git ahead/behind summary".to_owned(),
            }),
            (11, 180, AgentUpdate::TurnFinished),
        ];

        for (seq_raw, time_ms, update) in &updates {
            replica.apply(SeqNo::new(*seq_raw), &DaemonEvent::AgentUpdated {
                tab_id,
                updated_at_utc: ts(*time_ms)?,
                update: update.clone(),
            })?;
            apply_agent_update(&mut agent_view, update)?;

            let recorded_tab = &replica.snapshot().tabs[0];
            assert_eq!(recorded_tab.title, agent_view.title);
            let TabDetails::Agent(meta) = &recorded_tab.details else {
                panic!("expected Agent tab");
            };
            assert_eq!(meta.status, agent_view.status);
            assert_eq!(meta.prompt_count, agent_view.prompt_count);

            if *seq_raw == 3 {
                assert_eq!(
                    agent_view.title.chars().count(),
                    MAX_FALLBACK_AGENT_TITLE_CHARS
                );
                assert!(agent_view.title.ends_with('…'));
                assert_eq!(agent_view.status, ActivityStatus::Working);
            }
        }

        assert_eq!(agent_view.title, "Git ahead/behind summary");
        assert_eq!(agent_view.status, ActivityStatus::Done);
        assert_eq!(agent_view.prompt_count, 1);
        assert_eq!(agent_view.entries.len(), 4);

        // Once `prompt_count >= 1`, resetting back to `Idle` is permanently forbidden.
        assert_eq!(
            apply_agent_update(&mut agent_view, &AgentUpdate::StatusChanged {
                status: ActivityStatus::Idle,
            },),
            Err(ProtocolError::Reducer(ReducerError::InvalidActivityState {
                tab_id,
                prompt_count: 1,
                status: ActivityStatus::Idle,
            }))
        );
        Ok(())
    }

    #[test]
    fn workspace_activity_status_rolls_up_most_recently_updated_non_idle_agent()
    -> Result<(), ProtocolError> {
        let mut replica = SequencedSnapshot::try_new(SeqNo::ZERO, DaemonSnapshot::default())?;
        let ws = make_workspace(1, "workspace/atc", 0, 0)?;
        let ws_id = ws.workspace_id;
        replica.apply(SeqNo::new(1), &DaemonEvent::WorkspaceUpserted {
            workspace: ws,
        })?;

        // 0 tabs -> `Idle`.
        assert_eq!(
            replica.snapshot().workspace_activity_status(ws_id),
            ActivityStatus::Idle
        );

        // Terminal tab + two fresh `Idle` Agent tabs -> still `Idle`.
        let term = TabRecord {
            tab_id: TabId::from_bytes([1; 16]),
            workspace_id: ws_id,
            title: "Terminal".to_owned(),
            details: TabDetails::Terminal,
            created_at_utc: ts(10)?,
            updated_at_utc: ts(10)?,
        };
        let agent_a = make_idle_agent_tab(2, 1, HarnessKind::Agy, 20)?;
        let agent_b = make_idle_agent_tab(3, 1, HarnessKind::Opencode, 30)?;
        let id_a = agent_a.tab_id;
        let id_b = agent_b.tab_id;

        replica.apply(SeqNo::new(2), &DaemonEvent::TabUpserted { tab: term })?;
        replica.apply(SeqNo::new(3), &DaemonEvent::TabUpserted { tab: agent_a })?;
        replica.apply(SeqNo::new(4), &DaemonEvent::TabUpserted { tab: agent_b })?;
        assert_eq!(
            replica.snapshot().workspace_activity_status(ws_id),
            ActivityStatus::Idle
        );

        // Agent A starts working at seq 5 -> workspace becomes `Working`.
        replica.apply(SeqNo::new(5), &DaemonEvent::AgentUpdated {
            tab_id: id_a,
            updated_at_utc: ts(40)?,
            update: AgentUpdate::TurnStarted {
                entry_id: "p1".to_owned(),
                blocks: vec![PromptBlock::Text {
                    text: "task A".to_owned(),
                }],
                submitted_at_utc: ts(40)?,
            },
        })?;
        assert_eq!(
            replica.snapshot().workspace_activity_status(ws_id),
            ActivityStatus::Working
        );

        // Agent B starts at seq 6 and finishes (`Done`) at seq 7 while Agent A is still `Working` (from seq 5).
        // Per Section 5.4.3, `A_latest` has maximal `status_updated_seq` (seq 7 on Agent B), so workspace is `Done`!
        replica.apply(SeqNo::new(6), &DaemonEvent::AgentUpdated {
            tab_id: id_b,
            updated_at_utc: ts(50)?,
            update: AgentUpdate::TurnStarted {
                entry_id: "p2".to_owned(),
                blocks: vec![PromptBlock::Text {
                    text: "task B".to_owned(),
                }],
                submitted_at_utc: ts(50)?,
            },
        })?;
        replica.apply(SeqNo::new(7), &DaemonEvent::AgentUpdated {
            tab_id: id_b,
            updated_at_utc: ts(60)?,
            update: AgentUpdate::TurnFinished,
        })?;
        assert_eq!(
            replica.snapshot().workspace_activity_status(ws_id),
            ActivityStatus::Done
        );

        // Closing Agent B at seq 8 leaves Agent A (`Working` at seq 5) as the sole non-`Idle` tab -> `Working`.
        replica.apply(SeqNo::new(8), &DaemonEvent::TabRemoved { tab_id: id_b })?;
        assert_eq!(
            replica.snapshot().workspace_activity_status(ws_id),
            ActivityStatus::Working
        );

        // Verify `WorkspaceFilesChanged` validates workspace existence.
        let rel = RelFilePath::try_new("Cargo.toml")?;
        replica.apply(SeqNo::new(9), &DaemonEvent::WorkspaceFilesChanged {
            workspace_id: ws_id,
            changed_paths: vec![rel],
            git_changed: false,
        })?;
        Ok(())
    }

    #[test]
    fn fallback_title_collapses_tabs_without_gluing_words_and_upserts_keep_monotonic_timestamps()
    -> Result<(), ProtocolError> {
        let blocks = vec![PromptBlock::Text {
            text: "  fix\t\tthe\x07   framing   bug  ".to_owned(),
        }];
        assert_eq!(
            derive_fallback_agent_title(&blocks),
            Some("fix the framing bug".to_owned())
        );

        let mut replica = SequencedSnapshot::try_new(SeqNo::ZERO, DaemonSnapshot::default())?;
        let ws = make_workspace(1, "workspace/atc", 10, 500)?;
        replica.apply(SeqNo::new(1), &DaemonEvent::WorkspaceUpserted {
            workspace: ws.clone(),
        })?;

        // Refreshing `WorkspaceUpserted` with an older `updated_at_utc` preserves `500`, while
        // mutating `created_at_utc` is rejected.
        let older_refresh = make_workspace(1, "workspace/atc", 10, 200)?;
        replica.apply(SeqNo::new(2), &DaemonEvent::WorkspaceUpserted {
            workspace: older_refresh,
        })?;
        assert_eq!(replica.snapshot().workspaces[0].updated_at_utc, ts(500)?);

        let altered_created = make_workspace(1, "workspace/atc", 99, 600)?;
        assert_eq!(
            replica.apply(SeqNo::new(3), &DaemonEvent::WorkspaceUpserted {
                workspace: altered_created,
            },),
            Err(ProtocolError::Reducer(
                ReducerError::ImmutableWorkspacePathChanged {
                    workspace_id: ws.workspace_id,
                }
            ))
        );
        Ok(())
    }

    #[test]
    fn validate_snapshot_rejects_duplicates_orphans_and_bad_agent_states()
    -> Result<(), ProtocolError> {
        let ws1 = make_workspace(1, "workspace/atc", 0, 0)?;
        let ws1_dup_id = make_workspace(1, "workspace/other", 10, 10)?;
        let ws2_dup_path = make_workspace(2, "workspace/atc", 10, 10)?;

        assert_eq!(
            validate_snapshot(&DaemonSnapshot {
                configured_harnesses: Vec::new(),
                workspaces: vec![ws1.clone(), ws1_dup_id],
                tabs: Vec::new(),
            }),
            Err(ProtocolError::Reducer(ReducerError::DuplicateWorkspaceId {
                workspace_id: ws1.workspace_id,
            }))
        );

        assert_eq!(
            validate_snapshot(&DaemonSnapshot {
                configured_harnesses: Vec::new(),
                workspaces: vec![ws1.clone(), ws2_dup_path],
                tabs: Vec::new(),
            }),
            Err(ProtocolError::Reducer(
                ReducerError::DuplicateWorkspaceSubPath {
                    sub_path: ws1.sub_path.clone(),
                }
            ))
        );

        let tab_a = make_idle_agent_tab(10, 1, HarnessKind::Agy, 20)?;
        assert_eq!(
            validate_snapshot(&DaemonSnapshot {
                configured_harnesses: Vec::new(),
                workspaces: vec![ws1.clone()],
                tabs: vec![tab_a.clone(), tab_a],
            }),
            Err(ProtocolError::Reducer(ReducerError::DuplicateTabId {
                tab_id: TabId::from_bytes([10; 16]),
            }))
        );

        let orphan_tab = make_idle_agent_tab(11, 99, HarnessKind::Agy, 20)?;
        assert_eq!(
            validate_snapshot(&DaemonSnapshot {
                configured_harnesses: Vec::new(),
                workspaces: vec![ws1.clone()],
                tabs: vec![orphan_tab],
            }),
            Err(ProtocolError::Reducer(ReducerError::WorkspaceNotFound {
                workspace_id: WorkspaceId::from_bytes([99; 16]),
            }))
        );

        let mut bad_working_zero_prompts = make_idle_agent_tab(12, 1, HarnessKind::Agy, 20)?;
        if let TabDetails::Agent(meta) = &mut bad_working_zero_prompts.details {
            meta.status = ActivityStatus::Working;
        }
        assert_eq!(
            validate_snapshot(&DaemonSnapshot {
                configured_harnesses: Vec::new(),
                workspaces: vec![ws1.clone()],
                tabs: vec![bad_working_zero_prompts],
            }),
            Err(ProtocolError::Reducer(ReducerError::InvalidActivityState {
                tab_id: TabId::from_bytes([12; 16]),
                prompt_count: 0,
                status: ActivityStatus::Working,
            }))
        );

        let mut bad_idle_custom_title = make_idle_agent_tab(13, 1, HarnessKind::Agy, 20)?;
        bad_idle_custom_title.title = "Renamed before prompt".to_owned();
        assert_eq!(
            validate_snapshot(&DaemonSnapshot {
                configured_harnesses: Vec::new(),
                workspaces: vec![ws1],
                tabs: vec![bad_idle_custom_title],
            }),
            Err(ProtocolError::Reducer(
                ReducerError::InvalidIdleAgentTitle {
                    tab_id: TabId::from_bytes([13; 16]),
                }
            ))
        );
        Ok(())
    }

    #[test]
    fn rejected_tab_upserts_and_agent_updates_preserve_snapshot_and_sequence()
    -> Result<(), ProtocolError> {
        let ws1 = make_workspace(1, "workspace/atc", 0, 100)?;
        let ws2 = make_workspace(2, "workspace/dotfiles", 0, 100)?;
        let term_tab = TabRecord {
            tab_id: TabId::from_bytes([10; 16]),
            workspace_id: ws1.workspace_id,
            title: "Terminal".to_owned(),
            details: TabDetails::Terminal,
            created_at_utc: ts(20)?,
            updated_at_utc: ts(20)?,
        };
        let agent_tab = TabRecord {
            tab_id: TabId::from_bytes([20; 16]),
            workspace_id: ws1.workspace_id,
            title: "Completed task".to_owned(),
            details: TabDetails::Agent(AgentTabMeta {
                harness: HarnessKind::Agy,
                acp_session_id: Some("sess-20".to_owned()),
                status: ActivityStatus::Done,
                prompt_count: 2,
                status_updated_seq: SeqNo::new(5),
                status_updated_at_utc: ts(100)?,
            }),
            created_at_utc: ts(30)?,
            updated_at_utc: ts(100)?,
        };

        let mut replica = SequencedSnapshot::try_new(SeqNo::new(5), DaemonSnapshot {
            configured_harnesses: vec![HarnessKind::Agy, HarnessKind::Opencode],
            workspaces: vec![ws1.clone(), ws2.clone()],
            tabs: vec![term_tab.clone(), agent_tab.clone()],
        })?;
        let baseline = replica.clone();

        // 1. Unknown workspace on `TabUpserted`.
        let mut unknown_ws_tab = term_tab.clone();
        unknown_ws_tab.tab_id = TabId::from_bytes([30; 16]);
        unknown_ws_tab.workspace_id = WorkspaceId::from_bytes([99; 16]);

        // 2. Changing an existing tab's `workspace_id`.
        let mut moved_ws_tab = agent_tab.clone();
        moved_ws_tab.workspace_id = ws2.workspace_id;

        // 3. Changing an existing tab's `created_at_utc`.
        let mut altered_created_tab = agent_tab.clone();
        altered_created_tab.created_at_utc = ts(999)?;

        // 4. Changing a `Terminal` tab into an `Agent` tab.
        let mut term_to_agent = make_idle_agent_tab(10, 1, HarnessKind::Agy, 20)?;
        term_to_agent.created_at_utc = term_tab.created_at_utc.clone();

        // 5. Changing an `Agent` tab into a `Terminal` tab.
        let mut agent_to_term = agent_tab.clone();
        agent_to_term.details = TabDetails::Terminal;

        // 6. Changing an `Agent` tab's `harness` (`Agy` -> `Opencode`).
        let mut swapped_harness = agent_tab.clone();
        if let TabDetails::Agent(meta) = &mut swapped_harness.details {
            meta.harness = HarnessKind::Opencode;
        }

        // 7. Decreasing `prompt_count` (`2` -> `1`).
        let mut decreased_prompts = agent_tab.clone();
        if let TabDetails::Agent(meta) = &mut decreased_prompts.details {
            meta.prompt_count = 1;
        }

        // 8. Regressing `status_updated_seq` (`5` -> `4`).
        let mut regressed_status_seq = agent_tab.clone();
        if let TabDetails::Agent(meta) = &mut regressed_status_seq.details {
            meta.status_updated_seq = SeqNo::new(4);
        }

        // 9. Changing `status` (`Done` -> `Working`) without advancing `status_updated_seq` (`5`).
        let mut unadvanced_status_seq = agent_tab.clone();
        if let TabDetails::Agent(meta) = &mut unadvanced_status_seq.details {
            meta.status = ActivityStatus::Working;
        }

        let invalid_events: Vec<(DaemonEvent, ReducerError)> = vec![
            (
                DaemonEvent::TabUpserted {
                    tab: unknown_ws_tab,
                },
                ReducerError::WorkspaceNotFound {
                    workspace_id: WorkspaceId::from_bytes([99; 16]),
                },
            ),
            (
                DaemonEvent::TabUpserted { tab: moved_ws_tab },
                ReducerError::ImmutableTabIdentityChanged {
                    tab_id: agent_tab.tab_id,
                },
            ),
            (
                DaemonEvent::TabUpserted {
                    tab: altered_created_tab,
                },
                ReducerError::ImmutableTabIdentityChanged {
                    tab_id: agent_tab.tab_id,
                },
            ),
            (
                DaemonEvent::TabUpserted { tab: term_to_agent },
                ReducerError::ImmutableTabIdentityChanged {
                    tab_id: term_tab.tab_id,
                },
            ),
            (
                DaemonEvent::TabUpserted { tab: agent_to_term },
                ReducerError::ImmutableTabIdentityChanged {
                    tab_id: agent_tab.tab_id,
                },
            ),
            (
                DaemonEvent::TabUpserted {
                    tab: swapped_harness,
                },
                ReducerError::ImmutableTabIdentityChanged {
                    tab_id: agent_tab.tab_id,
                },
            ),
            (
                DaemonEvent::TabUpserted {
                    tab: decreased_prompts,
                },
                ReducerError::InvalidPromptCountProgression {
                    tab_id: agent_tab.tab_id,
                },
            ),
            (
                DaemonEvent::TabUpserted {
                    tab: regressed_status_seq,
                },
                ReducerError::InvalidStatusSequenceProgression {
                    tab_id: agent_tab.tab_id,
                    previous: SeqNo::new(5),
                    next: SeqNo::new(4),
                },
            ),
            (
                DaemonEvent::TabUpserted {
                    tab: unadvanced_status_seq,
                },
                ReducerError::InvalidStatusSequenceProgression {
                    tab_id: agent_tab.tab_id,
                    previous: SeqNo::new(5),
                    next: SeqNo::new(5),
                },
            ),
            (
                DaemonEvent::AgentUpdated {
                    tab_id: term_tab.tab_id,
                    updated_at_utc: ts(200)?,
                    update: AgentUpdate::TurnFinished,
                },
                ReducerError::NotAnAgentTab {
                    tab_id: term_tab.tab_id,
                },
            ),
            (
                DaemonEvent::AgentUpdated {
                    tab_id: TabId::from_bytes([88; 16]),
                    updated_at_utc: ts(200)?,
                    update: AgentUpdate::TurnFinished,
                },
                ReducerError::TabNotFound {
                    tab_id: TabId::from_bytes([88; 16]),
                },
            ),
        ];

        for (event, expected_err) in invalid_events {
            assert_eq!(
                replica.apply(SeqNo::new(6), &event),
                Err(ProtocolError::Reducer(expected_err)),
                "unexpected result for rejected event {event:?}"
            );
            assert_eq!(
                replica, baseline,
                "rejected event {event:?} mutated snapshot or sequence counter"
            );
        }
        Ok(())
    }

    #[derive(Clone, Debug)]
    enum ReducerOp {
        UpsertWorkspace {
            ws_slot: u8,
            path_slot: u8,
            ts_ms: i64,
        },
        RemoveWorkspace {
            ws_slot: u8,
        },
        UpsertTerminalTab {
            tab_slot: u8,
            ws_slot: u8,
            title_slot: u8,
            ts_ms: i64,
        },
        UpsertAgentTab {
            tab_slot: u8,
            ws_slot: u8,
            ts_ms: i64,
        },
        RemoveTab {
            tab_slot: u8,
        },
        AgentTurnStart {
            tab_slot: u8,
            ts_ms: i64,
        },
        AgentTurnFinish {
            tab_slot: u8,
            ts_ms: i64,
        },
        AgentTitleChange {
            tab_slot: u8,
            title_slot: u8,
            ts_ms: i64,
        },
        SequenceGap {
            delta: u64,
            ws_slot: u8,
        },
    }

    fn arb_reducer_op() -> impl proptest::strategy::Strategy<Value = ReducerOp> {
        use proptest::prelude::*;
        prop_oneof![
            (0_u8..4, 0_u8..4, 1_000_i64..20_000).prop_map(|(ws_slot, path_slot, ts_ms)| {
                ReducerOp::UpsertWorkspace {
                    ws_slot,
                    path_slot,
                    ts_ms,
                }
            }),
            (0_u8..4).prop_map(|ws_slot| ReducerOp::RemoveWorkspace { ws_slot }),
            (0_u8..6, 0_u8..4, 0_u8..4, 1_000_i64..20_000).prop_map(
                |(tab_slot, ws_slot, title_slot, ts_ms)| ReducerOp::UpsertTerminalTab {
                    tab_slot,
                    ws_slot,
                    title_slot,
                    ts_ms,
                }
            ),
            (0_u8..6, 0_u8..4, 1_000_i64..20_000).prop_map(|(tab_slot, ws_slot, ts_ms)| {
                ReducerOp::UpsertAgentTab {
                    tab_slot,
                    ws_slot,
                    ts_ms,
                }
            }),
            (0_u8..6).prop_map(|tab_slot| ReducerOp::RemoveTab { tab_slot }),
            (0_u8..6, 1_000_i64..20_000)
                .prop_map(|(tab_slot, ts_ms)| { ReducerOp::AgentTurnStart { tab_slot, ts_ms } }),
            (0_u8..6, 1_000_i64..20_000)
                .prop_map(|(tab_slot, ts_ms)| { ReducerOp::AgentTurnFinish { tab_slot, ts_ms } }),
            (0_u8..6, 0_u8..4, 1_000_i64..20_000).prop_map(|(tab_slot, title_slot, ts_ms)| {
                ReducerOp::AgentTitleChange {
                    tab_slot,
                    title_slot,
                    ts_ms,
                }
            }),
            (2_u64..8, 0_u8..4)
                .prop_map(|(delta, ws_slot)| { ReducerOp::SequenceGap { delta, ws_slot } }),
        ]
    }

    proptest::proptest! {
        #[test]
        fn sequenced_snapshot_preserves_all_invariants_and_atomicity_on_arbitrary_event_streams(
            ops in proptest::collection::vec(arb_reducer_op(), 1..48),
        ) {
            let mut replica = SequencedSnapshot::default();
            for (step_idx, op) in ops.into_iter().enumerate() {
                let before = replica.clone();
                let next_seq = replica
                    .seq()
                    .next()
                    .ok_or_else(|| proptest::test_runner::TestCaseError::fail("seq overflow"))?;

                let (recv_seq, event) = match op {
                    ReducerOp::UpsertWorkspace { ws_slot, path_slot, ts_ms } => {
                        let sub = HomeSubPath::try_new(&format!("ws/dir-{path_slot}"))
                            .map_err(|e| proptest::test_runner::TestCaseError::fail(e.to_string()))?;
                        let t = UtcTimestamp::from_unix_millis(ts_ms)
                            .map_err(|e| proptest::test_runner::TestCaseError::fail(e.to_string()))?;
                        (next_seq, DaemonEvent::WorkspaceUpserted {
                            workspace: WorkspaceRecord {
                                workspace_id: WorkspaceId::from_bytes([ws_slot + 1; 16]),
                                sub_path: sub,
                                git_summary: None,
                                created_at_utc: t.clone(),
                                updated_at_utc: t,
                            },
                        })
                    },
                    ReducerOp::RemoveWorkspace { ws_slot } => (next_seq, DaemonEvent::WorkspaceRemoved {
                        workspace_id: WorkspaceId::from_bytes([ws_slot + 1; 16]),
                    }),
                    ReducerOp::UpsertTerminalTab { tab_slot, ws_slot, title_slot, ts_ms } => {
                        let t = UtcTimestamp::from_unix_millis(ts_ms)
                            .map_err(|e| proptest::test_runner::TestCaseError::fail(e.to_string()))?;
                        (next_seq, DaemonEvent::TabUpserted {
                            tab: TabRecord {
                                tab_id: TabId::from_bytes([tab_slot + 10; 16]),
                                workspace_id: WorkspaceId::from_bytes([ws_slot + 1; 16]),
                                title: format!("term-{title_slot}"),
                                details: TabDetails::Terminal,
                                created_at_utc: t.clone(),
                                updated_at_utc: t,
                            },
                        })
                    },
                    ReducerOp::UpsertAgentTab { tab_slot, ws_slot, ts_ms } => {
                        let t = UtcTimestamp::from_unix_millis(ts_ms)
                            .map_err(|e| proptest::test_runner::TestCaseError::fail(e.to_string()))?;
                        (next_seq, DaemonEvent::TabUpserted {
                            tab: TabRecord {
                                tab_id: TabId::from_bytes([tab_slot + 10; 16]),
                                workspace_id: WorkspaceId::from_bytes([ws_slot + 1; 16]),
                                title: NEW_AGENT_TAB_TITLE.to_owned(),
                                details: TabDetails::Agent(AgentTabMeta {
                                    harness: HarnessKind::Agy,
                                    acp_session_id: None,
                                    status: ActivityStatus::Idle,
                                    prompt_count: 0,
                                    status_updated_seq: next_seq,
                                    status_updated_at_utc: t.clone(),
                                }),
                                created_at_utc: t.clone(),
                                updated_at_utc: t,
                            },
                        })
                    },
                    ReducerOp::RemoveTab { tab_slot } => (next_seq, DaemonEvent::TabRemoved {
                        tab_id: TabId::from_bytes([tab_slot + 10; 16]),
                    }),
                    ReducerOp::AgentTurnStart { tab_slot, ts_ms } => {
                        let t = UtcTimestamp::from_unix_millis(ts_ms)
                            .map_err(|e| proptest::test_runner::TestCaseError::fail(e.to_string()))?;
                        (next_seq, DaemonEvent::AgentUpdated {
                            tab_id: TabId::from_bytes([tab_slot + 10; 16]),
                            updated_at_utc: t.clone(),
                            update: AgentUpdate::TurnStarted {
                                entry_id: format!("u-{step_idx}"),
                                blocks: vec![PromptBlock::Text {
                                    text: format!("Prompt {step_idx}"),
                                }],
                                submitted_at_utc: t,
                            },
                        })
                    },
                    ReducerOp::AgentTurnFinish { tab_slot, ts_ms } => {
                        let t = UtcTimestamp::from_unix_millis(ts_ms)
                            .map_err(|e| proptest::test_runner::TestCaseError::fail(e.to_string()))?;
                        (next_seq, DaemonEvent::AgentUpdated {
                            tab_id: TabId::from_bytes([tab_slot + 10; 16]),
                            updated_at_utc: t,
                            update: AgentUpdate::TurnFinished,
                        })
                    },
                    ReducerOp::AgentTitleChange { tab_slot, title_slot, ts_ms } => {
                        let t = UtcTimestamp::from_unix_millis(ts_ms)
                            .map_err(|e| proptest::test_runner::TestCaseError::fail(e.to_string()))?;
                        (next_seq, DaemonEvent::AgentUpdated {
                            tab_id: TabId::from_bytes([tab_slot + 10; 16]),
                            updated_at_utc: t,
                            update: AgentUpdate::TitleChanged {
                                title: format!("Agent title {title_slot}"),
                            },
                        })
                    },
                    ReducerOp::SequenceGap { delta, ws_slot } => (
                        SeqNo::new(before.seq().get().saturating_add(delta)),
                        DaemonEvent::WorkspaceRemoved {
                            workspace_id: WorkspaceId::from_bytes([ws_slot + 1; 16]),
                        },
                    ),
                };

                match replica.apply(recv_seq, &event) {
                    Ok(()) => {
                        proptest::prop_assert_eq!(replica.seq(), recv_seq);
                        proptest::prop_assert_eq!(validate_snapshot(replica.snapshot()), Ok(()));
                    },
                    Err(_) => {
                        // Failed mutations must leave snapshot and sequence number untouched.
                        proptest::prop_assert_eq!(&replica, &before);
                    },
                }
            }
        }
    }
}
