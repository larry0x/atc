pub mod client;
pub mod codec;
pub mod flow;
pub mod holder;
pub mod tab;

pub use crate::acp::{
    client::{AcpHolderClient, AcpHolderReader, AcpHolderWriter},
    codec::{
        ACP_CLIENT_NAME, ACP_CLIENT_VERSION, AcpCodecError, AcpJsonRpcDecoder, IncomingAcpMessage,
        IncomingAcpResponse, MAX_ACP_LINE_BYTES, build_auto_permission_response,
        build_initialize_request, encode_cancel_notification, encode_error_response,
        encode_initialize_request, encode_new_session_request, encode_permission_response,
        encode_prompt_request, parse_agent_response, parse_initialize_response,
        parse_new_session_response, parse_prompt_response, prompt_blocks_to_acp_content,
        select_permission_outcome,
    },
    flow::{
        ACP_CMD_TAG_CANCEL_TURN, ACP_CMD_TAG_GET_STATE, ACP_CMD_TAG_SEND_PROMPT,
        ACP_CMD_TAG_SHUTDOWN, ACP_EVT_TAG_AGENT_UPDATED, ACP_EVT_TAG_COMMAND_RESULT,
        ACP_EVT_TAG_HARNESS_EXITED, ACP_EVT_TAG_HELLO, ACP_EVT_TAG_STATE_SNAPSHOT,
        AcpHolderCommand, AcpHolderEvent, AcpHolderHello, AcpHolderRequestId,
        decode_acp_holder_command, decode_acp_holder_event, encode_acp_holder_command,
        encode_acp_holder_command_parts, encode_acp_holder_event, encode_acp_holder_event_parts,
    },
    holder::{
        AcpHolderLaunchSpec, AsyncHolderSpawnError, AsyncSpawnedAcpHolder, BoundedStderrRing,
        DEFAULT_ACP_HANDSHAKE_TIMEOUT, DEFAULT_ACP_HOLDER_READINESS_TIMEOUT,
        DEFAULT_ACP_SHUTDOWN_GRACE_TIMEOUT, MAX_STDERR_RING_BYTES, run_acp_child_exec_from_json,
        run_acp_holder_from_spec_json, run_acp_holder_process, spawn_acp_holder_async,
    },
    tab::{
        ACP_HOLDER_RECONNECT_INITIAL_BACKOFF, ACP_HOLDER_RECONNECT_MAX_BACKOFF, AcpCloseHandoff,
        AcpHelloEffects, AcpSupervisorCmd, AcpSupervisorEvent, ActiveAgentTab,
        AgentStartupReattachOutcome, AgentTabPhase, CloseAcpHolderPlan, ClosingAgentTab,
        CreatingAgentTab, MAX_PENDING_AGENT_PROMPT_BYTES, MAX_PENDING_AGENT_REQUESTS,
        PendingAgentRequest, STARTUP_REATTACH_DEADLINE, cleanup_agent_tab_artifacts,
        reattach_persisted_agent_tabs_in_parallel, spawn_acp_holder_supervisor,
        terminate_acp_holder_and_cleanup,
    },
};
use {
    agent_client_protocol_schema::v1::{
        ContentBlock, EmbeddedResourceResource, SessionNotification, SessionUpdate,
        ToolCall as AcpToolCall, ToolCallContent, ToolCallStatus as AcpToolCallStatus,
        ToolCallUpdate as AcpToolCallUpdate, ToolKind,
    },
    atc_protocol::{
        ActivityStatus, AgentTabSnapshot, AgentUpdate, NEW_AGENT_TAB_TITLE, PromptBlock,
        ProtocolError, TabId, ToolCallStatus, UtcTimestamp, apply_agent_update,
    },
    std::collections::HashMap,
    thiserror::Error,
};

/// Errors produced by [`AcpTranscriptTranslator`] while reducing ACP session events into
/// `atc_protocol` updates.
#[derive(Debug, Error)]
pub enum AcpTranslatorError {
    #[error("cannot start a new Agent turn while another turn is already active")]
    TurnAlreadyActive,

    #[error("protocol reducer rejected translated Agent update: {source}")]
    Reducer {
        #[from]
        source: ProtocolError,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ActiveSegment {
    None,
    Thought {
        entry_id: String,
        acp_message_id: Option<String>,
    },
    Assistant {
        entry_id: String,
        acp_message_id: Option<String>,
    },
}

/// Pure, sans-I/O translator from ACP turn lifecycle events and `session/update` notifications into
/// canonical [`AgentUpdate`] sequences while maintaining an authoritative [`AgentTabSnapshot`] in
/// lockstep via [`atc_protocol::apply_agent_update`].
#[derive(Clone, Debug)]
pub struct AcpTranscriptTranslator {
    snapshot: AgentTabSnapshot,
    next_entry_seq: u64,
    active_segment: ActiveSegment,
    tool_calls: HashMap<String, AcpToolCall>,
}

impl AcpTranscriptTranslator {
    /// Initializes a fresh `Idle` Agent tab translator titled `"New agent"` with `prompt_count = 0`.
    pub fn new(tab_id: TabId) -> Self {
        Self {
            snapshot: AgentTabSnapshot {
                tab_id,
                title: NEW_AGENT_TAB_TITLE.to_owned(),
                status: ActivityStatus::Idle,
                prompt_count: 0,
                entries: Vec::new(),
            },
            next_entry_seq: 1,
            active_segment: ActiveSegment::None,
            tool_calls: HashMap::new(),
        }
    }

    pub const fn tab_id(&self) -> TabId {
        self.snapshot.tab_id
    }

    pub const fn snapshot(&self) -> &AgentTabSnapshot {
        &self.snapshot
    }

    pub const fn status(&self) -> ActivityStatus {
        self.snapshot.status
    }

    pub const fn prompt_count(&self) -> u64 {
        self.snapshot.prompt_count
    }

    /// Starts a new prompt turn (`Idle | Done -> Working`), rejecting concurrent turns atomically
    /// with [`AcpTranslatorError::TurnAlreadyActive`].
    pub fn begin_turn(
        &mut self,
        blocks: &[PromptBlock],
        submitted_at_utc: &UtcTimestamp,
    ) -> Result<Vec<AgentUpdate>, AcpTranslatorError> {
        if self.snapshot.status == ActivityStatus::Working {
            return Err(AcpTranslatorError::TurnAlreadyActive);
        }

        let mut updates = Vec::new();
        self.close_open_thought(&mut updates)?;
        self.active_segment = ActiveSegment::None;

        let entry_id = self.alloc_entry_id();
        self.emit(
            AgentUpdate::TurnStarted {
                entry_id,
                blocks: blocks.to_vec(),
                submitted_at_utc: submitted_at_utc.clone(),
            },
            &mut updates,
        )?;
        Ok(updates)
    }

    /// Translates one ACP [`SessionNotification`] into zero or more [`AgentUpdate`]s.
    pub fn apply_session_notification(
        &mut self,
        notification: &SessionNotification,
    ) -> Result<Vec<AgentUpdate>, AcpTranslatorError> {
        self.apply_session_update(&notification.update)
    }

    /// Translates one ACP [`SessionUpdate`] into zero or more [`AgentUpdate`]s.
    ///
    /// Pre-first-prompt updates (`prompt_count == 0`) are suppressed so `Idle` and `"New agent"`
    /// invariants in `atc-protocol` never fail.
    pub fn apply_session_update(
        &mut self,
        update: &SessionUpdate,
    ) -> Result<Vec<AgentUpdate>, AcpTranslatorError> {
        if self.snapshot.prompt_count == 0 {
            return Ok(Vec::new());
        }

        let mut updates = Vec::new();
        match update {
            SessionUpdate::AgentThoughtChunk(chunk) => {
                let Some(text) = extract_chunk_text(&chunk.content) else {
                    return Ok(updates);
                };
                let incoming_msg_id = chunk.message_id.as_ref().map(|id| id.0.as_ref());
                let entry_id = match &self.active_segment {
                    ActiveSegment::Thought {
                        entry_id,
                        acp_message_id,
                    } if acp_message_id.as_deref() == incoming_msg_id => entry_id.clone(),
                    _ => {
                        self.close_open_thought(&mut updates)?;
                        let entry_id = self.alloc_entry_id();
                        self.active_segment = ActiveSegment::Thought {
                            entry_id: entry_id.clone(),
                            acp_message_id: incoming_msg_id.map(str::to_owned),
                        };
                        entry_id
                    },
                };
                self.emit(
                    AgentUpdate::ThoughtDelta {
                        entry_id,
                        text_delta: text.to_owned(),
                        is_complete: false,
                    },
                    &mut updates,
                )?;
            },

            SessionUpdate::AgentMessageChunk(chunk) => {
                let Some(text) = extract_chunk_text(&chunk.content) else {
                    return Ok(updates);
                };
                let incoming_msg_id = chunk.message_id.as_ref().map(|id| id.0.as_ref());
                let entry_id = match &self.active_segment {
                    ActiveSegment::Assistant {
                        entry_id,
                        acp_message_id,
                    } if acp_message_id.as_deref() == incoming_msg_id => entry_id.clone(),
                    _ => {
                        self.close_open_thought(&mut updates)?;
                        let entry_id = self.alloc_entry_id();
                        self.active_segment = ActiveSegment::Assistant {
                            entry_id: entry_id.clone(),
                            acp_message_id: incoming_msg_id.map(str::to_owned),
                        };
                        entry_id
                    },
                };
                self.emit(
                    AgentUpdate::AssistantDelta {
                        entry_id,
                        markdown_delta: text.to_owned(),
                    },
                    &mut updates,
                )?;
            },

            SessionUpdate::ToolCall(tool_call) => {
                self.close_open_thought(&mut updates)?;
                self.active_segment = ActiveSegment::None;

                let id = tool_call.tool_call_id.0.to_string();
                let projected = project_tool_call(tool_call);
                self.tool_calls.insert(id, tool_call.clone());
                self.emit(projected, &mut updates)?;
            },

            SessionUpdate::ToolCallUpdate(tool_call_update) => {
                self.close_open_thought(&mut updates)?;
                self.active_segment = ActiveSegment::None;

                let merged = self.merge_tool_call_update(tool_call_update);
                let projected = project_tool_call(&merged);
                self.emit(projected, &mut updates)?;
            },

            SessionUpdate::SessionInfoUpdate(info) => {
                // Out-of-band title metadata must not fracture an active Thought or Assistant run.
                if let Some(raw_title) = info.title.value()
                    && let Some(sanitized) = sanitize_single_line_title(raw_title)
                    && sanitized != self.snapshot.title
                {
                    self.emit(AgentUpdate::TitleChanged { title: sanitized }, &mut updates)?;
                }
            },

            // Non-transcript session updates are cleanly ignored in version 1.
            _ => {},
        }

        Ok(updates)
    }

    /// Finalizes the active prompt turn (`Working -> Done`), closing any open `Thought` entry.
    ///
    /// Returns an empty update vector if no turn is currently active (`Idle` or already `Done`).
    pub fn finish_turn(&mut self) -> Result<Vec<AgentUpdate>, AcpTranslatorError> {
        if self.snapshot.status != ActivityStatus::Working {
            return Ok(Vec::new());
        }

        let mut updates = Vec::new();
        self.close_open_thought(&mut updates)?;
        self.active_segment = ActiveSegment::None;
        self.emit(AgentUpdate::TurnFinished, &mut updates)?;
        Ok(updates)
    }

    /// Handles unexpected harness process exit after `CreateAgentTab` has completed.
    ///
    /// Closes any open `Thought` entry and, if a turn is currently `Working`, emits `TurnFinished`
    /// (`Working -> Done`). Emits zero updates when `Idle` or when already `Done` with no open
    /// `Thought` entry.
    pub fn on_harness_exited(&mut self) -> Result<Vec<AgentUpdate>, AcpTranslatorError> {
        let mut updates = Vec::new();
        self.close_open_thought(&mut updates)?;
        self.active_segment = ActiveSegment::None;
        if self.snapshot.status == ActivityStatus::Working {
            self.emit(AgentUpdate::TurnFinished, &mut updates)?;
        }
        Ok(updates)
    }

    fn alloc_entry_id(&mut self) -> String {
        let seq = self.next_entry_seq;
        self.next_entry_seq = self.next_entry_seq.saturating_add(1);
        format!("entry-{seq}")
    }

    fn close_open_thought(
        &mut self,
        updates: &mut Vec<AgentUpdate>,
    ) -> Result<(), AcpTranslatorError> {
        if let ActiveSegment::Thought { entry_id, .. } =
            std::mem::replace(&mut self.active_segment, ActiveSegment::None)
        {
            self.emit(
                AgentUpdate::ThoughtDelta {
                    entry_id,
                    text_delta: String::new(),
                    is_complete: true,
                },
                updates,
            )?;
        }
        Ok(())
    }

    fn emit(
        &mut self,
        update: AgentUpdate,
        updates: &mut Vec<AgentUpdate>,
    ) -> Result<(), AcpTranslatorError> {
        apply_agent_update(&mut self.snapshot, &update)?;
        updates.push(update);
        Ok(())
    }

    fn merge_tool_call_update(&mut self, update: &AcpToolCallUpdate) -> AcpToolCall {
        let id = update.tool_call_id.0.to_string();
        if let Some(existing) = self.tool_calls.get_mut(&id) {
            existing.update(update.fields.clone());
            existing.clone()
        } else {
            let fallback_title = update
                .fields
                .title
                .as_deref()
                .filter(|title| !title.trim().is_empty())
                .or_else(|| {
                    update
                        .fields
                        .name
                        .as_deref()
                        .filter(|name| !name.trim().is_empty())
                })
                .map(str::to_owned)
                .unwrap_or_else(|| default_tool_title(update.fields.kind));
            let mut synthetic = AcpToolCall::new(update.tool_call_id.clone(), fallback_title);
            synthetic.update(update.fields.clone());
            self.tool_calls.insert(id, synthetic.clone());
            synthetic
        }
    }
}

fn extract_chunk_text(content: &ContentBlock) -> Option<&str> {
    let text = match content {
        ContentBlock::Text(text) => text.text.as_str(),
        ContentBlock::Resource(embedded) => match &embedded.resource {
            EmbeddedResourceResource::TextResourceContents(text) => text.text.as_str(),
            _ => return None,
        },
        _ => return None,
    };
    if text.is_empty() {
        None
    } else {
        Some(text)
    }
}

fn map_tool_call_status(status: AcpToolCallStatus) -> ToolCallStatus {
    match status {
        AcpToolCallStatus::Pending => ToolCallStatus::Pending,
        AcpToolCallStatus::InProgress => ToolCallStatus::InProgress,
        AcpToolCallStatus::Completed => ToolCallStatus::Completed,
        AcpToolCallStatus::Failed => ToolCallStatus::Failed,
        _ => ToolCallStatus::InProgress,
    }
}

fn default_tool_title(kind: Option<ToolKind>) -> String {
    match kind {
        Some(ToolKind::Read) => "Read".to_owned(),
        Some(ToolKind::Edit) => "Edit".to_owned(),
        Some(ToolKind::Delete) => "Delete".to_owned(),
        Some(ToolKind::Move) => "Move".to_owned(),
        Some(ToolKind::Search) => "Search".to_owned(),
        Some(ToolKind::Execute) => "Execute".to_owned(),
        Some(ToolKind::Think) => "Think".to_owned(),
        Some(ToolKind::Fetch) => "Fetch".to_owned(),
        Some(ToolKind::SwitchMode) => "Switch mode".to_owned(),
        _ => "Tool call".to_owned(),
    }
}

fn project_tool_call(tool_call: &AcpToolCall) -> AgentUpdate {
    let title = if !tool_call.title.trim().is_empty() {
        tool_call.title.clone()
    } else if let Some(name) = tool_call
        .name
        .as_deref()
        .filter(|name| !name.trim().is_empty())
    {
        name.to_owned()
    } else {
        default_tool_title(Some(tool_call.kind))
    };

    AgentUpdate::ToolCallUpserted {
        tool_call_id: tool_call.tool_call_id.0.to_string(),
        title,
        detail: extract_tool_call_detail(tool_call),
        status: map_tool_call_status(tool_call.status),
    }
}

fn extract_tool_call_detail(tool_call: &AcpToolCall) -> Option<String> {
    let mut content_parts = Vec::new();
    for item in &tool_call.content {
        match item {
            ToolCallContent::Content(content) => {
                if let Some(text) = extract_chunk_text(&content.content) {
                    content_parts.push(text.to_owned());
                } else if let ContentBlock::ResourceLink(link) = &content.content {
                    content_parts.push(link.uri.clone());
                }
            },
            ToolCallContent::Diff(diff) => {
                let header = match &diff.old_text {
                    Some(_) => format!("diff {}", diff.path.display()),
                    None => format!("new file {}", diff.path.display()),
                };
                if diff.new_text.is_empty() {
                    content_parts.push(header);
                } else {
                    content_parts.push(format!("{header}\n{}", diff.new_text));
                }
            },
            ToolCallContent::Terminal(terminal) => {
                content_parts.push(format!("terminal: {}", terminal.terminal_id));
            },
            ToolCallContent::Session(session) => {
                content_parts.push(format!("session: {}", session.session_id));
            },
            _ => {},
        }
    }
    if !content_parts.is_empty() {
        return Some(content_parts.join("\n"));
    }

    if let Some(raw_output) = tool_call.raw_output.as_ref().and_then(format_json_detail) {
        return Some(raw_output);
    }

    if !tool_call.locations.is_empty() {
        let locations = tool_call
            .locations
            .iter()
            .map(|loc| match loc.line {
                Some(line) => format!("{}:{line}", loc.path.display()),
                None => loc.path.display().to_string(),
            })
            .collect::<Vec<_>>()
            .join(", ");
        if !locations.is_empty() {
            return Some(locations);
        }
    }

    tool_call.raw_input.as_ref().and_then(format_json_detail)
}

fn format_json_detail(value: &serde_json::Value) -> Option<String> {
    match value {
        serde_json::Value::Null => None,
        serde_json::Value::String(s) => {
            if s.is_empty() {
                None
            } else {
                Some(s.clone())
            }
        },
        other => serde_json::to_string(other).ok(),
    }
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

#[cfg(test)]
mod tests {
    use {
        super::*,
        agent_client_protocol_schema::{
            MaybeUndefined,
            v1::{
                AvailableCommandsUpdate, Content, ContentChunk, CurrentModeUpdate, Diff, MessageId,
                SessionInfoUpdate, TextContent, ToolCallLocation, ToolCallUpdateFields,
            },
        },
        atc_protocol::{
            AgentTabMeta, AgentTimelineEntry, DaemonEvent, DaemonSnapshot, HarnessKind,
            HomeSubPath, SeqNo, SequencedSnapshot, TabDetails, TabRecord, WorkspaceId,
            WorkspaceRecord,
        },
        proptest::prelude::*,
        serde_json::json,
    };

    fn ts(ms: i64) -> UtcTimestamp {
        UtcTimestamp::from_unix_millis(1_798_600_000_000 + ms).expect("valid timestamp")
    }

    fn make_daemon_replica(ws_id: WorkspaceId, tab_id: TabId) -> SequencedSnapshot {
        let created = ts(0);
        let snapshot = DaemonSnapshot {
            configured_harnesses: vec![HarnessKind::Agy, HarnessKind::Opencode],
            workspaces: vec![WorkspaceRecord {
                workspace_id: ws_id,
                sub_path: HomeSubPath::try_new("workspace/atc").expect("valid subpath"),
                git_summary: None,
                created_at_utc: created.clone(),
                updated_at_utc: created.clone(),
            }],
            tabs: vec![TabRecord {
                tab_id,
                workspace_id: ws_id,
                title: NEW_AGENT_TAB_TITLE.to_owned(),
                details: TabDetails::Agent(AgentTabMeta {
                    harness: HarnessKind::Agy,
                    acp_session_id: Some("sess-1".to_owned()),
                    status: ActivityStatus::Idle,
                    prompt_count: 0,
                    status_updated_seq: SeqNo::ZERO,
                    status_updated_at_utc: created.clone(),
                }),
                created_at_utc: created.clone(),
                updated_at_utc: created,
            }],
        };
        SequencedSnapshot::try_new(SeqNo::ZERO, snapshot).expect("valid initial snapshot")
    }

    fn apply_updates_to_daemon(
        replica: &mut SequencedSnapshot,
        tab_id: TabId,
        updates: &[AgentUpdate],
        step_ms: &mut i64,
    ) {
        for update in updates {
            *step_ms += 10;
            let next_seq = replica.seq().next().expect("seq next");
            replica
                .apply(next_seq, &DaemonEvent::AgentUpdated {
                    tab_id,
                    updated_at_utc: ts(*step_ms),
                    update: update.clone(),
                })
                .expect("DaemonSnapshot apply_event must accept every translated AgentUpdate");
        }
    }

    fn assert_lockstep(translator: &AcpTranscriptTranslator, replica: &SequencedSnapshot) {
        let tab = replica
            .snapshot()
            .tabs
            .iter()
            .find(|t| t.tab_id == translator.tab_id())
            .expect("agent tab present");
        let TabDetails::Agent(meta) = &tab.details else {
            panic!("expected agent tab");
        };
        assert_eq!(tab.title, translator.snapshot().title);
        assert_eq!(meta.status, translator.snapshot().status);
        assert_eq!(meta.prompt_count, translator.snapshot().prompt_count);
    }

    #[test]
    fn suppresses_pre_first_prompt_session_updates_preserving_idle_and_new_agent_title() {
        let tab_id = TabId::from_bytes([1; 16]);
        let mut translator = AcpTranscriptTranslator::new(tab_id);

        let pre_updates = vec![
            SessionUpdate::SessionInfoUpdate(SessionInfoUpdate::new().title("Premature title")),
            SessionUpdate::AgentThoughtChunk(ContentChunk::new(ContentBlock::Text(
                TextContent::new("hidden thought"),
            ))),
            SessionUpdate::AgentMessageChunk(ContentChunk::new(ContentBlock::Text(
                TextContent::new("hidden message"),
            ))),
            SessionUpdate::ToolCall(AcpToolCall::new("tc-0", "Read file")),
            SessionUpdate::AvailableCommandsUpdate(AvailableCommandsUpdate::new(Vec::new())),
            SessionUpdate::CurrentModeUpdate(CurrentModeUpdate::new("code")),
        ];

        for update in &pre_updates {
            let emitted = translator
                .apply_session_update(update)
                .expect("pre-prompt update suppressed cleanly");
            assert!(emitted.is_empty());
        }

        assert_eq!(translator.status(), ActivityStatus::Idle);
        assert_eq!(translator.prompt_count(), 0);
        assert_eq!(translator.snapshot().title, NEW_AGENT_TAB_TITLE);
        assert!(translator.snapshot().entries.is_empty());

        // `finish_turn` and `on_harness_exited` while `Idle` emit zero updates.
        assert!(translator.finish_turn().expect("idle finish").is_empty());
        assert!(
            translator
                .on_harness_exited()
                .expect("idle exit")
                .is_empty()
        );
        assert_eq!(translator.status(), ActivityStatus::Idle);
    }

    #[test]
    fn coalesces_thought_and_assistant_chunks_closes_open_thought_and_stays_in_lockstep_with_daemon()
     {
        let ws_id = WorkspaceId::from_bytes([1; 16]);
        let tab_id = TabId::from_bytes([2; 16]);
        let mut translator = AcpTranscriptTranslator::new(tab_id);
        let mut replica = make_daemon_replica(ws_id, tab_id);
        let mut step_ms = 100;

        // Turn 1 starts: Idle -> Working, fallback title derived from prompt.
        let start_updates = translator
            .begin_turn(
                &[PromptBlock::Text {
                    text: "Inspect crates/atcd/src/acp.rs".to_owned(),
                }],
                &ts(step_ms),
            )
            .expect("begin turn");
        assert_eq!(start_updates.len(), 1);
        apply_updates_to_daemon(&mut replica, tab_id, &start_updates, &mut step_ms);
        assert_lockstep(&translator, &replica);
        assert_eq!(
            translator.snapshot().title,
            "Inspect crates/atcd/src/acp.rs"
        );

        // Concurrent `begin_turn` while Working fails atomically.
        assert!(matches!(
            translator.begin_turn(
                &[PromptBlock::Text {
                    text: "concurrent".to_owned(),
                }],
                &ts(step_ms),
            ),
            Err(AcpTranslatorError::TurnAlreadyActive)
        ));

        // Multi-chunk Thought coalesces under contiguous entry_id `entry-2`.
        let t1 = translator
            .apply_session_update(&SessionUpdate::AgentThoughtChunk(ContentChunk::new(
                ContentBlock::Text(TextContent::new("Step 1. ")),
            )))
            .expect("thought 1");
        let t2 = translator
            .apply_session_update(&SessionUpdate::AgentThoughtChunk(ContentChunk::new(
                ContentBlock::Text(TextContent::new("Step 2.")),
            )))
            .expect("thought 2");
        assert_eq!(t1, vec![AgentUpdate::ThoughtDelta {
            entry_id: "entry-2".to_owned(),
            text_delta: "Step 1. ".to_owned(),
            is_complete: false,
        }]);
        assert_eq!(t2, vec![AgentUpdate::ThoughtDelta {
            entry_id: "entry-2".to_owned(),
            text_delta: "Step 2.".to_owned(),
            is_complete: false,
        }]);
        apply_updates_to_daemon(&mut replica, tab_id, &t1, &mut step_ms);
        apply_updates_to_daemon(&mut replica, tab_id, &t2, &mut step_ms);

        // Switching to a ToolCall closes open Thought (`is_complete: true`) and upserts ToolCall.
        let tc = AcpToolCall::new("tc-1", "Read acp.rs")
            .kind(ToolKind::Read)
            .status(AcpToolCallStatus::InProgress)
            .locations(vec![
                ToolCallLocation::new("crates/atcd/src/acp.rs").line(10),
            ]);
        let tc_updates = translator
            .apply_session_update(&SessionUpdate::ToolCall(tc))
            .expect("tool call");
        assert_eq!(tc_updates, vec![
            AgentUpdate::ThoughtDelta {
                entry_id: "entry-2".to_owned(),
                text_delta: String::new(),
                is_complete: true,
            },
            AgentUpdate::ToolCallUpserted {
                tool_call_id: "tc-1".to_owned(),
                title: "Read acp.rs".to_owned(),
                detail: Some("crates/atcd/src/acp.rs:10".to_owned()),
                status: ToolCallStatus::InProgress,
            },
        ]);
        apply_updates_to_daemon(&mut replica, tab_id, &tc_updates, &mut step_ms);

        // Partial ToolCallUpdate merges onto existing tool call without wiping title or detail.
        let partial_status_only = AcpToolCallUpdate::new(
            "tc-1",
            ToolCallUpdateFields::new().status(AcpToolCallStatus::Completed),
        );
        let tcu_1 = translator
            .apply_session_update(&SessionUpdate::ToolCallUpdate(partial_status_only))
            .expect("partial status update");
        assert_eq!(tcu_1, vec![AgentUpdate::ToolCallUpserted {
            tool_call_id: "tc-1".to_owned(),
            title: "Read acp.rs".to_owned(),
            detail: Some("crates/atcd/src/acp.rs:10".to_owned()),
            status: ToolCallStatus::Completed,
        }]);
        apply_updates_to_daemon(&mut replica, tab_id, &tcu_1, &mut step_ms);

        // Subsequent ToolCallUpdate with content replaces detail while preserving title and status.
        let content_patch = AcpToolCallUpdate::new(
            "tc-1",
            ToolCallUpdateFields::new().content(vec![ToolCallContent::Content(Content::new(
                "42 lines read",
            ))]),
        );
        let tcu_2 = translator
            .apply_session_update(&SessionUpdate::ToolCallUpdate(content_patch))
            .expect("content patch");
        assert_eq!(tcu_2, vec![AgentUpdate::ToolCallUpserted {
            tool_call_id: "tc-1".to_owned(),
            title: "Read acp.rs".to_owned(),
            detail: Some("42 lines read".to_owned()),
            status: ToolCallStatus::Completed,
        }]);
        apply_updates_to_daemon(&mut replica, tab_id, &tcu_2, &mut step_ms);

        // Assistant streaming chunks coalesce even across an interleaved SessionInfoUpdate.
        let a1 = translator
            .apply_session_update(&SessionUpdate::AgentMessageChunk(ContentChunk::new(
                ContentBlock::Text(TextContent::new("Hello ")),
            )))
            .expect("assistant 1");
        let title_update = translator
            .apply_session_update(&SessionUpdate::SessionInfoUpdate(
                SessionInfoUpdate::new().title("  ACP\tcodec\nignored second line "),
            ))
            .expect("session info title");
        let empty_title = translator
            .apply_session_update(&SessionUpdate::SessionInfoUpdate(
                SessionInfoUpdate::new().title("   \n\t\x07  "),
            ))
            .expect("empty title ignored");
        let null_title = translator
            .apply_session_update(&SessionUpdate::SessionInfoUpdate(
                SessionInfoUpdate::new().title(MaybeUndefined::Null),
            ))
            .expect("null title ignored");
        let a2 = translator
            .apply_session_update(&SessionUpdate::AgentMessageChunk(ContentChunk::new(
                ContentBlock::Text(TextContent::new("world!")),
            )))
            .expect("assistant 2");

        assert_eq!(a1, vec![AgentUpdate::AssistantDelta {
            entry_id: "entry-3".to_owned(),
            markdown_delta: "Hello ".to_owned(),
        }]);
        assert_eq!(title_update, vec![AgentUpdate::TitleChanged {
            title: "ACP codec".to_owned(),
        }]);
        assert!(empty_title.is_empty());
        assert!(null_title.is_empty());
        assert_eq!(a2, vec![AgentUpdate::AssistantDelta {
            entry_id: "entry-3".to_owned(),
            markdown_delta: "world!".to_owned(),
        }]);
        apply_updates_to_daemon(&mut replica, tab_id, &a1, &mut step_ms);
        apply_updates_to_daemon(&mut replica, tab_id, &title_update, &mut step_ms);
        apply_updates_to_daemon(&mut replica, tab_id, &a2, &mut step_ms);

        // Turn finishes: Working -> Done.
        let finish_updates = translator.finish_turn().expect("finish turn");
        assert_eq!(finish_updates, vec![AgentUpdate::TurnFinished]);
        apply_updates_to_daemon(&mut replica, tab_id, &finish_updates, &mut step_ms);
        assert_lockstep(&translator, &replica);

        assert_eq!(translator.snapshot().entries, vec![
            AgentTimelineEntry::UserPrompt {
                entry_id: "entry-1".to_owned(),
                blocks: vec![PromptBlock::Text {
                    text: "Inspect crates/atcd/src/acp.rs".to_owned(),
                }],
                submitted_at_utc: ts(100),
            },
            AgentTimelineEntry::Thought {
                entry_id: "entry-2".to_owned(),
                text: "Step 1. Step 2.".to_owned(),
                is_complete: true,
            },
            AgentTimelineEntry::ToolCall {
                tool_call_id: "tc-1".to_owned(),
                title: "Read acp.rs".to_owned(),
                detail: Some("42 lines read".to_owned()),
                status: ToolCallStatus::Completed,
            },
            AgentTimelineEntry::AssistantMessage {
                entry_id: "entry-3".to_owned(),
                markdown: "Hello world!".to_owned(),
            },
        ]);
        assert_eq!(
            replica.snapshot().workspace_activity_status(ws_id),
            ActivityStatus::Done
        );
    }

    #[test]
    fn handles_out_of_order_tool_call_update_and_diff_content_cleanly() {
        let tab_id = TabId::from_bytes([3; 16]);
        let mut translator = AcpTranscriptTranslator::new(tab_id);
        let _ = translator
            .begin_turn(
                &[PromptBlock::Text {
                    text: "Edit file".to_owned(),
                }],
                &ts(0),
            )
            .expect("begin turn");

        let out_of_order = AcpToolCallUpdate::new(
            "tc-ooo",
            ToolCallUpdateFields::new()
                .kind(ToolKind::Edit)
                .status(AcpToolCallStatus::InProgress)
                .content(vec![ToolCallContent::Diff(
                    Diff::new("src/main.rs", "fn main() {}\n").old_text("fn old() {}\n"),
                )]),
        );
        let updates = translator
            .apply_session_update(&SessionUpdate::ToolCallUpdate(out_of_order))
            .expect("out-of-order tool_call_update");
        assert_eq!(updates, vec![AgentUpdate::ToolCallUpserted {
            tool_call_id: "tc-ooo".to_owned(),
            title: "Edit".to_owned(),
            detail: Some("diff src/main.rs\nfn main() {}\n".to_owned()),
            status: ToolCallStatus::InProgress,
        }]);

        // Later update fills in explicit title and Failed status.
        let follow_up = AcpToolCallUpdate::new(
            "tc-ooo",
            ToolCallUpdateFields::new()
                .title("Update src/main.rs")
                .status(AcpToolCallStatus::Failed),
        );
        let updates2 = translator
            .apply_session_update(&SessionUpdate::ToolCallUpdate(follow_up))
            .expect("follow-up tool_call_update");
        assert_eq!(updates2, vec![AgentUpdate::ToolCallUpserted {
            tool_call_id: "tc-ooo".to_owned(),
            title: "Update src/main.rs".to_owned(),
            detail: Some("diff src/main.rs\nfn main() {}\n".to_owned()),
            status: ToolCallStatus::Failed,
        }]);
    }

    #[test]
    fn on_harness_exited_closes_open_thought_and_finalizes_working_turn_only() {
        let ws_id = WorkspaceId::from_bytes([4; 16]);
        let tab_id = TabId::from_bytes([5; 16]);
        let mut translator = AcpTranscriptTranslator::new(tab_id);
        let mut replica = make_daemon_replica(ws_id, tab_id);
        let mut step_ms = 50;

        // Idle exit emits nothing.
        assert!(
            translator
                .on_harness_exited()
                .expect("idle exit")
                .is_empty()
        );

        let start = translator
            .begin_turn(
                &[PromptBlock::Text {
                    text: "Run diagnostics".to_owned(),
                }],
                &ts(step_ms),
            )
            .expect("begin turn");
        apply_updates_to_daemon(&mut replica, tab_id, &start, &mut step_ms);

        let thought = translator
            .apply_session_update(&SessionUpdate::AgentThoughtChunk(ContentChunk::new(
                ContentBlock::Text(TextContent::new("Thinking before crash...")),
            )))
            .expect("thought");
        apply_updates_to_daemon(&mut replica, tab_id, &thought, &mut step_ms);

        // Harness exits mid-thought -> closes open Thought + emits TurnFinished.
        let exit_updates = translator.on_harness_exited().expect("working exit");
        assert_eq!(exit_updates, vec![
            AgentUpdate::ThoughtDelta {
                entry_id: "entry-2".to_owned(),
                text_delta: String::new(),
                is_complete: true,
            },
            AgentUpdate::TurnFinished,
        ]);
        apply_updates_to_daemon(&mut replica, tab_id, &exit_updates, &mut step_ms);
        assert_lockstep(&translator, &replica);
        assert_eq!(translator.status(), ActivityStatus::Done);
        assert_eq!(
            translator.snapshot().entries[1],
            AgentTimelineEntry::Thought {
                entry_id: "entry-2".to_owned(),
                text: "Thinking before crash...".to_owned(),
                is_complete: true,
            }
        );

        // Calling `on_harness_exited` again while already `Done` with no open thought emits zero updates.
        assert!(
            translator
                .on_harness_exited()
                .expect("done exit")
                .is_empty()
        );

        // Even if a late post-turn thought chunk arrived while `Done`, `on_harness_exited`
        // closes it without emitting a redundant `TurnFinished`.
        let late_thought = translator
            .apply_session_update(&SessionUpdate::AgentThoughtChunk(ContentChunk::new(
                ContentBlock::Text(TextContent::new("Late post-turn thought")),
            )))
            .expect("late thought");
        apply_updates_to_daemon(&mut replica, tab_id, &late_thought, &mut step_ms);
        let late_exit = translator
            .on_harness_exited()
            .expect("close late thought on exit");
        assert_eq!(late_exit, vec![AgentUpdate::ThoughtDelta {
            entry_id: "entry-3".to_owned(),
            text_delta: String::new(),
            is_complete: true,
        }]);
        apply_updates_to_daemon(&mut replica, tab_id, &late_exit, &mut step_ms);
        assert_lockstep(&translator, &replica);
        assert_eq!(translator.status(), ActivityStatus::Done);
    }

    #[test]
    fn codec_and_translator_work_end_to_end_across_wire_session_update_stream() {
        let mut decoder = AcpJsonRpcDecoder::new();
        let mut translator = AcpTranscriptTranslator::new(TabId::from_bytes([6; 16]));

        let _ = translator
            .begin_turn(
                &[PromptBlock::Text {
                    text: "Summarize".to_owned(),
                }],
                &ts(0),
            )
            .expect("begin turn");

        let wire = [
            json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": "s-e2e",
                    "update": {
                        "sessionUpdate": "agent_thought_chunk",
                        "content": { "type": "text", "text": "Checking..." },
                    },
                },
            }),
            json!({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {
                    "sessionId": "s-e2e",
                    "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": { "type": "text", "text": "All good." },
                    },
                },
            }),
        ]
        .iter()
        .map(|v| format!("{}\n", serde_json::to_string(v).expect("json")))
        .collect::<String>();

        decoder.push_bytes(wire.as_bytes()).expect("push wire");
        while let Some(msg) = decoder.next_message().expect("decode") {
            if let IncomingAcpMessage::SessionUpdate(notif) = msg {
                let _ = translator
                    .apply_session_notification(&notif)
                    .expect("translate");
            }
        }
        decoder.finish().expect("clean eof");
        let _ = translator.finish_turn().expect("finish");

        assert_eq!(translator.status(), ActivityStatus::Done);
        assert_eq!(translator.snapshot().entries.len(), 3);
        assert!(matches!(
            &translator.snapshot().entries[1],
            AgentTimelineEntry::Thought {
                is_complete: true,
                ..
            }
        ));
    }

    #[test]
    fn message_id_change_starts_new_segment_and_closes_previous_thought() {
        let tab_id = TabId::from_bytes([7; 16]);
        let mut translator = AcpTranscriptTranslator::new(tab_id);
        let _ = translator
            .begin_turn(
                &[PromptBlock::Text {
                    text: "Analyze".to_owned(),
                }],
                &ts(0),
            )
            .expect("begin turn");

        let t1 = translator
            .apply_session_update(&SessionUpdate::AgentThoughtChunk(
                ContentChunk::new(ContentBlock::Text(TextContent::new("Part A")))
                    .message_id(MessageId::new("th-1")),
            ))
            .expect("thought 1");
        let t2 = translator
            .apply_session_update(&SessionUpdate::AgentThoughtChunk(
                ContentChunk::new(ContentBlock::Text(TextContent::new(" + B")))
                    .message_id(MessageId::new("th-1")),
            ))
            .expect("thought 2");
        let t3 = translator
            .apply_session_update(&SessionUpdate::AgentThoughtChunk(
                ContentChunk::new(ContentBlock::Text(TextContent::new("Second thought")))
                    .message_id(MessageId::new("th-2")),
            ))
            .expect("thought 3");
        assert_eq!(t1, vec![AgentUpdate::ThoughtDelta {
            entry_id: "entry-2".to_owned(),
            text_delta: "Part A".to_owned(),
            is_complete: false,
        }]);
        assert_eq!(t2, vec![AgentUpdate::ThoughtDelta {
            entry_id: "entry-2".to_owned(),
            text_delta: " + B".to_owned(),
            is_complete: false,
        }]);
        assert_eq!(t3, vec![
            AgentUpdate::ThoughtDelta {
                entry_id: "entry-2".to_owned(),
                text_delta: String::new(),
                is_complete: true,
            },
            AgentUpdate::ThoughtDelta {
                entry_id: "entry-3".to_owned(),
                text_delta: "Second thought".to_owned(),
                is_complete: false,
            },
        ]);

        let a1 = translator
            .apply_session_update(&SessionUpdate::AgentMessageChunk(
                ContentChunk::new(ContentBlock::Text(TextContent::new("Msg 1")))
                    .message_id(MessageId::new("am-1")),
            ))
            .expect("assistant 1");
        let a2 = translator
            .apply_session_update(&SessionUpdate::AgentMessageChunk(
                ContentChunk::new(ContentBlock::Text(TextContent::new("Msg 2")))
                    .message_id(MessageId::new("am-2")),
            ))
            .expect("assistant 2");
        assert_eq!(a1, vec![
            AgentUpdate::ThoughtDelta {
                entry_id: "entry-3".to_owned(),
                text_delta: String::new(),
                is_complete: true,
            },
            AgentUpdate::AssistantDelta {
                entry_id: "entry-4".to_owned(),
                markdown_delta: "Msg 1".to_owned(),
            },
        ]);
        assert_eq!(a2, vec![AgentUpdate::AssistantDelta {
            entry_id: "entry-5".to_owned(),
            markdown_delta: "Msg 2".to_owned(),
        }]);
    }

    #[derive(Clone, Debug)]
    enum Op {
        BeginTurn(String),
        Thought(String, Option<String>),
        Assistant(String, Option<String>),
        ToolCall(String, String, u8),
        ToolCallUpdate(String, Option<String>, Option<u8>, Option<String>),
        Title(Option<String>),
        NonTranscript,
        FinishTurn,
        HarnessExited,
    }

    fn arb_op() -> impl Strategy<Value = Op> {
        prop_oneof![
            "[a-zA-Z0-9 \n\t]{0,30}".prop_map(Op::BeginTurn),
            ("[a-zA-Z0-9 ]{0,20}", prop::option::of("[a-c]{1,2}"))
                .prop_map(|(t, id)| Op::Thought(t, id)),
            ("[a-zA-Z0-9 ]{0,20}", prop::option::of("[a-c]{1,2}"))
                .prop_map(|(t, id)| Op::Assistant(t, id)),
            ("tc-[0-3]", "[a-zA-Z ]{0,16}", 0_u8..4)
                .prop_map(|(id, title, st)| Op::ToolCall(id, title, st)),
            (
                "tc-[0-3]",
                prop::option::of("[a-zA-Z ]{0,16}"),
                prop::option::of(0_u8..4),
                prop::option::of("[a-zA-Z0-9 ]{0,16}"),
            )
                .prop_map(|(id, title, st, out)| Op::ToolCallUpdate(id, title, st, out)),
            prop::option::of("[a-zA-Z0-9 \t\n]{0,20}").prop_map(Op::Title),
            Just(Op::NonTranscript),
            Just(Op::FinishTurn),
            Just(Op::HarnessExited),
        ]
    }

    fn map_u8_status(code: u8) -> AcpToolCallStatus {
        match code % 4 {
            0 => AcpToolCallStatus::Pending,
            1 => AcpToolCallStatus::InProgress,
            2 => AcpToolCallStatus::Completed,
            _ => AcpToolCallStatus::Failed,
        }
    }

    proptest! {
        #[test]
        fn translator_preserves_all_protocol_invariants_across_arbitrary_event_sequences(
            ops in prop::collection::vec(arb_op(), 1..80),
        ) {
            let ws_id = WorkspaceId::from_bytes([9; 16]);
            let tab_id = TabId::from_bytes([10; 16]);
            let mut translator = AcpTranscriptTranslator::new(tab_id);
            let mut replica = make_daemon_replica(ws_id, tab_id);
            let mut step_ms = 0_i64;

            for op in ops {
                let emitted = match op {
                    Op::BeginTurn(text) => {
                        step_ms += 10;
                        match translator.begin_turn(
                            &[PromptBlock::Text { text }],
                            &ts(step_ms),
                        ) {
                            Ok(u) => u,
                            Err(AcpTranslatorError::TurnAlreadyActive) => {
                                prop_assert_eq!(translator.status(), ActivityStatus::Working);
                                Vec::new()
                            },
                            Err(other) => {
                                return Err(TestCaseError::fail(format!("unexpected begin_turn error: {other}")));
                            },
                        }
                    },
                    Op::Thought(text, msg_id) => {
                        let mut chunk = ContentChunk::new(ContentBlock::Text(TextContent::new(text)));
                        if let Some(id) = msg_id {
                            chunk = chunk.message_id(MessageId::new(id));
                        }
                        translator
                            .apply_session_update(&SessionUpdate::AgentThoughtChunk(chunk))
                            .expect("thought update must never fail reducer")
                    },
                    Op::Assistant(text, msg_id) => {
                        let mut chunk = ContentChunk::new(ContentBlock::Text(TextContent::new(text)));
                        if let Some(id) = msg_id {
                            chunk = chunk.message_id(MessageId::new(id));
                        }
                        translator
                            .apply_session_update(&SessionUpdate::AgentMessageChunk(chunk))
                            .expect("assistant update must never fail reducer")
                    },
                    Op::ToolCall(id, title, status) => {
                        let tc = AcpToolCall::new(id, title).status(map_u8_status(status));
                        translator
                            .apply_session_update(&SessionUpdate::ToolCall(tc))
                            .expect("tool call must never fail reducer")
                    },
                    Op::ToolCallUpdate(id, title, status, output) => {
                        let mut fields = ToolCallUpdateFields::new();
                        if let Some(t) = title {
                            fields = fields.title(t);
                        }
                        if let Some(st) = status {
                            fields = fields.status(map_u8_status(st));
                        }
                        if let Some(out) = output {
                            fields = fields.raw_output(serde_json::Value::String(out));
                        }
                        translator
                            .apply_session_update(&SessionUpdate::ToolCallUpdate(
                                AcpToolCallUpdate::new(id, fields),
                            ))
                            .expect("tool call update must never fail reducer")
                    },
                    Op::Title(title) => {
                        let info = match title {
                            Some(t) => SessionInfoUpdate::new().title(t),
                            None => SessionInfoUpdate::new().title(MaybeUndefined::Null),
                        };
                        translator
                            .apply_session_update(&SessionUpdate::SessionInfoUpdate(info))
                            .expect("title update must never fail reducer")
                    },
                    Op::NonTranscript => translator
                        .apply_session_update(&SessionUpdate::AvailableCommandsUpdate(
                            AvailableCommandsUpdate::new(Vec::new()),
                        ))
                        .expect("non-transcript update"),
                    Op::FinishTurn => translator
                        .finish_turn()
                        .expect("finish_turn must never fail reducer"),
                    Op::HarnessExited => {
                        let exit_updates = translator
                            .on_harness_exited()
                            .expect("on_harness_exited must never fail reducer");
                        let open_after_exit = translator
                            .snapshot()
                            .entries
                            .iter()
                            .filter(|entry| {
                                matches!(
                                    entry,
                                    AgentTimelineEntry::Thought {
                                        is_complete: false,
                                        ..
                                    }
                                )
                            })
                            .count();
                        prop_assert_eq!(open_after_exit, 0);
                        exit_updates
                    },
                };

                apply_updates_to_daemon(&mut replica, tab_id, &emitted, &mut step_ms);
                assert_lockstep(&translator, &replica);

                // Verify core protocol invariants at every single step.
                if translator.prompt_count() == 0 {
                    prop_assert_eq!(translator.status(), ActivityStatus::Idle);
                    prop_assert_eq!(&translator.snapshot().title, NEW_AGENT_TAB_TITLE);
                    prop_assert!(translator.snapshot().entries.is_empty());
                } else {
                    prop_assert_ne!(translator.status(), ActivityStatus::Idle);
                }

                // Whenever status is Done (turn finished or harness exited), zero Thought rows
                // may remain open (`is_complete == false`) if no post-turn thought was emitted.
                // Furthermore, at most ONE Thought row may ever be open at any instant.
                let open_thoughts = translator
                    .snapshot()
                    .entries
                    .iter()
                    .filter(|entry| {
                        matches!(
                            entry,
                            AgentTimelineEntry::Thought {
                                is_complete: false,
                                ..
                            }
                        )
                    })
                    .count();
                prop_assert!(open_thoughts <= 1);

                // Verify synthesized `entry_id`s across UserPrompt / Thought / AssistantMessage
                // remain strictly contiguous (`entry-1`, `entry-2`, ...).
                let mut expected_entry_seq = 1_u64;
                for entry in &translator.snapshot().entries {
                    let entry_id = match entry {
                        AgentTimelineEntry::UserPrompt { entry_id, .. }
                        | AgentTimelineEntry::Thought { entry_id, .. }
                        | AgentTimelineEntry::AssistantMessage { entry_id, .. } => Some(entry_id),
                        AgentTimelineEntry::ToolCall { .. } => None,
                    };
                    if let Some(entry_id) = entry_id {
                        prop_assert_eq!(entry_id, &format!("entry-{expected_entry_seq}"));
                        expected_entry_seq += 1;
                    }
                }
            }
        }
    }
}
