//! Pure, sans-GPUI Agent timeline state machine and CommonMark + GFM Markdown parser for `atc`.
//!
//! `markdown` parses user prompts (`PromptBlock`) and assistant responses (`AgentTimelineEntry`)
//! into one shared block/inline tree using `pulldown-cmark` with zero optional features. `store`
//! manages sequence-ordered `GetAgentTabState` loading, in-flight `(SeqNo, AgentUpdate)` delta
//! buffering and deduplication, per-entry collapse state, per-tab unsent multi-line composer
//! drafts, and pure conversation-turn projection.

pub mod markdown;
pub mod store;

pub use {
    markdown::{
        MarkdownAlignment, MarkdownBlock, MarkdownDocument, MarkdownInlineStyle, MarkdownListItem,
        MarkdownSpan, markdown_document_plain_text, parse_markdown, prompt_blocks_to_markdown,
    },
    store::{
        AgentEntryKey, AgentEventOutcome, AgentLoadAttemptId, AgentLoadCompletion,
        AgentTabLoadPhase, AgentTabSession, AgentTabStore, AgentTurnView,
        MAX_PENDING_AGENT_UPDATES, project_agent_turns,
    },
};

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{app::TabKey, bridge::SequencedAgentTabState},
        atc_protocol::{
            ActivityStatus, AgentTabSnapshot, AgentTimelineEntry, AgentUpdate, MachineName,
            PromptBlock, SeqNo, TabId, ToolCallStatus, UtcTimestamp,
        },
    };

    #[test]
    fn end_to_end_agent_store_turn_projection_and_markdown_pipeline()
    -> Result<(), Box<dyn core::error::Error>> {
        let machine = MachineName::try_new("dev-box")?;
        let tab_id = TabId::from_bytes([7; 16]);
        let tab_key = TabKey { machine, tab_id };
        let t0 = UtcTimestamp::from_unix_millis(1_798_600_000_000)?;

        let mut store = AgentTabStore::new();
        let attempt = store
            .ensure_viewed(&tab_key, true)
            .ok_or("expected initial load attempt")?;

        // Buffer a live assistant delta that arrives while GetAgentTabState is in flight.
        assert_eq!(
            store.apply_agent_event(&tab_key, SeqNo::new(6), &AgentUpdate::AssistantDelta {
                entry_id: "a1".to_owned(),
                markdown_delta: "world**!\n\n```rust\nfn main() {}\n```\n".to_owned(),
            },),
            AgentEventOutcome::Buffered
        );
        assert_eq!(
            store.apply_agent_event(&tab_key, SeqNo::new(7), &AgentUpdate::TurnFinished),
            AgentEventOutcome::Buffered
        );

        // Complete load at snapshot_seq = 5 with initial prompt, thought, tool call, and partial answer.
        let initial_snapshot = AgentTabSnapshot {
            tab_id,
            title: "Explain parser".to_owned(),
            status: ActivityStatus::Working,
            prompt_count: 1,
            entries: vec![
                AgentTimelineEntry::UserPrompt {
                    entry_id: "p1".to_owned(),
                    blocks: vec![PromptBlock::Text {
                        text: "Inspect **markdown**".to_owned(),
                    }],
                    submitted_at_utc: t0,
                },
                AgentTimelineEntry::Thought {
                    entry_id: "t1".to_owned(),
                    text: "Checking code".to_owned(),
                    is_complete: true,
                },
                AgentTimelineEntry::ToolCall {
                    tool_call_id: "tc1".to_owned(),
                    title: "Read markdown.rs".to_owned(),
                    detail: Some("line 1\nline 2".to_owned()),
                    status: ToolCallStatus::Completed,
                },
                AgentTimelineEntry::AssistantMessage {
                    entry_id: "a1".to_owned(),
                    markdown: "Hello **".to_owned(),
                },
            ],
        };
        assert_eq!(
            store.complete_load(&tab_key, attempt, SequencedAgentTabState {
                snapshot_seq: SeqNo::new(5),
                snapshot: initial_snapshot,
            }),
            AgentLoadCompletion::Loaded
        );

        let snapshot = store.snapshot(&tab_key).ok_or("expected loaded snapshot")?;
        assert_eq!(snapshot.status, ActivityStatus::Done);
        let turns = project_agent_turns(snapshot);
        assert_eq!(turns.len(), 1);
        assert!(turns[0].show_work_completed_rule);
        assert_eq!(turns[0].steps.len(), 3);

        // Both user prompt and assistant response parse through the shared Markdown parser.
        let Some(AgentTimelineEntry::UserPrompt { blocks, .. }) = turns[0].prompt else {
            return Err("expected user prompt".into());
        };
        let prompt_doc = parse_markdown(&prompt_blocks_to_markdown(blocks));
        assert_eq!(
            markdown_document_plain_text(&prompt_doc),
            "Inspect markdown"
        );

        let Some(AgentTimelineEntry::AssistantMessage { markdown, .. }) = turns[0].steps.last()
        else {
            return Err("expected assistant message".into());
        };
        let assistant_doc = parse_markdown(markdown);
        assert_eq!(assistant_doc.blocks.len(), 2);
        assert_eq!(assistant_doc.blocks[1], MarkdownBlock::CodeBlock {
            language: Some("rust".to_owned()),
            lines: vec!["fn main() {}".to_owned()],
        });
        Ok(())
    }
}
