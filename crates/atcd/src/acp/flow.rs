use {
    crate::{error::DaemonError, holder_ipc::encode_raw_frame},
    atc_protocol::{
        AgentTabSnapshot, AgentUpdate, HarnessKind, PromptBlock, RpcError, TabId, UtcTimestamp,
    },
    core::fmt,
    serde::{Deserialize, Serialize},
};

/// Command tag (`0x21`) for [`AcpHolderCommand::SendPrompt`].
pub const ACP_CMD_TAG_SEND_PROMPT: u8 = 0x21;
/// Command tag (`0x22`) for [`AcpHolderCommand::CancelTurn`].
pub const ACP_CMD_TAG_CANCEL_TURN: u8 = 0x22;
/// Command tag (`0x23`) for [`AcpHolderCommand::GetState`].
pub const ACP_CMD_TAG_GET_STATE: u8 = 0x23;
/// Command tag (`0x24`) for [`AcpHolderCommand::Shutdown`].
pub const ACP_CMD_TAG_SHUTDOWN: u8 = 0x24;

/// Event tag (`0x30`) for [`AcpHolderEvent::Hello`].
pub const ACP_EVT_TAG_HELLO: u8 = 0x30;
/// Event tag (`0x31`) for [`AcpHolderEvent::AgentUpdated`].
pub const ACP_EVT_TAG_AGENT_UPDATED: u8 = 0x31;
/// Event tag (`0x32`) for [`AcpHolderEvent::CommandResult`].
pub const ACP_EVT_TAG_COMMAND_RESULT: u8 = 0x32;
/// Event tag (`0x33`) for [`AcpHolderEvent::StateSnapshot`].
pub const ACP_EVT_TAG_STATE_SNAPSHOT: u8 = 0x33;
/// Event tag (`0x34`) for [`AcpHolderEvent::HarnessExited`].
pub const ACP_EVT_TAG_HARNESS_EXITED: u8 = 0x34;

/// Monotonic internal daemon-to-`acp-holder` request correlation identifier.
///
/// Distinct from client RPC [`atc_protocol::RequestId`] so internal holder IPC requests can never
/// be mixed up with external client request identifiers.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct AcpHolderRequestId(u64);

impl AcpHolderRequestId {
    pub const fn new(raw: u64) -> Self {
        Self(raw)
    }

    pub const fn as_u64(self) -> u64 {
        self.0
    }

    pub const fn next(self) -> Option<Self> {
        match self.0.checked_add(1) {
            Some(next_raw) => Some(Self(next_raw)),
            None => None,
        }
    }
}

impl fmt::Display for AcpHolderRequestId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

/// Initial handshake metadata sent immediately by `atcd acp-holder` whenever `atcd serve` connects
/// or reattaches on `holders/<tab_id>.sock`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AcpHolderHello {
    pub tab_id: TabId,
    pub harness: HarnessKind,
    pub holder_pid: i32,
    pub harness_pid: u32,
    pub acp_session_id: String,
    pub snapshot: AgentTabSnapshot,
    pub harness_exited: bool,
}

/// Commands sent from `atcd serve` to `atcd acp-holder` over `holders/<tab_id>.sock`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AcpHolderCommand {
    SendPrompt {
        request_id: AcpHolderRequestId,
        blocks: Vec<PromptBlock>,
        submitted_at_utc: UtcTimestamp,
    },
    CancelTurn {
        request_id: AcpHolderRequestId,
    },
    GetState {
        request_id: AcpHolderRequestId,
    },
    Shutdown,
}

/// Events streamed from `atcd acp-holder` to `atcd serve` over `holders/<tab_id>.sock`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AcpHolderEvent {
    Hello(AcpHolderHello),
    AgentUpdated {
        updated_at_utc: UtcTimestamp,
        update: AgentUpdate,
    },
    CommandResult {
        request_id: AcpHolderRequestId,
        result: Result<(), RpcError>,
    },
    StateSnapshot {
        request_id: AcpHolderRequestId,
        snapshot: AgentTabSnapshot,
    },
    HarnessExited {
        exit_code: Option<i32>,
        signal: Option<i32>,
    },
}

#[derive(Serialize)]
struct SendPromptPayloadRef<'a> {
    request_id: AcpHolderRequestId,
    blocks: &'a [PromptBlock],
    submitted_at_utc: &'a UtcTimestamp,
}

#[derive(Deserialize)]
struct SendPromptPayload {
    request_id: AcpHolderRequestId,
    blocks: Vec<PromptBlock>,
    submitted_at_utc: UtcTimestamp,
}

#[derive(Serialize, Deserialize)]
struct RequestIdPayload {
    request_id: AcpHolderRequestId,
}

#[derive(Serialize)]
struct AgentUpdatedPayloadRef<'a> {
    updated_at_utc: &'a UtcTimestamp,
    update: &'a AgentUpdate,
}

#[derive(Deserialize)]
struct AgentUpdatedPayload {
    updated_at_utc: UtcTimestamp,
    update: AgentUpdate,
}

#[derive(Serialize)]
struct CommandResultPayloadRef<'a> {
    request_id: AcpHolderRequestId,
    result: &'a Result<(), RpcError>,
}

#[derive(Deserialize)]
struct CommandResultPayload {
    request_id: AcpHolderRequestId,
    result: Result<(), RpcError>,
}

#[derive(Serialize)]
struct StateSnapshotPayloadRef<'a> {
    request_id: AcpHolderRequestId,
    snapshot: &'a AgentTabSnapshot,
}

#[derive(Deserialize)]
struct StateSnapshotPayload {
    request_id: AcpHolderRequestId,
    snapshot: AgentTabSnapshot,
}

#[derive(Serialize, Deserialize)]
struct HarnessExitedPayload {
    exit_code: Option<i32>,
    signal: Option<i32>,
}

fn validate_hello_tab_id(hello: &AcpHolderHello) -> Result<(), DaemonError> {
    if hello.tab_id != hello.snapshot.tab_id {
        return Err(DaemonError::HolderProtocol {
            context: "validating AcpHolderHello",
            detail: format!(
                "hello tab_id '{}' does not match snapshot.tab_id '{}'",
                hello.tab_id, hello.snapshot.tab_id
            ),
        });
    }
    Ok(())
}

/// Pure `(tag, payload)` encoder for [`AcpHolderCommand`].
pub fn encode_acp_holder_command_parts(
    cmd: &AcpHolderCommand,
) -> Result<(u8, Vec<u8>), DaemonError> {
    match cmd {
        AcpHolderCommand::SendPrompt {
            request_id,
            blocks,
            submitted_at_utc,
        } => {
            let payload = serde_json::to_vec(&SendPromptPayloadRef {
                request_id: *request_id,
                blocks,
                submitted_at_utc,
            })
            .map_err(|source| DaemonError::Json {
                context: "serializing AcpHolderCommand::SendPrompt",
                source,
            })?;
            Ok((ACP_CMD_TAG_SEND_PROMPT, payload))
        },
        AcpHolderCommand::CancelTurn { request_id } => {
            let payload = serde_json::to_vec(&RequestIdPayload {
                request_id: *request_id,
            })
            .map_err(|source| DaemonError::Json {
                context: "serializing AcpHolderCommand::CancelTurn",
                source,
            })?;
            Ok((ACP_CMD_TAG_CANCEL_TURN, payload))
        },
        AcpHolderCommand::GetState { request_id } => {
            let payload = serde_json::to_vec(&RequestIdPayload {
                request_id: *request_id,
            })
            .map_err(|source| DaemonError::Json {
                context: "serializing AcpHolderCommand::GetState",
                source,
            })?;
            Ok((ACP_CMD_TAG_GET_STATE, payload))
        },
        AcpHolderCommand::Shutdown => Ok((ACP_CMD_TAG_SHUTDOWN, Vec::new())),
    }
}

/// Pure wire-frame encoder for [`AcpHolderCommand`].
pub fn encode_acp_holder_command(cmd: &AcpHolderCommand) -> Result<Vec<u8>, DaemonError> {
    let (tag, payload) = encode_acp_holder_command_parts(cmd)?;
    encode_raw_frame(tag, &payload)
}

/// Pure frame decoder for a single `(tag, payload)` [`AcpHolderCommand`].
pub fn decode_acp_holder_command(tag: u8, payload: &[u8]) -> Result<AcpHolderCommand, DaemonError> {
    match tag {
        ACP_CMD_TAG_SEND_PROMPT => {
            let parsed: SendPromptPayload =
                serde_json::from_slice(payload).map_err(|source| DaemonError::Json {
                    context: "deserializing AcpHolderCommand::SendPrompt",
                    source,
                })?;
            Ok(AcpHolderCommand::SendPrompt {
                request_id: parsed.request_id,
                blocks: parsed.blocks,
                submitted_at_utc: parsed.submitted_at_utc,
            })
        },
        ACP_CMD_TAG_CANCEL_TURN => {
            let parsed: RequestIdPayload =
                serde_json::from_slice(payload).map_err(|source| DaemonError::Json {
                    context: "deserializing AcpHolderCommand::CancelTurn",
                    source,
                })?;
            Ok(AcpHolderCommand::CancelTurn {
                request_id: parsed.request_id,
            })
        },
        ACP_CMD_TAG_GET_STATE => {
            let parsed: RequestIdPayload =
                serde_json::from_slice(payload).map_err(|source| DaemonError::Json {
                    context: "deserializing AcpHolderCommand::GetState",
                    source,
                })?;
            Ok(AcpHolderCommand::GetState {
                request_id: parsed.request_id,
            })
        },
        ACP_CMD_TAG_SHUTDOWN => {
            if !payload.is_empty() {
                return Err(DaemonError::HolderProtocol {
                    context: "decoding AcpHolderCommand::Shutdown",
                    detail: format!("expected empty payload, got {} bytes", payload.len()),
                });
            }
            Ok(AcpHolderCommand::Shutdown)
        },
        other => Err(DaemonError::HolderProtocol {
            context: "decoding AcpHolderCommand tag",
            detail: format!("unknown ACP command tag 0x{other:02x}"),
        }),
    }
}

/// Pure `(tag, payload)` encoder for [`AcpHolderEvent`].
pub fn encode_acp_holder_event_parts(event: &AcpHolderEvent) -> Result<(u8, Vec<u8>), DaemonError> {
    match event {
        AcpHolderEvent::Hello(hello) => {
            validate_hello_tab_id(hello)?;
            let payload = serde_json::to_vec(hello).map_err(|source| DaemonError::Json {
                context: "serializing AcpHolderEvent::Hello",
                source,
            })?;
            Ok((ACP_EVT_TAG_HELLO, payload))
        },
        AcpHolderEvent::AgentUpdated {
            updated_at_utc,
            update,
        } => {
            let payload = serde_json::to_vec(&AgentUpdatedPayloadRef {
                updated_at_utc,
                update,
            })
            .map_err(|source| DaemonError::Json {
                context: "serializing AcpHolderEvent::AgentUpdated",
                source,
            })?;
            Ok((ACP_EVT_TAG_AGENT_UPDATED, payload))
        },
        AcpHolderEvent::CommandResult { request_id, result } => {
            let payload = serde_json::to_vec(&CommandResultPayloadRef {
                request_id: *request_id,
                result,
            })
            .map_err(|source| DaemonError::Json {
                context: "serializing AcpHolderEvent::CommandResult",
                source,
            })?;
            Ok((ACP_EVT_TAG_COMMAND_RESULT, payload))
        },
        AcpHolderEvent::StateSnapshot {
            request_id,
            snapshot,
        } => {
            let payload = serde_json::to_vec(&StateSnapshotPayloadRef {
                request_id: *request_id,
                snapshot,
            })
            .map_err(|source| DaemonError::Json {
                context: "serializing AcpHolderEvent::StateSnapshot",
                source,
            })?;
            Ok((ACP_EVT_TAG_STATE_SNAPSHOT, payload))
        },
        AcpHolderEvent::HarnessExited { exit_code, signal } => {
            let payload = serde_json::to_vec(&HarnessExitedPayload {
                exit_code: *exit_code,
                signal: *signal,
            })
            .map_err(|source| DaemonError::Json {
                context: "serializing AcpHolderEvent::HarnessExited",
                source,
            })?;
            Ok((ACP_EVT_TAG_HARNESS_EXITED, payload))
        },
    }
}

/// Pure wire-frame encoder for [`AcpHolderEvent`].
pub fn encode_acp_holder_event(event: &AcpHolderEvent) -> Result<Vec<u8>, DaemonError> {
    let (tag, payload) = encode_acp_holder_event_parts(event)?;
    encode_raw_frame(tag, &payload)
}

/// Pure frame decoder for a single `(tag, payload)` [`AcpHolderEvent`].
pub fn decode_acp_holder_event(tag: u8, payload: &[u8]) -> Result<AcpHolderEvent, DaemonError> {
    match tag {
        ACP_EVT_TAG_HELLO => {
            let hello: AcpHolderHello =
                serde_json::from_slice(payload).map_err(|source| DaemonError::Json {
                    context: "deserializing AcpHolderEvent::Hello",
                    source,
                })?;
            validate_hello_tab_id(&hello)?;
            Ok(AcpHolderEvent::Hello(hello))
        },
        ACP_EVT_TAG_AGENT_UPDATED => {
            let parsed: AgentUpdatedPayload =
                serde_json::from_slice(payload).map_err(|source| DaemonError::Json {
                    context: "deserializing AcpHolderEvent::AgentUpdated",
                    source,
                })?;
            Ok(AcpHolderEvent::AgentUpdated {
                updated_at_utc: parsed.updated_at_utc,
                update: parsed.update,
            })
        },
        ACP_EVT_TAG_COMMAND_RESULT => {
            let parsed: CommandResultPayload =
                serde_json::from_slice(payload).map_err(|source| DaemonError::Json {
                    context: "deserializing AcpHolderEvent::CommandResult",
                    source,
                })?;
            Ok(AcpHolderEvent::CommandResult {
                request_id: parsed.request_id,
                result: parsed.result,
            })
        },
        ACP_EVT_TAG_STATE_SNAPSHOT => {
            let parsed: StateSnapshotPayload =
                serde_json::from_slice(payload).map_err(|source| DaemonError::Json {
                    context: "deserializing AcpHolderEvent::StateSnapshot",
                    source,
                })?;
            Ok(AcpHolderEvent::StateSnapshot {
                request_id: parsed.request_id,
                snapshot: parsed.snapshot,
            })
        },
        ACP_EVT_TAG_HARNESS_EXITED => {
            let parsed: HarnessExitedPayload =
                serde_json::from_slice(payload).map_err(|source| DaemonError::Json {
                    context: "deserializing AcpHolderEvent::HarnessExited",
                    source,
                })?;
            Ok(AcpHolderEvent::HarnessExited {
                exit_code: parsed.exit_code,
                signal: parsed.signal,
            })
        },
        other => Err(DaemonError::HolderProtocol {
            context: "decoding AcpHolderEvent tag",
            detail: format!("unknown ACP event tag 0x{other:02x}"),
        }),
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            holder_ipc::{FrameDecoder, MAX_HOLDER_FRAME_PAYLOAD_LEN},
            terminal::flow::{
                CMD_TAG_INPUT, CMD_TAG_RESIZE, CMD_TAG_SHUTDOWN, EVT_TAG_CHILD_EXITED,
                EVT_TAG_HELLO, EVT_TAG_INPUT_CONSUMED, EVT_TAG_OUTPUT, EVT_TAG_PTY_INPUT_CLOSED,
                EVT_TAG_TITLE_CHANGED,
            },
        },
        atc_protocol::{
            ActivityStatus, AgentTimelineEntry, NEW_AGENT_TAB_TITLE, RpcErrorCode, ToolCallStatus,
        },
        proptest::prelude::*,
        std::collections::HashSet,
    };

    fn sample_ts(offset_ms: i64) -> UtcTimestamp {
        UtcTimestamp::from_unix_millis(1_798_600_000_000 + offset_ms).expect("valid timestamp")
    }

    fn sample_snapshot(tab_id: TabId) -> AgentTabSnapshot {
        AgentTabSnapshot {
            tab_id,
            title: "Inspect ACP flow".to_owned(),
            status: ActivityStatus::Done,
            prompt_count: 1,
            entries: vec![
                AgentTimelineEntry::UserPrompt {
                    entry_id: "entry-1".to_owned(),
                    blocks: vec![PromptBlock::Text {
                        text: "Review holder IPC".to_owned(),
                    }],
                    submitted_at_utc: sample_ts(0),
                },
                AgentTimelineEntry::Thought {
                    entry_id: "entry-2".to_owned(),
                    text: "Checking frame tags...".to_owned(),
                    is_complete: true,
                },
                AgentTimelineEntry::ToolCall {
                    tool_call_id: "tc-1".to_owned(),
                    title: "Read holder_ipc.rs".to_owned(),
                    detail: Some("419 lines".to_owned()),
                    status: ToolCallStatus::Completed,
                },
                AgentTimelineEntry::AssistantMessage {
                    entry_id: "entry-3".to_owned(),
                    markdown: "All frame tags are disjoint.".to_owned(),
                },
            ],
        }
    }

    #[test]
    fn request_id_newtype_supports_monotonic_increment_display_and_json()
    -> Result<(), Box<dyn core::error::Error>> {
        let zero = AcpHolderRequestId::new(0);
        assert_eq!(zero.as_u64(), 0);
        assert_eq!(zero.to_string(), "0");
        assert_eq!(zero.next(), Some(AcpHolderRequestId::new(1)));

        let id = AcpHolderRequestId::new(42);
        assert_eq!(id.as_u64(), 42);
        assert_eq!(id.to_string(), "42");
        assert_eq!(id.next(), Some(AcpHolderRequestId::new(43)));
        assert_eq!(AcpHolderRequestId::new(u64::MAX).next(), None);

        let json = serde_json::to_string(&id)?;
        assert_eq!(json, "42");
        let parsed: AcpHolderRequestId = serde_json::from_str(&json)?;
        assert_eq!(parsed, id);
        Ok(())
    }

    #[test]
    fn acp_frame_tags_are_unique_in_acp_range_and_disjoint_from_pty_tags() {
        let acp_tags = [
            ACP_CMD_TAG_SEND_PROMPT,
            ACP_CMD_TAG_CANCEL_TURN,
            ACP_CMD_TAG_GET_STATE,
            ACP_CMD_TAG_SHUTDOWN,
            ACP_EVT_TAG_HELLO,
            ACP_EVT_TAG_AGENT_UPDATED,
            ACP_EVT_TAG_COMMAND_RESULT,
            ACP_EVT_TAG_STATE_SNAPSHOT,
            ACP_EVT_TAG_HARNESS_EXITED,
        ];
        let pty_tags = [
            CMD_TAG_INPUT,
            CMD_TAG_RESIZE,
            CMD_TAG_SHUTDOWN,
            EVT_TAG_HELLO,
            EVT_TAG_OUTPUT,
            EVT_TAG_TITLE_CHANGED,
            EVT_TAG_CHILD_EXITED,
            EVT_TAG_INPUT_CONSUMED,
            EVT_TAG_PTY_INPUT_CLOSED,
        ];

        let mut seen = HashSet::new();
        for tag in acp_tags {
            assert!(
                (0x20..=0x3f).contains(&tag),
                "ACP tag 0x{tag:02x} outside reserved 0x20..=0x3f range"
            );
            assert!(seen.insert(tag), "duplicate ACP tag 0x{tag:02x}");
        }
        for pty_tag in pty_tags {
            assert!(
                (0x01..=0x1f).contains(&pty_tag),
                "PTY tag 0x{pty_tag:02x} outside 0x01..=0x1f range"
            );
            assert!(
                !seen.contains(&pty_tag),
                "ACP tag collides with PTY tag 0x{pty_tag:02x}"
            );
        }
    }

    #[test]
    fn commands_and_events_round_trip_across_fragmented_frames() -> Result<(), DaemonError> {
        let tab_id = TabId::from_bytes([0x42; 16]);
        let cmds = vec![
            AcpHolderCommand::SendPrompt {
                request_id: AcpHolderRequestId::new(1),
                blocks: vec![
                    PromptBlock::Text {
                        text: "First paragraph".to_owned(),
                    },
                    PromptBlock::Text {
                        text: "Second paragraph\nwith newline".to_owned(),
                    },
                ],
                submitted_at_utc: sample_ts(10),
            },
            AcpHolderCommand::SendPrompt {
                request_id: AcpHolderRequestId::new(2),
                blocks: Vec::new(),
                submitted_at_utc: sample_ts(20),
            },
            AcpHolderCommand::CancelTurn {
                request_id: AcpHolderRequestId::new(3),
            },
            AcpHolderCommand::GetState {
                request_id: AcpHolderRequestId::new(4),
            },
            AcpHolderCommand::Shutdown,
        ];

        assert_eq!(
            encode_acp_holder_command_parts(&AcpHolderCommand::Shutdown)?,
            (ACP_CMD_TAG_SHUTDOWN, Vec::new())
        );

        let mut cmd_wire = Vec::new();
        for cmd in &cmds {
            cmd_wire.extend_from_slice(&encode_acp_holder_command(cmd)?);
        }

        let mut cmd_decoder = FrameDecoder::new();
        let mut decoded_cmds = Vec::new();
        for chunk in cmd_wire.chunks(3) {
            cmd_decoder.push_bytes(chunk)?;
            while let Some((tag, payload)) = cmd_decoder.next_raw_frame()? {
                decoded_cmds.push(decode_acp_holder_command(tag, &payload)?);
            }
        }
        assert_eq!(decoded_cmds, cmds);

        let evts = vec![
            AcpHolderEvent::Hello(AcpHolderHello {
                tab_id,
                harness: HarnessKind::Agy,
                holder_pid: 41_200,
                harness_pid: 41_201,
                acp_session_id: "sess-agy-1".to_owned(),
                snapshot: AgentTabSnapshot {
                    tab_id,
                    title: NEW_AGENT_TAB_TITLE.to_owned(),
                    status: ActivityStatus::Idle,
                    prompt_count: 0,
                    entries: Vec::new(),
                },
                harness_exited: false,
            }),
            AcpHolderEvent::Hello(AcpHolderHello {
                tab_id,
                harness: HarnessKind::Opencode,
                holder_pid: 41_300,
                harness_pid: 41_301,
                acp_session_id: "sess-oc-2".to_owned(),
                snapshot: sample_snapshot(tab_id),
                harness_exited: true,
            }),
            AcpHolderEvent::AgentUpdated {
                updated_at_utc: sample_ts(30),
                update: AgentUpdate::TurnStarted {
                    entry_id: "entry-1".to_owned(),
                    blocks: vec![PromptBlock::Text {
                        text: "hello".to_owned(),
                    }],
                    submitted_at_utc: sample_ts(30),
                },
            },
            AcpHolderEvent::AgentUpdated {
                updated_at_utc: sample_ts(40),
                update: AgentUpdate::ThoughtDelta {
                    entry_id: "entry-2".to_owned(),
                    text_delta: "thinking".to_owned(),
                    is_complete: false,
                },
            },
            AcpHolderEvent::AgentUpdated {
                updated_at_utc: sample_ts(50),
                update: AgentUpdate::ToolCallUpserted {
                    tool_call_id: "tc-1".to_owned(),
                    title: "Read file".to_owned(),
                    detail: None,
                    status: ToolCallStatus::InProgress,
                },
            },
            AcpHolderEvent::AgentUpdated {
                updated_at_utc: sample_ts(60),
                update: AgentUpdate::AssistantDelta {
                    entry_id: "entry-3".to_owned(),
                    markdown_delta: "Done.".to_owned(),
                },
            },
            AcpHolderEvent::AgentUpdated {
                updated_at_utc: sample_ts(70),
                update: AgentUpdate::TitleChanged {
                    title: "Flow title".to_owned(),
                },
            },
            AcpHolderEvent::AgentUpdated {
                updated_at_utc: sample_ts(80),
                update: AgentUpdate::StatusChanged {
                    status: ActivityStatus::NeedsInput,
                },
            },
            AcpHolderEvent::AgentUpdated {
                updated_at_utc: sample_ts(90),
                update: AgentUpdate::TurnFinished,
            },
            AcpHolderEvent::CommandResult {
                request_id: AcpHolderRequestId::new(1),
                result: Ok(()),
            },
            AcpHolderEvent::CommandResult {
                request_id: AcpHolderRequestId::new(2),
                result: Err(RpcError::new(
                    RpcErrorCode::TurnAlreadyActive,
                    "another turn is active",
                )),
            },
            AcpHolderEvent::CommandResult {
                request_id: AcpHolderRequestId::new(3),
                result: Err(RpcError::workspace_has_open_tabs(
                    2,
                    "close open tabs first",
                )),
            },
            AcpHolderEvent::StateSnapshot {
                request_id: AcpHolderRequestId::new(4),
                snapshot: sample_snapshot(tab_id),
            },
            AcpHolderEvent::HarnessExited {
                exit_code: Some(0),
                signal: None,
            },
            AcpHolderEvent::HarnessExited {
                exit_code: None,
                signal: Some(15),
            },
            AcpHolderEvent::HarnessExited {
                exit_code: None,
                signal: None,
            },
        ];

        let mut evt_wire = Vec::new();
        for evt in &evts {
            evt_wire.extend_from_slice(&encode_acp_holder_event(evt)?);
        }

        let mut evt_decoder = FrameDecoder::new();
        let mut decoded_evts = Vec::new();
        for chunk in evt_wire.chunks(7) {
            evt_decoder.push_bytes(chunk)?;
            while let Some((tag, payload)) = evt_decoder.next_raw_frame()? {
                decoded_evts.push(decode_acp_holder_event(tag, &payload)?);
            }
        }
        assert_eq!(decoded_evts, evts);
        Ok(())
    }

    #[test]
    fn decode_rejects_unknown_tags_including_all_pty_tags_and_cross_direction_tags() {
        let valid_cmd_tags = [
            ACP_CMD_TAG_SEND_PROMPT,
            ACP_CMD_TAG_CANCEL_TURN,
            ACP_CMD_TAG_GET_STATE,
            ACP_CMD_TAG_SHUTDOWN,
        ];
        let valid_evt_tags = [
            ACP_EVT_TAG_HELLO,
            ACP_EVT_TAG_AGENT_UPDATED,
            ACP_EVT_TAG_COMMAND_RESULT,
            ACP_EVT_TAG_STATE_SNAPSHOT,
            ACP_EVT_TAG_HARNESS_EXITED,
        ];

        // Explicitly check every byte `0x00..=0xff`, including all PTY tags `0x01..=0x15` and
        // cross-direction ACP tags.
        for tag in 0x00_u8..=0xff_u8 {
            if !valid_cmd_tags.contains(&tag) {
                assert!(
                    matches!(
                        decode_acp_holder_command(tag, b"{}"),
                        Err(DaemonError::HolderProtocol { .. })
                    ),
                    "expected HolderProtocol for command tag 0x{tag:02x}"
                );
            }
            if !valid_evt_tags.contains(&tag) {
                assert!(
                    matches!(
                        decode_acp_holder_event(tag, b"{}"),
                        Err(DaemonError::HolderProtocol { .. })
                    ),
                    "expected HolderProtocol for event tag 0x{tag:02x}"
                );
            }
        }
    }

    #[test]
    fn shutdown_rejects_non_empty_payload() {
        for bad_payload in [b"{}".as_slice(), b"x", b" ", b"\0"] {
            assert!(
                matches!(
                    decode_acp_holder_command(ACP_CMD_TAG_SHUTDOWN, bad_payload),
                    Err(DaemonError::HolderProtocol { .. })
                ),
                "expected HolderProtocol for non-empty Shutdown payload {bad_payload:?}"
            );
        }
    }

    #[test]
    fn decode_rejects_malformed_json_and_invalid_embedded_protocol_fields() {
        let json_cmd_tags = [
            ACP_CMD_TAG_SEND_PROMPT,
            ACP_CMD_TAG_CANCEL_TURN,
            ACP_CMD_TAG_GET_STATE,
        ];
        for tag in json_cmd_tags {
            for bad in [b"".as_slice(), b"{bad", b"null", b"[]"] {
                assert!(
                    matches!(
                        decode_acp_holder_command(tag, bad),
                        Err(DaemonError::Json { .. })
                    ),
                    "expected Json error for command tag 0x{tag:02x} payload {bad:?}"
                );
            }
        }

        let json_evt_tags = [
            ACP_EVT_TAG_HELLO,
            ACP_EVT_TAG_AGENT_UPDATED,
            ACP_EVT_TAG_COMMAND_RESULT,
            ACP_EVT_TAG_STATE_SNAPSHOT,
            ACP_EVT_TAG_HARNESS_EXITED,
        ];
        for tag in json_evt_tags {
            for bad in [b"".as_slice(), b"{bad", b"null", b"[]"] {
                assert!(
                    matches!(
                        decode_acp_holder_event(tag, bad),
                        Err(DaemonError::Json { .. })
                    ),
                    "expected Json error for event tag 0x{tag:02x} payload {bad:?}"
                );
            }
        }

        // Invalid `UtcTimestamp` inside `SendPrompt` fails JSON deserialization.
        let bad_ts_prompt = br#"{"request_id":1,"blocks":[],"submitted_at_utc":"not-a-timestamp"}"#;
        assert!(matches!(
            decode_acp_holder_command(ACP_CMD_TAG_SEND_PROMPT, bad_ts_prompt),
            Err(DaemonError::Json { .. })
        ));

        // Invalid `TabId` inside `StateSnapshot` fails JSON deserialization.
        let bad_tab_snapshot = br#"{"request_id":1,"snapshot":{"tab_id":"not-a-uuid","title":"New agent","status":"idle","prompt_count":0,"entries":[]}}"#;
        assert!(matches!(
            decode_acp_holder_event(ACP_EVT_TAG_STATE_SNAPSHOT, bad_tab_snapshot),
            Err(DaemonError::Json { .. })
        ));
    }

    #[test]
    fn hello_rejects_mismatched_tab_id_against_snapshot_on_encode_and_decode()
    -> Result<(), Box<dyn core::error::Error>> {
        let outer_tab_id = TabId::from_bytes([0x11; 16]);
        let snapshot_tab_id = TabId::from_bytes([0x22; 16]);
        let mismatched = AcpHolderHello {
            tab_id: outer_tab_id,
            harness: HarnessKind::Agy,
            holder_pid: 1000,
            harness_pid: 1001,
            acp_session_id: "sess-mismatch".to_owned(),
            snapshot: sample_snapshot(snapshot_tab_id),
            harness_exited: false,
        };

        assert!(matches!(
            encode_acp_holder_event_parts(&AcpHolderEvent::Hello(mismatched.clone())),
            Err(DaemonError::HolderProtocol { .. })
        ));
        assert!(matches!(
            encode_acp_holder_event(&AcpHolderEvent::Hello(mismatched.clone())),
            Err(DaemonError::HolderProtocol { .. })
        ));

        // Even if a buggy peer bypasses our encoder and sends raw JSON over the socket, the
        // decoder must reject the mismatched `tab_id`.
        let raw_json = serde_json::to_vec(&mismatched)?;
        assert!(matches!(
            decode_acp_holder_event(ACP_EVT_TAG_HELLO, &raw_json),
            Err(DaemonError::HolderProtocol { .. })
        ));
        Ok(())
    }

    #[test]
    fn oversized_payloads_exceeding_max_holder_frame_payload_len_are_rejected()
    -> Result<(), DaemonError> {
        let huge_text = "a".repeat(MAX_HOLDER_FRAME_PAYLOAD_LEN + 1);
        let oversized_cmd = AcpHolderCommand::SendPrompt {
            request_id: AcpHolderRequestId::new(1),
            blocks: vec![PromptBlock::Text {
                text: huge_text.clone(),
            }],
            submitted_at_utc: sample_ts(0),
        };
        assert!(matches!(
            encode_acp_holder_command(&oversized_cmd),
            Err(DaemonError::HolderProtocol { .. })
        ));

        let tab_id = TabId::from_bytes([0x77; 16]);
        let oversized_evt = AcpHolderEvent::StateSnapshot {
            request_id: AcpHolderRequestId::new(2),
            snapshot: AgentTabSnapshot {
                tab_id,
                title: "Big".to_owned(),
                status: ActivityStatus::Done,
                prompt_count: 1,
                entries: vec![AgentTimelineEntry::AssistantMessage {
                    entry_id: "entry-1".to_owned(),
                    markdown: huge_text,
                }],
            },
        };
        assert!(matches!(
            encode_acp_holder_event(&oversized_evt),
            Err(DaemonError::HolderProtocol { .. })
        ));

        // Header declaring `MAX_HOLDER_FRAME_PAYLOAD_LEN + 1` on an ACP tag is rejected
        // immediately by `FrameDecoder`.
        let bad_len = u32::try_from(MAX_HOLDER_FRAME_PAYLOAD_LEN + 1).expect("fits u32");
        let mut bad_header = Vec::from(bad_len.to_be_bytes());
        bad_header.push(ACP_EVT_TAG_STATE_SNAPSHOT);
        let mut decoder = FrameDecoder::new();
        decoder.push_bytes(&bad_header)?;
        assert!(matches!(
            decoder.next_raw_frame(),
            Err(DaemonError::HolderProtocol { .. })
        ));
        Ok(())
    }

    fn arb_tab_id() -> impl Strategy<Value = TabId> {
        any::<[u8; 16]>().prop_map(TabId::from_bytes)
    }

    fn arb_request_id() -> impl Strategy<Value = AcpHolderRequestId> {
        any::<u64>().prop_map(AcpHolderRequestId::new)
    }

    fn arb_timestamp() -> impl Strategy<Value = UtcTimestamp> {
        (0_i64..=4_102_444_800_000_i64)
            .prop_map(|ms| UtcTimestamp::from_unix_millis(ms).expect("bounded ms is valid"))
    }

    fn arb_harness_kind() -> impl Strategy<Value = HarnessKind> {
        prop_oneof![Just(HarnessKind::Agy), Just(HarnessKind::Opencode)]
    }

    fn arb_activity_status() -> impl Strategy<Value = ActivityStatus> {
        prop_oneof![
            Just(ActivityStatus::Idle),
            Just(ActivityStatus::Working),
            Just(ActivityStatus::Done),
            Just(ActivityStatus::NeedsInput),
        ]
    }

    fn arb_tool_call_status() -> impl Strategy<Value = ToolCallStatus> {
        prop_oneof![
            Just(ToolCallStatus::Pending),
            Just(ToolCallStatus::InProgress),
            Just(ToolCallStatus::Completed),
            Just(ToolCallStatus::Failed),
        ]
    }

    fn arb_rpc_error_code() -> impl Strategy<Value = RpcErrorCode> {
        prop_oneof![
            Just(RpcErrorCode::InvalidPath),
            Just(RpcErrorCode::NotADirectory),
            Just(RpcErrorCode::PermissionDenied),
            Just(RpcErrorCode::NotFound),
            Just(RpcErrorCode::WorkspaceAlreadyOpen),
            Just(RpcErrorCode::WorkspaceHasOpenTabs),
            Just(RpcErrorCode::HarnessNotConfigured),
            Just(RpcErrorCode::HarnessSpawnFailed),
            Just(RpcErrorCode::TurnAlreadyActive),
            Just(RpcErrorCode::IoError),
        ]
    }

    fn arb_rpc_error() -> impl Strategy<Value = RpcError> {
        (arb_rpc_error_code(), ".*", any::<Option<u32>>()).prop_map(|(code, message, open_tabs)| {
            RpcError {
                code,
                message,
                open_tabs,
            }
        })
    }

    fn arb_prompt_block() -> impl Strategy<Value = PromptBlock> {
        ".*".prop_map(|text| PromptBlock::Text { text })
    }

    fn arb_timeline_entry() -> impl Strategy<Value = AgentTimelineEntry> {
        prop_oneof![
            (
                "[a-z0-9_-]{1,16}",
                prop::collection::vec(arb_prompt_block(), 0..=4),
                arb_timestamp(),
            )
                .prop_map(|(entry_id, blocks, submitted_at_utc)| {
                    AgentTimelineEntry::UserPrompt {
                        entry_id,
                        blocks,
                        submitted_at_utc,
                    }
                }),
            ("[a-z0-9_-]{1,16}", ".*", any::<bool>()).prop_map(|(entry_id, text, is_complete)| {
                AgentTimelineEntry::Thought {
                    entry_id,
                    text,
                    is_complete,
                }
            }),
            (
                "[a-z0-9_-]{1,16}",
                ".*",
                prop::option::of(".*"),
                arb_tool_call_status(),
            )
                .prop_map(|(tool_call_id, title, detail, status)| {
                    AgentTimelineEntry::ToolCall {
                        tool_call_id,
                        title,
                        detail,
                        status,
                    }
                }),
            ("[a-z0-9_-]{1,16}", ".*").prop_map(|(entry_id, markdown)| {
                AgentTimelineEntry::AssistantMessage { entry_id, markdown }
            }),
        ]
    }

    fn arb_snapshot_for(tab_id: TabId) -> impl Strategy<Value = AgentTabSnapshot> {
        (
            ".*",
            arb_activity_status(),
            any::<u64>(),
            prop::collection::vec(arb_timeline_entry(), 0..=5),
        )
            .prop_map(
                move |(title, status, prompt_count, entries)| AgentTabSnapshot {
                    tab_id,
                    title,
                    status,
                    prompt_count,
                    entries,
                },
            )
    }

    fn arb_snapshot() -> impl Strategy<Value = AgentTabSnapshot> {
        arb_tab_id().prop_flat_map(arb_snapshot_for)
    }

    fn arb_agent_update() -> impl Strategy<Value = AgentUpdate> {
        prop_oneof![
            (
                "[a-z0-9_-]{1,16}",
                prop::collection::vec(arb_prompt_block(), 0..=4),
                arb_timestamp(),
            )
                .prop_map(|(entry_id, blocks, submitted_at_utc)| {
                    AgentUpdate::TurnStarted {
                        entry_id,
                        blocks,
                        submitted_at_utc,
                    }
                }),
            ("[a-z0-9_-]{1,16}", ".*", any::<bool>()).prop_map(
                |(entry_id, text_delta, is_complete)| AgentUpdate::ThoughtDelta {
                    entry_id,
                    text_delta,
                    is_complete,
                }
            ),
            ("[a-z0-9_-]{1,16}", ".*").prop_map(|(entry_id, markdown_delta)| {
                AgentUpdate::AssistantDelta {
                    entry_id,
                    markdown_delta,
                }
            }),
            (
                "[a-z0-9_-]{1,16}",
                ".*",
                prop::option::of(".*"),
                arb_tool_call_status(),
            )
                .prop_map(|(tool_call_id, title, detail, status)| {
                    AgentUpdate::ToolCallUpserted {
                        tool_call_id,
                        title,
                        detail,
                        status,
                    }
                }),
            ".*".prop_map(|title| AgentUpdate::TitleChanged { title }),
            Just(AgentUpdate::TurnFinished),
            arb_activity_status().prop_map(|status| AgentUpdate::StatusChanged { status }),
        ]
    }

    fn arb_hello() -> impl Strategy<Value = AcpHolderHello> {
        (
            arb_tab_id(),
            arb_harness_kind(),
            any::<i32>(),
            any::<u32>(),
            ".*",
            any::<bool>(),
        )
            .prop_flat_map(
                |(tab_id, harness, holder_pid, harness_pid, acp_session_id, harness_exited)| {
                    arb_snapshot_for(tab_id).prop_map(move |snapshot| AcpHolderHello {
                        tab_id,
                        harness,
                        holder_pid,
                        harness_pid,
                        acp_session_id: acp_session_id.clone(),
                        snapshot,
                        harness_exited,
                    })
                },
            )
    }

    fn arb_command() -> impl Strategy<Value = AcpHolderCommand> {
        prop_oneof![
            (
                arb_request_id(),
                prop::collection::vec(arb_prompt_block(), 0..=4),
                arb_timestamp(),
            )
                .prop_map(|(request_id, blocks, submitted_at_utc)| {
                    AcpHolderCommand::SendPrompt {
                        request_id,
                        blocks,
                        submitted_at_utc,
                    }
                }),
            arb_request_id().prop_map(|request_id| AcpHolderCommand::CancelTurn { request_id }),
            arb_request_id().prop_map(|request_id| AcpHolderCommand::GetState { request_id }),
            Just(AcpHolderCommand::Shutdown),
        ]
    }

    fn arb_event() -> impl Strategy<Value = AcpHolderEvent> {
        prop_oneof![
            arb_hello().prop_map(AcpHolderEvent::Hello),
            (arb_timestamp(), arb_agent_update()).prop_map(|(updated_at_utc, update)| {
                AcpHolderEvent::AgentUpdated {
                    updated_at_utc,
                    update,
                }
            }),
            (arb_request_id(), prop_oneof![
                Just(Ok(())),
                arb_rpc_error().prop_map(Err)
            ],)
                .prop_map(|(request_id, result)| AcpHolderEvent::CommandResult {
                    request_id,
                    result,
                }),
            (arb_request_id(), arb_snapshot()).prop_map(|(request_id, snapshot)| {
                AcpHolderEvent::StateSnapshot {
                    request_id,
                    snapshot,
                }
            }),
            (any::<Option<i32>>(), any::<Option<i32>>()).prop_map(|(exit_code, signal)| {
                AcpHolderEvent::HarnessExited { exit_code, signal }
            }),
        ]
    }

    proptest! {
        #[test]
        fn proptest_commands_round_trip_across_arbitrary_chunk_splits(
            cmds in prop::collection::vec(arb_command(), 1..=10),
            chunk_sizes in prop::collection::vec(1_usize..=64_usize, 1..=32),
        ) {
            let mut wire = Vec::new();
            for cmd in &cmds {
                let encoded = encode_acp_holder_command(cmd)
                    .map_err(|err| TestCaseError::fail(err.to_string()))?;
                wire.extend_from_slice(&encoded);
            }

            let mut decoder = FrameDecoder::new();
            let mut decoded = Vec::new();
            let mut offset = 0_usize;
            let mut size_idx = 0_usize;
            while offset < wire.len() {
                let step = chunk_sizes[size_idx % chunk_sizes.len()];
                size_idx += 1;
                let end = (offset + step).min(wire.len());
                decoder
                    .push_bytes(&wire[offset..end])
                    .map_err(|err| TestCaseError::fail(err.to_string()))?;
                while let Some((tag, payload)) = decoder
                    .next_raw_frame()
                    .map_err(|err| TestCaseError::fail(err.to_string()))?
                {
                    let cmd = decode_acp_holder_command(tag, &payload)
                        .map_err(|err| TestCaseError::fail(err.to_string()))?;
                    decoded.push(cmd);
                }
                offset = end;
            }

            prop_assert_eq!(decoded, cmds);
            let trailing = decoder
                .next_raw_frame()
                .map_err(|err| TestCaseError::fail(err.to_string()))?;
            prop_assert!(trailing.is_none());
        }

        #[test]
        fn proptest_events_round_trip_across_arbitrary_chunk_splits(
            evts in prop::collection::vec(arb_event(), 1..=10),
            chunk_sizes in prop::collection::vec(1_usize..=64_usize, 1..=32),
        ) {
            let mut wire = Vec::new();
            for evt in &evts {
                let encoded = encode_acp_holder_event(evt)
                    .map_err(|err| TestCaseError::fail(err.to_string()))?;
                wire.extend_from_slice(&encoded);
            }

            let mut decoder = FrameDecoder::new();
            let mut decoded = Vec::new();
            let mut offset = 0_usize;
            let mut size_idx = 0_usize;
            while offset < wire.len() {
                let step = chunk_sizes[size_idx % chunk_sizes.len()];
                size_idx += 1;
                let end = (offset + step).min(wire.len());
                decoder
                    .push_bytes(&wire[offset..end])
                    .map_err(|err| TestCaseError::fail(err.to_string()))?;
                while let Some((tag, payload)) = decoder
                    .next_raw_frame()
                    .map_err(|err| TestCaseError::fail(err.to_string()))?
                {
                    let evt = decode_acp_holder_event(tag, &payload)
                        .map_err(|err| TestCaseError::fail(err.to_string()))?;
                    decoded.push(evt);
                }
                offset = end;
            }

            prop_assert_eq!(decoded, evts);
            let trailing = decoder
                .next_raw_frame()
                .map_err(|err| TestCaseError::fail(err.to_string()))?;
            prop_assert!(trailing.is_none());
        }

        #[test]
        fn proptest_unknown_tags_fail_with_holder_protocol(
            tag in any::<u8>(),
            payload in prop::collection::vec(any::<u8>(), 0..=32),
        ) {
            let is_cmd_tag = matches!(
                tag,
                ACP_CMD_TAG_SEND_PROMPT
                    | ACP_CMD_TAG_CANCEL_TURN
                    | ACP_CMD_TAG_GET_STATE
                    | ACP_CMD_TAG_SHUTDOWN
            );
            if !is_cmd_tag {
                let res = decode_acp_holder_command(tag, &payload);
                prop_assert!(
                    matches!(res, Err(DaemonError::HolderProtocol { .. })),
                    "expected HolderProtocol for unknown command tag 0x{tag:02x}, got {res:?}"
                );
            }

            let is_evt_tag = matches!(
                tag,
                ACP_EVT_TAG_HELLO
                    | ACP_EVT_TAG_AGENT_UPDATED
                    | ACP_EVT_TAG_COMMAND_RESULT
                    | ACP_EVT_TAG_STATE_SNAPSHOT
                    | ACP_EVT_TAG_HARNESS_EXITED
            );
            if !is_evt_tag {
                let res = decode_acp_holder_event(tag, &payload);
                prop_assert!(
                    matches!(res, Err(DaemonError::HolderProtocol { .. })),
                    "expected HolderProtocol for unknown event tag 0x{tag:02x}, got {res:?}"
                );
            }
        }

        #[test]
        fn proptest_mismatched_hello_tab_id_is_rejected(
            mut hello in arb_hello(),
            other_tab_id in arb_tab_id(),
        ) {
            prop_assume!(hello.tab_id != other_tab_id);
            hello.snapshot.tab_id = other_tab_id;

            let enc_res = encode_acp_holder_event(&AcpHolderEvent::Hello(hello.clone()));
            prop_assert!(
                matches!(enc_res, Err(DaemonError::HolderProtocol { .. })),
                "expected HolderProtocol on mismatched Hello encode, got {enc_res:?}"
            );
            let raw_json = serde_json::to_vec(&hello)
                .map_err(|err| TestCaseError::fail(err.to_string()))?;
            let dec_res = decode_acp_holder_event(ACP_EVT_TAG_HELLO, &raw_json);
            prop_assert!(
                matches!(dec_res, Err(DaemonError::HolderProtocol { .. })),
                "expected HolderProtocol on mismatched Hello decode, got {dec_res:?}"
            );
        }
    }
}
