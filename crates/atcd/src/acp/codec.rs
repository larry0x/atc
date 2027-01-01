use {
    agent_client_protocol_schema::{
        MethodDispatchError, ProtocolVersion,
        v1::{
            AGENT_METHOD_NAMES, AgentNotification, AgentRequest, AgentResponse,
            CLIENT_METHOD_NAMES, CancelNotification, ClientCapabilities, ContentBlock,
            Error as AcpRpcError, Implementation, InitializeRequest, InitializeResponse,
            JsonRpcMessage, NewSessionRequest, NewSessionResponse, Notification, PermissionOption,
            PermissionOptionKind, PromptRequest, PromptResponse, Request, RequestId,
            RequestPermissionOutcome, RequestPermissionRequest, RequestPermissionResponse,
            Response, SelectedPermissionOutcome, SessionId, SessionNotification, TextContent,
        },
    },
    atc_protocol::PromptBlock,
    serde::Serialize,
    serde_json::Value,
    std::path::Path,
    thiserror::Error,
};

/// Default maximum permitted byte length (`8` mebibytes) of a single incoming ACP JSON-RPC line
/// (excluding the trailing `\n` or `\r\n` delimiter).
pub const MAX_ACP_LINE_BYTES: usize = 8 * 1024 * 1024;

/// Programmatic client name advertised during ACP `initialize`.
pub const ACP_CLIENT_NAME: &str = "atc";

/// Client version advertised during ACP `initialize`.
pub const ACP_CLIENT_VERSION: &str = env!("CARGO_PKG_VERSION");

const DECODER_COMPACT_THRESHOLD: usize = 65_536;

/// Errors produced while encoding or decoding newline-delimited ACP JSON-RPC `2.0` messages.
#[derive(Debug, Error)]
pub enum AcpCodecError {
    #[error("ACP JSON-RPC decoder is poisoned after an unrecoverable line-framing error")]
    DecoderPoisoned,

    #[error("ACP JSON-RPC line length {observed_bytes} exceeds maximum {max_bytes} bytes")]
    LineTooLong {
        observed_bytes: usize,
        max_bytes: usize,
    },

    #[error("ACP JSON-RPC stream reached EOF with {buffered_bytes} unterminated byte(s) remaining")]
    UnexpectedEof { buffered_bytes: usize },

    #[error("ACP JSON-RPC line is not valid UTF-8: {source}")]
    InvalidUtf8 {
        #[source]
        source: std::str::Utf8Error,
    },

    #[error("ACP JSON-RPC line is not valid JSON: {source}")]
    InvalidJson {
        #[source]
        source: serde_json::Error,
    },

    #[error("failed to serialize ACP JSON-RPC message: {source}")]
    Serialize {
        #[source]
        source: serde_json::Error,
    },

    #[error("serialized ACP JSON-RPC message contains an embedded line-terminator byte")]
    EmbeddedNewline,

    #[error("invalid JSON-RPC 2.0 envelope: {reason}")]
    InvalidEnvelope { reason: &'static str },

    #[error("invalid ACP payload for method `{method}`: {source}")]
    InvalidMethodPayload {
        method: String,
        #[source]
        source: serde_json::Error,
    },

    #[error("invalid ACP response payload for method `{method}`: {source}")]
    InvalidResponsePayload {
        method: String,
        #[source]
        source: MethodDispatchError,
    },
}

/// Incoming JSON-RPC `2.0` response correlated to a previously sent client-to-agent request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IncomingAcpResponse {
    /// Successful JSON-RPC response carrying a raw `result` payload to decode via the originating method.
    Result { id: RequestId, result: Value },
    /// Failed JSON-RPC response carrying a typed ACP error object.
    Error { id: RequestId, error: AcpRpcError },
}

impl IncomingAcpResponse {
    pub const fn id(&self) -> &RequestId {
        match self {
            Self::Result { id, .. } | Self::Error { id, .. } => id,
        }
    }
}

/// Typed incoming JSON-RPC `2.0` message decoded from an ACP harness subprocess's `stdout`.
#[derive(Clone, Debug, PartialEq)]
pub enum IncomingAcpMessage {
    /// Response to an outgoing client request (`initialize`, `session/new`, `session/prompt`, etc.).
    Response(IncomingAcpResponse),
    /// `session/update` notification carrying a structured ACP [`SessionNotification`].
    SessionUpdate(Box<SessionNotification>),
    /// `session/request_permission` request from the harness requiring a JSON-RPC response.
    PermissionRequest {
        id: RequestId,
        request: Box<RequestPermissionRequest>,
    },
    /// Any other incoming JSON-RPC request method (such as `fs/*` or `terminal/*`) so the caller
    /// can reply with `-32601` (`Method not found`) without terminating the stream.
    UnsupportedRequest {
        id: RequestId,
        method: String,
        params: Option<Value>,
    },
    /// Any incoming notification other than `session/update`, returned so the caller can ignore it cleanly.
    UnknownNotification {
        method: String,
        params: Option<Value>,
    },
}

/// Builds the version-`1` ACP `initialize` request per Section `6.2` of `docs/spec.md`.
pub fn build_initialize_request() -> InitializeRequest {
    InitializeRequest::new(ProtocolVersion::V1)
        .client_capabilities(ClientCapabilities::new())
        .client_info(Implementation::new(ACP_CLIENT_NAME, ACP_CLIENT_VERSION))
}

/// Converts [`PromptBlock`] slices 100% verbatim into ACP [`ContentBlock`] entries without adding
/// wrappers, system prompts, or mutations.
pub fn prompt_blocks_to_acp_content(blocks: &[PromptBlock]) -> Vec<ContentBlock> {
    blocks
        .iter()
        .map(|block| match block {
            PromptBlock::Text { text } => ContentBlock::Text(TextContent::new(text.as_str())),
        })
        .collect()
}

/// Encodes an ACP `initialize` JSON-RPC `2.0` request line:
/// `{ protocolVersion: 1, clientCapabilities: {}, clientInfo: { name: "atc", version: "0.1.0" } }`.
pub fn encode_initialize_request(id: RequestId) -> Result<Vec<u8>, AcpCodecError> {
    let request = build_initialize_request();
    let mut params =
        serde_json::to_value(&request).map_err(|source| AcpCodecError::Serialize { source })?;
    // `ClientCapabilities::default()` serializes explicit `false` sub-fields; normalize default-empty
    // capabilities to `{}` on the wire per Section 6.2 of `docs/spec.md` while remaining round-trip
    // identical under `InitializeRequest` deserialization.
    if request.client_capabilities == ClientCapabilities::default()
        && let Some(obj) = params.as_object_mut()
    {
        obj.insert(
            "clientCapabilities".to_owned(),
            Value::Object(serde_json::Map::new()),
        );
    }
    encode_request(id, AGENT_METHOD_NAMES.initialize, Some(&params))
}

/// Encodes an ACP `session/new` JSON-RPC `2.0` request line with `{ cwd, mcpServers: [] }`.
pub fn encode_new_session_request(
    id: RequestId,
    workspace_path: &Path,
) -> Result<Vec<u8>, AcpCodecError> {
    let params = NewSessionRequest::new(workspace_path);
    encode_request(id, AGENT_METHOD_NAMES.session_new, Some(&params))
}

/// Encodes an ACP `session/prompt` JSON-RPC `2.0` request line forwarding `blocks` 100% verbatim.
pub fn encode_prompt_request(
    id: RequestId,
    session_id: &str,
    blocks: &[PromptBlock],
) -> Result<Vec<u8>, AcpCodecError> {
    let params = PromptRequest::new(
        SessionId::new(session_id),
        prompt_blocks_to_acp_content(blocks),
    );
    encode_request(id, AGENT_METHOD_NAMES.session_prompt, Some(&params))
}

/// Encodes an ACP `session/cancel` JSON-RPC `2.0` notification line with `{ sessionId }`.
pub fn encode_cancel_notification(session_id: &str) -> Result<Vec<u8>, AcpCodecError> {
    let params = CancelNotification::new(SessionId::new(session_id));
    encode_notification(AGENT_METHOD_NAMES.session_cancel, Some(&params))
}

/// Encodes an ACP `session/request_permission` JSON-RPC `2.0` success response line.
pub fn encode_permission_response(
    id: RequestId,
    response: &RequestPermissionResponse,
) -> Result<Vec<u8>, AcpCodecError> {
    let envelope = JsonRpcMessage::wrap(
        Response::<&RequestPermissionResponse, AcpRpcError>::Result {
            id,
            result: response,
        },
    );
    encode_json_line(&envelope)
}

/// Encodes a JSON-RPC `2.0` error response line (for example `-32601` `Method not found`).
pub fn encode_error_response(id: RequestId, error: &AcpRpcError) -> Result<Vec<u8>, AcpCodecError> {
    let envelope = JsonRpcMessage::wrap(Response::<Value, &AcpRpcError>::Error { id, error });
    encode_json_line(&envelope)
}

/// Encodes a generic newline-terminated JSON-RPC `2.0` request.
pub fn encode_request<P: Serialize>(
    id: RequestId,
    method: &str,
    params: Option<&P>,
) -> Result<Vec<u8>, AcpCodecError> {
    let envelope = JsonRpcMessage::wrap(Request {
        id,
        method: method.into(),
        params,
    });
    encode_json_line(&envelope)
}

/// Encodes a generic newline-terminated JSON-RPC `2.0` notification.
pub fn encode_notification<P: Serialize>(
    method: &str,
    params: Option<&P>,
) -> Result<Vec<u8>, AcpCodecError> {
    let envelope = JsonRpcMessage::wrap(Notification {
        method: method.into(),
        params,
    });
    encode_json_line(&envelope)
}

fn encode_json_line<T: Serialize>(value: &T) -> Result<Vec<u8>, AcpCodecError> {
    let mut bytes =
        serde_json::to_vec(value).map_err(|source| AcpCodecError::Serialize { source })?;
    if bytes.iter().any(|&b| b == b'\n' || b == b'\r') {
        return Err(AcpCodecError::EmbeddedNewline);
    }
    bytes.push(b'\n');
    Ok(bytes)
}

/// Parses a successful JSON-RPC `result` using `agent-client-protocol-schema`'s explicit
/// method-based constructor (`AgentResponse::from_method_and_result`).
pub fn parse_agent_response(method: &str, result: Value) -> Result<AgentResponse, AcpCodecError> {
    AgentResponse::from_method_and_result(method, result).map_err(|source| {
        AcpCodecError::InvalidResponsePayload {
            method: method.to_owned(),
            source,
        }
    })
}

/// Parses a successful JSON-RPC `result` for an `initialize` request.
pub fn parse_initialize_response(result: Value) -> Result<InitializeResponse, AcpCodecError> {
    match parse_agent_response(AGENT_METHOD_NAMES.initialize, result)? {
        AgentResponse::InitializeResponse(resp) => Ok(resp),
        _ => Err(AcpCodecError::InvalidEnvelope {
            reason: "unexpected response variant for initialize",
        }),
    }
}

/// Parses a successful JSON-RPC `result` for a `session/new` request.
pub fn parse_new_session_response(result: Value) -> Result<NewSessionResponse, AcpCodecError> {
    match parse_agent_response(AGENT_METHOD_NAMES.session_new, result)? {
        AgentResponse::NewSessionResponse(resp) => Ok(resp),
        _ => Err(AcpCodecError::InvalidEnvelope {
            reason: "unexpected response variant for session/new",
        }),
    }
}

/// Parses a successful JSON-RPC `result` for a `session/prompt` request.
pub fn parse_prompt_response(result: Value) -> Result<PromptResponse, AcpCodecError> {
    match parse_agent_response(AGENT_METHOD_NAMES.session_prompt, result)? {
        AgentResponse::PromptResponse(resp) => Ok(resp),
        _ => Err(AcpCodecError::InvalidEnvelope {
            reason: "unexpected response variant for session/prompt",
        }),
    }
}

/// Pure version-`1` automatic permission-option selector for ACP `session/request_permission`.
///
/// Selection priority:
/// 1. First option with [`PermissionOptionKind::AllowOnce`].
/// 2. First option with [`PermissionOptionKind::AllowAlways`].
/// 3. First option with [`PermissionOptionKind::RejectOnce`] (deterministic rejection when zero `allow_*` options exist).
/// 4. First option with [`PermissionOptionKind::RejectAlways`].
/// 5. [`RequestPermissionOutcome::Cancelled`] when `options` is empty or contains no selectable option kind.
pub fn select_permission_outcome(options: &[PermissionOption]) -> RequestPermissionOutcome {
    let selected = options
        .iter()
        .find(|opt| opt.kind == PermissionOptionKind::AllowOnce)
        .or_else(|| {
            options
                .iter()
                .find(|opt| opt.kind == PermissionOptionKind::AllowAlways)
        })
        .or_else(|| {
            options
                .iter()
                .find(|opt| opt.kind == PermissionOptionKind::RejectOnce)
        })
        .or_else(|| {
            options
                .iter()
                .find(|opt| opt.kind == PermissionOptionKind::RejectAlways)
        });

    match selected {
        Some(opt) => RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new(
            opt.option_id.clone(),
        )),
        None => RequestPermissionOutcome::Cancelled,
    }
}

/// Builds the automatic [`RequestPermissionResponse`] for an incoming [`RequestPermissionRequest`].
pub fn build_auto_permission_response(
    request: &RequestPermissionRequest,
) -> RequestPermissionResponse {
    RequestPermissionResponse::new(select_permission_outcome(&request.options))
}

/// Pure incremental streaming decoder for bounded newline-delimited ACP JSON-RPC `2.0` streams.
///
/// Enforces `max_line_bytes` immediately as chunks arrive (even before any `\n` byte is received)
/// so an unbounded unterminated line poisons and clears the buffer immediately without unbounded
/// memory growth.
#[derive(Clone, Debug)]
pub struct AcpJsonRpcDecoder {
    buf: Vec<u8>,
    read_pos: usize,
    scan_pos: usize,
    max_line_bytes: usize,
    tail_len: usize,
    tail_ends_with_cr: bool,
    poisoned: bool,
}

impl Default for AcpJsonRpcDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl AcpJsonRpcDecoder {
    /// Creates a decoder enforcing [`MAX_ACP_LINE_BYTES`] per line.
    pub fn new() -> Self {
        Self::with_max_line_bytes(MAX_ACP_LINE_BYTES)
    }

    /// Creates a decoder enforcing a caller-specified maximum byte length per line
    /// (excluding the trailing `\n` or `\r\n` delimiter).
    pub fn with_max_line_bytes(max_line_bytes: usize) -> Self {
        Self {
            buf: Vec::new(),
            read_pos: 0,
            scan_pos: 0,
            max_line_bytes,
            tail_len: 0,
            tail_ends_with_cr: false,
            poisoned: false,
        }
    }

    pub const fn max_line_bytes(&self) -> usize {
        self.max_line_bytes
    }

    pub const fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    /// Returns the number of unconsumed bytes currently buffered.
    pub fn buffered_len(&self) -> usize {
        self.buf.len() - self.read_pos
    }

    /// Returns `true` when one or more unconsumed bytes remain buffered.
    pub fn has_buffered_bytes(&self) -> bool {
        self.buffered_len() > 0
    }

    /// Feeds an arbitrary chunk of raw `stdout` bytes into the decoder.
    ///
    /// Rejects immediately and poisons the decoder if any complete line or unterminated trailing
    /// segment exceeds `max_line_bytes`.
    pub fn push_bytes(&mut self, chunk: &[u8]) -> Result<(), AcpCodecError> {
        if self.poisoned {
            return Err(AcpCodecError::DecoderPoisoned);
        }
        if chunk.is_empty() {
            return Ok(());
        }

        let mut tail_len = self.tail_len;
        let mut tail_ends_with_cr = self.tail_ends_with_cr;
        let mut start = 0;

        while start < chunk.len() {
            if let Some(rel_nl) = chunk[start..].iter().position(|&b| b == b'\n') {
                let seg = &chunk[start..start + rel_nl];
                let combined_len = tail_len.saturating_add(seg.len());
                let ends_with_cr = if let Some(&last) = seg.last() {
                    last == b'\r'
                } else {
                    tail_ends_with_cr
                };
                let line_len = if ends_with_cr {
                    combined_len.saturating_sub(1)
                } else {
                    combined_len
                };
                if line_len > self.max_line_bytes {
                    self.poison();
                    return Err(AcpCodecError::LineTooLong {
                        observed_bytes: line_len,
                        max_bytes: self.max_line_bytes,
                    });
                }
                tail_len = 0;
                tail_ends_with_cr = false;
                start += rel_nl + 1;
            } else {
                let seg = &chunk[start..];
                tail_len = tail_len.saturating_add(seg.len());
                if let Some(&last) = seg.last() {
                    tail_ends_with_cr = last == b'\r';
                }
                // Allow a single extra `\r` byte right at the boundary in case `\n` arrives first in
                // the next chunk (`\r\n` split across chunks).
                let max_unterminated = if tail_ends_with_cr {
                    self.max_line_bytes.saturating_add(1)
                } else {
                    self.max_line_bytes
                };
                if tail_len > max_unterminated {
                    self.poison();
                    return Err(AcpCodecError::LineTooLong {
                        observed_bytes: tail_len,
                        max_bytes: self.max_line_bytes,
                    });
                }
                break;
            }
        }

        if self.read_pos > 0 && self.read_pos == self.buf.len() {
            self.buf.clear();
            self.read_pos = 0;
            self.scan_pos = 0;
        }
        self.buf.extend_from_slice(chunk);
        self.tail_len = tail_len;
        self.tail_ends_with_cr = tail_ends_with_cr;
        Ok(())
    }

    /// Decodes the next complete `\n`- or `\r\n`-terminated JSON-RPC `2.0` message, skipping
    /// empty/whitespace-only lines.
    ///
    /// Returns `Ok(None)` when more bytes are required. When a single complete line contains
    /// invalid UTF-8, invalid JSON, or an invalid envelope/payload, that line is consumed before
    /// returning `Err(...)` so subsequent newline-delimited messages remain aligned.
    pub fn next_message(&mut self) -> Result<Option<IncomingAcpMessage>, AcpCodecError> {
        if self.poisoned {
            return Err(AcpCodecError::DecoderPoisoned);
        }

        loop {
            let search_slice = &self.buf[self.scan_pos..];
            let Some(rel_nl) = search_slice.iter().position(|&b| b == b'\n') else {
                self.scan_pos = self.buf.len();
                return Ok(None);
            };

            let nl_idx = self.scan_pos + rel_nl;
            let line_start = self.read_pos;
            let mut line_end = nl_idx;
            if line_end > line_start && self.buf[line_end - 1] == b'\r' {
                line_end -= 1;
            }

            let parsed = decode_incoming_line(&self.buf[line_start..line_end]);
            self.advance(nl_idx - line_start + 1);

            match parsed? {
                Some(message) => return Ok(Some(message)),
                None => continue,
            }
        }
    }

    /// Verifies clean stream completion at EOF.
    ///
    /// Call after draining [`Self::next_message`] until `Ok(None)`. Fails if the decoder is
    /// poisoned or if any unterminated trailing bytes remain buffered at EOF.
    pub fn finish(&mut self) -> Result<(), AcpCodecError> {
        if self.poisoned {
            return Err(AcpCodecError::DecoderPoisoned);
        }
        let remaining = self.buffered_len();
        if remaining > 0 {
            return Err(AcpCodecError::UnexpectedEof {
                buffered_bytes: remaining,
            });
        }
        Ok(())
    }

    fn advance(&mut self, consumed: usize) {
        self.read_pos += consumed;
        if self.read_pos == self.buf.len() {
            self.buf.clear();
            self.read_pos = 0;
            self.scan_pos = 0;
        } else if self.read_pos >= DECODER_COMPACT_THRESHOLD {
            self.buf.drain(..self.read_pos);
            self.read_pos = 0;
            self.scan_pos = 0;
        } else {
            self.scan_pos = self.read_pos;
        }
    }

    fn poison(&mut self) {
        self.poisoned = true;
        self.buf.clear();
        self.read_pos = 0;
        self.scan_pos = 0;
        self.tail_len = 0;
        self.tail_ends_with_cr = false;
    }
}

fn decode_incoming_line(raw_line: &[u8]) -> Result<Option<IncomingAcpMessage>, AcpCodecError> {
    let text =
        std::str::from_utf8(raw_line).map_err(|source| AcpCodecError::InvalidUtf8 { source })?;
    if text.trim().is_empty() {
        return Ok(None);
    }

    let value: Value =
        serde_json::from_str(text).map_err(|source| AcpCodecError::InvalidJson { source })?;
    let Value::Object(mut obj) = value else {
        return Err(AcpCodecError::InvalidEnvelope {
            reason: "top-level JSON-RPC message must be an object",
        });
    };

    if obj.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return Err(AcpCodecError::InvalidEnvelope {
            reason: "missing or unsupported `jsonrpc` version (expected \"2.0\")",
        });
    }

    let has_id = obj.contains_key("id");
    let has_method = obj.contains_key("method");
    let has_result = obj.contains_key("result");
    let has_error = obj.contains_key("error");

    if has_method {
        if has_result || has_error {
            return Err(AcpCodecError::InvalidEnvelope {
                reason: "request or notification must not contain `result` or `error`",
            });
        }
        let Some(method) = obj.remove("method").and_then(|val| match val {
            Value::String(s) if !s.is_empty() => Some(s),
            _ => None,
        }) else {
            return Err(AcpCodecError::InvalidEnvelope {
                reason: "`method` must be a non-empty string",
            });
        };
        let params = obj.remove("params");

        if has_id {
            let id = parse_request_id(obj.remove("id"))?;
            return decode_incoming_request(id, method, params).map(Some);
        }
        return decode_incoming_notification(method, params).map(Some);
    }

    if !has_id {
        return Err(AcpCodecError::InvalidEnvelope {
            reason: "message must contain either `method` or `id`",
        });
    }
    if has_result == has_error {
        return Err(AcpCodecError::InvalidEnvelope {
            reason: "response must contain exactly one of `result` or `error`",
        });
    }

    let id = parse_request_id(obj.remove("id"))?;
    if let Some(result) = obj.remove("result") {
        return Ok(Some(IncomingAcpMessage::Response(
            IncomingAcpResponse::Result { id, result },
        )));
    }

    let Some(err_val) = obj.remove("error") else {
        return Err(AcpCodecError::InvalidEnvelope {
            reason: "response missing `error` field",
        });
    };
    let error: AcpRpcError =
        serde_json::from_value(err_val).map_err(|_| AcpCodecError::InvalidEnvelope {
            reason: "malformed JSON-RPC `error` object",
        })?;
    Ok(Some(IncomingAcpMessage::Response(
        IncomingAcpResponse::Error { id, error },
    )))
}

fn parse_request_id(raw: Option<Value>) -> Result<RequestId, AcpCodecError> {
    let Some(val) = raw else {
        return Err(AcpCodecError::InvalidEnvelope {
            reason: "missing `id` field",
        });
    };
    serde_json::from_value::<RequestId>(val).map_err(|_| AcpCodecError::InvalidEnvelope {
        reason: "`id` must be an integer, string, or null",
    })
}

fn decode_incoming_request(
    id: RequestId,
    method: String,
    params: Option<Value>,
) -> Result<IncomingAcpMessage, AcpCodecError> {
    if method == CLIENT_METHOD_NAMES.session_request_permission {
        let params_ref = params.as_ref().unwrap_or(&Value::Null);
        match AgentRequest::from_method_and_params(&method, params_ref) {
            Ok(AgentRequest::RequestPermissionRequest(req)) => {
                Ok(IncomingAcpMessage::PermissionRequest {
                    id,
                    request: Box::new(req),
                })
            },
            Ok(_) => Err(AcpCodecError::InvalidEnvelope {
                reason: "unexpected request variant for session/request_permission",
            }),
            Err(MethodDispatchError::InvalidPayload { method, source }) => {
                Err(AcpCodecError::InvalidMethodPayload { method, source })
            },
            Err(_) => Err(AcpCodecError::InvalidEnvelope {
                reason: "failed to dispatch session/request_permission request",
            }),
        }
    } else {
        Ok(IncomingAcpMessage::UnsupportedRequest { id, method, params })
    }
}

fn decode_incoming_notification(
    method: String,
    params: Option<Value>,
) -> Result<IncomingAcpMessage, AcpCodecError> {
    if method == CLIENT_METHOD_NAMES.session_update {
        let params_ref = params.as_ref().unwrap_or(&Value::Null);
        match AgentNotification::from_method_and_params(&method, params_ref) {
            Ok(AgentNotification::SessionNotification(notif)) => {
                Ok(IncomingAcpMessage::SessionUpdate(Box::new(notif)))
            },
            Ok(_) => Err(AcpCodecError::InvalidEnvelope {
                reason: "unexpected notification variant for session/update",
            }),
            Err(MethodDispatchError::InvalidPayload { method, source }) => {
                Err(AcpCodecError::InvalidMethodPayload { method, source })
            },
            Err(_) => Err(AcpCodecError::InvalidEnvelope {
                reason: "failed to dispatch session/update notification",
            }),
        }
    } else {
        Ok(IncomingAcpMessage::UnknownNotification { method, params })
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        agent_client_protocol_schema::v1::{
            ClientRequest, ContentChunk, SessionUpdate, StopReason, ToolCallUpdate,
            ToolCallUpdateFields,
        },
        proptest::prelude::*,
        serde_json::json,
    };

    fn parse_line_json(bytes: &[u8]) -> Value {
        assert_eq!(bytes.last(), Some(&b'\n'), "encoded line must end with \\n");
        let body = &bytes[..bytes.len() - 1];
        assert!(
            !body.contains(&b'\n') && !body.contains(&b'\r'),
            "encoded JSON-RPC line must not contain embedded line terminators"
        );
        serde_json::from_slice(body).expect("valid JSON line")
    }

    #[test]
    fn initialize_wire_shape_matches_spec_section_6_2_and_round_trips_schema() {
        let wire = encode_initialize_request(RequestId::Number(1)).expect("encode initialize");
        let value = parse_line_json(&wire);
        assert_eq!(
            value,
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": 1,
                    "clientCapabilities": {},
                    "clientInfo": {
                        "name": "atc",
                        "version": env!("CARGO_PKG_VERSION"),
                    },
                },
            })
        );

        let dispatched = ClientRequest::from_method_and_params(
            value["method"].as_str().expect("method"),
            &value["params"],
        )
        .expect("method-based schema dispatch");
        match dispatched {
            ClientRequest::InitializeRequest(parsed) => {
                assert_eq!(parsed, build_initialize_request());
            },
            other => panic!("expected InitializeRequest, got {other:?}"),
        }
    }

    #[test]
    fn new_session_wire_shape_matches_spec_section_6_2_with_empty_mcp_servers() {
        let wire = encode_new_session_request(RequestId::Number(2), Path::new("/Users/alice/repo"))
            .expect("encode session/new");
        let value = parse_line_json(&wire);
        assert_eq!(
            value,
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "session/new",
                "params": {
                    "cwd": "/Users/alice/repo",
                    "mcpServers": [],
                },
            })
        );

        let dispatched = ClientRequest::from_method_and_params(
            value["method"].as_str().expect("method"),
            &value["params"],
        )
        .expect("dispatch session/new");
        match dispatched {
            ClientRequest::NewSessionRequest(parsed) => {
                assert_eq!(parsed.cwd, Path::new("/Users/alice/repo"));
                assert!(parsed.mcp_servers.is_empty());
                assert!(parsed.system_prompt.is_none());
            },
            other => panic!("expected NewSessionRequest, got {other:?}"),
        }
    }

    #[test]
    fn prompt_wire_shape_forwards_blocks_verbatim_without_wrappers() {
        let raw_text = "  <sheprd>keep\nexact\r\nwhitespace & ::next</sheprd>  ";
        let blocks = vec![
            PromptBlock::Text {
                text: raw_text.to_owned(),
            },
            PromptBlock::Text {
                text: "second block".to_owned(),
            },
        ];
        let wire = encode_prompt_request(RequestId::Str("p-1".to_owned()), "sess-42", &blocks)
            .expect("encode session/prompt");
        let value = parse_line_json(&wire);
        assert_eq!(
            value,
            json!({
                "jsonrpc": "2.0",
                "id": "p-1",
                "method": "session/prompt",
                "params": {
                    "sessionId": "sess-42",
                    "prompt": [
                        { "type": "text", "text": raw_text },
                        { "type": "text", "text": "second block" },
                    ],
                },
            })
        );

        let dispatched = ClientRequest::from_method_and_params(
            value["method"].as_str().expect("method"),
            &value["params"],
        )
        .expect("dispatch session/prompt");
        match dispatched {
            ClientRequest::PromptRequest(parsed) => {
                assert_eq!(parsed.session_id.0.as_ref(), "sess-42");
                assert_eq!(parsed.prompt.len(), 2);
                assert_eq!(
                    parsed.prompt[0],
                    ContentBlock::Text(TextContent::new(raw_text))
                );
            },
            other => panic!("expected PromptRequest, got {other:?}"),
        }
    }

    #[test]
    fn cancel_notification_wire_shape_has_no_id_and_matches_spec() {
        let wire = encode_cancel_notification("sess-99").expect("encode session/cancel");
        let value = parse_line_json(&wire);
        assert_eq!(
            value,
            json!({
                "jsonrpc": "2.0",
                "method": "session/cancel",
                "params": {
                    "sessionId": "sess-99",
                },
            })
        );
        assert!(value.get("id").is_none());
    }

    #[test]
    fn permission_and_error_responses_encode_expected_jsonrpc_envelopes() {
        let ok_resp = RequestPermissionResponse::new(RequestPermissionOutcome::Selected(
            SelectedPermissionOutcome::new("opt-allow-once"),
        ));
        let wire = encode_permission_response(RequestId::Number(7), &ok_resp)
            .expect("encode permission response");
        assert_eq!(
            parse_line_json(&wire),
            json!({
                "jsonrpc": "2.0",
                "id": 7,
                "result": {
                    "outcome": {
                        "outcome": "selected",
                        "optionId": "opt-allow-once",
                    },
                },
            })
        );

        let cancelled_resp = RequestPermissionResponse::new(RequestPermissionOutcome::Cancelled);
        let wire_cancelled = encode_permission_response(RequestId::Number(8), &cancelled_resp)
            .expect("encode cancelled permission response");
        assert_eq!(
            parse_line_json(&wire_cancelled),
            json!({
                "jsonrpc": "2.0",
                "id": 8,
                "result": {
                    "outcome": {
                        "outcome": "cancelled",
                    },
                },
            })
        );

        let err_wire = encode_error_response(
            RequestId::Str("req-fs".to_owned()),
            &AcpRpcError::method_not_found(),
        )
        .expect("encode error response");
        assert_eq!(
            parse_line_json(&err_wire),
            json!({
                "jsonrpc": "2.0",
                "id": "req-fs",
                "error": {
                    "code": -32601,
                    "message": "Method not found",
                },
            })
        );
    }

    #[test]
    fn method_based_response_parsers_decode_initialize_new_session_and_prompt() {
        let init = parse_initialize_response(json!({ "protocolVersion": 1 }))
            .expect("parse initialize response");
        assert_eq!(init.protocol_version, ProtocolVersion::V1);

        let created = parse_new_session_response(json!({ "sessionId": "s-1" }))
            .expect("parse session/new response");
        assert_eq!(created.session_id.0.as_ref(), "s-1");

        let prompt = parse_prompt_response(json!({ "stopReason": "end_turn" }))
            .expect("parse session/prompt response");
        assert_eq!(prompt.stop_reason, StopReason::EndTurn);

        let invalid = parse_prompt_response(json!({ "stopReason": "bogus" }));
        assert!(matches!(
            invalid,
            Err(AcpCodecError::InvalidResponsePayload { .. })
        ));
    }

    #[test]
    fn permission_selector_prefers_allow_once_over_earlier_allow_always_and_falls_back_deterministically()
     {
        let opts_with_both = vec![
            PermissionOption::new("always-1", "Always", PermissionOptionKind::AllowAlways),
            PermissionOption::new("reject-1", "Reject", PermissionOptionKind::RejectOnce),
            PermissionOption::new("once-1", "Allow once", PermissionOptionKind::AllowOnce),
            PermissionOption::new("once-2", "Allow once 2", PermissionOptionKind::AllowOnce),
        ];
        assert_eq!(
            select_permission_outcome(&opts_with_both),
            RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new("once-1"))
        );

        let opts_allow_always_only = vec![
            PermissionOption::new("reject-1", "Reject", PermissionOptionKind::RejectOnce),
            PermissionOption::new("always-1", "Always 1", PermissionOptionKind::AllowAlways),
            PermissionOption::new("always-2", "Always 2", PermissionOptionKind::AllowAlways),
        ];
        assert_eq!(
            select_permission_outcome(&opts_allow_always_only),
            RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new("always-1"))
        );

        let opts_reject_only = vec![
            PermissionOption::new(
                "rej-always",
                "Reject always",
                PermissionOptionKind::RejectAlways,
            ),
            PermissionOption::new("rej-once", "Reject once", PermissionOptionKind::RejectOnce),
        ];
        assert_eq!(
            select_permission_outcome(&opts_reject_only),
            RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new("rej-once"))
        );

        let opts_reject_always_only = vec![PermissionOption::new(
            "rej-always",
            "Reject always",
            PermissionOptionKind::RejectAlways,
        )];
        assert_eq!(
            select_permission_outcome(&opts_reject_always_only),
            RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new("rej-always"))
        );

        assert_eq!(
            select_permission_outcome(&[]),
            RequestPermissionOutcome::Cancelled
        );
    }

    #[test]
    fn decoder_handles_responses_session_updates_permissions_unknowns_and_crlf() {
        let mut stream = Vec::new();
        // Blank line + CRLF + LF + coalesced messages
        stream.extend_from_slice(b"\r\n");
        stream.extend_from_slice(br#"{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}"#);
        stream.extend_from_slice(b"\r\n");
        stream.extend_from_slice(br#"{"jsonrpc":"2.0","id":2,"result":null}"#);
        stream.extend_from_slice(b"\n");
        stream.extend_from_slice(
            br#"{"jsonrpc":"2.0","id":3,"error":{"code":-32602,"message":"Invalid params"}}"#,
        );
        stream.extend_from_slice(b"\n");
        stream.extend_from_slice(
            br#"{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"hi"}}}}"#,
        );
        stream.extend_from_slice(b"\r\n");
        stream.extend_from_slice(
            br#"{"jsonrpc":"2.0","id":"perm-1","method":"session/request_permission","params":{"sessionId":"s1","toolCall":{"toolCallId":"tc-1"},"options":[{"optionId":"a1","name":"Allow","kind":"allow_once"}]}}"#,
        );
        stream.extend_from_slice(b"\n");
        stream.extend_from_slice(
            br#"{"jsonrpc":"2.0","id":9,"method":"fs/read_text_file","params":{"sessionId":"s1","path":"/tmp/x"}}"#,
        );
        stream.extend_from_slice(b"\n");
        stream.extend_from_slice(
            br#"{"jsonrpc":"2.0","method":"auth/status_update","params":{"state":"signed_in"}}"#,
        );
        stream.extend_from_slice(b"\n");

        let mut decoder = AcpJsonRpcDecoder::new();
        decoder.push_bytes(&stream).expect("push stream");
        assert!(decoder.has_buffered_bytes());

        assert_eq!(
            decoder.next_message().expect("msg 1"),
            Some(IncomingAcpMessage::Response(IncomingAcpResponse::Result {
                id: RequestId::Number(1),
                result: json!({ "protocolVersion": 1 }),
            }))
        );
        assert_eq!(
            decoder.next_message().expect("msg 2"),
            Some(IncomingAcpMessage::Response(IncomingAcpResponse::Result {
                id: RequestId::Number(2),
                result: Value::Null,
            }))
        );
        assert_eq!(
            decoder.next_message().expect("msg 3"),
            Some(IncomingAcpMessage::Response(IncomingAcpResponse::Error {
                id: RequestId::Number(3),
                error: AcpRpcError::invalid_params(),
            }))
        );
        assert_eq!(
            decoder.next_message().expect("msg 4"),
            Some(IncomingAcpMessage::SessionUpdate(Box::new(
                SessionNotification::new(
                    "s1",
                    SessionUpdate::AgentMessageChunk(ContentChunk::new(ContentBlock::Text(
                        TextContent::new("hi"),
                    ))),
                )
            )))
        );
        assert_eq!(
            decoder.next_message().expect("msg 5"),
            Some(IncomingAcpMessage::PermissionRequest {
                id: RequestId::Str("perm-1".to_owned()),
                request: Box::new(RequestPermissionRequest::new(
                    "s1",
                    ToolCallUpdate::new("tc-1", ToolCallUpdateFields::new()),
                    vec![PermissionOption::new(
                        "a1",
                        "Allow",
                        PermissionOptionKind::AllowOnce,
                    )],
                )),
            })
        );
        assert_eq!(
            decoder.next_message().expect("msg 6"),
            Some(IncomingAcpMessage::UnsupportedRequest {
                id: RequestId::Number(9),
                method: "fs/read_text_file".to_owned(),
                params: Some(json!({"sessionId": "s1", "path": "/tmp/x"})),
            })
        );
        assert_eq!(
            decoder.next_message().expect("msg 7"),
            Some(IncomingAcpMessage::UnknownNotification {
                method: "auth/status_update".to_owned(),
                params: Some(json!({"state": "signed_in"})),
            })
        );
        assert_eq!(decoder.next_message().expect("drain"), None);
        assert!(!decoder.has_buffered_bytes());
        assert!(decoder.finish().is_ok());
    }

    #[test]
    fn decoder_rejects_oversized_line_immediately_and_poisons() {
        let mut decoder = AcpJsonRpcDecoder::with_max_line_bytes(16);
        // Push 10 bytes (allowed)
        decoder.push_bytes(b"0123456789").expect("within limit");
        assert_eq!(decoder.buffered_len(), 10);
        // Push 7 more bytes without newline -> 17 > 16 fails immediately and poisons
        let err = decoder
            .push_bytes(b"abcdefg")
            .expect_err("must reject oversized unterminated line");
        assert!(matches!(err, AcpCodecError::LineTooLong {
            observed_bytes: 17,
            max_bytes: 16,
        }));
        assert!(decoder.is_poisoned());
        assert!(!decoder.has_buffered_bytes());
        assert!(matches!(
            decoder.push_bytes(b"\n"),
            Err(AcpCodecError::DecoderPoisoned)
        ));
        assert!(matches!(
            decoder.next_message(),
            Err(AcpCodecError::DecoderPoisoned)
        ));
        assert!(matches!(
            decoder.finish(),
            Err(AcpCodecError::DecoderPoisoned)
        ));
    }

    #[test]
    fn decoder_accepts_exact_limit_with_split_crlf_and_rejects_non_lf_after_cr() {
        let payload = br#"{"jsonrpc":"2.0","id":1,"result":1}"#;
        let limit = payload.len();

        // Split `\r` and `\n` right at `max_line_bytes`
        let mut ok_decoder = AcpJsonRpcDecoder::with_max_line_bytes(limit);
        ok_decoder.push_bytes(payload).expect("exact payload");
        ok_decoder.push_bytes(b"\r").expect("trailing cr at limit");
        ok_decoder.push_bytes(b"\n").expect("completing lf");
        assert!(ok_decoder.next_message().expect("decoded").is_some());
        assert!(ok_decoder.finish().is_ok());

        // If the byte after `\r` at `max_line_bytes` is NOT `\n`, poison immediately
        let mut bad_decoder = AcpJsonRpcDecoder::with_max_line_bytes(limit);
        bad_decoder.push_bytes(payload).expect("exact payload");
        bad_decoder.push_bytes(b"\r").expect("trailing cr at limit");
        let err = bad_decoder
            .push_bytes(b"x")
            .expect_err("non-LF after CR exceeds limit");
        assert!(matches!(err, AcpCodecError::LineTooLong { .. }));
        assert!(bad_decoder.is_poisoned());
    }

    #[test]
    fn decoder_reports_eof_trailing_bytes_and_malformed_lines_without_losing_alignment() {
        let mut decoder = AcpJsonRpcDecoder::new();
        decoder
            .push_bytes(
                b"not-json\n{\"jsonrpc\":\"1.0\",\"id\":1,\"result\":1}\n{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":1,\"error\":{\"code\":-1,\"message\":\"x\"}}\n{\"jsonrpc\":\"2.0\",\"method\":\"session/update\",\"params\":{}}\n{\"jsonrpc\":\"2.0\",\"id\":4,\"result\":true}\n{\"partial\":",
            )
            .expect("push mixed lines");

        assert!(matches!(
            decoder.next_message(),
            Err(AcpCodecError::InvalidJson { .. })
        ));
        assert!(matches!(
            decoder.next_message(),
            Err(AcpCodecError::InvalidEnvelope { .. })
        ));
        assert!(matches!(
            decoder.next_message(),
            Err(AcpCodecError::InvalidEnvelope { .. })
        ));
        assert!(matches!(
            decoder.next_message(),
            Err(AcpCodecError::InvalidMethodPayload { ref method, .. }) if method == "session/update"
        ));
        assert_eq!(
            decoder.next_message().expect("valid line after errors"),
            Some(IncomingAcpMessage::Response(IncomingAcpResponse::Result {
                id: RequestId::Number(4),
                result: json!(true),
            }))
        );
        assert_eq!(
            decoder.next_message().expect("no more complete lines"),
            None
        );
        assert!(decoder.has_buffered_bytes());
        assert!(matches!(
            decoder.finish(),
            Err(AcpCodecError::UnexpectedEof { buffered_bytes: 11 })
        ));
    }

    #[test]
    fn encoder_rejects_embedded_newlines_from_raw_json_values() {
        let raw = serde_json::value::RawValue::from_string("{\"a\":1,\n\"b\":2}".to_owned())
            .expect("valid raw json");
        let err = encode_request(RequestId::Number(1), "custom/test", Some(&raw))
            .expect_err("embedded newline in serialized payload must be rejected");
        assert!(matches!(err, AcpCodecError::EmbeddedNewline));
    }

    #[test]
    fn decoder_tracks_scan_pos_linearly_across_chunked_large_line_and_compaction() {
        let mut decoder = AcpJsonRpcDecoder::new();

        // First push a line large enough to trigger buffer compaction upon advance, followed by
        // the start of a second line in the same chunk.
        let prefix_pad = "a".repeat(DECODER_COMPACT_THRESHOLD + 64);
        let first_line = format!("{{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":\"{prefix_pad}\"}}\n");
        let second_payload = "b".repeat(128 * 1024);
        let second_line =
            format!("{{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":\"{second_payload}\"}}\r\n");

        let mut combined = first_line.into_bytes();
        combined.extend_from_slice(&second_line.as_bytes()[..32]);
        decoder.push_bytes(&combined).expect("push combined");

        // Decoding the first line compacts the buffer and resets `scan_pos` to `0`.
        let msg1 = decoder.next_message().expect("decode first");
        assert!(matches!(
            msg1,
            Some(IncomingAcpMessage::Response(IncomingAcpResponse::Result {
                id: RequestId::Number(1),
                ..
            }))
        ));
        assert_eq!(decoder.read_pos, 0);
        assert_eq!(decoder.scan_pos, 0);

        // Polling `next_message` on the incomplete second line advances `scan_pos` to `buf.len()`.
        assert_eq!(decoder.next_message().expect("incomplete"), None);
        assert_eq!(decoder.scan_pos, 32);

        // Stream the remaining 128 KiB in 4 KiB chunks; `scan_pos` must advance monotonically to
        // `buf.len()` after each incomplete poll without rescanning earlier bytes.
        let rest = &second_line.as_bytes()[32..];
        let mut offset = 0;
        let mut decoded_second = None;
        while offset < rest.len() {
            let end = (offset + 4096).min(rest.len());
            decoder.push_bytes(&rest[offset..end]).expect("push chunk");
            if let Some(msg) = decoder.next_message().expect("poll chunk") {
                decoded_second = Some(msg);
            } else {
                assert_eq!(decoder.scan_pos, decoder.buf.len());
            }
            offset = end;
        }
        assert_eq!(
            decoded_second,
            Some(IncomingAcpMessage::Response(IncomingAcpResponse::Result {
                id: RequestId::Number(2),
                result: Value::String(second_payload),
            }))
        );
        assert_eq!(decoder.scan_pos, 0);
        assert!(decoder.finish().is_ok());
    }

    #[test]
    fn decoder_rejects_malformed_permission_request_payload() {
        let mut decoder = AcpJsonRpcDecoder::new();
        decoder
            .push_bytes(
                br#"{"jsonrpc":"2.0","id":10,"method":"session/request_permission","params":{"sessionId":"s1"}}"#,
            )
            .expect("push");
        decoder.push_bytes(b"\n").expect("push nl");
        assert!(matches!(
            decoder.next_message(),
            Err(AcpCodecError::InvalidMethodPayload { ref method, .. })
                if method == "session/request_permission"
        ));
        assert!(decoder.finish().is_ok());
    }

    proptest! {
        #[test]
        fn permission_selector_obeys_exact_priority_order_for_all_option_lists(
            kinds in prop::collection::vec(0_u8..4, 0..16),
        ) {
            let options: Vec<PermissionOption> = kinds
                .iter()
                .enumerate()
                .map(|(idx, &k)| {
                    let kind = match k {
                        0 => PermissionOptionKind::AllowOnce,
                        1 => PermissionOptionKind::AllowAlways,
                        2 => PermissionOptionKind::RejectOnce,
                        _ => PermissionOptionKind::RejectAlways,
                    };
                    PermissionOption::new(format!("opt-{idx}"), format!("Option {idx}"), kind)
                })
                .collect();

            let outcome = select_permission_outcome(&options);
            let expected = options
                .iter()
                .find(|o| o.kind == PermissionOptionKind::AllowOnce)
                .or_else(|| options.iter().find(|o| o.kind == PermissionOptionKind::AllowAlways))
                .or_else(|| options.iter().find(|o| o.kind == PermissionOptionKind::RejectOnce))
                .or_else(|| options.iter().find(|o| o.kind == PermissionOptionKind::RejectAlways))
                .map_or(RequestPermissionOutcome::Cancelled, |o| {
                    RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new(
                        o.option_id.clone(),
                    ))
                });
            prop_assert_eq!(outcome, expected);
        }

        #[test]
        fn streaming_decoder_is_invariant_to_arbitrary_chunk_splits(
            messages in prop::collection::vec(
                prop_oneof![
                    (any::<i64>(), any::<i64>()).prop_map(|(id, val)| {
                        format!("{{\"jsonrpc\":\"2.0\",\"id\":{id},\"result\":{val}}}")
                    }),
                    "[a-zA-Z0-9 _.-]{0,32}".prop_map(|text| {
                        serde_json::to_string(&json!({
                            "jsonrpc": "2.0",
                            "method": "session/update",
                            "params": {
                                "sessionId": "sess-prop",
                                "update": {
                                    "sessionUpdate": "agent_message_chunk",
                                    "content": { "type": "text", "text": text },
                                },
                            },
                        }))
                        .expect("serialize notification")
                    }),
                    "[a-z]{1,8}/[a-z]{1,8}".prop_map(|method| {
                        serde_json::to_string(&json!({
                            "jsonrpc": "2.0",
                            "method": method,
                            "params": { "ok": true },
                        }))
                        .expect("serialize unknown notification")
                    }),
                ],
                1..20,
            ),
            use_crlf in prop::collection::vec(any::<bool>(), 1..20),
            chunk_sizes in prop::collection::vec(1_usize..25, 1..64),
        ) {
            let mut wire = Vec::new();
            for (idx, line) in messages.iter().enumerate() {
                wire.extend_from_slice(line.as_bytes());
                if use_crlf[idx % use_crlf.len()] {
                    wire.extend_from_slice(b"\r\n");
                } else {
                    wire.push(b'\n');
                }
            }

            let mut whole_decoder = AcpJsonRpcDecoder::new();
            whole_decoder.push_bytes(&wire).expect("push whole");
            let mut expected = Vec::new();
            while let Some(msg) = whole_decoder.next_message().expect("decode whole") {
                expected.push(msg);
            }
            whole_decoder.finish().expect("finish whole");

            let mut chunked_decoder = AcpJsonRpcDecoder::new();
            let mut actual = Vec::new();
            let mut offset = 0;
            let mut step = 0;
            while offset < wire.len() {
                let len = chunk_sizes[step % chunk_sizes.len()].min(wire.len() - offset);
                chunked_decoder
                    .push_bytes(&wire[offset..offset + len])
                    .expect("push chunk");
                while let Some(msg) = chunked_decoder.next_message().expect("decode chunk") {
                    actual.push(msg);
                }
                offset += len;
                step += 1;
            }
            chunked_decoder.finish().expect("finish chunked");

            prop_assert_eq!(actual, expected);
        }
    }
}
