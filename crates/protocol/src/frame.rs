use crate::{
    error::{FrameError, JsonCodecError, ProtocolError},
    id::TabId,
    rpc::{ClientControl, ServerControl},
};

/// Fixed byte length of a wire frame header (`4`-byte big-endian payload length + `1`-byte kind tag).
pub const FRAME_HEADER_LEN: usize = 5;

/// Maximum permitted payload byte length $L_{\text{max}}$ of a single wire frame (`16` mebibytes).
pub const MAX_FRAME_PAYLOAD_LEN: usize = 16_777_216;

const TAB_ID_LEN: usize = 16;
const OFFSET_LEN: usize = 8;
const TERMINAL_OUTPUT_HEADER_LEN: usize = TAB_ID_LEN + OFFSET_LEN;
const TERMINAL_INPUT_HEADER_LEN: usize = TAB_ID_LEN;
const TERMINAL_ACK_PAYLOAD_LEN: usize = TAB_ID_LEN + OFFSET_LEN;
const COMPACT_THRESHOLD_BYTES: usize = 4_096;

/// One-byte frame discriminator carried at byte offset `4` of every wire frame header.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum FrameKind {
    /// `0x01` — UTF-8 JSON encoding of [`ClientControl`] or [`ServerControl`].
    Control = 0x01,
    /// `0x02` — Daemon-to-client terminal output (`16`-byte `TabId` + `8`-byte big-endian stream offset + bytes).
    TerminalOutput = 0x02,
    /// `0x03` — Client-to-daemon terminal input (`16`-byte `TabId` + bytes).
    TerminalInput = 0x03,
    /// `0x04` — Client-to-daemon terminal flow-control acknowledgment (`16`-byte `TabId` + `8`-byte big-endian offset).
    TerminalAck = 0x04,
}

impl FrameKind {
    pub const fn as_u8(self) -> u8 {
        self as u8
    }

    pub const fn from_tag(raw_tag: u8) -> Result<Self, FrameError> {
        match raw_tag {
            0x01 => Ok(Self::Control),
            0x02 => Ok(Self::TerminalOutput),
            0x03 => Ok(Self::TerminalInput),
            0x04 => Ok(Self::TerminalAck),
            _ => Err(FrameError::UnknownFrameKind { raw_tag }),
        }
    }
}

/// Decoded wire frame sent from `atc` client to `atcd` daemon (`0x01`, `0x03`, or `0x04`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClientFrame {
    Control(ClientControl),
    TerminalInput { tab_id: TabId, data: Vec<u8> },
    TerminalAck { tab_id: TabId, consumed_offset: u64 },
}

impl ClientFrame {
    pub fn encode(&self, out: &mut Vec<u8>) -> Result<(), ProtocolError> {
        match self {
            Self::Control(control) => encode_client_control(control, out),
            Self::TerminalInput { tab_id, data } => encode_terminal_input(*tab_id, data, out),
            Self::TerminalAck {
                tab_id,
                consumed_offset,
            } => {
                encode_terminal_ack(*tab_id, *consumed_offset, out);
                Ok(())
            },
        }
    }

    pub fn encode_to_vec(&self) -> Result<Vec<u8>, ProtocolError> {
        let mut out = Vec::new();
        self.encode(&mut out)?;
        Ok(out)
    }
}

/// Decoded wire frame sent from `atcd` daemon to `atc` client (`0x01` or `0x02`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ServerFrame {
    Control(ServerControl),
    TerminalOutput {
        tab_id: TabId,
        stream_offset: u64,
        data: Vec<u8>,
    },
}

impl ServerFrame {
    pub fn encode(&self, out: &mut Vec<u8>) -> Result<(), ProtocolError> {
        match self {
            Self::Control(control) => encode_server_control(control, out),
            Self::TerminalOutput {
                tab_id,
                stream_offset,
                data,
            } => encode_terminal_output(*tab_id, *stream_offset, data, out),
        }
    }

    pub fn encode_to_vec(&self) -> Result<Vec<u8>, ProtocolError> {
        let mut out = Vec::new();
        self.encode(&mut out)?;
        Ok(out)
    }
}

/// Encodes a [`ClientControl`] message as a `0x01` frame directly into `out`.
pub fn encode_client_control(
    control: &ClientControl,
    out: &mut Vec<u8>,
) -> Result<(), ProtocolError> {
    encode_json_frame(control, out)
}

/// Encodes a [`ServerControl`] message as a `0x01` frame directly into `out`.
pub fn encode_server_control(
    control: &ServerControl,
    out: &mut Vec<u8>,
) -> Result<(), ProtocolError> {
    encode_json_frame(control, out)
}

/// Encodes a `0x02` daemon-to-client terminal output frame from a borrowed byte slice without intermediate allocation.
pub fn encode_terminal_output(
    tab_id: TabId,
    stream_offset: u64,
    data: &[u8],
    out: &mut Vec<u8>,
) -> Result<(), ProtocolError> {
    let payload_len = data
        .len()
        .checked_add(TERMINAL_OUTPUT_HEADER_LEN)
        .filter(|&len| len <= MAX_FRAME_PAYLOAD_LEN)
        .ok_or(FrameError::PayloadTooLarge {
            declared_len: data.len().saturating_add(TERMINAL_OUTPUT_HEADER_LEN),
            max_len: MAX_FRAME_PAYLOAD_LEN,
        })?;

    write_frame_header(payload_len, FrameKind::TerminalOutput, out);
    out.extend_from_slice(tab_id.as_bytes());
    out.extend_from_slice(&stream_offset.to_be_bytes());
    out.extend_from_slice(data);
    Ok(())
}

/// Encodes a `0x03` client-to-daemon terminal input frame from a borrowed byte slice without intermediate allocation.
pub fn encode_terminal_input(
    tab_id: TabId,
    data: &[u8],
    out: &mut Vec<u8>,
) -> Result<(), ProtocolError> {
    let payload_len = data
        .len()
        .checked_add(TERMINAL_INPUT_HEADER_LEN)
        .filter(|&len| len <= MAX_FRAME_PAYLOAD_LEN)
        .ok_or(FrameError::PayloadTooLarge {
            declared_len: data.len().saturating_add(TERMINAL_INPUT_HEADER_LEN),
            max_len: MAX_FRAME_PAYLOAD_LEN,
        })?;

    write_frame_header(payload_len, FrameKind::TerminalInput, out);
    out.extend_from_slice(tab_id.as_bytes());
    out.extend_from_slice(data);
    Ok(())
}

/// Encodes a `0x04` client-to-daemon terminal flow-control acknowledgment frame into `out`.
pub fn encode_terminal_ack(tab_id: TabId, consumed_offset: u64, out: &mut Vec<u8>) {
    write_frame_header(TERMINAL_ACK_PAYLOAD_LEN, FrameKind::TerminalAck, out);
    out.extend_from_slice(tab_id.as_bytes());
    out.extend_from_slice(&consumed_offset.to_be_bytes());
}

fn encode_json_frame<T: serde::Serialize>(
    value: &T,
    out: &mut Vec<u8>,
) -> Result<(), ProtocolError> {
    let header_offset = out.len();
    out.extend_from_slice(&[0_u8; FRAME_HEADER_LEN]);
    if let Err(err) = serde_json::to_writer(&mut *out, value) {
        out.truncate(header_offset);
        return Err(FrameError::InvalidControlJson(JsonCodecError::from(err)).into());
    }

    let payload_len = out.len() - header_offset - FRAME_HEADER_LEN;
    if payload_len > MAX_FRAME_PAYLOAD_LEN {
        out.truncate(header_offset);
        return Err(FrameError::PayloadTooLarge {
            declared_len: payload_len,
            max_len: MAX_FRAME_PAYLOAD_LEN,
        }
        .into());
    }

    let len_bytes = (payload_len as u32).to_be_bytes();
    out[header_offset..header_offset + 4].copy_from_slice(&len_bytes);
    out[header_offset + 4] = FrameKind::Control.as_u8();
    Ok(())
}

fn write_frame_header(payload_len: usize, kind: FrameKind, out: &mut Vec<u8>) {
    out.reserve(FRAME_HEADER_LEN + payload_len);
    out.extend_from_slice(&(payload_len as u32).to_be_bytes());
    out.push(kind.as_u8());
}

/// Incremental byte-stream decoder for length-prefixed [`ClientFrame`] or [`ServerFrame`] streams.
///
/// Header limits ($L \le L_{\text{max}}$ and valid [`FrameKind`]) are enforced immediately once
/// `5` header bytes arrive, before waiting for payload bytes to buffer in memory. Any protocol
/// violation poisons the decoder so subsequent calls fail closed with [`FrameError::DecoderPoisoned`].
#[derive(Clone, Debug, Default)]
pub struct FrameDecoder {
    buf: Vec<u8>,
    read_pos: usize,
    poisoned: bool,
}

impl FrameDecoder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends newly read transport bytes into the decoder buffer (ignored if already poisoned).
    pub fn extend_from_slice(&mut self, bytes: &[u8]) {
        if !self.poisoned {
            self.buf.extend_from_slice(bytes);
        }
    }

    /// Returns the count of unconsumed buffered bytes currently awaiting decoding.
    pub fn buffered_len(&self) -> usize {
        self.buf.len() - self.read_pos
    }

    pub fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    /// Attempts to decode the next client-to-daemon frame, returning `Ok(None)` when more bytes are required.
    pub fn decode_client_frame(&mut self) -> Result<Option<ClientFrame>, ProtocolError> {
        let Some((kind, payload_len)) = self.validate_client_header()? else {
            return Ok(None);
        };
        if self.buffered_len() < FRAME_HEADER_LEN + payload_len {
            return Ok(None);
        }

        let payload_start = self.read_pos + FRAME_HEADER_LEN;
        let payload_end = payload_start + payload_len;
        let result = match kind {
            FrameKind::Control => {
                serde_json::from_slice::<ClientControl>(&self.buf[payload_start..payload_end])
                    .map(ClientFrame::Control)
                    .map_err(|err| FrameError::InvalidControlJson(JsonCodecError::from(err)))
            },
            FrameKind::TerminalInput => {
                let tab_id = read_tab_id(&self.buf[payload_start..payload_start + TAB_ID_LEN]);
                let data = self.buf[payload_start + TAB_ID_LEN..payload_end].to_vec();
                Ok(ClientFrame::TerminalInput { tab_id, data })
            },
            FrameKind::TerminalAck => {
                let tab_id = read_tab_id(&self.buf[payload_start..payload_start + TAB_ID_LEN]);
                let consumed_offset = read_u64_be(
                    &self.buf[payload_start + TAB_ID_LEN..payload_start + TERMINAL_ACK_PAYLOAD_LEN],
                );
                Ok(ClientFrame::TerminalAck {
                    tab_id,
                    consumed_offset,
                })
            },
            FrameKind::TerminalOutput => Err(FrameError::UnexpectedFrameDirection {
                raw_tag: kind.as_u8(),
            }),
        };

        self.advance(FRAME_HEADER_LEN + payload_len);
        match result {
            Ok(frame) => Ok(Some(frame)),
            Err(err) => {
                self.poison();
                Err(err.into())
            },
        }
    }

    /// Attempts to decode the next daemon-to-client frame, returning `Ok(None)` when more bytes are required.
    pub fn decode_server_frame(&mut self) -> Result<Option<ServerFrame>, ProtocolError> {
        let Some((kind, payload_len)) = self.validate_server_header()? else {
            return Ok(None);
        };
        if self.buffered_len() < FRAME_HEADER_LEN + payload_len {
            return Ok(None);
        }

        let payload_start = self.read_pos + FRAME_HEADER_LEN;
        let payload_end = payload_start + payload_len;
        let result = match kind {
            FrameKind::Control => {
                serde_json::from_slice::<ServerControl>(&self.buf[payload_start..payload_end])
                    .map(ServerFrame::Control)
                    .map_err(|err| FrameError::InvalidControlJson(JsonCodecError::from(err)))
            },
            FrameKind::TerminalOutput => {
                let tab_id = read_tab_id(&self.buf[payload_start..payload_start + TAB_ID_LEN]);
                let stream_offset = read_u64_be(
                    &self.buf
                        [payload_start + TAB_ID_LEN..payload_start + TERMINAL_OUTPUT_HEADER_LEN],
                );
                let data =
                    self.buf[payload_start + TERMINAL_OUTPUT_HEADER_LEN..payload_end].to_vec();
                Ok(ServerFrame::TerminalOutput {
                    tab_id,
                    stream_offset,
                    data,
                })
            },
            FrameKind::TerminalInput | FrameKind::TerminalAck => {
                Err(FrameError::UnexpectedFrameDirection {
                    raw_tag: kind.as_u8(),
                })
            },
        };

        self.advance(FRAME_HEADER_LEN + payload_len);
        match result {
            Ok(frame) => Ok(Some(frame)),
            Err(err) => {
                self.poison();
                Err(err.into())
            },
        }
    }

    fn peek_base_header(&mut self) -> Result<Option<(FrameKind, usize)>, FrameError> {
        if self.poisoned {
            return Err(FrameError::DecoderPoisoned);
        }
        if self.buffered_len() < FRAME_HEADER_LEN {
            return Ok(None);
        }

        let header = &self.buf[self.read_pos..self.read_pos + FRAME_HEADER_LEN];
        let payload_len = u32::from_be_bytes([header[0], header[1], header[2], header[3]]) as usize;
        let raw_tag = header[4];

        if payload_len > MAX_FRAME_PAYLOAD_LEN {
            self.poison();
            return Err(FrameError::PayloadTooLarge {
                declared_len: payload_len,
                max_len: MAX_FRAME_PAYLOAD_LEN,
            });
        }
        let kind = match FrameKind::from_tag(raw_tag) {
            Ok(kind) => kind,
            Err(err) => {
                self.poison();
                return Err(err);
            },
        };

        Ok(Some((kind, payload_len)))
    }

    fn validate_client_header(&mut self) -> Result<Option<(FrameKind, usize)>, ProtocolError> {
        let Some((kind, payload_len)) = self.peek_base_header()? else {
            return Ok(None);
        };
        let header_check = match kind {
            FrameKind::Control => Ok(()),
            FrameKind::TerminalInput => {
                if payload_len < TERMINAL_INPUT_HEADER_LEN {
                    Err(FrameError::TruncatedBinaryPayload {
                        raw_tag: kind.as_u8(),
                        expected_min: TERMINAL_INPUT_HEADER_LEN,
                        actual: payload_len,
                    })
                } else {
                    Ok(())
                }
            },
            FrameKind::TerminalAck => {
                if payload_len != TERMINAL_ACK_PAYLOAD_LEN {
                    Err(FrameError::InvalidBinaryPayloadLength {
                        raw_tag: kind.as_u8(),
                        expected: TERMINAL_ACK_PAYLOAD_LEN,
                        actual: payload_len,
                    })
                } else {
                    Ok(())
                }
            },
            FrameKind::TerminalOutput => Err(FrameError::UnexpectedFrameDirection {
                raw_tag: kind.as_u8(),
            }),
        };

        if let Err(err) = header_check {
            self.poison();
            return Err(err.into());
        }
        Ok(Some((kind, payload_len)))
    }

    fn validate_server_header(&mut self) -> Result<Option<(FrameKind, usize)>, ProtocolError> {
        let Some((kind, payload_len)) = self.peek_base_header()? else {
            return Ok(None);
        };
        let header_check = match kind {
            FrameKind::Control => Ok(()),
            FrameKind::TerminalOutput => {
                if payload_len < TERMINAL_OUTPUT_HEADER_LEN {
                    Err(FrameError::TruncatedBinaryPayload {
                        raw_tag: kind.as_u8(),
                        expected_min: TERMINAL_OUTPUT_HEADER_LEN,
                        actual: payload_len,
                    })
                } else {
                    Ok(())
                }
            },
            FrameKind::TerminalInput | FrameKind::TerminalAck => {
                Err(FrameError::UnexpectedFrameDirection {
                    raw_tag: kind.as_u8(),
                })
            },
        };

        if let Err(err) = header_check {
            self.poison();
            return Err(err.into());
        }
        Ok(Some((kind, payload_len)))
    }

    fn poison(&mut self) {
        self.poisoned = true;
        self.buf.clear();
        self.read_pos = 0;
    }

    fn advance(&mut self, consumed: usize) {
        self.read_pos += consumed;
        if self.read_pos == self.buf.len() {
            self.buf.clear();
            self.read_pos = 0;
        } else if self.read_pos >= COMPACT_THRESHOLD_BYTES && self.read_pos * 2 >= self.buf.len() {
            self.buf.drain(..self.read_pos);
            self.read_pos = 0;
        }
    }
}

fn read_tab_id(slice: &[u8]) -> TabId {
    let mut bytes = [0_u8; TAB_ID_LEN];
    bytes.copy_from_slice(slice);
    TabId::from_bytes(bytes)
}

fn read_u64_be(slice: &[u8]) -> u64 {
    let mut bytes = [0_u8; OFFSET_LEN];
    bytes.copy_from_slice(slice);
    u64::from_be_bytes(bytes)
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            id::{BootId, MachineName, RequestId},
            rpc::{PROTOCOL_VERSION, RequestOp, ResponseBody},
        },
    };

    #[test]
    fn client_frames_round_trip_across_byte_by_byte_and_coalesced_reads()
    -> Result<(), ProtocolError> {
        let tab_id = TabId::from_bytes([0xaa; 16]);
        let frames = vec![
            ClientFrame::Control(ClientControl::Hello {
                protocol_version: PROTOCOL_VERSION,
                auth_token: None,
            }),
            ClientFrame::Control(ClientControl::Request {
                id: RequestId::new(1),
                op: RequestOp::GetSnapshot,
            }),
            ClientFrame::TerminalInput {
                tab_id,
                data: b"ls -la\n".to_vec(),
            },
            ClientFrame::TerminalInput {
                tab_id,
                data: Vec::new(),
            },
            ClientFrame::TerminalAck {
                tab_id,
                consumed_offset: 65_536,
            },
        ];

        let mut wire = Vec::new();
        for frame in &frames {
            frame.encode(&mut wire)?;
        }

        // 1. Coalesced single-chunk decode.
        let mut coalesced = FrameDecoder::new();
        coalesced.extend_from_slice(&wire);
        let mut decoded_coalesced = Vec::new();
        while let Some(frame) = coalesced.decode_client_frame()? {
            decoded_coalesced.push(frame);
        }
        assert_eq!(decoded_coalesced, frames);
        assert_eq!(coalesced.buffered_len(), 0);

        // 2. Incremental 1-byte-at-a-time streaming decode.
        let mut incremental = FrameDecoder::new();
        let mut decoded_incremental = Vec::new();
        for &byte in &wire {
            incremental.extend_from_slice(&[byte]);
            while let Some(frame) = incremental.decode_client_frame()? {
                decoded_incremental.push(frame);
            }
        }
        assert_eq!(decoded_incremental, frames);
        assert_eq!(incremental.buffered_len(), 0);
        Ok(())
    }

    #[test]
    fn server_frames_round_trip_control_and_binary_pty_output() -> Result<(), ProtocolError> {
        let tab_id = TabId::from_bytes([0x55; 16]);
        let frames = vec![
            ServerFrame::Control(ServerControl::Hello {
                protocol_version: PROTOCOL_VERSION,
                machine_name: MachineName::try_new("host-alpha")?,
                boot_id: BootId::try_new("boot-123")?,
            }),
            ServerFrame::TerminalOutput {
                tab_id,
                stream_offset: 4_096,
                data: b"\x1b[32mok\x1b[0m\r\n".to_vec(),
            },
            ServerFrame::Control(ServerControl::Response {
                id: RequestId::new(9),
                result: Ok(ResponseBody::Ack),
            }),
        ];

        let mut wire = Vec::new();
        for frame in &frames {
            frame.encode(&mut wire)?;
        }

        let mut decoder = FrameDecoder::new();
        decoder.extend_from_slice(&wire);
        let mut decoded = Vec::new();
        while let Some(frame) = decoder.decode_server_frame()? {
            decoded.push(frame);
        }
        assert_eq!(decoded, frames);
        assert_eq!(decoder.buffered_len(), 0);
        Ok(())
    }

    #[test]
    fn accepts_exact_max_frame_payload_len_and_rejects_max_plus_one_immediately()
    -> Result<(), ProtocolError> {
        let tab_id = TabId::from_bytes([0x11; 16]);
        let max_data_len = MAX_FRAME_PAYLOAD_LEN - TERMINAL_INPUT_HEADER_LEN;
        let max_data = vec![b'x'; max_data_len];

        let mut wire = Vec::with_capacity(FRAME_HEADER_LEN + MAX_FRAME_PAYLOAD_LEN);
        encode_terminal_input(tab_id, &max_data, &mut wire)?;
        assert_eq!(wire.len(), FRAME_HEADER_LEN + MAX_FRAME_PAYLOAD_LEN);

        let mut decoder = FrameDecoder::new();
        decoder.extend_from_slice(&wire);
        let frame = decoder.decode_client_frame()?;
        assert!(matches!(
            frame,
            Some(ClientFrame::TerminalInput { data, .. }) if data.len() == max_data_len
        ));

        // Encoding 1 byte over `MAX_FRAME_PAYLOAD_LEN` must fail without writing header bytes.
        let oversized_data = vec![b'x'; max_data_len + 1];
        let mut out = Vec::new();
        assert_eq!(
            encode_terminal_input(tab_id, &oversized_data, &mut out),
            Err(ProtocolError::Frame(FrameError::PayloadTooLarge {
                declared_len: MAX_FRAME_PAYLOAD_LEN + 1,
                max_len: MAX_FRAME_PAYLOAD_LEN,
            }))
        );
        assert!(out.is_empty());

        // Decoding a 5-byte header declaring `MAX_FRAME_PAYLOAD_LEN + 1` must fail immediately
        // before any payload bytes arrive, and poison the decoder.
        let mut bad_header = Vec::new();
        bad_header.extend_from_slice(&((MAX_FRAME_PAYLOAD_LEN as u32) + 1).to_be_bytes());
        bad_header.push(FrameKind::Control.as_u8());

        let mut oversized_decoder = FrameDecoder::new();
        oversized_decoder.extend_from_slice(&bad_header);
        assert_eq!(
            oversized_decoder.decode_client_frame(),
            Err(ProtocolError::Frame(FrameError::PayloadTooLarge {
                declared_len: MAX_FRAME_PAYLOAD_LEN + 1,
                max_len: MAX_FRAME_PAYLOAD_LEN,
            }))
        );
        assert!(oversized_decoder.is_poisoned());
        assert_eq!(
            oversized_decoder.decode_client_frame(),
            Err(ProtocolError::Frame(FrameError::DecoderPoisoned))
        );
        Ok(())
    }

    #[test]
    fn rejects_unknown_tags_wrong_directions_and_malformed_binary_lengths()
    -> Result<(), ProtocolError> {
        let tab_id = TabId::from_bytes([0x22; 16]);

        // Unknown frame tag `0xff`.
        let mut unknown = FrameDecoder::new();
        unknown.extend_from_slice(&[0, 0, 0, 2, 0xff]);
        assert_eq!(
            unknown.decode_client_frame(),
            Err(ProtocolError::Frame(FrameError::UnknownFrameKind {
                raw_tag: 0xff,
            }))
        );

        // Server-only `0x02` sent on client stream.
        let server_bytes = ServerFrame::TerminalOutput {
            tab_id,
            stream_offset: 0,
            data: b"hi".to_vec(),
        }
        .encode_to_vec()?;
        let mut client_dec = FrameDecoder::new();
        client_dec.extend_from_slice(&server_bytes);
        assert_eq!(
            client_dec.decode_client_frame(),
            Err(ProtocolError::Frame(FrameError::UnexpectedFrameDirection {
                raw_tag: 0x02,
            }))
        );

        // Client-only `0x03` sent on server stream.
        let client_bytes = ClientFrame::TerminalInput {
            tab_id,
            data: b"hi".to_vec(),
        }
        .encode_to_vec()?;
        let mut server_dec = FrameDecoder::new();
        server_dec.extend_from_slice(&client_bytes);
        assert_eq!(
            server_dec.decode_server_frame(),
            Err(ProtocolError::Frame(FrameError::UnexpectedFrameDirection {
                raw_tag: 0x03,
            }))
        );

        // Truncated `0x02` (< 24 bytes), truncated `0x03` (< 16 bytes), and wrong-size `0x04` (!= 24 bytes).
        let mut trunc_out = FrameDecoder::new();
        trunc_out.extend_from_slice(&[0, 0, 0, 23, 0x02]);
        assert_eq!(
            trunc_out.decode_server_frame(),
            Err(ProtocolError::Frame(FrameError::TruncatedBinaryPayload {
                raw_tag: 0x02,
                expected_min: 24,
                actual: 23,
            }))
        );

        let mut trunc_in = FrameDecoder::new();
        trunc_in.extend_from_slice(&[0, 0, 0, 15, 0x03]);
        assert_eq!(
            trunc_in.decode_client_frame(),
            Err(ProtocolError::Frame(FrameError::TruncatedBinaryPayload {
                raw_tag: 0x03,
                expected_min: 16,
                actual: 15,
            }))
        );

        let mut bad_ack = FrameDecoder::new();
        bad_ack.extend_from_slice(&[0, 0, 0, 25, 0x04]);
        assert_eq!(
            bad_ack.decode_client_frame(),
            Err(ProtocolError::Frame(
                FrameError::InvalidBinaryPayloadLength {
                    raw_tag: 0x04,
                    expected: 24,
                    actual: 25,
                }
            ))
        );
        Ok(())
    }

    #[test]
    fn buffer_compaction_preserves_trailing_partial_frame_and_invalid_json_poisons()
    -> Result<(), ProtocolError> {
        let tab_id = TabId::from_bytes([0x77; 16]);
        let large_frame = ClientFrame::TerminalInput {
            tab_id,
            data: vec![b'a'; COMPACT_THRESHOLD_BYTES + 512],
        };
        let follow_up_frame = ClientFrame::TerminalAck {
            tab_id,
            consumed_offset: 12_345,
        };

        let first_bytes = large_frame.encode_to_vec()?;
        let second_bytes = follow_up_frame.encode_to_vec()?;

        let mut decoder = FrameDecoder::new();
        decoder.extend_from_slice(&first_bytes);
        decoder.extend_from_slice(&second_bytes[..7]);

        assert_eq!(decoder.decode_client_frame()?, Some(large_frame));
        assert_eq!(decoder.decode_client_frame()?, None);
        assert_eq!(decoder.buffered_len(), 7);

        decoder.extend_from_slice(&second_bytes[7..]);
        assert_eq!(decoder.decode_client_frame()?, Some(follow_up_frame));
        assert_eq!(decoder.buffered_len(), 0);

        let bad_json =
            br#"{"type":"request","id":1,"op":{"op":"create_workspace","sub_path":"../escape"}}"#;
        let mut bad_frame = Vec::new();
        write_frame_header(bad_json.len(), FrameKind::Control, &mut bad_frame);
        bad_frame.extend_from_slice(bad_json);

        decoder.extend_from_slice(&bad_frame);
        let err = decoder.decode_client_frame();
        assert!(matches!(
            err,
            Err(ProtocolError::Frame(FrameError::InvalidControlJson(_)))
        ));
        assert!(decoder.is_poisoned());
        assert_eq!(decoder.buffered_len(), 0);
        decoder.extend_from_slice(b"ignored-after-poison");
        assert_eq!(decoder.buffered_len(), 0);
        Ok(())
    }

    #[test]
    fn max_editable_file_with_escaped_control_chars_round_trips_read_and_write_frames()
    -> Result<(), ProtocolError> {
        // An 8-mebibyte (`MAX_EDITABLE_FILE_LEN`) UTF-8 file filled with `\t` and `\x1b`
        // would expand to 16..48 mebibytes under plain JSON string escaping. Verify that both
        // `RequestOp::WriteFile` and `FileReadResult::Utf8` stay well within `MAX_FRAME_PAYLOAD_LEN`
        // and round-trip identically through `FrameDecoder`.
        let pattern = "\t\x1b\"\\";
        let repeat_count = (crate::records::MAX_EDITABLE_FILE_LEN as usize) / pattern.len();
        let worst_case_content = pattern.repeat(repeat_count);
        assert_eq!(
            worst_case_content.len() as u64,
            crate::records::MAX_EDITABLE_FILE_LEN
        );

        let ws_id = crate::id::WorkspaceId::from_bytes([0x33; 16]);
        let rel_path = crate::path::RelFilePath::try_new("logs/escaped.txt")?;
        let digest = crate::digest::Sha256Digest::from_bytes([0x44; 32]);

        let write_frame = ClientFrame::Control(ClientControl::Request {
            id: RequestId::new(101),
            op: RequestOp::WriteFile {
                workspace_id: ws_id,
                rel_path,
                content: worst_case_content.clone(),
                expected_sha256: digest,
            },
        });
        let write_wire = write_frame.encode_to_vec()?;
        assert!(write_wire.len() <= FRAME_HEADER_LEN + MAX_FRAME_PAYLOAD_LEN);

        let mut client_decoder = FrameDecoder::new();
        client_decoder.extend_from_slice(&write_wire);
        assert_eq!(client_decoder.decode_client_frame()?, Some(write_frame));

        let read_frame = ServerFrame::Control(ServerControl::Response {
            id: RequestId::new(101),
            result: Ok(ResponseBody::FileRead(
                crate::records::FileReadResult::Utf8 {
                    content: worst_case_content,
                    sha256: digest,
                },
            )),
        });
        let read_wire = read_frame.encode_to_vec()?;
        assert!(read_wire.len() <= FRAME_HEADER_LEN + MAX_FRAME_PAYLOAD_LEN);

        let mut server_decoder = FrameDecoder::new();
        server_decoder.extend_from_slice(&read_wire);
        assert_eq!(server_decoder.decode_server_frame()?, Some(read_frame));
        Ok(())
    }

    fn arb_client_frame() -> impl proptest::strategy::Strategy<Value = ClientFrame> {
        use proptest::prelude::*;
        prop_oneof![
            (any::<u32>(), prop::option::of("[a-zA-Z0-9_-]{0,16}")).prop_map(
                |(protocol_version, auth_token)| {
                    ClientFrame::Control(ClientControl::Hello {
                        protocol_version,
                        auth_token,
                    })
                }
            ),
            any::<u64>().prop_map(|id| {
                ClientFrame::Control(ClientControl::Request {
                    id: RequestId::new(id),
                    op: RequestOp::GetSnapshot,
                })
            }),
            (
                any::<[u8; 16]>(),
                prop::collection::vec(any::<u8>(), 0..256)
            )
                .prop_map(|(bytes, data)| ClientFrame::TerminalInput {
                    tab_id: TabId::from_bytes(bytes),
                    data,
                }),
            (any::<[u8; 16]>(), any::<u64>()).prop_map(|(bytes, consumed_offset)| {
                ClientFrame::TerminalAck {
                    tab_id: TabId::from_bytes(bytes),
                    consumed_offset,
                }
            }),
        ]
    }

    fn arb_server_frame() -> impl proptest::strategy::Strategy<Value = ServerFrame> {
        use proptest::prelude::*;
        prop_oneof![
            (any::<u32>(), "[a-zA-Z0-9_-]{1,12}", "[a-zA-Z0-9_-]{1,16}",).prop_map(
                |(protocol_version, machine, boot)| {
                    ServerFrame::Control(ServerControl::Hello {
                        protocol_version,
                        machine_name: MachineName::try_new(&machine).unwrap_or_else(|_| {
                            MachineName::try_new("host").expect("static valid")
                        }),
                        boot_id: BootId::try_new(&boot)
                            .unwrap_or_else(|_| BootId::try_new("boot").expect("static valid")),
                    })
                }
            ),
            any::<u64>().prop_map(|id| {
                ServerFrame::Control(ServerControl::Response {
                    id: RequestId::new(id),
                    result: Ok(ResponseBody::Ack),
                })
            }),
            (
                any::<[u8; 16]>(),
                any::<u64>(),
                prop::collection::vec(any::<u8>(), 0..256),
            )
                .prop_map(|(bytes, stream_offset, data)| {
                    ServerFrame::TerminalOutput {
                        tab_id: TabId::from_bytes(bytes),
                        stream_offset,
                        data,
                    }
                }),
        ]
    }

    proptest::proptest! {
        #[test]
        fn client_frame_stream_decodes_identically_under_arbitrary_chunk_splits(
            frames in proptest::collection::vec(arb_client_frame(), 0..16),
            chunk_sizes in proptest::collection::vec(1_usize..=64, 1..64),
        ) {
            let mut wire = Vec::new();
            for frame in &frames {
                frame
                    .encode(&mut wire)
                    .map_err(|e| proptest::test_runner::TestCaseError::fail(e.to_string()))?;
            }

            let mut decoder = FrameDecoder::new();
            let mut decoded = Vec::new();
            let mut offset = 0_usize;
            let mut idx = 0_usize;
            while offset < wire.len() {
                let step = chunk_sizes[idx % chunk_sizes.len()];
                let end = (offset + step).min(wire.len());
                decoder.extend_from_slice(&wire[offset..end]);
                while let Some(frame) = decoder
                    .decode_client_frame()
                    .map_err(|e| proptest::test_runner::TestCaseError::fail(e.to_string()))?
                {
                    decoded.push(frame);
                }
                offset = end;
                idx += 1;
            }
            proptest::prop_assert_eq!(decoded, frames);
            proptest::prop_assert_eq!(decoder.buffered_len(), 0);
            proptest::prop_assert!(!decoder.is_poisoned());
        }

        #[test]
        fn server_frame_stream_decodes_identically_under_arbitrary_chunk_splits(
            frames in proptest::collection::vec(arb_server_frame(), 0..16),
            chunk_sizes in proptest::collection::vec(1_usize..=64, 1..64),
        ) {
            let mut wire = Vec::new();
            for frame in &frames {
                frame
                    .encode(&mut wire)
                    .map_err(|e| proptest::test_runner::TestCaseError::fail(e.to_string()))?;
            }

            let mut decoder = FrameDecoder::new();
            let mut decoded = Vec::new();
            let mut offset = 0_usize;
            let mut idx = 0_usize;
            while offset < wire.len() {
                let step = chunk_sizes[idx % chunk_sizes.len()];
                let end = (offset + step).min(wire.len());
                decoder.extend_from_slice(&wire[offset..end]);
                while let Some(frame) = decoder
                    .decode_server_frame()
                    .map_err(|e| proptest::test_runner::TestCaseError::fail(e.to_string()))?
                {
                    decoded.push(frame);
                }
                offset = end;
                idx += 1;
            }
            proptest::prop_assert_eq!(decoded, frames);
            proptest::prop_assert_eq!(decoder.buffered_len(), 0);
            proptest::prop_assert!(!decoder.is_poisoned());
        }

        #[test]
        fn oversized_frame_header_poisons_decoder_immediately(
            declared_len in ((MAX_FRAME_PAYLOAD_LEN as u32) + 1)..=u32::MAX,
            tag in proptest::prelude::any::<u8>(),
        ) {
            let mut header = Vec::with_capacity(FRAME_HEADER_LEN);
            header.extend_from_slice(&declared_len.to_be_bytes());
            header.push(tag);

            let mut client_dec = FrameDecoder::new();
            client_dec.extend_from_slice(&header);
            proptest::prop_assert_eq!(
                client_dec.decode_client_frame(),
                Err(ProtocolError::Frame(FrameError::PayloadTooLarge {
                    declared_len: declared_len as usize,
                    max_len: MAX_FRAME_PAYLOAD_LEN,
                }))
            );
            proptest::prop_assert!(client_dec.is_poisoned());
            proptest::prop_assert_eq!(
                client_dec.decode_client_frame(),
                Err(ProtocolError::Frame(FrameError::DecoderPoisoned))
            );

            let mut server_dec = FrameDecoder::new();
            server_dec.extend_from_slice(&header);
            proptest::prop_assert_eq!(
                server_dec.decode_server_frame(),
                Err(ProtocolError::Frame(FrameError::PayloadTooLarge {
                    declared_len: declared_len as usize,
                    max_len: MAX_FRAME_PAYLOAD_LEN,
                }))
            );
            proptest::prop_assert!(server_dec.is_poisoned());
            proptest::prop_assert_eq!(
                server_dec.decode_server_frame(),
                Err(ProtocolError::Frame(FrameError::DecoderPoisoned))
            );
        }
    }
}
