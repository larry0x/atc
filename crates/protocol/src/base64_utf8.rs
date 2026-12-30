use {
    core::fmt,
    serde::{Deserializer, Serializer, de::Visitor},
};

const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Serializes a UTF-8 `str` as canonical RFC 4648 Base64 so any `8`-mebibyte editable file
/// (even one filled with JSON-escapable control characters such as `\t` or `\x1b`) expands
/// by at most `4/3` (`~10.67` mebibytes) rather than `2x`–`6x`, fitting within `MAX_FRAME_PAYLOAD_LEN`.
pub(crate) fn serialize<S>(value: &str, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    let encoded = encode_base64(value.as_bytes());
    serializer.serialize_str(&encoded)
}

/// Deserializes a canonical RFC 4648 Base64 string back into a validated UTF-8 `String`.
pub(crate) fn deserialize<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    struct Base64Utf8Visitor;

    impl Visitor<'_> for Base64Utf8Visitor {
        type Value = String;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a canonical RFC 4648 Base64-encoded UTF-8 string")
        }

        fn visit_str<E>(self, v: &str) -> Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            let bytes = decode_base64(v).map_err(E::custom)?;
            String::from_utf8(bytes).map_err(E::custom)
        }
    }

    deserializer.deserialize_str(Base64Utf8Visitor)
}

fn encode_base64(input: &[u8]) -> String {
    if input.is_empty() {
        return String::new();
    }

    let out_len = input.len().div_ceil(3) * 4;
    let mut out = String::with_capacity(out_len);
    let (triples, remainder) = input.as_chunks::<3>();

    for &[b0, b1, b2] in triples {
        out.push(char::from(ALPHABET[usize::from(b0 >> 2)]));
        out.push(char::from(
            ALPHABET[usize::from(((b0 & 0x03) << 4) | (b1 >> 4))],
        ));
        out.push(char::from(
            ALPHABET[usize::from(((b1 & 0x0f) << 2) | (b2 >> 6))],
        ));
        out.push(char::from(ALPHABET[usize::from(b2 & 0x3f)]));
    }

    match remainder {
        [] => {},
        [b0] => {
            out.push(char::from(ALPHABET[usize::from(b0 >> 2)]));
            out.push(char::from(ALPHABET[usize::from((b0 & 0x03) << 4)]));
            out.push('=');
            out.push('=');
        },
        [b0, b1] => {
            out.push(char::from(ALPHABET[usize::from(b0 >> 2)]));
            out.push(char::from(
                ALPHABET[usize::from(((b0 & 0x03) << 4) | (b1 >> 4))],
            ));
            out.push(char::from(ALPHABET[usize::from((b1 & 0x0f) << 2)]));
            out.push('=');
        },
        _ => {},
    }

    out
}

fn decode_base64(encoded: &str) -> Result<Vec<u8>, &'static str> {
    let raw = encoded.as_bytes();
    if raw.is_empty() {
        return Ok(Vec::new());
    }
    if !raw.len().is_multiple_of(4) {
        return Err("Base64 payload length must be a multiple of 4");
    }

    let num_quads = raw.len() / 4;
    let mut out = Vec::with_capacity(num_quads * 3);

    for &[q0, q1, q2, q3] in raw[..(num_quads - 1) * 4].as_chunks::<4>().0 {
        let v0 = decode_b64_nibble(q0)?;
        let v1 = decode_b64_nibble(q1)?;
        let v2 = decode_b64_nibble(q2)?;
        let v3 = decode_b64_nibble(q3)?;
        out.push((v0 << 2) | (v1 >> 4));
        out.push(((v1 & 0x0f) << 4) | (v2 >> 2));
        out.push(((v2 & 0x03) << 6) | v3);
    }

    let last = &raw[(num_quads - 1) * 4..];
    let v0 = decode_b64_nibble(last[0])?;
    let v1 = decode_b64_nibble(last[1])?;

    match (last[2], last[3]) {
        (b'=', b'=') => {
            if (v1 & 0x0f) != 0 {
                return Err("non-canonical Base64 trailing padding bits");
            }
            out.push((v0 << 2) | (v1 >> 4));
        },
        (q2, b'=') if q2 != b'=' => {
            let v2 = decode_b64_nibble(q2)?;
            if (v2 & 0x03) != 0 {
                return Err("non-canonical Base64 trailing padding bits");
            }
            out.push((v0 << 2) | (v1 >> 4));
            out.push(((v1 & 0x0f) << 4) | (v2 >> 2));
        },
        (b'=', _) => {
            return Err("invalid Base64 padding sequence");
        },
        (q2, q3) => {
            let v2 = decode_b64_nibble(q2)?;
            let v3 = decode_b64_nibble(q3)?;
            out.push((v0 << 2) | (v1 >> 4));
            out.push(((v1 & 0x0f) << 4) | (v2 >> 2));
            out.push(((v2 & 0x03) << 6) | v3);
        },
    }

    Ok(out)
}

const fn decode_b64_nibble(byte: u8) -> Result<u8, &'static str> {
    match byte {
        b'A'..=b'Z' => Ok(byte - b'A'),
        b'a'..=b'z' => Ok(byte - b'a' + 26),
        b'0'..=b'9' => Ok(byte - b'0' + 52),
        b'+' => Ok(62),
        b'/' => Ok(63),
        _ => Err("invalid Base64 character"),
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        serde::{Deserialize, Serialize},
    };

    #[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
    struct SamplePayload {
        #[serde(with = "super")]
        content: String,
    }

    #[test]
    fn rfc4648_test_vectors_and_unicode_round_trip() -> Result<(), Box<dyn core::error::Error>> {
        let vectors = [
            ("", ""),
            ("f", "Zg=="),
            ("fo", "Zm8="),
            ("foo", "Zm9v"),
            ("foob", "Zm9vYg=="),
            ("fooba", "Zm9vYmE="),
            ("foobar", "Zm9vYmFy"),
        ];

        for (plain, expected_b64) in vectors {
            assert_eq!(encode_base64(plain.as_bytes()), expected_b64);
            let decoded = decode_base64(expected_b64)?;
            assert_eq!(decoded, plain.as_bytes());

            let msg = SamplePayload {
                content: plain.to_owned(),
            };
            let json = serde_json::to_string(&msg)?;
            assert_eq!(json, format!(r#"{{"content":"{expected_b64}"}}"#));
            let round_tripped: SamplePayload = serde_json::from_str(&json)?;
            assert_eq!(round_tripped, msg);
        }

        let unicode = SamplePayload {
            content: "\t\x1b[31m↑123 ↓456\x1b[0m\n".to_owned(),
        };
        let json = serde_json::to_string(&unicode)?;
        let round_tripped: SamplePayload = serde_json::from_str(&json)?;
        assert_eq!(round_tripped, unicode);
        Ok(())
    }

    #[test]
    fn rejects_invalid_base64_non_canonical_padding_and_invalid_utf8() {
        for bad_b64 in [
            "Z", "Zg=", "Zm=v", "Zg==Zm9v", "Zh==", "Zm9=", "Zm9$",
            "/+4=", // `[0xff, 0xfe, 0xfb]` -> invalid UTF-8
        ] {
            let json = format!(r#"{{"content":"{bad_b64}"}}"#);
            assert!(
                serde_json::from_str::<SamplePayload>(&json).is_err(),
                "expected deserialization rejection for {bad_b64:?}"
            );
        }
    }
}
