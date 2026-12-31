use {
    core::fmt,
    data_encoding::BASE64,
    serde::{Deserializer, Serializer, de::Visitor},
};

/// Serializes a UTF-8 `str` as canonical RFC 4648 Base64 so any `8`-mebibyte editable file
/// (even one filled with JSON-escapable control characters such as `\t` or `\x1b`) expands
/// by at most `4/3` (`~10.67` mebibytes) rather than `2x`–`6x`, fitting within `MAX_FRAME_PAYLOAD_LEN`.
pub(crate) fn serialize<S>(value: &str, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    let encoded = BASE64.encode(value.as_bytes());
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
            let raw = v.as_bytes();
            if raw
                .iter()
                .position(|&b| b == b'=')
                .is_some_and(|idx| idx < raw.len().saturating_sub(2))
            {
                return Err(E::custom("non-canonical embedded Base64 padding"));
            }
            let bytes = BASE64.decode(raw).map_err(E::custom)?;
            String::from_utf8(bytes).map_err(E::custom)
        }
    }

    deserializer.deserialize_str(Base64Utf8Visitor)
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        proptest::prelude::*,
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
            assert_eq!(BASE64.encode(plain.as_bytes()), expected_b64);
            let decoded = BASE64
                .decode(expected_b64.as_bytes())
                .map_err(|err| err.to_string())?;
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

    proptest! {
        #[test]
        fn arbitrary_utf8_round_trips_and_respects_four_thirds_length_bound(content in ".*") {
            let msg = SamplePayload { content: content.clone() };
            let json = serde_json::to_string(&msg).map_err(|e| TestCaseError::fail(e.to_string()))?;
            let encoded_len = content.len().div_ceil(3) * 4;
            prop_assert_eq!(json.len(), r#"{"content":""}"#.len() + encoded_len);
            let decoded: SamplePayload =
                serde_json::from_str(&json).map_err(|e| TestCaseError::fail(e.to_string()))?;
            prop_assert_eq!(decoded, msg);
        }

        #[test]
        fn arbitrary_non_utf8_bytes_are_rejected_after_valid_base64_encoding(raw in prop::collection::vec(any::<u8>(), 1..128)) {
            let b64 = BASE64.encode(&raw);
            let json = format!(r#"{{"content":"{b64}"}}"#);
            let parsed: Result<SamplePayload, _> = serde_json::from_str(&json);
            prop_assert_eq!(parsed.is_ok(), core::str::from_utf8(&raw).is_ok());
        }

        #[test]
        fn accepted_base64_strings_are_always_canonical(raw in "[A-Za-z0-9+/=]{0,24}") {
            let json = format!(r#"{{"content":"{raw}"}}"#);
            if let Ok(parsed) = serde_json::from_str::<SamplePayload>(&json) {
                prop_assert_eq!(BASE64.encode(parsed.content.as_bytes()), raw);
            }
        }
    }
}
