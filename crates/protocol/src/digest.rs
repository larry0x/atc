use {
    crate::error::{ProtocolError, Sha256ParseError},
    core::{fmt, str::FromStr},
    data_encoding::HEXLOWER,
    serde::{Deserialize, Deserializer, Serialize, Serializer},
};

/// Validated `32`-byte SHA-256 file digest encoded on the wire as `64` lowercase hexadecimal characters.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Sha256Digest([u8; 32]);

impl Sha256Digest {
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Parses a `64`-character lowercase ASCII hexadecimal SHA-256 digest.
    pub fn try_new(hex: &str) -> Result<Self, ProtocolError> {
        let raw = hex.as_bytes();
        if raw.len() != 64 {
            return Err(Sha256ParseError::InvalidLength { actual: raw.len() }.into());
        }

        let mut out = [0_u8; 32];
        if let Err(partial) = HEXLOWER.decode_mut(raw, &mut out) {
            let index = partial.error.position;
            let byte = raw.get(index).copied().unwrap_or(0);
            return Err(Sha256ParseError::InvalidHexByte { index, byte }.into());
        }
        Ok(Self(out))
    }

    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    pub const fn into_bytes(self) -> [u8; 32] {
        self.0
    }

    pub fn to_hex(self) -> String {
        HEXLOWER.encode(&self.0)
    }
}

impl fmt::Debug for Sha256Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Sha256Digest({self})")
    }
}

impl fmt::Display for Sha256Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&HEXLOWER.encode(&self.0))
    }
}

impl FromStr for Sha256Digest {
    type Err = ProtocolError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::try_new(s)
    }
}

impl TryFrom<&str> for Sha256Digest {
    type Error = ProtocolError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}

impl From<[u8; 32]> for Sha256Digest {
    fn from(bytes: [u8; 32]) -> Self {
        Self::from_bytes(bytes)
    }
}

impl Serialize for Sha256Digest {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for Sha256Digest {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct DigestVisitor;

        impl serde::de::Visitor<'_> for DigestVisitor {
            type Value = Sha256Digest;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a 64-character lowercase hexadecimal SHA-256 digest")
            }

            fn visit_str<E>(self, v: &str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Sha256Digest::try_new(v).map_err(E::custom)
            }
        }

        deserializer.deserialize_str(DigestVisitor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EMPTY_SHA256_HEX: &str =
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

    #[test]
    fn valid_lowercase_hex_round_trips_bytes_and_json() {
        let digest = Sha256Digest::try_new(EMPTY_SHA256_HEX);
        assert!(digest.is_ok());
        if let Ok(digest) = digest {
            assert_eq!(digest.as_bytes()[0], 0xe3);
            assert_eq!(digest.as_bytes()[31], 0x55);
            assert_eq!(digest.to_hex(), EMPTY_SHA256_HEX);
            assert_eq!(digest.to_string(), EMPTY_SHA256_HEX);

            let encoded = serde_json::to_string(&digest);
            assert_eq!(
                encoded.ok().as_deref(),
                Some("\"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\"")
            );
            let decoded: Result<Sha256Digest, _> = serde_json::from_str(
                "\"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\"",
            );
            assert_eq!(decoded.ok(), Some(digest));
        }
    }

    #[test]
    fn rejects_wrong_length_uppercase_and_non_hex() {
        assert_eq!(
            Sha256Digest::try_new(""),
            Err(ProtocolError::InvalidSha256(
                Sha256ParseError::InvalidLength { actual: 0 }
            ))
        );
        assert_eq!(
            Sha256Digest::try_new("e3b0c4"),
            Err(ProtocolError::InvalidSha256(
                Sha256ParseError::InvalidLength { actual: 6 }
            ))
        );

        let uppercase = "E3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
        assert_eq!(
            Sha256Digest::try_new(uppercase),
            Err(ProtocolError::InvalidSha256(
                Sha256ParseError::InvalidHexByte {
                    index: 0,
                    byte: b'E',
                }
            ))
        );

        let non_hex = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b85g";
        assert_eq!(
            Sha256Digest::try_new(non_hex),
            Err(ProtocolError::InvalidSha256(
                Sha256ParseError::InvalidHexByte {
                    index: 63,
                    byte: b'g',
                }
            ))
        );

        for invalid_json in [
            "\"\"",
            "\"e3b0c4\"",
            "\"E3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\"",
        ] {
            assert!(
                serde_json::from_str::<Sha256Digest>(invalid_json).is_err(),
                "expected deserialization error for {invalid_json}"
            );
        }
    }

    proptest::proptest! {
        #[test]
        fn arbitrary_bytes_round_trip_hex_and_json(bytes in proptest::prelude::any::<[u8; 32]>()) {
            let digest = Sha256Digest::from_bytes(bytes);
            let hex = digest.to_hex();
            proptest::prop_assert_eq!(hex.len(), 64);
            proptest::prop_assert!(hex.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)));
            proptest::prop_assert_eq!(Sha256Digest::try_new(&hex), Ok(digest));

            let json = serde_json::to_string(&digest)
                .map_err(|e| proptest::test_runner::TestCaseError::fail(e.to_string()))?;
            let decoded: Sha256Digest = serde_json::from_str(&json)
                .map_err(|e| proptest::test_runner::TestCaseError::fail(e.to_string()))?;
            proptest::prop_assert_eq!(decoded, digest);
            proptest::prop_assert_eq!(decoded.into_bytes(), bytes);
        }

        #[test]
        fn arbitrary_string_matches_spec_validity_and_deserialization(raw in ".*") {
            let expected_valid = raw.len() == 64
                && raw
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
            let parsed = Sha256Digest::try_new(&raw);
            proptest::prop_assert_eq!(parsed.is_ok(), expected_valid);

            let json = serde_json::to_string(&raw)
                .map_err(|e| proptest::test_runner::TestCaseError::fail(e.to_string()))?;
            let deserialized: Result<Sha256Digest, _> = serde_json::from_str(&json);
            proptest::prop_assert_eq!(deserialized.is_ok(), expected_valid);
            if let (Ok(a), Ok(b)) = (parsed, deserialized) {
                proptest::prop_assert_eq!(a, b);
            }
        }
    }
}
