use {
    crate::error::{ProtocolError, Sha256ParseError},
    core::{fmt, str::FromStr},
    serde::{Deserialize, Deserializer, Serialize, Serializer},
};

const HEX_LOWER: &[u8; 16] = b"0123456789abcdef";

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
        let mut idx = 0;
        while idx < 32 {
            let hi_idx = idx * 2;
            let lo_idx = hi_idx + 1;
            let hi = decode_lower_hex_nibble(raw[hi_idx], hi_idx)?;
            let lo = decode_lower_hex_nibble(raw[lo_idx], lo_idx)?;
            out[idx] = (hi << 4) | lo;
            idx += 1;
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
        let buf = self.encode_hex_stack();
        String::from_utf8_lossy(&buf).into_owned()
    }

    fn encode_hex_stack(&self) -> [u8; 64] {
        let mut buf = [0_u8; 64];
        let mut idx = 0;
        while idx < 32 {
            let byte = self.0[idx];
            buf[idx * 2] = HEX_LOWER[usize::from(byte >> 4)];
            buf[idx * 2 + 1] = HEX_LOWER[usize::from(byte & 0x0f)];
            idx += 1;
        }
        buf
    }
}

const fn decode_lower_hex_nibble(byte: u8, index: usize) -> Result<u8, Sha256ParseError> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        _ => Err(Sha256ParseError::InvalidHexByte { index, byte }),
    }
}

impl fmt::Debug for Sha256Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Sha256Digest({self})")
    }
}

impl fmt::Display for Sha256Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let buf = self.encode_hex_stack();
        // Every byte in `buf` comes from `HEX_LOWER` (`0..=9`, `a..=f`).
        for &byte in &buf {
            fmt::Write::write_char(f, char::from(byte))?;
        }
        Ok(())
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
}
