use {
    crate::error::{BootIdError, MachineNameError, ProtocolError},
    core::{fmt, str::FromStr},
    serde::{Deserialize, Deserializer, Serialize},
    uuid::Uuid,
};

/// Validated human-readable identifier of a configured `atcd` host (such as `"workstation"`).
///
/// Invariants:
/// - Non-empty.
/// - Zero leading or trailing whitespace characters.
/// - Zero Unicode control characters (including `\0`, `\n`, `\r`, and `\t`).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct MachineName(String);

impl MachineName {
    pub fn try_new(value: &str) -> Result<Self, ProtocolError> {
        validate_machine_name(value)?;
        Ok(Self(value.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

fn validate_machine_name(value: &str) -> Result<(), MachineNameError> {
    if value.is_empty() {
        return Err(MachineNameError::Empty);
    }
    if value.trim() != value {
        return Err(MachineNameError::SurroundingWhitespace);
    }
    if value.chars().any(char::is_control) {
        return Err(MachineNameError::ControlCharacter);
    }
    Ok(())
}

impl AsRef<str> for MachineName {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl fmt::Display for MachineName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for MachineName {
    type Err = ProtocolError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::try_new(s)
    }
}

impl TryFrom<&str> for MachineName {
    type Error = ProtocolError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}

impl TryFrom<String> for MachineName {
    type Error = ProtocolError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        validate_machine_name(&value)?;
        Ok(Self(value))
    }
}

impl<'de> Deserialize<'de> for MachineName {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Self::try_from(raw).map_err(serde::de::Error::custom)
    }
}

/// Validated non-empty single-line OS boot identifier free of surrounding whitespace and control characters.
///
/// Invariants:
/// - Non-empty.
/// - Zero leading or trailing whitespace characters.
/// - Zero Unicode control characters (including `\0`, `\n`, `\r`, and `\t`).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct BootId(String);

impl BootId {
    pub fn try_new(value: &str) -> Result<Self, ProtocolError> {
        validate_boot_id(value)?;
        Ok(Self(value.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

fn validate_boot_id(value: &str) -> Result<(), BootIdError> {
    if value.is_empty() {
        return Err(BootIdError::Empty);
    }
    if value.trim() != value {
        return Err(BootIdError::SurroundingWhitespace);
    }
    if value.chars().any(char::is_control) {
        return Err(BootIdError::ControlCharacter);
    }
    Ok(())
}

impl AsRef<str> for BootId {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl fmt::Display for BootId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for BootId {
    type Err = ProtocolError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::try_new(s)
    }
}

impl TryFrom<&str> for BootId {
    type Error = ProtocolError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}

impl TryFrom<String> for BootId {
    type Error = ProtocolError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        validate_boot_id(&value)?;
        Ok(Self(value))
    }
}

impl<'de> Deserialize<'de> for BootId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Self::try_from(raw).map_err(serde::de::Error::custom)
    }
}

/// Distinct UUID-backed identifier of a workspace on one `atcd` daemon.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct WorkspaceId(Uuid);

impl WorkspaceId {
    pub const fn from_uuid(id: Uuid) -> Self {
        Self(id)
    }

    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(Uuid::from_bytes(bytes))
    }

    pub fn try_new(value: &str) -> Result<Self, ProtocolError> {
        let parsed = Uuid::parse_str(value)?;
        Ok(Self(parsed))
    }

    pub const fn as_uuid(&self) -> &Uuid {
        &self.0
    }

    pub const fn into_uuid(self) -> Uuid {
        self.0
    }

    pub const fn as_bytes(&self) -> &[u8; 16] {
        self.0.as_bytes()
    }

    pub const fn into_bytes(self) -> [u8; 16] {
        self.0.into_bytes()
    }
}

impl fmt::Display for WorkspaceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl FromStr for WorkspaceId {
    type Err = ProtocolError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::try_new(s)
    }
}

impl TryFrom<&str> for WorkspaceId {
    type Error = ProtocolError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}

impl From<Uuid> for WorkspaceId {
    fn from(value: Uuid) -> Self {
        Self::from_uuid(value)
    }
}

/// Distinct UUID-backed identifier of a live `Terminal` or `Agent` tab on `atcd`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TabId(Uuid);

impl TabId {
    pub const fn from_uuid(id: Uuid) -> Self {
        Self(id)
    }

    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(Uuid::from_bytes(bytes))
    }

    pub fn try_new(value: &str) -> Result<Self, ProtocolError> {
        let parsed = Uuid::parse_str(value)?;
        Ok(Self(parsed))
    }

    pub const fn as_uuid(&self) -> &Uuid {
        &self.0
    }

    pub const fn into_uuid(self) -> Uuid {
        self.0
    }

    pub const fn as_bytes(&self) -> &[u8; 16] {
        self.0.as_bytes()
    }

    pub const fn into_bytes(self) -> [u8; 16] {
        self.0.into_bytes()
    }
}

impl fmt::Display for TabId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl FromStr for TabId {
    type Err = ProtocolError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::try_new(s)
    }
}

impl TryFrom<&str> for TabId {
    type Error = ProtocolError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}

impl From<Uuid> for TabId {
    fn from(value: Uuid) -> Self {
        Self::from_uuid(value)
    }
}

/// Client-assigned correlation identifier pairing an RPC request with its response.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct RequestId(u64);

impl RequestId {
    pub const fn new(raw: u64) -> Self {
        Self(raw)
    }

    pub const fn get(self) -> u64 {
        self.0
    }

    pub const fn next(self) -> Option<Self> {
        match self.0.checked_add(1) {
            Some(next_raw) => Some(Self(next_raw)),
            None => None,
        }
    }
}

impl fmt::Display for RequestId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl From<u64> for RequestId {
    fn from(value: u64) -> Self {
        Self::new(value)
    }
}

/// Per-daemon monotonically increasing `64`-bit event sequence counter.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct SeqNo(u64);

impl SeqNo {
    pub const ZERO: Self = Self(0);

    pub const fn new(raw: u64) -> Self {
        Self(raw)
    }

    pub const fn get(self) -> u64 {
        self.0
    }

    pub const fn next(self) -> Option<Self> {
        match self.0.checked_add(1) {
            Some(next_raw) => Some(Self(next_raw)),
            None => None,
        }
    }

    /// Returns `true` if and only if `self` equals `previous + 1` without integer overflow.
    pub const fn is_immediately_after(self, previous: Self) -> bool {
        match previous.next() {
            Some(expected) => self.0 == expected.0,
            None => false,
        }
    }
}

impl fmt::Display for SeqNo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl From<u64> for SeqNo {
    fn from(value: u64) -> Self {
        Self::new(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn machine_name_accepts_clean_identifiers() {
        for valid in [
            "workstation",
            "host-alpha",
            "server_2",
            "node.tailnet.ts.net",
        ] {
            let parsed = MachineName::try_new(valid);
            assert!(parsed.is_ok(), "expected valid machine name: {valid}");
            if let Ok(name) = parsed {
                assert_eq!(name.as_str(), valid);
                assert_eq!(name.to_string(), valid);
            }
        }
    }

    #[test]
    fn machine_name_rejects_empty_whitespace_and_control_chars() {
        assert_eq!(
            MachineName::try_new(""),
            Err(ProtocolError::InvalidMachineName(MachineNameError::Empty))
        );
        for padded in [
            " workstation",
            "workstation ",
            "\tworkstation",
            "workstation\n",
            "   ",
        ] {
            assert_eq!(
                MachineName::try_new(padded),
                Err(ProtocolError::InvalidMachineName(
                    MachineNameError::SurroundingWhitespace
                )),
                "expected surrounding whitespace rejection for {padded:?}"
            );
        }
        for ctrl in [
            "host\0alpha",
            "host\nalpha",
            "host\ralpha",
            "host\talpha",
            "host\x7falpha",
        ] {
            assert_eq!(
                MachineName::try_new(ctrl),
                Err(ProtocolError::InvalidMachineName(
                    MachineNameError::ControlCharacter
                )),
                "expected control character rejection for {ctrl:?}"
            );
        }
    }

    #[test]
    fn machine_name_deserialization_enforces_invariants() {
        let valid: Result<MachineName, _> = serde_json::from_str("\"host-alpha\"");
        assert!(valid.is_ok());

        for invalid_json in [
            "\"\"",
            "\" host-alpha\"",
            "\"host\\nalpha\"",
            "\"host\\u0000alpha\"",
        ] {
            let res: Result<MachineName, _> = serde_json::from_str(invalid_json);
            assert!(
                res.is_err(),
                "expected deserialization failure for {invalid_json}"
            );
        }
    }

    #[test]
    fn workspace_and_tab_ids_round_trip_bytes_strings_and_json() {
        let raw_bytes: [u8; 16] = [
            0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0xfe, 0xdc, 0xba, 0x98, 0x76, 0x54,
            0x32, 0x10,
        ];
        let ws = WorkspaceId::from_bytes(raw_bytes);
        let tab = TabId::from_bytes(raw_bytes);

        assert_eq!(ws.into_bytes(), raw_bytes);
        assert_eq!(tab.into_bytes(), raw_bytes);
        assert_eq!(ws.to_string(), "01234567-89ab-cdef-fedc-ba9876543210");
        assert_eq!(WorkspaceId::try_new(&ws.to_string()), Ok(ws));
        assert_eq!(TabId::try_new(&tab.to_string()), Ok(tab));

        let ws_json = serde_json::to_string(&ws);
        assert_eq!(
            ws_json.ok().as_deref(),
            Some("\"01234567-89ab-cdef-fedc-ba9876543210\"")
        );
        assert_eq!(
            serde_json::from_str::<WorkspaceId>("\"01234567-89ab-cdef-fedc-ba9876543210\"").ok(),
            Some(ws)
        );
        assert!(serde_json::from_str::<WorkspaceId>("\"not-a-uuid\"").is_err());
        assert!(serde_json::from_str::<TabId>("\"not-a-uuid\"").is_err());
    }

    #[test]
    fn seq_no_and_request_id_enforce_monotonic_overflow_safety() {
        assert_eq!(SeqNo::ZERO.get(), 0);
        assert_eq!(SeqNo::ZERO.next(), Some(SeqNo::new(1)));
        assert!(SeqNo::new(1).is_immediately_after(SeqNo::ZERO));
        assert!(!SeqNo::ZERO.is_immediately_after(SeqNo::ZERO));
        assert!(!SeqNo::new(2).is_immediately_after(SeqNo::ZERO));

        let max_seq = SeqNo::new(u64::MAX);
        assert_eq!(max_seq.next(), None);
        assert!(!SeqNo::ZERO.is_immediately_after(max_seq));

        let req = RequestId::new(41);
        assert_eq!(req.next(), Some(RequestId::new(42)));
        assert_eq!(RequestId::new(u64::MAX).next(), None);
    }

    #[test]
    fn boot_id_validates_and_deserializes_consistently() {
        for valid in [
            "9F8E7D6C-5B4A-3210-FEDC-BA9876543210",
            "3f2504e0-4f89-11d3-9a0c-0305e82c3301",
            "boot-alpha-1",
        ] {
            let parsed = BootId::try_new(valid);
            assert!(parsed.is_ok(), "expected valid boot id: {valid}");
            if let Ok(id) = parsed {
                assert_eq!(id.as_str(), valid);
                assert_eq!(id.to_string(), valid);
                let json = serde_json::to_string(&id).ok();
                assert_eq!(json.as_deref(), Some(format!("\"{valid}\"").as_str()));
                assert_eq!(
                    serde_json::from_str::<BootId>(&format!("\"{valid}\"")).ok(),
                    Some(id)
                );
            }
        }

        assert_eq!(
            BootId::try_new(""),
            Err(ProtocolError::InvalidBootId(BootIdError::Empty))
        );
        for padded in [" boot-1", "boot-1 ", "boot-1\n", "\tboot-1", "   "] {
            assert_eq!(
                BootId::try_new(padded),
                Err(ProtocolError::InvalidBootId(
                    BootIdError::SurroundingWhitespace
                )),
                "expected surrounding whitespace rejection for {padded:?}"
            );
        }
        for ctrl in ["boot\0id", "boot\nid", "boot\rid", "boot\tid", "boot\x7fid"] {
            assert_eq!(
                BootId::try_new(ctrl),
                Err(ProtocolError::InvalidBootId(BootIdError::ControlCharacter)),
                "expected control character rejection for {ctrl:?}"
            );
        }
    }

    proptest::proptest! {
        #[test]
        fn machine_name_and_boot_id_match_json_deserialization(raw in ".*") {
            let json = serde_json::to_string(&raw)
                .map_err(|e| proptest::test_runner::TestCaseError::fail(e.to_string()))?;

            let mn_new = MachineName::try_new(&raw);
            let mn_de: Result<MachineName, _> = serde_json::from_str(&json);
            proptest::prop_assert_eq!(mn_new.is_ok(), mn_de.is_ok());
            if let (Ok(a), Ok(b)) = (mn_new, mn_de) {
                proptest::prop_assert_eq!(a, b);
            }

            let bid_new = BootId::try_new(&raw);
            let bid_de: Result<BootId, _> = serde_json::from_str(&json);
            proptest::prop_assert_eq!(bid_new.is_ok(), bid_de.is_ok());
            if let (Ok(a), Ok(b)) = (bid_new, bid_de) {
                proptest::prop_assert_eq!(a, b);
            }
        }
    }
}
