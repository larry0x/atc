use {
    crate::error::{PathValidationError, ProtocolError},
    core::{fmt, str::FromStr},
    serde::{Deserialize, Deserializer, Serialize},
};

/// Validated canonical `$HOME`-relative workspace path suffix following `~/`.
///
/// An empty `HomeSubPath` (`""`) represents the daemon user's `$HOME` directory (`~/`).
/// A non-empty `HomeSubPath` consists of one or more `/`‑separated segments where:
/// - No character is a zero-valued byte (`\0`).
/// - The path neither begins nor ends with `'/'`.
/// - No segment is empty (`""`), `"."`, or `".."`.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct HomeSubPath(String);

impl HomeSubPath {
    /// Returns the empty subpath representing `$HOME` (`~/`).
    pub const fn root() -> Self {
        Self(String::new())
    }

    pub fn try_new(value: &str) -> Result<Self, ProtocolError> {
        validate_canonical_relative_path(value, true).map_err(ProtocolError::InvalidHomeSubPath)?;
        Ok(Self(value.to_owned()))
    }

    /// Normalizes a raw user-entered `~/` suffix for `MatchWorkspacePaths`.
    ///
    /// Rejects zero-valued bytes, leading `'/'`, and `'..'` parent-directory traversal
    /// identically to [`Self::try_new`], while collapsing duplicate `'/'` separators and
    /// stripping trailing `'/'` and `'.'` current-directory segments.
    pub fn normalize_user_prefix(sub_prefix: &str) -> Result<Self, ProtocolError> {
        if sub_prefix.contains('\0') {
            return Err(ProtocolError::InvalidHomeSubPath(
                PathValidationError::ContainsNul,
            ));
        }
        if sub_prefix.starts_with('/') {
            return Err(ProtocolError::InvalidHomeSubPath(
                PathValidationError::LeadingSlash,
            ));
        }

        let mut normalized = String::new();
        for segment in sub_prefix.split('/') {
            if segment.is_empty() || segment == "." {
                continue;
            }
            if segment == ".." {
                return Err(ProtocolError::InvalidHomeSubPath(
                    PathValidationError::ParentTraversal,
                ));
            }
            if !normalized.is_empty() {
                normalized.push('/');
            }
            normalized.push_str(segment);
        }
        Ok(Self(normalized))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Returns an iterator over path segments (`0` segments when empty, `split('/')` otherwise).
    pub fn segments(&self) -> impl Iterator<Item = &str> {
        let non_empty = !self.0.is_empty();
        self.0.split('/').filter(move |_| non_empty)
    }

    /// Formats the subpath with its leading `~/` prefix (`"~/"` when empty, `"~/<sub_path>"` otherwise).
    pub fn to_tilde_string(&self) -> String {
        if self.0.is_empty() {
            "~/".to_owned()
        } else {
            format!("~/{}", self.0)
        }
    }

    /// Appends a validated workspace-relative path onto this `$HOME`-relative workspace subpath.
    pub fn join_rel(&self, rel: &RelFilePath) -> Self {
        if self.0.is_empty() {
            Self(rel.0.clone())
        } else {
            Self(format!("{}/{}", self.0, rel.0))
        }
    }
}

impl AsRef<str> for HomeSubPath {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl fmt::Display for HomeSubPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for HomeSubPath {
    type Err = ProtocolError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::try_new(s)
    }
}

impl TryFrom<&str> for HomeSubPath {
    type Error = ProtocolError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}

impl TryFrom<String> for HomeSubPath {
    type Error = ProtocolError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        validate_canonical_relative_path(&value, true)
            .map_err(ProtocolError::InvalidHomeSubPath)?;
        Ok(Self(value))
    }
}

impl<'de> Deserialize<'de> for HomeSubPath {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Self::try_from(raw).map_err(serde::de::Error::custom)
    }
}

/// Validated canonical workspace-relative file or directory entry path.
///
/// Invariants:
/// - Non-empty.
/// - No character is a zero-valued byte (`\0`).
/// - Neither begins nor ends with `'/'`.
/// - No `/`‑separated segment is empty (`""`), `"."`, or `".."`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct RelFilePath(String);

impl RelFilePath {
    pub fn try_new(value: &str) -> Result<Self, ProtocolError> {
        validate_canonical_relative_path(value, false)
            .map_err(ProtocolError::InvalidRelFilePath)?;
        Ok(Self(value.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Returns the final path component (guaranteed non-empty by construction).
    pub fn file_name(&self) -> &str {
        match self.0.rsplit_once('/') {
            Some((_, tail)) => tail,
            None => &self.0,
        }
    }

    /// Returns the parent workspace-relative directory path, or `None` for top-level entries.
    pub fn parent(&self) -> Option<Self> {
        self.0
            .rsplit_once('/')
            .map(|(head, _)| Self(head.to_owned()))
    }

    pub fn segments(&self) -> core::str::Split<'_, char> {
        self.0.split('/')
    }

    /// Joins a validated child relative path underneath this relative path.
    pub fn join(&self, child: &Self) -> Self {
        Self(format!("{}/{}", self.0, child.0))
    }
}

impl AsRef<str> for RelFilePath {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl fmt::Display for RelFilePath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for RelFilePath {
    type Err = ProtocolError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::try_new(s)
    }
}

impl TryFrom<&str> for RelFilePath {
    type Error = ProtocolError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}

impl TryFrom<String> for RelFilePath {
    type Error = ProtocolError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        validate_canonical_relative_path(&value, false)
            .map_err(ProtocolError::InvalidRelFilePath)?;
        Ok(Self(value))
    }
}

impl<'de> Deserialize<'de> for RelFilePath {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Self::try_from(raw).map_err(serde::de::Error::custom)
    }
}

fn validate_canonical_relative_path(
    value: &str,
    allow_empty: bool,
) -> Result<(), PathValidationError> {
    if value.contains('\0') {
        return Err(PathValidationError::ContainsNul);
    }
    if value.is_empty() {
        return if allow_empty {
            Ok(())
        } else {
            Err(PathValidationError::Empty)
        };
    }
    if value.starts_with('/') {
        return Err(PathValidationError::LeadingSlash);
    }
    // Check `..` and `.` segments before trailing-slash / empty-segment checks so inputs
    // like `"../"` or `"a/../"` report `ParentTraversal` deterministically.
    for segment in value.split('/') {
        if segment == ".." {
            return Err(PathValidationError::ParentTraversal);
        }
        if segment == "." {
            return Err(PathValidationError::CurrentDirSegment);
        }
    }
    if value.ends_with('/') {
        return Err(PathValidationError::TrailingSlash);
    }
    if value.split('/').any(str::is_empty) {
        return Err(PathValidationError::EmptySegment);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn home_sub_path_accepts_root_and_clean_subpaths() {
        let root = HomeSubPath::try_new("");
        assert_eq!(root, Ok(HomeSubPath::root()));
        assert_eq!(HomeSubPath::root().to_tilde_string(), "~/");
        assert!(HomeSubPath::root().is_empty());

        for valid in [
            "projects",
            "workspace/atc",
            ".config/nixos",
            "releases/v1..v2",
            "dir/.hidden/..double_dot_prefix",
        ] {
            let parsed = HomeSubPath::try_new(valid);
            assert!(parsed.is_ok(), "expected valid HomeSubPath: {valid}");
            if let Ok(sub) = parsed {
                assert_eq!(sub.as_str(), valid);
                assert_eq!(sub.to_tilde_string(), format!("~/{valid}"));
            }
        }
    }

    #[test]
    fn home_sub_path_rejects_traversal_absolute_and_non_canonical_forms() {
        let cases = [
            ("a\0b", PathValidationError::ContainsNul),
            ("/", PathValidationError::LeadingSlash),
            ("/etc/passwd", PathValidationError::LeadingSlash),
            ("..", PathValidationError::ParentTraversal),
            ("../outside", PathValidationError::ParentTraversal),
            ("projects/..", PathValidationError::ParentTraversal),
            ("projects/../outside", PathValidationError::ParentTraversal),
            (".", PathValidationError::CurrentDirSegment),
            ("./projects", PathValidationError::CurrentDirSegment),
            ("projects/.", PathValidationError::CurrentDirSegment),
            ("projects/", PathValidationError::TrailingSlash),
            ("projects//atc", PathValidationError::EmptySegment),
        ];

        for (input, expected_err) in cases {
            assert_eq!(
                HomeSubPath::try_new(input),
                Err(ProtocolError::InvalidHomeSubPath(expected_err)),
                "unexpected result for HomeSubPath({input:?})"
            );
            let json = serde_json::to_string(input).ok().unwrap_or_default();
            assert!(
                serde_json::from_str::<HomeSubPath>(&json).is_err(),
                "expected HomeSubPath JSON deserialization to reject {input:?}"
            );
        }
    }

    #[test]
    fn home_sub_path_normalize_user_prefix_handles_typing_suffixes_and_rejects_escapes() {
        assert_eq!(
            HomeSubPath::normalize_user_prefix(""),
            Ok(HomeSubPath::root())
        );
        assert_eq!(
            HomeSubPath::normalize_user_prefix("./"),
            Ok(HomeSubPath::root())
        );
        assert_eq!(
            HomeSubPath::normalize_user_prefix("workspace/"),
            HomeSubPath::try_new("workspace")
        );
        assert_eq!(
            HomeSubPath::normalize_user_prefix("workspace//local/./atc/"),
            HomeSubPath::try_new("workspace/local/atc")
        );

        assert_eq!(
            HomeSubPath::normalize_user_prefix("/workspace"),
            Err(ProtocolError::InvalidHomeSubPath(
                PathValidationError::LeadingSlash
            ))
        );
        assert_eq!(
            HomeSubPath::normalize_user_prefix("workspace/../.."),
            Err(ProtocolError::InvalidHomeSubPath(
                PathValidationError::ParentTraversal
            ))
        );
        assert_eq!(
            HomeSubPath::normalize_user_prefix("workspace\0atc"),
            Err(ProtocolError::InvalidHomeSubPath(
                PathValidationError::ContainsNul
            ))
        );
    }

    #[test]
    fn rel_file_path_forbids_empty_and_exposes_file_name_and_parent() {
        assert_eq!(
            RelFilePath::try_new(""),
            Err(ProtocolError::InvalidRelFilePath(
                PathValidationError::Empty
            ))
        );
        assert!(serde_json::from_str::<RelFilePath>("\"\"").is_err());

        let top = RelFilePath::try_new("Cargo.toml");
        assert!(top.is_ok());
        if let Ok(top) = top {
            assert_eq!(top.file_name(), "Cargo.toml");
            assert_eq!(top.parent(), None);
        }

        let nested = RelFilePath::try_new("crates/protocol/src/lib.rs");
        assert!(nested.is_ok());
        if let Ok(nested) = nested {
            assert_eq!(nested.file_name(), "lib.rs");
            assert_eq!(
                nested.parent().as_ref().map(RelFilePath::as_str),
                Some("crates/protocol/src")
            );
            let collected: Vec<&str> = nested.segments().collect();
            assert_eq!(collected, vec!["crates", "protocol", "src", "lib.rs"]);
        }
    }

    #[test]
    fn rel_file_path_rejects_traversal_leading_slash_and_nul_on_new_and_deserialize() {
        let cases = [
            ("", PathValidationError::Empty),
            ("\0", PathValidationError::ContainsNul),
            ("/Cargo.toml", PathValidationError::LeadingSlash),
            ("..", PathValidationError::ParentTraversal),
            ("../Cargo.toml", PathValidationError::ParentTraversal),
            (
                "crates/../../etc/passwd",
                PathValidationError::ParentTraversal,
            ),
            (".", PathValidationError::CurrentDirSegment),
            ("./Cargo.toml", PathValidationError::CurrentDirSegment),
            ("crates/", PathValidationError::TrailingSlash),
            ("crates//lib.rs", PathValidationError::EmptySegment),
        ];

        for (input, expected_err) in cases {
            assert_eq!(
                RelFilePath::try_new(input),
                Err(ProtocolError::InvalidRelFilePath(expected_err)),
                "unexpected result for RelFilePath({input:?})"
            );
            let json = serde_json::to_string(input).ok().unwrap_or_default();
            assert!(
                serde_json::from_str::<RelFilePath>(&json).is_err(),
                "expected RelFilePath JSON deserialization to reject {input:?}"
            );
        }
    }

    #[test]
    fn joining_validated_paths_preserves_canonical_form() -> Result<(), ProtocolError> {
        let ws = HomeSubPath::try_new("workspace/atc")?;
        let dir = RelFilePath::try_new("crates/protocol")?;
        let leaf = RelFilePath::try_new("src/lib.rs")?;

        let rel = dir.join(&leaf);
        assert_eq!(rel.as_str(), "crates/protocol/src/lib.rs");
        assert_eq!(
            ws.join_rel(&rel).as_str(),
            "workspace/atc/crates/protocol/src/lib.rs"
        );
        assert_eq!(
            HomeSubPath::root().join_rel(&rel).as_str(),
            "crates/protocol/src/lib.rs"
        );
        Ok(())
    }

    proptest::proptest! {
        #[test]
        fn home_sub_path_and_rel_file_path_match_json_deserialization(
            raw in "[a-zA-Z0-9._/\\-\0]{0,40}"
        ) {
            let json = serde_json::to_string(&raw)
                .map_err(|e| proptest::test_runner::TestCaseError::fail(e.to_string()))?;

            let home_new = HomeSubPath::try_new(&raw);
            let home_de: Result<HomeSubPath, _> = serde_json::from_str(&json);
            proptest::prop_assert_eq!(home_new.is_ok(), home_de.is_ok());
            if let (Ok(a), Ok(b)) = (home_new, home_de) {
                proptest::prop_assert_eq!(a, b);
            }

            let rel_new = RelFilePath::try_new(&raw);
            let rel_de: Result<RelFilePath, _> = serde_json::from_str(&json);
            proptest::prop_assert_eq!(rel_new.is_ok(), rel_de.is_ok());
            if let (Ok(a), Ok(b)) = (rel_new, rel_de) {
                proptest::prop_assert_eq!(a, b);
            }
        }

        #[test]
        fn normalize_user_prefix_always_produces_canonical_home_sub_path_or_rejects_forbidden_inputs(
            raw in "[a-zA-Z0-9._/\\-\0]{0,40}"
        ) {
            let has_nul = raw.contains('\0');
            let leading_slash = raw.starts_with('/');
            let has_parent = raw.split('/').any(|seg| seg == "..");
            let should_succeed = !has_nul && !leading_slash && !has_parent;

            let normalized = HomeSubPath::normalize_user_prefix(&raw);
            proptest::prop_assert_eq!(normalized.is_ok(), should_succeed);
            if let Ok(path) = normalized {
                proptest::prop_assert_eq!(HomeSubPath::try_new(path.as_str()), Ok(path));
            }
        }
    }
}
