use {
    crate::components::tokens::IconSize,
    gpui::{AssetSource, Result, SharedString},
    std::borrow::Cow,
};

/// Closed set of standardized monochrome SVG icons exported from
/// `01 · Icons — Standardized Icon Library` in `design/atc.fig`.
///
/// Note: `Icon/CloseHover` in `design/atc.fig` shares identical vector geometry
/// with `Icon/Close` and differs solely by its `Danger` tint color, which GPUI
/// applies at render time via `.text_color(theme.color(ColorToken::Danger))`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum IconName {
    StatusIdle,
    StatusWorking,
    StatusDone,
    StatusNeedsInput,
    User,
    Server,
    GitBranch,
    Terminal,
    Agent,
    File,
    Diff,
    Folder,
    FolderOpen,
    ChevronRight,
    ChevronDown,
    Plus,
    Close,
    ColumnsSplit,
    Check,
    Edit,
    Stop,
    Send,
    Sort,
}

impl IconName {
    /// Exhaustive list of every embedded icon asset.
    pub const ALL: [Self; 23] = [
        Self::StatusIdle,
        Self::StatusWorking,
        Self::StatusDone,
        Self::StatusNeedsInput,
        Self::User,
        Self::Server,
        Self::GitBranch,
        Self::Terminal,
        Self::Agent,
        Self::File,
        Self::Diff,
        Self::Folder,
        Self::FolderOpen,
        Self::ChevronRight,
        Self::ChevronDown,
        Self::Plus,
        Self::Close,
        Self::ColumnsSplit,
        Self::Check,
        Self::Edit,
        Self::Stop,
        Self::Send,
        Self::Sort,
    ];

    /// Returns the asset path registered with [`AtcAssetSource`] for `gpui::svg().path(...)`.
    pub const fn asset_path(self) -> &'static str {
        match self {
            Self::StatusIdle => "icons/status-idle.svg",
            Self::StatusWorking => "icons/status-working.svg",
            Self::StatusDone => "icons/status-done.svg",
            Self::StatusNeedsInput => "icons/status-needs-input.svg",
            Self::User => "icons/user.svg",
            Self::Server => "icons/server.svg",
            Self::GitBranch => "icons/git-branch.svg",
            Self::Terminal => "icons/terminal.svg",
            Self::Agent => "icons/agent.svg",
            Self::File => "icons/file.svg",
            Self::Diff => "icons/diff.svg",
            Self::Folder => "icons/folder.svg",
            Self::FolderOpen => "icons/folder-open.svg",
            Self::ChevronRight => "icons/chevron-right.svg",
            Self::ChevronDown => "icons/chevron-down.svg",
            Self::Plus => "icons/plus.svg",
            Self::Close => "icons/close.svg",
            Self::ColumnsSplit => "icons/columns-split.svg",
            Self::Check => "icons/check.svg",
            Self::Edit => "icons/edit.svg",
            Self::Stop => "icons/stop.svg",
            Self::Send => "icons/send.svg",
            Self::Sort => "icons/sort.svg",
        }
    }

    /// Resolves an embedded icon from its [`AtcAssetSource`] asset path.
    pub fn from_asset_path(path: &str) -> Option<Self> {
        match path {
            "icons/status-idle.svg" => Some(Self::StatusIdle),
            "icons/status-working.svg" => Some(Self::StatusWorking),
            "icons/status-done.svg" => Some(Self::StatusDone),
            "icons/status-needs-input.svg" => Some(Self::StatusNeedsInput),
            "icons/user.svg" => Some(Self::User),
            "icons/server.svg" => Some(Self::Server),
            "icons/git-branch.svg" => Some(Self::GitBranch),
            "icons/terminal.svg" => Some(Self::Terminal),
            "icons/agent.svg" => Some(Self::Agent),
            "icons/file.svg" => Some(Self::File),
            "icons/diff.svg" => Some(Self::Diff),
            "icons/folder.svg" => Some(Self::Folder),
            "icons/folder-open.svg" => Some(Self::FolderOpen),
            "icons/chevron-right.svg" => Some(Self::ChevronRight),
            "icons/chevron-down.svg" => Some(Self::ChevronDown),
            "icons/plus.svg" => Some(Self::Plus),
            "icons/close.svg" => Some(Self::Close),
            "icons/columns-split.svg" => Some(Self::ColumnsSplit),
            "icons/check.svg" => Some(Self::Check),
            "icons/edit.svg" => Some(Self::Edit),
            "icons/stop.svg" => Some(Self::Stop),
            "icons/send.svg" => Some(Self::Send),
            "icons/sort.svg" => Some(Self::Sort),
            _ => None,
        }
    }

    /// Returns the compile-time embedded UTF-8 SVG markup bytes for this icon.
    pub const fn svg_bytes(self) -> &'static [u8] {
        match self {
            Self::StatusIdle => include_bytes!("../../../../assets/icons/status-idle.svg"),
            Self::StatusWorking => include_bytes!("../../../../assets/icons/status-working.svg"),
            Self::StatusDone => include_bytes!("../../../../assets/icons/status-done.svg"),
            Self::StatusNeedsInput => {
                include_bytes!("../../../../assets/icons/status-needs-input.svg")
            },
            Self::User => include_bytes!("../../../../assets/icons/user.svg"),
            Self::Server => include_bytes!("../../../../assets/icons/server.svg"),
            Self::GitBranch => include_bytes!("../../../../assets/icons/git-branch.svg"),
            Self::Terminal => include_bytes!("../../../../assets/icons/terminal.svg"),
            Self::Agent => include_bytes!("../../../../assets/icons/agent.svg"),
            Self::File => include_bytes!("../../../../assets/icons/file.svg"),
            Self::Diff => include_bytes!("../../../../assets/icons/diff.svg"),
            Self::Folder => include_bytes!("../../../../assets/icons/folder.svg"),
            Self::FolderOpen => include_bytes!("../../../../assets/icons/folder-open.svg"),
            Self::ChevronRight => include_bytes!("../../../../assets/icons/chevron-right.svg"),
            Self::ChevronDown => include_bytes!("../../../../assets/icons/chevron-down.svg"),
            Self::Plus => include_bytes!("../../../../assets/icons/plus.svg"),
            Self::Close => include_bytes!("../../../../assets/icons/close.svg"),
            Self::ColumnsSplit => include_bytes!("../../../../assets/icons/columns-split.svg"),
            Self::Check => include_bytes!("../../../../assets/icons/check.svg"),
            Self::Edit => include_bytes!("../../../../assets/icons/edit.svg"),
            Self::Stop => include_bytes!("../../../../assets/icons/stop.svg"),
            Self::Send => include_bytes!("../../../../assets/icons/send.svg"),
            Self::Sort => include_bytes!("../../../../assets/icons/sort.svg"),
        }
    }

    /// Returns the natural square icon size specified in `design/atc.fig`.
    pub const fn natural_size(self) -> IconSize {
        match self {
            Self::Stop => IconSize::Xs,
            Self::ChevronRight
            | Self::ChevronDown
            | Self::Close
            | Self::Check
            | Self::Edit
            | Self::Send => IconSize::Sm,
            Self::User
            | Self::Server
            | Self::GitBranch
            | Self::Terminal
            | Self::Agent
            | Self::File
            | Self::Diff
            | Self::Folder
            | Self::FolderOpen
            | Self::Sort => IconSize::Md,
            Self::Plus | Self::ColumnsSplit => IconSize::Lg,
            Self::StatusIdle | Self::StatusWorking | Self::StatusDone | Self::StatusNeedsInput => {
                IconSize::Xl
            },
        }
    }
}

/// Zero-I/O embedded GPUI [`AssetSource`] serving ATC's compiled SVG icon library.
#[derive(Clone, Copy, Debug, Default)]
pub struct AtcAssetSource;

impl AssetSource for AtcAssetSource {
    fn load(&self, path: &str) -> Result<Option<Cow<'static, [u8]>>> {
        Ok(IconName::from_asset_path(path).map(|icon| Cow::Borrowed(icon.svg_bytes())))
    }

    fn list(&self, path: &str) -> Result<Vec<SharedString>> {
        let normalized = path.trim_matches('/');
        let entries = IconName::ALL
            .iter()
            .map(|icon| icon.asset_path())
            .filter(|asset| {
                normalized.is_empty()
                    || asset
                        .strip_prefix(normalized)
                        .is_some_and(|rest| rest.starts_with('/'))
            })
            .map(SharedString::new_static)
            .collect();
        Ok(entries)
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        gpui::SvgRenderer,
        std::{collections::HashSet, sync::Arc},
    };

    #[test]
    fn every_icon_has_unique_kebab_path_and_valid_monochrome_svg()
    -> Result<(), Box<dyn core::error::Error>> {
        let source = AtcAssetSource;
        let mut seen_paths = HashSet::with_capacity(IconName::ALL.len());

        for icon in IconName::ALL {
            let path = icon.asset_path();
            assert!(seen_paths.insert(path), "duplicate icon asset path: {path}");
            assert!(
                path.starts_with("icons/") && path.ends_with(".svg"),
                "unexpected icon path format: {path}"
            );
            let stem = path.trim_start_matches("icons/").trim_end_matches(".svg");
            assert!(
                !stem.is_empty()
                    && stem.bytes().all(|b| b.is_ascii_lowercase() || b == b'-')
                    && !stem.starts_with('-')
                    && !stem.ends_with('-')
                    && !stem.contains("--"),
                "icon filename must be kebab-case: {path}"
            );

            assert_eq!(IconName::from_asset_path(path), Some(icon));

            let loaded = source
                .load(path)?
                .ok_or_else(|| format!("missing embedded icon {path}"))?;
            assert_eq!(loaded.as_ref(), icon.svg_bytes());

            let markup = core::str::from_utf8(loaded.as_ref())?;
            let size = icon.natural_size().pixels_u16();
            let expected_viewbox = format!(r#"viewBox="0 0 {size} {size}""#);
            assert!(markup.starts_with("<svg "), "{path} must start with <svg");
            assert!(
                markup.contains(&expected_viewbox),
                "{path} must declare {expected_viewbox}, got: {markup}"
            );
            assert!(
                markup.contains("currentColor"),
                "{path} must use currentColor rather than hardcoded theme hex values"
            );
            assert!(
                !markup.contains('#'),
                "{path} must not contain hardcoded hex colors: {markup}"
            );
        }

        assert_eq!(seen_paths.len(), IconName::ALL.len());
        Ok(())
    }

    #[test]
    fn asset_source_lists_embedded_icons_and_returns_none_for_unknown_paths()
    -> Result<(), Box<dyn core::error::Error>> {
        let source = AtcAssetSource;

        let all_root = source.list("")?;
        let all_slash = source.list("/")?;
        let all_icons = source.list("icons")?;
        let all_icons_slash = source.list("icons/")?;

        assert_eq!(all_root.len(), IconName::ALL.len());
        assert_eq!(all_slash, all_root);
        assert_eq!(all_icons, all_root);
        assert_eq!(all_icons_slash, all_root);

        assert!(source.list("icon")?.is_empty());
        assert!(source.list("fonts")?.is_empty());
        assert!(source.load("icons/does-not-exist.svg")?.is_none());
        assert!(source.load("")?.is_none());
        Ok(())
    }

    #[test]
    fn gpui_svg_renderer_rasterizes_every_embedded_icon_with_nonzero_alpha()
    -> Result<(), Box<dyn core::error::Error>> {
        let renderer = SvgRenderer::new(Arc::new(AtcAssetSource));

        for icon in IconName::ALL {
            let rendered = renderer.render_single_frame(icon.svg_bytes(), 1.0)?;
            let bytes = rendered
                .as_bytes(0)
                .ok_or_else(|| format!("rendered frame 0 missing for {:?}", icon))?;
            assert!(!bytes.is_empty());

            let (pixels, remainder) = bytes.as_chunks::<4>();
            assert!(remainder.is_empty());
            let opaque_or_antialiased = pixels.iter().filter(|bgra| bgra[3] > 0).count();
            let transparent = pixels.iter().filter(|bgra| bgra[3] == 0).count();

            assert!(
                opaque_or_antialiased > 0,
                "GPUI SvgRenderer produced an empty alpha mask for {:?}",
                icon
            );
            if icon != IconName::Stop {
                assert!(
                    transparent > 0,
                    "stroked icon {:?} unexpectedly filled 100% of its viewport (check for background rect)",
                    icon
                );
            }
        }
        Ok(())
    }

    #[test]
    fn embedded_icon_enum_matches_every_svg_file_under_assets_icons()
    -> Result<(), Box<dyn core::error::Error>> {
        let icons_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join("..")
            .join("assets")
            .join("icons");
        let mut disk_paths = Vec::new();
        for entry in std::fs::read_dir(&icons_dir)? {
            let entry = entry?;
            let file_name = entry
                .file_name()
                .into_string()
                .map_err(|_| "non-UTF-8 icon filename")?;
            disk_paths.push(format!("icons/{file_name}"));
        }
        disk_paths.sort();

        let mut enum_paths: Vec<String> = IconName::ALL
            .iter()
            .map(|icon| icon.asset_path().to_owned())
            .collect();
        enum_paths.sort();

        assert_eq!(disk_paths, enum_paths);
        Ok(())
    }
}
