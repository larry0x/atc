//! Pure, sans-GPUI state machines for the `New Workspace` and `New Tab` modal dialogs.

use {
    crate::{
        app::state::WorkspaceKey,
        components::{input::TextInputState, menu::PathSuggestionKind},
    },
    atc_protocol::{
        ExactPathStatus, HarnessKind, HomeSubPath, MachineName, ProtocolError, WorkspacePathMatches,
    },
};

/// Active joined floating dropdown inside [`NewWorkspaceModalState`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum NewWorkspaceDropdown {
    #[default]
    None,
    Host,
    Path,
}

/// One rendered row in the `New Workspace` path completion dropdown.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PathSuggestionItem {
    pub sub_path: HomeSubPath,
    pub display: String,
    pub kind: PathSuggestionKind,
    pub selectable: bool,
}

/// Pure state machine for the `New Workspace` modal (`~/` wildcard completion and host picker).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewWorkspaceModalState {
    selected_host: Option<MachineName>,
    path_input: TextInputState,
    open_dropdown: NewWorkspaceDropdown,
    match_request_seq: u64,
    latest_matches: Option<WorkspacePathMatches>,
    match_error: Option<String>,
    highlighted_index: Option<usize>,
    submitting: bool,
}

impl NewWorkspaceModalState {
    /// Initializes a `New Workspace` modal choosing `preferred_host` if it is currently online,
    /// otherwise the first online host, or `None` when zero hosts are online.
    pub fn new(preferred_host: Option<&MachineName>, online_hosts: &[&MachineName]) -> Self {
        let selected_host = preferred_host
            .filter(|preferred| online_hosts.contains(preferred))
            .or_else(|| online_hosts.first().copied())
            .cloned();
        Self {
            selected_host,
            path_input: TextInputState::default(),
            open_dropdown: NewWorkspaceDropdown::None,
            match_request_seq: 0,
            latest_matches: None,
            match_error: None,
            highlighted_index: None,
            submitting: false,
        }
    }

    /// Returns the currently selected target host, if any online host is selected.
    pub fn selected_host(&self) -> Option<&MachineName> {
        self.selected_host.as_ref()
    }

    /// Selects `host`, closes the host dropdown, clears stale completion state, resets keyboard
    /// highlight, and bumps `match_request_seq` so in-flight responses for the old host are ignored.
    pub fn select_host(&mut self, host: MachineName) {
        self.selected_host = Some(host);
        self.open_dropdown = NewWorkspaceDropdown::None;
        self.invalidate_path_matches();
    }

    /// Reconciles `selected_host` against the current `online_hosts` list, preserving the selected
    /// host when still online or falling back to the first online host (or `None`).
    pub fn reconcile_online_hosts(&mut self, online_hosts: &[&MachineName]) {
        let still_online = self
            .selected_host
            .as_ref()
            .is_some_and(|current| online_hosts.contains(&current));
        if still_online {
            return;
        }
        let next = online_hosts.first().copied().cloned();
        if next != self.selected_host {
            self.selected_host = next;
            self.invalidate_path_matches();
        }
    }

    /// Returns the single-line `~/` suffix text input state.
    pub const fn path_input(&self) -> &TextInputState {
        &self.path_input
    }

    /// Applies an edit closure to `path_input`; if the input text changed, immediately clears
    /// stale `latest_matches`, `match_error`, and `highlighted_index` and bumps
    /// `match_request_seq` so pre-edit in-flight responses are discarded.
    ///
    /// Cursor-only edits leave completion state intact.
    pub fn edit_path<R>(&mut self, edit: impl FnOnce(&mut TextInputState) -> R) -> R {
        let before = self.path_input.text().to_owned();
        let result = edit(&mut self.path_input);
        if self.path_input.text() != before {
            self.invalidate_path_matches();
        }
        result
    }

    /// Applies one keystroke to the `~/` path input, invalidating completion state whenever text
    /// changes while preserving completion state across cursor-only movements.
    pub fn apply_path_keystroke(
        &mut self,
        key: &str,
        key_char: Option<&str>,
        has_platform_or_ctrl: bool,
    ) -> bool {
        self.edit_path(|input| input.apply_keystroke(key, key_char, has_platform_or_ctrl))
    }

    /// Replaces the `~/` path input text (sanitizing embedded line breaks via [`TextInputState`]),
    /// invalidating completion state if the resulting text changed.
    pub fn set_path_text(&mut self, text: &str) {
        self.edit_path(|input| {
            input.clear();
            input.insert_str(text);
        });
    }

    /// Returns whichever joined dropdown is currently open (`None`, `Host`, or `Path`).
    pub const fn open_dropdown(&self) -> NewWorkspaceDropdown {
        self.open_dropdown
    }

    /// Toggles the joined host selector dropdown.
    pub fn toggle_host_dropdown(&mut self) {
        self.open_dropdown = match self.open_dropdown {
            NewWorkspaceDropdown::Host => NewWorkspaceDropdown::None,
            NewWorkspaceDropdown::None | NewWorkspaceDropdown::Path => NewWorkspaceDropdown::Host,
        };
    }

    /// Opens the joined path completion dropdown.
    pub fn open_path_dropdown(&mut self) {
        self.open_dropdown = NewWorkspaceDropdown::Path;
    }

    /// Closes any open dropdown inside the modal.
    pub fn close_dropdown(&mut self) {
        self.open_dropdown = NewWorkspaceDropdown::None;
    }

    /// Dismisses an open dropdown first per Section `5.4.4` of `docs/spec.md`, returning `true`
    /// if a dropdown was dismissed or `false` if no dropdown was open (so the caller should close
    /// the modal itself).
    pub fn dismiss_topmost(&mut self) -> bool {
        if self.open_dropdown != NewWorkspaceDropdown::None {
            self.open_dropdown = NewWorkspaceDropdown::None;
            true
        } else {
            false
        }
    }

    /// Returns the latest allocated `MatchWorkspacePaths` request sequence number.
    pub const fn match_request_seq(&self) -> u64 {
        self.match_request_seq
    }

    /// Returns the most recent accepted [`WorkspacePathMatches`] response, if any.
    pub const fn latest_matches(&self) -> Option<&WorkspacePathMatches> {
        self.latest_matches.as_ref()
    }

    /// Returns the error message from the most recent failed `MatchWorkspacePaths` call, if any.
    pub fn match_error(&self) -> Option<&str> {
        self.match_error.as_deref()
    }

    /// Returns `true` while a `CreateWorkspace` RPC is currently in flight.
    pub const fn is_submitting(&self) -> bool {
        self.submitting
    }

    /// Allocates the next `match_request_seq` for `(selected_host, raw_prefix)`.
    ///
    /// Returns `None` when no host is selected.
    pub fn begin_match_request(&mut self) -> Option<(MachineName, u64, String)> {
        let host = self.selected_host.as_ref()?.clone();
        self.match_request_seq = self.match_request_seq.wrapping_add(1);
        self.match_error = None;
        Some((
            host,
            self.match_request_seq,
            self.path_input.text().to_owned(),
        ))
    }

    /// Applies a `MatchWorkspacePaths` response strictly when `seq == self.match_request_seq` and
    /// `Some(host) == self.selected_host.as_ref()`.
    ///
    /// Stale or wrong-host responses are discarded completely and return `false`.
    pub fn apply_match_response(
        &mut self,
        host: &MachineName,
        seq: u64,
        result: Result<WorkspacePathMatches, String>,
    ) -> bool {
        if seq != self.match_request_seq || self.selected_host.as_ref() != Some(host) {
            return false;
        }
        match result {
            Ok(matches) => {
                self.latest_matches = Some(matches);
                self.match_error = None;
            },
            Err(err) => {
                self.latest_matches = None;
                self.match_error = Some(err);
            },
        }
        self.highlighted_index = None;
        true
    }

    /// Builds the ordered suggestion rows from `latest_matches` for rendering and navigation.
    pub fn suggestion_rows(&self) -> Vec<PathSuggestionItem> {
        let Some(matches) = &self.latest_matches else {
            return Vec::new();
        };
        let mut rows = Vec::with_capacity(matches.matches.len() + 1);

        let exact_row = match matches.exact_status {
            ExactPathStatus::AlreadyOpened => Some((PathSuggestionKind::AlreadyOpened, false)),
            ExactPathStatus::NewFolder => Some((PathSuggestionKind::NewFolder, true)),
            ExactPathStatus::ExistingDirectory => Some((PathSuggestionKind::Normal, true)),
            ExactPathStatus::NotADirectory => None,
        };
        if let Some((kind, selectable)) = exact_row {
            rows.push(PathSuggestionItem {
                display: matches.normalized_sub_path.to_tilde_string(),
                sub_path: matches.normalized_sub_path.clone(),
                kind,
                selectable,
            });
        }

        for entry in &matches.matches {
            let (kind, selectable) = if entry.already_opened {
                (PathSuggestionKind::AlreadyOpened, false)
            } else {
                (PathSuggestionKind::Normal, true)
            };
            rows.push(PathSuggestionItem {
                display: entry.sub_path.to_tilde_string(),
                sub_path: entry.sub_path.clone(),
                kind,
                selectable,
            });
        }
        rows
    }

    /// Returns the currently keyboard-highlighted row index inside [`Self::suggestion_rows`].
    pub const fn highlighted_index(&self) -> Option<usize> {
        self.highlighted_index
    }

    /// Advances keyboard highlight to the next selectable suggestion row, wrapping around and
    /// skipping non-selectable (`AlreadyOpened`) rows.
    pub fn highlight_next(&mut self) -> Option<usize> {
        self.step_highlight(true)
    }

    /// Moves keyboard highlight to the previous selectable suggestion row, wrapping around and
    /// skipping non-selectable (`AlreadyOpened`) rows.
    pub fn highlight_prev(&mut self) -> Option<usize> {
        self.step_highlight(false)
    }

    fn step_highlight(&mut self, forward: bool) -> Option<usize> {
        let rows = self.suggestion_rows();
        let len = rows.len();
        if len == 0 {
            self.highlighted_index = None;
            return None;
        }
        let start = match (self.highlighted_index, forward) {
            (Some(idx), true) if idx < len => (idx + 1) % len,
            (Some(idx), false) if idx < len => (idx + len - 1) % len,
            (_, true) => 0,
            (_, false) => len - 1,
        };
        for offset in 0..len {
            let candidate = if forward {
                (start + offset) % len
            } else {
                (start + len - offset) % len
            };
            if rows[candidate].selectable {
                self.highlighted_index = Some(candidate);
                return Some(candidate);
            }
        }
        self.highlighted_index = None;
        None
    }

    /// Applies the selectable suggestion at `index` into `path_input`, clears stale completion
    /// state and highlight, bumps `match_request_seq`, and closes the dropdown.
    pub fn apply_suggestion_at(&mut self, index: usize) -> bool {
        let rows = self.suggestion_rows();
        let Some(item) = rows.get(index) else {
            return false;
        };
        if !item.selectable {
            return false;
        }
        self.path_input = TextInputState::new(item.sub_path.as_str());
        self.open_dropdown = NewWorkspaceDropdown::None;
        self.invalidate_path_matches();
        true
    }

    /// Applies the currently keyboard-highlighted suggestion into `path_input` and bumps
    /// `match_request_seq`.
    pub fn apply_highlighted_suggestion(&mut self) -> bool {
        let Some(idx) = self.highlighted_index else {
            return false;
        };
        if !self.apply_suggestion_at(idx) {
            self.highlighted_index = None;
            return false;
        }
        true
    }

    /// Normalizes the current raw `~/` suffix input into a canonical [`HomeSubPath`].
    pub fn target_sub_path(&self) -> Result<HomeSubPath, ProtocolError> {
        HomeSubPath::normalize_user_prefix(self.path_input.text())
    }

    /// Returns `true` when the input fails [`HomeSubPath::normalize_user_prefix`], the latest
    /// completion request returned an error, or the latest completion classified the current
    /// normalized path as [`ExactPathStatus::NotADirectory`].
    pub fn has_path_error(&self) -> bool {
        let Ok(norm) = self.target_sub_path() else {
            return true;
        };
        if self.match_error.is_some() {
            return true;
        }
        self.latest_matches.as_ref().is_some_and(|matches| {
            matches.normalized_sub_path == norm
                && matches.exact_status == ExactPathStatus::NotADirectory
        })
    }

    /// Returns `true` strictly when the modal is eligible to submit `CreateWorkspace`.
    pub fn can_submit(&self, online_hosts: &[&MachineName]) -> bool {
        if self.submitting || self.match_error.is_some() {
            return false;
        }
        let host_online = self
            .selected_host
            .as_ref()
            .is_some_and(|host| online_hosts.contains(&host));
        if !host_online {
            return false;
        }
        let Ok(norm) = self.target_sub_path() else {
            return false;
        };
        !self.latest_matches.as_ref().is_some_and(|matches| {
            matches.normalized_sub_path == norm
                && matches!(
                    matches.exact_status,
                    ExactPathStatus::AlreadyOpened | ExactPathStatus::NotADirectory
                )
        })
    }

    /// Locks the modal for submission and returns `(host, sub_path)` if [`Self::can_submit`] holds.
    pub fn begin_submit(
        &mut self,
        online_hosts: &[&MachineName],
    ) -> Option<(MachineName, HomeSubPath)> {
        if !self.can_submit(online_hosts) {
            return None;
        }
        let host = self.selected_host.clone()?;
        let sub_path = self.target_sub_path().ok()?;
        self.submitting = true;
        self.open_dropdown = NewWorkspaceDropdown::None;
        Some((host, sub_path))
    }

    /// Unlocks the modal after a failed `CreateWorkspace` RPC so the user can retry or adjust input.
    pub fn finish_submit_error(&mut self) {
        self.submitting = false;
    }

    fn invalidate_path_matches(&mut self) {
        self.latest_matches = None;
        self.match_error = None;
        self.highlighted_index = None;
        self.match_request_seq = self.match_request_seq.wrapping_add(1);
    }
}

/// Selectable tab category inside [`NewTabModalState`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum NewTabOption {
    Terminal,
    Agent(HarnessKind),
}

/// Pure state machine for the `New Tab` modal (`Terminal` plus configured ACP harnesses).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewTabModalState {
    workspace: WorkspaceKey,
    options: Vec<NewTabOption>,
    selected: NewTabOption,
    submitting: bool,
}

impl NewTabModalState {
    /// Initializes a `New Tab` modal for `workspace` with `Terminal` followed by unique configured
    /// harnesses in canonical `[Agy, Opencode]` order, defaulting `selected` to `Terminal`.
    pub fn new(workspace: WorkspaceKey, configured_harnesses: &[HarnessKind]) -> Self {
        Self {
            workspace,
            options: build_tab_options(configured_harnesses),
            selected: NewTabOption::Terminal,
            submitting: false,
        }
    }

    /// Returns the target workspace key for which the tab is being created.
    pub const fn workspace(&self) -> &WorkspaceKey {
        &self.workspace
    }

    /// Returns the ordered list of selectable [`NewTabOption`] entries.
    pub fn options(&self) -> &[NewTabOption] {
        &self.options
    }

    /// Returns the currently selected [`NewTabOption`].
    pub const fn selected(&self) -> NewTabOption {
        self.selected
    }

    /// Selects `option` if it is present in [`Self::options`], returning `true` on success.
    pub fn select(&mut self, option: NewTabOption) -> bool {
        if !self.options.contains(&option) {
            return false;
        }
        self.selected = option;
        true
    }

    /// Reconciles selectable options against updated `configured_harnesses`, falling back to
    /// [`NewTabOption::Terminal`] if the previously selected harness is no longer configured.
    pub fn reconcile_harnesses(&mut self, configured_harnesses: &[HarnessKind]) {
        self.options = build_tab_options(configured_harnesses);
        if !self.options.contains(&self.selected) {
            self.selected = NewTabOption::Terminal;
        }
    }

    /// Returns `true` while a `CreateTerminalTab` or `CreateAgentTab` RPC is in flight.
    pub const fn is_submitting(&self) -> bool {
        self.submitting
    }

    /// Returns `true` strictly when the workspace's host is online and no submit is in flight.
    pub const fn can_submit(&self, host_online: bool) -> bool {
        host_online && !self.submitting
    }

    /// Locks the modal for submission and returns `(workspace, selected)` if eligible.
    pub fn begin_submit(&mut self, host_online: bool) -> Option<(WorkspaceKey, NewTabOption)> {
        if !self.can_submit(host_online) {
            return None;
        }
        self.submitting = true;
        Some((self.workspace.clone(), self.selected))
    }

    /// Unlocks the modal after a failed tab-creation RPC so the user can retry or switch options.
    pub fn finish_submit_error(&mut self) {
        self.submitting = false;
    }
}

fn build_tab_options(configured_harnesses: &[HarnessKind]) -> Vec<NewTabOption> {
    let mut options = Vec::with_capacity(3);
    options.push(NewTabOption::Terminal);
    for harness in [HarnessKind::Agy, HarnessKind::Opencode] {
        if configured_harnesses.contains(&harness) {
            options.push(NewTabOption::Agent(harness));
        }
    }
    options
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        atc_protocol::{MatchedDirEntry, WorkspaceId},
        proptest::prelude::*,
    };

    fn host(name: &str) -> Result<MachineName, ProtocolError> {
        MachineName::try_new(name)
    }

    fn sub(path: &str) -> Result<HomeSubPath, ProtocolError> {
        HomeSubPath::try_new(path)
    }

    #[test]
    fn new_workspace_modal_host_selection_and_offline_reconciliation() -> Result<(), ProtocolError>
    {
        let a = host("host-a")?;
        let b = host("host-b")?;
        let c = host("host-c")?;

        // Preferred host picked when online.
        let modal = NewWorkspaceModalState::new(Some(&b), &[&a, &b]);
        assert_eq!(modal.selected_host(), Some(&b));

        // Falls back to first online host when preferred host is offline.
        let mut modal = NewWorkspaceModalState::new(Some(&c), &[&a, &b]);
        assert_eq!(modal.selected_host(), Some(&a));

        // Zero online hosts -> None, cannot submit.
        let empty = NewWorkspaceModalState::new(Some(&a), &[]);
        assert_eq!(empty.selected_host(), None);
        assert!(!empty.can_submit(&[]));

        // Selecting a host closes dropdown, clears stale matches/errors, and bumps seq.
        modal.toggle_host_dropdown();
        assert_eq!(modal.open_dropdown(), NewWorkspaceDropdown::Host);
        let Some((_, seq1, _)) = modal.begin_match_request() else {
            panic!("expected match request");
        };
        assert!(modal.apply_match_response(&a, seq1, Err("timeout".to_owned())));
        assert_eq!(modal.match_error(), Some("timeout"));

        modal.select_host(b.clone());
        assert_eq!(modal.selected_host(), Some(&b));
        assert_eq!(modal.open_dropdown(), NewWorkspaceDropdown::None);
        assert_eq!(modal.match_error(), None);
        assert!(modal.match_request_seq() > seq1);

        // Reconciling when b goes offline falls back to a; when all go offline, becomes None.
        modal.reconcile_online_hosts(&[&a]);
        assert_eq!(modal.selected_host(), Some(&a));
        modal.reconcile_online_hosts(&[]);
        assert_eq!(modal.selected_host(), None);
        Ok(())
    }

    #[test]
    fn stale_and_wrong_host_match_responses_are_discarded() -> Result<(), ProtocolError> {
        let a = host("host-a")?;
        let b = host("host-b")?;
        let mut modal = NewWorkspaceModalState::new(Some(&a), &[&a, &b]);

        modal.set_path_text("work");
        let Some((h1, seq1, p1)) = modal.begin_match_request() else {
            panic!("expected req 1");
        };
        assert_eq!((&h1, p1.as_str()), (&a, "work"));

        // Editing the path immediately bumps seq so an in-flight reply for seq1 is rejected
        // even before begin_match_request is called again.
        assert!(modal.apply_path_keystroke("s", Some("space"), false));
        let stale = WorkspacePathMatches {
            normalized_sub_path: sub("work")?,
            exact_status: ExactPathStatus::NewFolder,
            matches: Vec::new(),
        };
        assert!(!modal.apply_match_response(&a, seq1, Ok(stale)));
        assert_eq!(modal.latest_matches(), None);

        let Some((h2, seq2, p2)) = modal.begin_match_request() else {
            panic!("expected req 2");
        };
        assert_eq!((&h2, p2.as_str()), (&a, "workspace"));
        assert!(seq2 > seq1);

        // Reply with current seq2 but wrong host must be discarded.
        let wrong_host = WorkspacePathMatches {
            normalized_sub_path: sub("workspace")?,
            exact_status: ExactPathStatus::ExistingDirectory,
            matches: Vec::new(),
        };
        assert!(!modal.apply_match_response(&b, seq2, Ok(wrong_host.clone())));
        assert_eq!(modal.latest_matches(), None);

        // Matching host and seq is accepted; cursor-only moves preserve matches and seq.
        assert!(modal.apply_match_response(&a, seq2, Ok(wrong_host)));
        assert!(modal.latest_matches().is_some());
        assert!(modal.apply_path_keystroke("left", None, false));
        assert_eq!(modal.match_request_seq(), seq2);
        assert!(modal.latest_matches().is_some());

        // A failed match sets match_error and blocks submit; editing text clears it immediately.
        let Some((_, seq3, _)) = modal.begin_match_request() else {
            panic!("expected req 3");
        };
        assert!(modal.apply_match_response(&a, seq3, Err("rpc timeout".to_owned())));
        assert!(modal.has_path_error());
        assert!(!modal.can_submit(&[&a]));
        assert!(modal.apply_path_keystroke("backspace", None, false));
        assert_eq!(modal.match_error(), None);
        assert!(!modal.has_path_error());
        assert!(modal.can_submit(&[&a]));
        Ok(())
    }

    #[test]
    fn exact_path_statuses_suggestions_highlight_navigation_and_submit_gating()
    -> Result<(), ProtocolError> {
        let a = host("host-a")?;
        let mut modal = NewWorkspaceModalState::new(Some(&a), &[&a]);
        modal.set_path_text("workspace/");
        modal.open_path_dropdown();

        let Some((_, seq, _)) = modal.begin_match_request() else {
            panic!("expected request");
        };
        assert!(modal.apply_match_response(
            &a,
            seq,
            Ok(WorkspacePathMatches {
                normalized_sub_path: sub("workspace")?,
                exact_status: ExactPathStatus::AlreadyOpened,
                matches: vec![
                    MatchedDirEntry {
                        sub_path: sub("workspace/alpha")?,
                        already_opened: true,
                    },
                    MatchedDirEntry {
                        sub_path: sub("workspace/beta")?,
                        already_opened: false,
                    },
                    MatchedDirEntry {
                        sub_path: sub("workspace/gamma")?,
                        already_opened: false,
                    },
                ],
            }),
        ));

        // Exact status AlreadyOpened blocks submission without flagging a path error.
        assert!(!modal.has_path_error());
        assert!(!modal.can_submit(&[&a]));

        let rows = modal.suggestion_rows();
        assert_eq!(rows.len(), 4);
        assert_eq!(rows[0].display, "~/workspace");
        assert_eq!(rows[0].kind, PathSuggestionKind::AlreadyOpened);
        assert!(!rows[0].selectable);
        assert!(!rows[1].selectable);
        assert!(rows[2].selectable);
        assert!(rows[3].selectable);

        // Keyboard highlight skips rows 0 and 1 (AlreadyOpened).
        assert_eq!(modal.highlight_next(), Some(2));
        assert_eq!(modal.highlight_next(), Some(3));
        assert_eq!(modal.highlight_next(), Some(2));
        assert_eq!(modal.highlight_prev(), Some(3));
        assert_eq!(modal.highlighted_index(), Some(3));

        // Applying highlighted row updates path_input, clears stale matches, bumps seq, and re-enables submit.
        let before_seq = modal.match_request_seq();
        assert!(modal.apply_highlighted_suggestion());
        assert_eq!(modal.path_input().text(), "workspace/gamma");
        assert!(modal.match_request_seq() > before_seq);
        assert_eq!(modal.latest_matches(), None);
        assert!(modal.suggestion_rows().is_empty());
        assert_eq!(modal.highlighted_index(), None);
        assert_eq!(modal.open_dropdown(), NewWorkspaceDropdown::None);
        assert!(modal.can_submit(&[&a]));

        // NotADirectory omits exact row, flags error, and blocks submit.
        let Some((_, seq_nd, _)) = modal.begin_match_request() else {
            panic!("expected request");
        };
        assert!(modal.apply_match_response(
            &a,
            seq_nd,
            Ok(WorkspacePathMatches {
                normalized_sub_path: sub("workspace/gamma")?,
                exact_status: ExactPathStatus::NotADirectory,
                matches: Vec::new(),
            }),
        ));
        assert!(modal.suggestion_rows().is_empty());
        assert!(modal.has_path_error());
        assert!(!modal.can_submit(&[&a]));

        // NewFolder includes exact row with NewFolder kind and allows submit + submit lock.
        modal.set_path_text("workspace/brand-new");
        let Some((_, seq_nf, _)) = modal.begin_match_request() else {
            panic!("expected request");
        };
        assert!(modal.apply_match_response(
            &a,
            seq_nf,
            Ok(WorkspacePathMatches {
                normalized_sub_path: sub("workspace/brand-new")?,
                exact_status: ExactPathStatus::NewFolder,
                matches: Vec::new(),
            }),
        ));
        let nf_rows = modal.suggestion_rows();
        assert_eq!(nf_rows.len(), 1);
        assert_eq!(nf_rows[0].kind, PathSuggestionKind::NewFolder);
        assert!(nf_rows[0].selectable);
        assert!(!modal.has_path_error());
        assert!(modal.can_submit(&[&a]));

        assert_eq!(
            modal.begin_submit(&[&a]),
            Some((a.clone(), sub("workspace/brand-new")?))
        );
        assert!(modal.is_submitting());
        assert!(!modal.can_submit(&[&a]));
        assert_eq!(modal.begin_submit(&[&a]), None);
        modal.finish_submit_error();
        assert!(!modal.is_submitting());
        assert!(modal.can_submit(&[&a]));

        // Invalid prefix (e.g. parent traversal) flags error and blocks submit.
        modal.set_path_text("../escape");
        assert!(modal.has_path_error());
        assert!(!modal.can_submit(&[&a]));
        Ok(())
    }

    #[test]
    fn new_tab_modal_canonical_dedup_selection_and_submit_lock() -> Result<(), ProtocolError> {
        let ws = WorkspaceKey {
            machine: host("workstation")?,
            workspace_id: WorkspaceId::from_bytes([7; 16]),
        };

        let mut modal = NewTabModalState::new(ws.clone(), &[
            HarnessKind::Opencode,
            HarnessKind::Agy,
            HarnessKind::Opencode,
        ]);
        assert_eq!(modal.options(), &[
            NewTabOption::Terminal,
            NewTabOption::Agent(HarnessKind::Agy),
            NewTabOption::Agent(HarnessKind::Opencode),
        ]);
        assert_eq!(modal.selected(), NewTabOption::Terminal);

        assert!(modal.select(NewTabOption::Agent(HarnessKind::Opencode)));
        assert_eq!(modal.selected(), NewTabOption::Agent(HarnessKind::Opencode));

        // Offline host blocks submit.
        assert!(!modal.can_submit(false));
        assert_eq!(modal.begin_submit(false), None);

        // Online host locks submit until finish_submit_error.
        assert!(modal.can_submit(true));
        assert_eq!(
            modal.begin_submit(true),
            Some((ws.clone(), NewTabOption::Agent(HarnessKind::Opencode)))
        );
        assert!(modal.is_submitting());
        assert!(!modal.can_submit(true));
        assert_eq!(modal.begin_submit(true), None);
        modal.finish_submit_error();
        assert!(!modal.is_submitting());

        // Reconciling harnesses drops unconfigured options and falls back to Terminal.
        modal.reconcile_harnesses(&[HarnessKind::Agy]);
        assert_eq!(modal.options(), &[
            NewTabOption::Terminal,
            NewTabOption::Agent(HarnessKind::Agy),
        ]);
        assert_eq!(modal.selected(), NewTabOption::Terminal);
        assert!(!modal.select(NewTabOption::Agent(HarnessKind::Opencode)));
        Ok(())
    }

    proptest! {
        #[test]
        fn highlight_navigation_never_selects_already_opened_rows(
            exact_opened in any::<bool>(),
            child_flags in prop::collection::vec(any::<bool>(), 0..10),
            steps in prop::collection::vec(any::<bool>(), 1..30),
        ) {
            let a = MachineName::try_new("host-a").map_err(|e| TestCaseError::fail(e.to_string()))?;
            let mut modal = NewWorkspaceModalState::new(Some(&a), &[&a]);
            let Some((_, seq, _)) = modal.begin_match_request() else {
                return Err(TestCaseError::fail("missing match request"));
            };
            let matches: Vec<MatchedDirEntry> = child_flags
                .iter()
                .enumerate()
                .map(|(i, &already_opened)| MatchedDirEntry {
                    sub_path: HomeSubPath::try_new(&format!("dir-{i}")).unwrap_or_default(),
                    already_opened,
                })
                .collect();
            let exact_status = if exact_opened {
                ExactPathStatus::AlreadyOpened
            } else {
                ExactPathStatus::ExistingDirectory
            };
            let accepted = modal.apply_match_response(
                &a,
                seq,
                Ok(WorkspacePathMatches {
                    normalized_sub_path: HomeSubPath::root(),
                    exact_status,
                    matches,
                }),
            );
            prop_assert!(accepted);

            let rows = modal.suggestion_rows();
            let any_selectable = rows.iter().any(|r| r.selectable);
            for next in steps {
                let idx = if next {
                    modal.highlight_next()
                } else {
                    modal.highlight_prev()
                };
                if any_selectable {
                    let chosen = idx.ok_or_else(|| TestCaseError::fail("expected highlight"))?;
                    prop_assert!(rows[chosen].selectable);
                } else {
                    prop_assert_eq!(idx, None);
                }
            }
        }
    }
}
