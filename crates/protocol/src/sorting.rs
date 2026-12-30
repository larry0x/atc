use {
    crate::{
        error::{ProtocolError, ReducerError},
        id::MachineName,
        path::HomeSubPath,
        records::{DaemonSnapshot, TabDetails, TabRecord, WorkspaceRecord},
    },
    core::cmp::Ordering,
    serde::{Deserialize, Serialize},
};

/// Client-side sort mode for the `Spaces` section of the left-hand sidebar.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SpacesSortOrder {
    /// Segment-wise alphabetical order by `~/...` workspace subpath, then machine name.
    #[default]
    Alphabetical,
    /// Descending order by `updated_at_utc` (most recently updated workspace first).
    MostRecent,
}

impl SpacesSortOrder {
    /// Cycles to the next sort mode when the user clicks `UI/SortButton`.
    pub const fn cycle(self) -> Self {
        match self {
            Self::Alphabetical => Self::MostRecent,
            Self::MostRecent => Self::Alphabetical,
        }
    }

    /// Button label displayed in `UI/SortButton`.
    pub const fn label(self) -> &'static str {
        match self {
            Self::Alphabetical => "A–Z",
            Self::MostRecent => "Recent",
        }
    }
}

/// Client-side sort mode for the `Agents` section of the left-hand sidebar.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentsSortOrder {
    /// Ascending chronological order by `created_at_utc` (earliest-created Agent tab first).
    #[default]
    CreationTime,
    /// Descending order by `updated_at_utc` (most recently updated Agent tab first).
    MostRecent,
}

impl AgentsSortOrder {
    /// Cycles to the next sort mode when the user clicks `UI/SortButton`.
    pub const fn cycle(self) -> Self {
        match self {
            Self::CreationTime => Self::MostRecent,
            Self::MostRecent => Self::CreationTime,
        }
    }

    /// Button label displayed in `UI/SortButton`.
    pub const fn label(self) -> &'static str {
        match self {
            Self::CreationTime => "Created",
            Self::MostRecent => "Recent",
        }
    }
}

/// Borrowed flat-list projection of one workspace paired with its owning machine name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WorkspaceListItem<'a> {
    pub machine_name: &'a MachineName,
    pub workspace: &'a WorkspaceRecord,
}

/// Total deterministic comparator for two [`WorkspaceListItem`] entries under `order`.
pub fn compare_workspaces(
    order: SpacesSortOrder,
    lhs: WorkspaceListItem<'_>,
    rhs: WorkspaceListItem<'_>,
) -> Ordering {
    match order {
        SpacesSortOrder::Alphabetical => lhs
            .workspace
            .sub_path
            .segments()
            .cmp(rhs.workspace.sub_path.segments())
            .then_with(|| lhs.machine_name.cmp(rhs.machine_name))
            .then_with(|| lhs.workspace.workspace_id.cmp(&rhs.workspace.workspace_id)),

        SpacesSortOrder::MostRecent => rhs
            .workspace
            .updated_at_utc
            .cmp(&lhs.workspace.updated_at_utc)
            .then_with(|| {
                rhs.workspace
                    .created_at_utc
                    .cmp(&lhs.workspace.created_at_utc)
            })
            .then_with(|| {
                lhs.workspace
                    .sub_path
                    .segments()
                    .cmp(rhs.workspace.sub_path.segments())
            })
            .then_with(|| lhs.machine_name.cmp(rhs.machine_name))
            .then_with(|| lhs.workspace.workspace_id.cmp(&rhs.workspace.workspace_id)),
    }
}

/// Sorts `items` in-place using [`compare_workspaces`].
pub fn sort_workspaces(order: SpacesSortOrder, items: &mut [WorkspaceListItem<'_>]) {
    items.sort_by(|lhs, rhs| compare_workspaces(order, *lhs, *rhs));
}

/// Collects and sorts all open workspaces across multiple connected machine snapshots.
pub fn collect_sorted_workspaces<'a>(
    order: SpacesSortOrder,
    machines: &'a [(MachineName, DaemonSnapshot)],
) -> Vec<WorkspaceListItem<'a>> {
    let total = machines.iter().map(|(_, snap)| snap.workspaces.len()).sum();
    let mut items = Vec::with_capacity(total);
    for (machine_name, snapshot) in machines {
        for workspace in &snapshot.workspaces {
            items.push(WorkspaceListItem {
                machine_name,
                workspace,
            });
        }
    }
    sort_workspaces(order, &mut items);
    items
}

/// Borrowed flat-list projection of one open `Agent` tab paired with its workspace subpath and machine name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AgentListItem<'a> {
    pub machine_name: &'a MachineName,
    pub workspace_sub_path: &'a HomeSubPath,
    pub tab: &'a TabRecord,
}

/// Total deterministic comparator for two [`AgentListItem`] entries under `order`.
pub fn compare_agents(
    order: AgentsSortOrder,
    lhs: AgentListItem<'_>,
    rhs: AgentListItem<'_>,
) -> Ordering {
    match order {
        AgentsSortOrder::CreationTime => lhs
            .tab
            .created_at_utc
            .cmp(&rhs.tab.created_at_utc)
            .then_with(|| lhs.machine_name.cmp(rhs.machine_name))
            .then_with(|| {
                lhs.workspace_sub_path
                    .segments()
                    .cmp(rhs.workspace_sub_path.segments())
            })
            .then_with(|| lhs.tab.title.cmp(&rhs.tab.title))
            .then_with(|| lhs.tab.tab_id.cmp(&rhs.tab.tab_id)),

        AgentsSortOrder::MostRecent => rhs
            .tab
            .updated_at_utc
            .cmp(&lhs.tab.updated_at_utc)
            .then_with(|| rhs.tab.created_at_utc.cmp(&lhs.tab.created_at_utc))
            .then_with(|| lhs.machine_name.cmp(rhs.machine_name))
            .then_with(|| {
                lhs.workspace_sub_path
                    .segments()
                    .cmp(rhs.workspace_sub_path.segments())
            })
            .then_with(|| lhs.tab.title.cmp(&rhs.tab.title))
            .then_with(|| lhs.tab.tab_id.cmp(&rhs.tab.tab_id)),
    }
}

/// Sorts `items` in-place using [`compare_agents`].
pub fn sort_agents(order: AgentsSortOrder, items: &mut [AgentListItem<'_>]) {
    items.sort_by(|lhs, rhs| compare_agents(order, *lhs, *rhs));
}

/// Collects and sorts all open `Agent` tabs (excluding `Terminal` tabs) across multiple machine snapshots.
///
/// Fails with [`ReducerError::WorkspaceNotFound`] if an unvalidated snapshot contains an orphaned tab.
pub fn collect_sorted_agents<'a>(
    order: AgentsSortOrder,
    machines: &'a [(MachineName, DaemonSnapshot)],
) -> Result<Vec<AgentListItem<'a>>, ProtocolError> {
    let mut items = Vec::new();
    for (machine_name, snapshot) in machines {
        for tab in &snapshot.tabs {
            if matches!(tab.details, TabDetails::Agent(_)) {
                let Some(workspace) = snapshot
                    .workspaces
                    .iter()
                    .find(|ws| ws.workspace_id == tab.workspace_id)
                else {
                    return Err(ReducerError::WorkspaceNotFound {
                        workspace_id: tab.workspace_id,
                    }
                    .into());
                };
                items.push(AgentListItem {
                    machine_name,
                    workspace_sub_path: &workspace.sub_path,
                    tab,
                });
            }
        }
    }
    sort_agents(order, &mut items);
    Ok(items)
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            id::{SeqNo, TabId, WorkspaceId},
            records::{ActivityStatus, AgentTabMeta, HarnessKind},
            timestamp::UtcTimestamp,
        },
    };

    fn ts(ms: i64) -> Result<UtcTimestamp, ProtocolError> {
        UtcTimestamp::from_unix_millis(1_798_600_000_000 + ms)
    }

    fn ws(
        id_byte: u8,
        sub_path: &str,
        created_ms: i64,
        updated_ms: i64,
    ) -> Result<WorkspaceRecord, ProtocolError> {
        Ok(WorkspaceRecord {
            workspace_id: WorkspaceId::from_bytes([id_byte; 16]),
            sub_path: HomeSubPath::try_new(sub_path)?,
            git_summary: None,
            created_at_utc: ts(created_ms)?,
            updated_at_utc: ts(updated_ms)?,
        })
    }

    fn agent_tab(
        tab_byte: u8,
        ws_byte: u8,
        title: &str,
        created_ms: i64,
        updated_ms: i64,
    ) -> Result<TabRecord, ProtocolError> {
        Ok(TabRecord {
            tab_id: TabId::from_bytes([tab_byte; 16]),
            workspace_id: WorkspaceId::from_bytes([ws_byte; 16]),
            title: title.to_owned(),
            details: TabDetails::Agent(AgentTabMeta {
                harness: HarnessKind::Agy,
                acp_session_id: None,
                status: ActivityStatus::Done,
                prompt_count: 1,
                status_updated_seq: SeqNo::new(1),
                status_updated_at_utc: ts(updated_ms)?,
            }),
            created_at_utc: ts(created_ms)?,
            updated_at_utc: ts(updated_ms)?,
        })
    }

    #[test]
    fn sort_order_cycle_and_labels_match_design_system() {
        assert_eq!(SpacesSortOrder::default(), SpacesSortOrder::Alphabetical);
        assert_eq!(SpacesSortOrder::Alphabetical.label(), "A–Z");
        assert_eq!(SpacesSortOrder::MostRecent.label(), "Recent");
        assert_eq!(
            SpacesSortOrder::Alphabetical.cycle(),
            SpacesSortOrder::MostRecent
        );
        assert_eq!(
            SpacesSortOrder::MostRecent.cycle(),
            SpacesSortOrder::Alphabetical
        );

        assert_eq!(AgentsSortOrder::default(), AgentsSortOrder::CreationTime);
        assert_eq!(AgentsSortOrder::CreationTime.label(), "Created");
        assert_eq!(AgentsSortOrder::MostRecent.label(), "Recent");
        assert_eq!(
            AgentsSortOrder::CreationTime.cycle(),
            AgentsSortOrder::MostRecent
        );
        assert_eq!(
            AgentsSortOrder::MostRecent.cycle(),
            AgentsSortOrder::CreationTime
        );
    }

    #[test]
    fn spaces_sort_alphabetically_by_segments_and_descending_by_most_recent()
    -> Result<(), ProtocolError> {
        let host_a = MachineName::try_new("host-a")?;
        let host_b = MachineName::try_new("host-b")?;

        // Notice `"atc"`, `"atc/sub"`, and `"atc-next"` verify segment-wise ordering (`"atc/sub"` before `"atc-next"`),
        // and identical `"atc"` on `host-a` vs. `host-b` verifies machine-name tie-breaking.
        let snap_b = DaemonSnapshot {
            configured_harnesses: Vec::new(),
            workspaces: vec![
                ws(1, "atc-next", 10, 500)?,
                ws(2, "atc", 20, 200)?,
                ws(3, "", 5, 100)?,
            ],
            tabs: Vec::new(),
        };
        let snap_a = DaemonSnapshot {
            configured_harnesses: Vec::new(),
            workspaces: vec![ws(4, "atc/sub", 30, 900)?, ws(5, "atc", 40, 200)?],
            tabs: Vec::new(),
        };
        let machines = vec![(host_b, snap_b), (host_a, snap_a)];

        let alpha = collect_sorted_workspaces(SpacesSortOrder::Alphabetical, &machines);
        let alpha_pairs: Vec<(&str, &str)> = alpha
            .iter()
            .map(|item| (item.workspace.sub_path.as_str(), item.machine_name.as_str()))
            .collect();
        assert_eq!(alpha_pairs, vec![
            ("", "host-b"),
            ("atc", "host-a"),
            ("atc", "host-b"),
            ("atc/sub", "host-a"),
            ("atc-next", "host-b"),
        ]);

        let recent = collect_sorted_workspaces(SpacesSortOrder::MostRecent, &machines);
        let recent_ids: Vec<WorkspaceId> = recent
            .iter()
            .map(|item| item.workspace.workspace_id)
            .collect();
        // Updated at: 900 (ws 4), 500 (ws 1), 200 tie broken by created_at desc 40 > 20 (ws 5 then ws 2), 100 (ws 3).
        assert_eq!(recent_ids, vec![
            WorkspaceId::from_bytes([4; 16]),
            WorkspaceId::from_bytes([1; 16]),
            WorkspaceId::from_bytes([5; 16]),
            WorkspaceId::from_bytes([2; 16]),
            WorkspaceId::from_bytes([3; 16]),
        ]);
        Ok(())
    }

    #[test]
    fn agents_sort_excludes_terminals_orders_by_creation_and_recency_and_flags_orphans()
    -> Result<(), ProtocolError> {
        let host_a = MachineName::try_new("host-a")?;
        let host_b = MachineName::try_new("host-b")?;

        let term_tab = TabRecord {
            tab_id: TabId::from_bytes([99; 16]),
            workspace_id: WorkspaceId::from_bytes([1; 16]),
            title: "Terminal".to_owned(),
            details: TabDetails::Terminal,
            created_at_utc: ts(1)?,
            updated_at_utc: ts(9_999)?,
        };

        let snap_a = DaemonSnapshot {
            configured_harnesses: vec![HarnessKind::Agy],
            workspaces: vec![ws(1, "atc", 0, 1_000)?],
            tabs: vec![
                term_tab,
                agent_tab(10, 1, "Second created, oldest update", 200, 300)?,
                agent_tab(11, 1, "Third created, newest update", 300, 900)?,
            ],
        };
        let snap_b = DaemonSnapshot {
            configured_harnesses: vec![HarnessKind::Agy],
            workspaces: vec![ws(2, "dotfiles", 0, 1_000)?],
            tabs: vec![agent_tab(12, 2, "First created, mid update", 100, 600)?],
        };
        let machines = vec![(host_a.clone(), snap_a), (host_b, snap_b)];

        let by_created = collect_sorted_agents(AgentsSortOrder::CreationTime, &machines)?;
        let created_ids: Vec<TabId> = by_created.iter().map(|item| item.tab.tab_id).collect();
        assert_eq!(created_ids, vec![
            TabId::from_bytes([12; 16]),
            TabId::from_bytes([10; 16]),
            TabId::from_bytes([11; 16]),
        ]);

        let by_recent = collect_sorted_agents(AgentsSortOrder::MostRecent, &machines)?;
        let recent_ids: Vec<TabId> = by_recent.iter().map(|item| item.tab.tab_id).collect();
        assert_eq!(recent_ids, vec![
            TabId::from_bytes([11; 16]),
            TabId::from_bytes([12; 16]),
            TabId::from_bytes([10; 16]),
        ]);

        // Unvalidated snapshot with orphaned Agent tab must surface `WorkspaceNotFound`.
        let corrupt = vec![(host_a, DaemonSnapshot {
            configured_harnesses: Vec::new(),
            workspaces: Vec::new(),
            tabs: vec![agent_tab(50, 77, "Orphan", 10, 10)?],
        })];
        assert_eq!(
            collect_sorted_agents(AgentsSortOrder::CreationTime, &corrupt),
            Err(ProtocolError::Reducer(ReducerError::WorkspaceNotFound {
                workspace_id: WorkspaceId::from_bytes([77; 16]),
            }))
        );
        Ok(())
    }
}
