use {
    crate::{error::DaemonError, paths::AtcdPaths},
    atc_protocol::{
        ActivityStatus, AgentTabMeta, BootId, DaemonSnapshot, HarnessKind, HomeSubPath,
        NEW_AGENT_TAB_TITLE, SeqNo, SequencedSnapshot, TabDetails, TabId, TabRecord, UtcTimestamp,
        WorkspaceId, WorkspaceRecord,
    },
    core::{fmt, num::NonZeroI32, time::Duration},
    rusqlite::{Connection, OptionalExtension, TransactionBehavior, params},
    std::{
        ffi::OsString,
        fs,
        os::unix::fs::{MetadataExt, PermissionsExt},
        path::{Path, PathBuf},
        time::{SystemTime, UNIX_EPOCH},
    },
};

/// Current `PRAGMA user_version` schema revision of `$XDG_STATE_HOME/atc/daemon/state.db`.
pub const SCHEMA_VERSION: u32 = 1;

const PRIVATE_DB_FILE_MODE: u32 = 0o600;
const SQLITE_BUSY_TIMEOUT: Duration = Duration::from_secs(5);
const META_KEY_BOOT_ID: &str = "boot_id";
const META_KEY_LAST_EVENT_SEQ: &str = "last_event_seq";

const SCHEMA_V1_DDL: &str = "
CREATE TABLE meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
) STRICT;

CREATE TABLE workspaces (
    id             TEXT PRIMARY KEY,
    path           TEXT NOT NULL UNIQUE,
    sub_path       TEXT NOT NULL UNIQUE,
    created_at_utc TEXT NOT NULL,
    updated_at_utc TEXT NOT NULL
) STRICT;

CREATE TRIGGER workspaces_immutable_identity
BEFORE UPDATE ON workspaces
WHEN NEW.id != OLD.id
  OR NEW.path != OLD.path
  OR NEW.sub_path != OLD.sub_path
  OR NEW.created_at_utc != OLD.created_at_utc
BEGIN
    SELECT RAISE(ABORT, 'workspaces.id, workspaces.path, workspaces.sub_path, and workspaces.created_at_utc are immutable');
END;

CREATE TABLE tabs (
    id                    TEXT PRIMARY KEY,
    workspace_id          TEXT NOT NULL REFERENCES workspaces(id) ON DELETE RESTRICT,
    kind                  TEXT NOT NULL CHECK (kind IN ('terminal', 'agent')),
    title                 TEXT NOT NULL,
    harness               TEXT,
    acp_session_id        TEXT,
    agent_status          TEXT,
    prompt_count          INTEGER,
    status_updated_seq    INTEGER,
    status_updated_at_utc TEXT,
    holder_pid            INTEGER CHECK (holder_pid IS NULL OR holder_pid > 0),
    created_at_utc        TEXT NOT NULL,
    updated_at_utc        TEXT NOT NULL,
    CHECK (
        (kind = 'terminal'
            AND harness IS NULL
            AND acp_session_id IS NULL
            AND agent_status IS NULL
            AND prompt_count IS NULL
            AND status_updated_seq IS NULL
            AND status_updated_at_utc IS NULL)
        OR
        (kind = 'agent'
            AND harness IS NOT NULL
            AND harness IN ('agy', 'opencode')
            AND agent_status IS NOT NULL
            AND agent_status IN ('idle', 'working', 'done', 'needs_input')
            AND prompt_count IS NOT NULL
            AND prompt_count >= 0
            AND ((prompt_count = 0 AND agent_status = 'idle' AND title = 'New agent')
                 OR (prompt_count > 0 AND agent_status != 'idle'))
            AND status_updated_seq IS NOT NULL
            AND status_updated_seq >= 0
            AND status_updated_at_utc IS NOT NULL)
    )
) STRICT;

CREATE INDEX tabs_by_workspace_id ON tabs(workspace_id);

CREATE TRIGGER tabs_immutable_identity
BEFORE UPDATE ON tabs
WHEN NEW.id != OLD.id
  OR NEW.workspace_id != OLD.workspace_id
  OR NEW.kind != OLD.kind
  OR NEW.harness IS NOT OLD.harness
  OR NEW.created_at_utc != OLD.created_at_utc
BEGIN
    SELECT RAISE(ABORT, 'tabs.id, tabs.workspace_id, tabs.kind, tabs.harness, and tabs.created_at_utc are immutable');
END;

PRAGMA user_version = 1;
";

/// Validated canonical absolute UTF-8 filesystem path of an open workspace on this daemon host.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CanonicalWorkspacePath(String);

impl CanonicalWorkspacePath {
    /// Validates that `raw` is a non-empty absolute UTF-8 path free of NUL bytes, `.` components,
    /// and `..` components, normalizing redundant trailing slashes.
    pub fn try_new(raw: &str) -> Result<Self, DaemonError> {
        if raw.is_empty() || raw.contains('\0') || !raw.starts_with('/') {
            return Err(DaemonError::InvalidCanonicalWorkspacePath {
                raw: raw.to_owned(),
            });
        }

        let mut normalized = PathBuf::from("/");
        for segment in raw.split('/') {
            if segment.is_empty() {
                continue;
            }
            if segment == "." || segment == ".." {
                return Err(DaemonError::InvalidCanonicalWorkspacePath {
                    raw: raw.to_owned(),
                });
            }
            normalized.push(segment);
        }

        let utf8 = normalized.into_os_string().into_string().map_err(|_| {
            DaemonError::InvalidCanonicalWorkspacePath {
                raw: raw.to_owned(),
            }
        })?;
        Ok(Self(utf8))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn as_path(&self) -> &Path {
        Path::new(&self.0)
    }
}

impl fmt::Display for CanonicalWorkspacePath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for CanonicalWorkspacePath {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl AsRef<Path> for CanonicalWorkspacePath {
    fn as_ref(&self) -> &Path {
        self.as_path()
    }
}

/// Validated positive POSIX process identifier (`pid > 0`) of a detached `pty-holder` or `acp-holder`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HolderPid(NonZeroI32);

impl HolderPid {
    pub fn try_new(raw: i32) -> Result<Self, DaemonError> {
        if raw <= 0 {
            return Err(DaemonError::InvalidHolderPid {
                raw: i64::from(raw),
            });
        }
        let nz = NonZeroI32::new(raw).ok_or(DaemonError::InvalidHolderPid {
            raw: i64::from(raw),
        })?;
        Ok(Self(nz))
    }

    pub fn try_from_sqlite_i64(raw: i64) -> Result<Self, DaemonError> {
        let pid_i32 = i32::try_from(raw).map_err(|_| DaemonError::InvalidHolderPid { raw })?;
        Self::try_new(pid_i32)
    }

    pub const fn as_raw(self) -> i32 {
        self.0.get()
    }
}

/// Persisted workspace row pairing the daemon-local canonical directory path with its wire [`WorkspaceRecord`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PersistedWorkspace {
    pub canonical_path: CanonicalWorkspacePath,
    pub record: WorkspaceRecord,
}

/// Persisted tab row pairing the optional detached holder process identifier with its wire [`TabRecord`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PersistedTab {
    pub holder_pid: Option<HolderPid>,
    pub record: TabRecord,
}

/// Parameters for persisting an Agent tab header and status mutation in `state.db`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentTabUpdate<'a> {
    pub title: &'a str,
    pub acp_session_id: Option<&'a str>,
    pub status: ActivityStatus,
    pub prompt_count: u64,
    pub status_updated_seq: SeqNo,
    pub status_updated_at_utc: &'a UtcTimestamp,
    pub updated_at_utc: &'a UtcTimestamp,
}

/// Outcome of comparing the stored SQLite `meta.boot_id` against the current OS boot identifier.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BootTransition {
    /// Stored `meta.boot_id` equals `current_boot_id`: preserve surviving tab rows,
    /// `holders/` sockets, and `scrollback/` segments for same-boot reattachment.
    SameBoot,
    /// `meta.boot_id` was absent or differed from `current_boot_id`: purge prior-boot tab rows,
    /// `holders/` entries, and `scrollback/` entries while preserving all persisted workspaces.
    NewBoot { reason: NewBootReason },
}

/// Cause of a [`BootTransition::NewBoot`] reconciliation pass.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NewBootReason {
    InitialBootRecord,
    RebootDetected,
}

/// Summary of startup boot-identifier reconciliation executed against `state.db`, `holders/`, and `scrollback/`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BootReconciliationReport {
    pub transition: BootTransition,
    pub previous_boot_id: Option<BootId>,
    pub active_boot_id: BootId,
    pub restored_workspaces: usize,
    pub surviving_tabs: usize,
    pub purged_tab_rows: usize,
    pub purged_holder_entries: usize,
    pub purged_scrollback_entries: usize,
}

/// Pure boot-lifecycle classifier comparing `stored_boot_id` ($b_{\text{stored}}$)
/// against `current_boot_id` ($b_{\text{curr}}$).
pub fn classify_boot_transition(
    stored_boot_id: Option<&BootId>,
    current_boot_id: &BootId,
) -> BootTransition {
    match stored_boot_id {
        Some(stored) if stored == current_boot_id => BootTransition::SameBoot,
        Some(_) => BootTransition::NewBoot {
            reason: NewBootReason::RebootDetected,
        },
        None => BootTransition::NewBoot {
            reason: NewBootReason::InitialBootRecord,
        },
    }
}

/// Pure [`SequencedSnapshot`] builder validating reconstructed workspaces, tabs, and event sequence invariants.
pub fn build_sequenced_snapshot(
    configured_harnesses: &[HarnessKind],
    workspaces: Vec<WorkspaceRecord>,
    tabs: Vec<TabRecord>,
    stored_seq: SeqNo,
) -> Result<SequencedSnapshot, DaemonError> {
    let mut harnesses = Vec::with_capacity(configured_harnesses.len());
    for &harness in configured_harnesses {
        if !harnesses.contains(&harness) {
            harnesses.push(harness);
        }
    }

    let effective_seq = tabs.iter().fold(stored_seq, |acc, tab| match &tab.details {
        TabDetails::Terminal => acc,
        TabDetails::Agent(meta) => acc.max(meta.status_updated_seq),
    });

    let snapshot = DaemonSnapshot {
        configured_harnesses: harnesses,
        workspaces,
        tabs,
    };

    SequencedSnapshot::try_new(effective_seq, snapshot).map_err(|source| {
        DaemonError::InvalidPersistedProtocolValue {
            context: "validating reconstructed DaemonSnapshot",
            source,
        }
    })
}

/// Generates a random UUIDv4 [`WorkspaceId`].
pub fn generate_workspace_id() -> WorkspaceId {
    WorkspaceId::from_uuid(uuid::Uuid::new_v4())
}

/// Generates a random UUIDv4 [`TabId`].
pub fn generate_tab_id() -> TabId {
    TabId::from_uuid(uuid::Uuid::new_v4())
}

/// Reads the current system wall-clock time as a canonical millisecond-precision [`UtcTimestamp`].
pub fn current_utc_timestamp() -> Result<UtcTimestamp, DaemonError> {
    let now = SystemTime::now();
    let unix_millis: i64 = match now.duration_since(UNIX_EPOCH) {
        Ok(elapsed) => {
            i64::try_from(elapsed.as_millis()).map_err(|_| DaemonError::SystemClockOutOfRange {
                detail: "system clock exceeds i64 millisecond range".to_owned(),
            })?
        },
        Err(before_epoch) => {
            let delta = i64::try_from(before_epoch.duration().as_millis()).map_err(|_| {
                DaemonError::SystemClockOutOfRange {
                    detail: "pre-epoch system clock exceeds i64 millisecond range".to_owned(),
                }
            })?;
            delta
                .checked_neg()
                .ok_or_else(|| DaemonError::SystemClockOutOfRange {
                    detail: "pre-epoch system clock overflowed negation".to_owned(),
                })?
        },
    };

    UtcTimestamp::from_unix_millis(unix_millis).map_err(|source| {
        DaemonError::SystemClockOutOfRange {
            detail: source.to_string(),
        }
    })
}

/// SQLite WAL-backed persistence store for `$XDG_STATE_HOME/atc/daemon/state.db`.
pub struct StateStore {
    conn: Connection,
}

impl StateStore {
    /// Opens (or initializes) an on-disk `state.db` in WAL mode inside a verified mode-`0700` parent directory.
    pub fn open(db_path: &Path) -> Result<Self, DaemonError> {
        let parent_dir = validate_db_parent_path(db_path)?;
        let parent_lock = lock_verified_state_parent(parent_dir, db_path)?;
        let store = Self::open_with_held_parent_lock(db_path)?;
        drop(parent_lock);
        Ok(store)
    }

    /// Initializes an in-memory SQLite [`StateStore`] with identical schema, triggers, and `foreign_keys = ON`.
    pub fn open_in_memory() -> Result<Self, DaemonError> {
        let mut conn = Connection::open_in_memory().map_err(|source| DaemonError::Sqlite {
            context: "opening in-memory SQLite database",
            source,
        })?;
        initialize_connection(&mut conn, false)?;
        Ok(Self { conn })
    }

    /// Ensures runtime state directories exist with mode `0700`, opens `$XDG_STATE_HOME/atc/daemon/state.db`,
    /// and atomically reconciles `current_boot_id` against `meta.boot_id` under a single directory lock.
    pub fn open_and_reconcile(
        paths: &AtcdPaths,
        current_boot_id: &BootId,
    ) -> Result<(Self, BootReconciliationReport), DaemonError> {
        paths.ensure_state_dirs()?;
        let parent_lock = lock_verified_state_parent(&paths.daemon_dir, &paths.state_db_path)?;
        let mut store = Self::open_with_held_parent_lock(&paths.state_db_path)?;
        let report = store.reconcile_boot_with_held_lock(paths, current_boot_id)?;
        drop(parent_lock);
        Ok((store, report))
    }

    fn open_with_held_parent_lock(db_path: &Path) -> Result<Self, DaemonError> {
        reject_symlink_or_non_regular_db_file(db_path)?;
        for suffix in ["-wal", "-shm"] {
            let mut sidecar = OsString::from(db_path.as_os_str());
            sidecar.push(suffix);
            let sidecar_path = PathBuf::from(sidecar);
            reject_symlink_if_exists(&sidecar_path)?;
        }

        let mut conn = Connection::open(db_path).map_err(|source| DaemonError::Sqlite {
            context: "opening state.db SQLite connection",
            source,
        })?;

        reject_symlink_or_non_regular_db_file(db_path)?;
        fs::set_permissions(db_path, fs::Permissions::from_mode(PRIVATE_DB_FILE_MODE)).map_err(
            |source| DaemonError::PathIo {
                context: "setting mode 0600 on state.db",
                path: db_path.to_path_buf(),
                source,
            },
        )?;

        initialize_connection(&mut conn, true)?;
        Ok(Self { conn })
    }

    /// Queries the active SQLite `PRAGMA journal_mode` (returns `"wal"` on file-backed stores).
    pub fn journal_mode(&self) -> Result<String, DaemonError> {
        self.conn
            .query_row("PRAGMA journal_mode;", [], |row| row.get(0))
            .map_err(|source| DaemonError::Sqlite {
                context: "querying PRAGMA journal_mode",
                source,
            })
    }

    /// Queries the active SQLite `PRAGMA user_version`.
    pub fn schema_version(&self) -> Result<u32, DaemonError> {
        let raw: i32 = self
            .conn
            .query_row("PRAGMA user_version;", [], |row| row.get(0))
            .map_err(|source| DaemonError::Sqlite {
                context: "querying PRAGMA user_version",
                source,
            })?;
        u32::try_from(raw).map_err(|_| DaemonError::UnsupportedSchemaVersion {
            found: raw,
            supported: SCHEMA_VERSION,
        })
    }

    /// Reads `meta.boot_id` ($b_{\text{stored}}$), returning `Ok(None)` when not yet recorded.
    pub fn stored_boot_id(&self) -> Result<Option<BootId>, DaemonError> {
        let raw: Option<String> = self
            .conn
            .query_row(
                "SELECT value FROM meta WHERE key = ?1",
                params![META_KEY_BOOT_ID],
                |row| row.get(0),
            )
            .optional()
            .map_err(|source| DaemonError::Sqlite {
                context: "reading meta.boot_id",
                source,
            })?;

        match raw {
            Some(val) => BootId::try_new(&val).map(Some).map_err(|source| {
                DaemonError::InvalidPersistedProtocolValue {
                    context: "parsing persisted meta.boot_id",
                    source,
                }
            }),
            None => Ok(None),
        }
    }

    /// Reads `meta.last_event_seq`, returning [`SeqNo::ZERO`] when not yet recorded.
    pub fn stored_event_seq(&self) -> Result<SeqNo, DaemonError> {
        read_stored_event_seq_in_conn(&self.conn)
    }

    /// Monotonically records `seq` in `meta.last_event_seq` (never moving backward).
    pub fn record_event_seq(&mut self, seq: SeqNo) -> Result<SeqNo, DaemonError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|source| DaemonError::Sqlite {
                context: "beginning meta.last_event_seq transaction",
                source,
            })?;
        let effective = advance_event_seq_in_tx(&tx, seq)?;
        tx.commit().map_err(|source| DaemonError::Sqlite {
            context: "committing meta.last_event_seq transaction",
            source,
        })?;
        Ok(effective)
    }

    /// Reconciles `current_boot_id` ($b_{\text{curr}}$) against `meta.boot_id` ($b_{\text{stored}}$).
    ///
    /// - When $b_{\text{curr}} = b_{\text{stored}}$ ([`BootTransition::SameBoot`]), preserves all open tab rows,
    ///   `holders/` sockets, and `scrollback/` directories untouched.
    /// - When $b_{\text{curr}} \ne b_{\text{stored}}$ or `meta.boot_id` is absent ([`BootTransition::NewBoot`]),
    ///   purges all entries inside `holders/` and `scrollback/` **before** atomically deleting all prior-boot
    ///   rows from `tabs` and updating `meta.boot_id = current_boot_id`, preserving every persisted workspace
    ///   with zero open tabs and unmodified workspace timestamps.
    pub fn reconcile_boot(
        &mut self,
        paths: &AtcdPaths,
        current_boot_id: &BootId,
    ) -> Result<BootReconciliationReport, DaemonError> {
        paths.ensure_state_dirs()?;
        let parent_lock = lock_verified_state_parent(&paths.daemon_dir, &paths.state_db_path)?;
        let report = self.reconcile_boot_with_held_lock(paths, current_boot_id)?;
        drop(parent_lock);
        Ok(report)
    }

    fn reconcile_boot_with_held_lock(
        &mut self,
        paths: &AtcdPaths,
        current_boot_id: &BootId,
    ) -> Result<BootReconciliationReport, DaemonError> {
        let previous_boot_id = self.stored_boot_id()?;
        let transition = classify_boot_transition(previous_boot_id.as_ref(), current_boot_id);

        match transition {
            BootTransition::SameBoot => {
                let tx = self
                    .conn
                    .transaction_with_behavior(TransactionBehavior::Deferred)
                    .map_err(|source| DaemonError::Sqlite {
                        context: "beginning same-boot snapshot count transaction",
                        source,
                    })?;
                let restored_workspaces = query_row_count(&tx, "SELECT COUNT(*) FROM workspaces")?;
                let surviving_tabs = query_row_count(&tx, "SELECT COUNT(*) FROM tabs")?;
                tx.commit().map_err(|source| DaemonError::Sqlite {
                    context: "committing same-boot snapshot count transaction",
                    source,
                })?;

                Ok(BootReconciliationReport {
                    transition,
                    previous_boot_id,
                    active_boot_id: current_boot_id.clone(),
                    restored_workspaces,
                    surviving_tabs,
                    purged_tab_rows: 0,
                    purged_holder_entries: 0,
                    purged_scrollback_entries: 0,
                })
            },
            BootTransition::NewBoot { .. } => {
                // Clean filesystem artifacts before updating `meta.boot_id` in SQLite so an
                // interrupted startup retries cleanup idempotently on the next attempt.
                let purged_holder_entries = purge_directory_contents(&paths.holders_dir)?;
                let purged_scrollback_entries = purge_directory_contents(&paths.scrollback_dir)?;

                let tx = self
                    .conn
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .map_err(|source| DaemonError::Sqlite {
                        context: "beginning new-boot reconciliation transaction",
                        source,
                    })?;

                let purged_tab_rows =
                    tx.execute("DELETE FROM tabs", [])
                        .map_err(|source| DaemonError::Sqlite {
                            context: "deleting prior-boot tab rows",
                            source,
                        })?;

                tx.execute(
                    "INSERT INTO meta (key, value) VALUES (?1, ?2)
                     ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    params![META_KEY_LAST_EVENT_SEQ, "0"],
                )
                .map_err(|source| DaemonError::Sqlite {
                    context: "resetting meta.last_event_seq on new boot",
                    source,
                })?;

                tx.execute(
                    "INSERT INTO meta (key, value) VALUES (?1, ?2)
                     ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    params![META_KEY_BOOT_ID, current_boot_id.as_str()],
                )
                .map_err(|source| DaemonError::Sqlite {
                    context: "updating meta.boot_id",
                    source,
                })?;

                let restored_workspaces = query_row_count(&tx, "SELECT COUNT(*) FROM workspaces")?;

                tx.commit().map_err(|source| DaemonError::Sqlite {
                    context: "committing new-boot reconciliation transaction",
                    source,
                })?;

                Ok(BootReconciliationReport {
                    transition,
                    previous_boot_id,
                    active_boot_id: current_boot_id.clone(),
                    restored_workspaces,
                    surviving_tabs: 0,
                    purged_tab_rows,
                    purged_holder_entries,
                    purged_scrollback_entries,
                })
            },
        }
    }

    /// Inserts a newly opened workspace bound immutably to `canonical_path` and `sub_path`.
    pub fn insert_workspace(
        &mut self,
        workspace_id: WorkspaceId,
        canonical_path: &CanonicalWorkspacePath,
        sub_path: &HomeSubPath,
        now: &UtcTimestamp,
    ) -> Result<PersistedWorkspace, DaemonError> {
        self.insert_workspace_inner(workspace_id, canonical_path, sub_path, now, None)
    }

    /// Atomically inserts a newly opened workspace and advances `meta.last_event_seq` to
    /// `event_seq` within a single `IMMEDIATE` SQLite transaction.
    pub fn insert_workspace_with_event_seq(
        &mut self,
        workspace_id: WorkspaceId,
        canonical_path: &CanonicalWorkspacePath,
        sub_path: &HomeSubPath,
        now: &UtcTimestamp,
        event_seq: SeqNo,
    ) -> Result<PersistedWorkspace, DaemonError> {
        self.insert_workspace_inner(workspace_id, canonical_path, sub_path, now, Some(event_seq))
    }

    fn insert_workspace_inner(
        &mut self,
        workspace_id: WorkspaceId,
        canonical_path: &CanonicalWorkspacePath,
        sub_path: &HomeSubPath,
        now: &UtcTimestamp,
        event_seq: Option<SeqNo>,
    ) -> Result<PersistedWorkspace, DaemonError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|source| DaemonError::Sqlite {
                context: "beginning insert_workspace transaction",
                source,
            })?;

        let conflict: Option<(String, String, String)> = tx
            .query_row(
                "SELECT id, path, sub_path FROM workspaces
                 WHERE id = ?1 OR path = ?2 OR sub_path = ?3
                 LIMIT 1",
                params![
                    workspace_id.to_string(),
                    canonical_path.as_str(),
                    sub_path.as_str(),
                ],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(|source| DaemonError::Sqlite {
                context: "checking existing workspaces for duplicate path or identifier",
                source,
            })?;

        if let Some((existing_id_raw, existing_path, existing_sub_raw)) = conflict {
            let existing_workspace_id =
                WorkspaceId::try_new(&existing_id_raw).map_err(|source| {
                    DaemonError::InvalidPersistedProtocolValue {
                        context: "parsing conflicting workspace id",
                        source,
                    }
                })?;
            let existing_sub_path = HomeSubPath::try_new(&existing_sub_raw).map_err(|source| {
                DaemonError::InvalidPersistedProtocolValue {
                    context: "parsing conflicting workspace sub_path",
                    source,
                }
            })?;
            return Err(DaemonError::WorkspaceAlreadyOpen {
                existing_workspace_id,
                existing_path,
                existing_sub_path,
            });
        }

        tx.execute(
            "INSERT INTO workspaces (id, path, sub_path, created_at_utc, updated_at_utc)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                workspace_id.to_string(),
                canonical_path.as_str(),
                sub_path.as_str(),
                now.as_str(),
                now.as_str(),
            ],
        )
        .map_err(|source| DaemonError::Sqlite {
            context: "inserting workspace row",
            source,
        })?;

        if let Some(seq) = event_seq {
            let _ = advance_event_seq_in_tx(&tx, seq)?;
        }

        tx.commit().map_err(|source| DaemonError::Sqlite {
            context: "committing insert_workspace transaction",
            source,
        })?;

        Ok(PersistedWorkspace {
            canonical_path: canonical_path.clone(),
            record: WorkspaceRecord {
                workspace_id,
                sub_path: sub_path.clone(),
                git_summary: None,
                created_at_utc: now.clone(),
                updated_at_utc: now.clone(),
            },
        })
    }

    /// Monotonically advances `updated_at_utc` of `workspace_id` without altering immutable path columns.
    pub fn touch_workspace_updated_at(
        &mut self,
        workspace_id: WorkspaceId,
        updated_at_utc: &UtcTimestamp,
    ) -> Result<(), DaemonError> {
        let updated = self
            .conn
            .execute(
                "UPDATE workspaces
                 SET updated_at_utc = MAX(updated_at_utc, ?2)
                 WHERE id = ?1",
                params![workspace_id.to_string(), updated_at_utc.as_str()],
            )
            .map_err(|source| DaemonError::Sqlite {
                context: "updating workspace updated_at_utc",
                source,
            })?;

        if updated == 0 {
            return Err(DaemonError::WorkspaceNotFound { workspace_id });
        }
        Ok(())
    }

    /// Fetches one persisted workspace by [`WorkspaceId`].
    pub fn get_workspace(
        &self,
        workspace_id: WorkspaceId,
    ) -> Result<Option<PersistedWorkspace>, DaemonError> {
        let raw = self
            .conn
            .query_row(
                "SELECT id, path, sub_path, created_at_utc, updated_at_utc
                 FROM workspaces WHERE id = ?1",
                params![workspace_id.to_string()],
                RawWorkspaceRow::from_row,
            )
            .optional()
            .map_err(|source| DaemonError::Sqlite {
                context: "querying workspace by id",
                source,
            })?;

        raw.map(RawWorkspaceRow::into_persisted).transpose()
    }

    /// Fetches one persisted workspace by its immutable [`CanonicalWorkspacePath`].
    pub fn find_workspace_by_canonical_path(
        &self,
        canonical_path: &CanonicalWorkspacePath,
    ) -> Result<Option<PersistedWorkspace>, DaemonError> {
        let raw = self
            .conn
            .query_row(
                "SELECT id, path, sub_path, created_at_utc, updated_at_utc
                 FROM workspaces WHERE path = ?1",
                params![canonical_path.as_str()],
                RawWorkspaceRow::from_row,
            )
            .optional()
            .map_err(|source| DaemonError::Sqlite {
                context: "querying workspace by canonical path",
                source,
            })?;

        raw.map(RawWorkspaceRow::into_persisted).transpose()
    }

    /// Lists all persisted workspaces ordered deterministically by `(created_at_utc ASC, id ASC)`.
    pub fn list_workspaces(&self) -> Result<Vec<PersistedWorkspace>, DaemonError> {
        list_workspaces_in_conn(&self.conn)
    }

    /// Counts open tabs ($n_{\text{tabs}}(W)$) currently belonging to `workspace_id`.
    pub fn count_workspace_tabs(&self, workspace_id: WorkspaceId) -> Result<usize, DaemonError> {
        let raw: i64 = self
            .conn
            .query_row(
                "SELECT COUNT(*) FROM tabs WHERE workspace_id = ?1",
                params![workspace_id.to_string()],
                |row| row.get(0),
            )
            .map_err(|source| DaemonError::Sqlite {
                context: "counting open tabs for workspace",
                source,
            })?;
        usize::try_from(raw).map_err(|_| DaemonError::CorruptPersistedState {
            context: "counting open tabs for workspace",
            detail: format!("negative or out-of-range tab count {raw}"),
        })
    }

    /// Deletes `workspace_id` if and only if zero open tabs reference it ($n_{\text{tabs}}(W) = 0$).
    pub fn delete_workspace(&mut self, workspace_id: WorkspaceId) -> Result<(), DaemonError> {
        self.delete_workspace_inner(workspace_id, None)
    }

    /// Atomically deletes `workspace_id` (requiring $n_{\text{tabs}}(W) = 0$) and advances
    /// `meta.last_event_seq` to `event_seq` within a single `IMMEDIATE` SQLite transaction.
    pub fn delete_workspace_with_event_seq(
        &mut self,
        workspace_id: WorkspaceId,
        event_seq: SeqNo,
    ) -> Result<(), DaemonError> {
        self.delete_workspace_inner(workspace_id, Some(event_seq))
    }

    fn delete_workspace_inner(
        &mut self,
        workspace_id: WorkspaceId,
        event_seq: Option<SeqNo>,
    ) -> Result<(), DaemonError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|source| DaemonError::Sqlite {
                context: "beginning delete_workspace transaction",
                source,
            })?;

        let exists: Option<i64> = tx
            .query_row(
                "SELECT 1 FROM workspaces WHERE id = ?1",
                params![workspace_id.to_string()],
                |row| row.get(0),
            )
            .optional()
            .map_err(|source| DaemonError::Sqlite {
                context: "checking workspace existence before delete",
                source,
            })?;
        if exists.is_none() {
            return Err(DaemonError::WorkspaceNotFound { workspace_id });
        }

        let raw_tabs: i64 = tx
            .query_row(
                "SELECT COUNT(*) FROM tabs WHERE workspace_id = ?1",
                params![workspace_id.to_string()],
                |row| row.get(0),
            )
            .map_err(|source| DaemonError::Sqlite {
                context: "counting open tabs before workspace delete",
                source,
            })?;
        let open_tabs =
            usize::try_from(raw_tabs).map_err(|_| DaemonError::CorruptPersistedState {
                context: "counting open tabs before workspace delete",
                detail: format!("negative tab count {raw_tabs}"),
            })?;
        if open_tabs > 0 {
            return Err(DaemonError::WorkspaceHasOpenTabs {
                workspace_id,
                open_tabs,
            });
        }

        tx.execute("DELETE FROM workspaces WHERE id = ?1", params![
            workspace_id.to_string()
        ])
        .map_err(|source| DaemonError::Sqlite {
            context: "deleting workspace row",
            source,
        })?;

        if let Some(seq) = event_seq {
            let _ = advance_event_seq_in_tx(&tx, seq)?;
        }

        tx.commit().map_err(|source| DaemonError::Sqlite {
            context: "committing delete_workspace transaction",
            source,
        })?;
        Ok(())
    }

    /// Inserts a new `Terminal` tab row and bumps its parent workspace's `updated_at_utc`.
    pub fn insert_terminal_tab(
        &mut self,
        tab_id: TabId,
        workspace_id: WorkspaceId,
        title: &str,
        holder_pid: Option<HolderPid>,
        now: &UtcTimestamp,
    ) -> Result<PersistedTab, DaemonError> {
        self.insert_terminal_tab_inner(tab_id, workspace_id, title, holder_pid, now, None)
    }

    /// Atomically inserts a new `Terminal` tab row, bumps its parent workspace's `updated_at_utc`,
    /// and advances `meta.last_event_seq` to `event_seq` within one `IMMEDIATE` transaction.
    pub fn insert_terminal_tab_with_event_seq(
        &mut self,
        tab_id: TabId,
        workspace_id: WorkspaceId,
        title: &str,
        holder_pid: Option<HolderPid>,
        now: &UtcTimestamp,
        event_seq: SeqNo,
    ) -> Result<PersistedTab, DaemonError> {
        self.insert_terminal_tab_inner(
            tab_id,
            workspace_id,
            title,
            holder_pid,
            now,
            Some(event_seq),
        )
    }

    fn insert_terminal_tab_inner(
        &mut self,
        tab_id: TabId,
        workspace_id: WorkspaceId,
        title: &str,
        holder_pid: Option<HolderPid>,
        now: &UtcTimestamp,
        event_seq: Option<SeqNo>,
    ) -> Result<PersistedTab, DaemonError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|source| DaemonError::Sqlite {
                context: "beginning insert_terminal_tab transaction",
                source,
            })?;

        ensure_workspace_exists_and_tab_absent(&tx, workspace_id, tab_id)?;

        tx.execute(
            "INSERT INTO tabs (
                id, workspace_id, kind, title, harness, acp_session_id,
                agent_status, prompt_count, status_updated_seq, status_updated_at_utc,
                holder_pid, created_at_utc, updated_at_utc
             ) VALUES (?1, ?2, 'terminal', ?3, NULL, NULL, NULL, NULL, NULL, NULL, ?4, ?5, ?6)",
            params![
                tab_id.to_string(),
                workspace_id.to_string(),
                title,
                holder_pid.map(HolderPid::as_raw),
                now.as_str(),
                now.as_str(),
            ],
        )
        .map_err(|source| DaemonError::Sqlite {
            context: "inserting terminal tab row",
            source,
        })?;

        bump_workspace_updated_in_tx(&tx, workspace_id, now)?;
        if let Some(seq) = event_seq {
            let _ = advance_event_seq_in_tx(&tx, seq)?;
        }

        tx.commit().map_err(|source| DaemonError::Sqlite {
            context: "committing insert_terminal_tab transaction",
            source,
        })?;

        Ok(PersistedTab {
            holder_pid,
            record: TabRecord {
                tab_id,
                workspace_id,
                title: title.to_owned(),
                details: TabDetails::Terminal,
                created_at_utc: now.clone(),
                updated_at_utc: now.clone(),
            },
        })
    }

    /// Inserts a fresh `Agent` tab (`title = "New agent"`, `ActivityStatus::Idle`, `prompt_count = 0`)
    /// and bumps its parent workspace's `updated_at_utc` and `meta.last_event_seq`.
    pub fn insert_agent_tab(
        &mut self,
        tab_id: TabId,
        workspace_id: WorkspaceId,
        harness: HarnessKind,
        acp_session_id: Option<&str>,
        holder_pid: Option<HolderPid>,
        initial_seq: SeqNo,
        now: &UtcTimestamp,
    ) -> Result<PersistedTab, DaemonError> {
        let initial_seq_i64 = u64_to_sqlite_i64("initial_seq", initial_seq.get())?;

        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|source| DaemonError::Sqlite {
                context: "beginning insert_agent_tab transaction",
                source,
            })?;

        ensure_workspace_exists_and_tab_absent(&tx, workspace_id, tab_id)?;

        tx.execute(
            "INSERT INTO tabs (
                id, workspace_id, kind, title, harness, acp_session_id,
                agent_status, prompt_count, status_updated_seq, status_updated_at_utc,
                holder_pid, created_at_utc, updated_at_utc
             ) VALUES (?1, ?2, 'agent', ?3, ?4, ?5, 'idle', 0, ?6, ?7, ?8, ?9, ?10)",
            params![
                tab_id.to_string(),
                workspace_id.to_string(),
                NEW_AGENT_TAB_TITLE,
                encode_harness_kind(harness),
                acp_session_id,
                initial_seq_i64,
                now.as_str(),
                holder_pid.map(HolderPid::as_raw),
                now.as_str(),
                now.as_str(),
            ],
        )
        .map_err(|source| DaemonError::Sqlite {
            context: "inserting agent tab row",
            source,
        })?;

        bump_workspace_updated_in_tx(&tx, workspace_id, now)?;
        let _ = advance_event_seq_in_tx(&tx, initial_seq)?;

        tx.commit().map_err(|source| DaemonError::Sqlite {
            context: "committing insert_agent_tab transaction",
            source,
        })?;

        Ok(PersistedTab {
            holder_pid,
            record: TabRecord {
                tab_id,
                workspace_id,
                title: NEW_AGENT_TAB_TITLE.to_owned(),
                details: TabDetails::Agent(AgentTabMeta {
                    harness,
                    acp_session_id: acp_session_id.map(str::to_owned),
                    status: ActivityStatus::Idle,
                    prompt_count: 0,
                    status_updated_seq: initial_seq,
                    status_updated_at_utc: now.clone(),
                }),
                created_at_utc: now.clone(),
                updated_at_utc: now.clone(),
            },
        })
    }

    /// Updates a `Terminal` tab's window title (such as after an `OSC 0` or `OSC 2` sequence)
    /// and bumps its parent workspace's `updated_at_utc`.
    pub fn update_terminal_tab_title(
        &mut self,
        tab_id: TabId,
        title: &str,
        updated_at_utc: &UtcTimestamp,
    ) -> Result<PersistedTab, DaemonError> {
        self.update_terminal_tab_title_inner(tab_id, title, updated_at_utc, None)
    }

    /// Atomically updates a `Terminal` tab's window title, bumps its parent workspace's
    /// `updated_at_utc`, and advances `meta.last_event_seq` to `event_seq`.
    pub fn update_terminal_tab_title_with_event_seq(
        &mut self,
        tab_id: TabId,
        title: &str,
        updated_at_utc: &UtcTimestamp,
        event_seq: SeqNo,
    ) -> Result<PersistedTab, DaemonError> {
        self.update_terminal_tab_title_inner(tab_id, title, updated_at_utc, Some(event_seq))
    }

    fn update_terminal_tab_title_inner(
        &mut self,
        tab_id: TabId,
        title: &str,
        updated_at_utc: &UtcTimestamp,
        event_seq: Option<SeqNo>,
    ) -> Result<PersistedTab, DaemonError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|source| DaemonError::Sqlite {
                context: "beginning update_terminal_tab_title transaction",
                source,
            })?;

        let existing = get_tab_in_conn(&tx, tab_id)?.ok_or(DaemonError::TabNotFound { tab_id })?;
        if !matches!(existing.record.details, TabDetails::Terminal) {
            return Err(DaemonError::TabKindMismatch {
                tab_id,
                expected: "terminal",
                actual: "agent".to_owned(),
            });
        }

        let effective_updated = existing
            .record
            .updated_at_utc
            .clone()
            .max(updated_at_utc.clone());

        tx.execute(
            "UPDATE tabs SET title = ?2, updated_at_utc = ?3 WHERE id = ?1",
            params![tab_id.to_string(), title, effective_updated.as_str()],
        )
        .map_err(|source| DaemonError::Sqlite {
            context: "updating terminal tab title",
            source,
        })?;

        bump_workspace_updated_in_tx(&tx, existing.record.workspace_id, &effective_updated)?;
        if let Some(seq) = event_seq {
            let _ = advance_event_seq_in_tx(&tx, seq)?;
        }

        tx.commit().map_err(|source| DaemonError::Sqlite {
            context: "committing update_terminal_tab_title transaction",
            source,
        })?;

        Ok(PersistedTab {
            holder_pid: existing.holder_pid,
            record: TabRecord {
                title: title.to_owned(),
                updated_at_utc: effective_updated,
                ..existing.record
            },
        })
    }

    /// Updates the detached `holder_pid` recorded for an open `Terminal` or `Agent` tab.
    pub fn update_tab_holder_pid(
        &mut self,
        tab_id: TabId,
        holder_pid: Option<HolderPid>,
        updated_at_utc: &UtcTimestamp,
    ) -> Result<PersistedTab, DaemonError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|source| DaemonError::Sqlite {
                context: "beginning update_tab_holder_pid transaction",
                source,
            })?;

        let existing = get_tab_in_conn(&tx, tab_id)?.ok_or(DaemonError::TabNotFound { tab_id })?;
        let effective_updated = existing
            .record
            .updated_at_utc
            .clone()
            .max(updated_at_utc.clone());

        tx.execute(
            "UPDATE tabs SET holder_pid = ?2, updated_at_utc = ?3 WHERE id = ?1",
            params![
                tab_id.to_string(),
                holder_pid.map(HolderPid::as_raw),
                effective_updated.as_str(),
            ],
        )
        .map_err(|source| DaemonError::Sqlite {
            context: "updating tab holder_pid",
            source,
        })?;

        bump_workspace_updated_in_tx(&tx, existing.record.workspace_id, &effective_updated)?;

        tx.commit().map_err(|source| DaemonError::Sqlite {
            context: "committing update_tab_holder_pid transaction",
            source,
        })?;

        Ok(PersistedTab {
            holder_pid,
            record: TabRecord {
                updated_at_utc: effective_updated,
                ..existing.record
            },
        })
    }

    /// Persists an `Agent` tab's updated header, session identifier, prompt count, and activity status,
    /// enforcing identical progression invariants to `atc_protocol::apply_event`.
    pub fn update_agent_tab(
        &mut self,
        tab_id: TabId,
        update: &AgentTabUpdate<'_>,
    ) -> Result<PersistedTab, DaemonError> {
        if (update.prompt_count == 0) != (update.status == ActivityStatus::Idle) {
            return Err(DaemonError::InvalidPersistedProtocolValue {
                context: "validating AgentTabUpdate activity status",
                source: atc_protocol::ReducerError::InvalidActivityState {
                    tab_id,
                    prompt_count: update.prompt_count,
                    status: update.status,
                }
                .into(),
            });
        }
        if update.prompt_count == 0 && update.title != NEW_AGENT_TAB_TITLE {
            return Err(DaemonError::InvalidPersistedProtocolValue {
                context: "validating AgentTabUpdate idle title",
                source: atc_protocol::ReducerError::InvalidIdleAgentTitle { tab_id }.into(),
            });
        }

        let prompt_count_i64 = u64_to_sqlite_i64("prompt_count", update.prompt_count)?;
        let status_seq_i64 =
            u64_to_sqlite_i64("status_updated_seq", update.status_updated_seq.get())?;

        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|source| DaemonError::Sqlite {
                context: "beginning update_agent_tab transaction",
                source,
            })?;

        let existing = get_tab_in_conn(&tx, tab_id)?.ok_or(DaemonError::TabNotFound { tab_id })?;
        let TabDetails::Agent(old_meta) = &existing.record.details else {
            return Err(DaemonError::TabKindMismatch {
                tab_id,
                expected: "agent",
                actual: "terminal".to_owned(),
            });
        };

        if update.prompt_count < old_meta.prompt_count {
            return Err(DaemonError::InvalidPersistedProtocolValue {
                context: "validating AgentTabUpdate prompt_count progression",
                source: atc_protocol::ReducerError::InvalidPromptCountProgression { tab_id }.into(),
            });
        }
        if update.status_updated_seq < old_meta.status_updated_seq
            || (update.status != old_meta.status
                && update.status_updated_seq <= old_meta.status_updated_seq)
        {
            return Err(DaemonError::InvalidPersistedProtocolValue {
                context: "validating AgentTabUpdate status_updated_seq progression",
                source: atc_protocol::ReducerError::InvalidStatusSequenceProgression {
                    tab_id,
                    previous: old_meta.status_updated_seq,
                    next: update.status_updated_seq,
                }
                .into(),
            });
        }

        let effective_status_updated_at = old_meta
            .status_updated_at_utc
            .clone()
            .max(update.status_updated_at_utc.clone());
        let effective_updated_at = existing
            .record
            .updated_at_utc
            .clone()
            .max(update.updated_at_utc.clone());

        tx.execute(
            "UPDATE tabs
             SET title = ?2,
                 acp_session_id = ?3,
                 agent_status = ?4,
                 prompt_count = ?5,
                 status_updated_seq = ?6,
                 status_updated_at_utc = ?7,
                 updated_at_utc = ?8
             WHERE id = ?1",
            params![
                tab_id.to_string(),
                update.title,
                update.acp_session_id,
                encode_activity_status(update.status),
                prompt_count_i64,
                status_seq_i64,
                effective_status_updated_at.as_str(),
                effective_updated_at.as_str(),
            ],
        )
        .map_err(|source| DaemonError::Sqlite {
            context: "updating agent tab row",
            source,
        })?;

        bump_workspace_updated_in_tx(&tx, existing.record.workspace_id, &effective_updated_at)?;
        let _ = advance_event_seq_in_tx(&tx, update.status_updated_seq)?;

        tx.commit().map_err(|source| DaemonError::Sqlite {
            context: "committing update_agent_tab transaction",
            source,
        })?;

        let harness = old_meta.harness;
        Ok(PersistedTab {
            holder_pid: existing.holder_pid,
            record: TabRecord {
                tab_id,
                workspace_id: existing.record.workspace_id,
                title: update.title.to_owned(),
                details: TabDetails::Agent(AgentTabMeta {
                    harness,
                    acp_session_id: update.acp_session_id.map(str::to_owned),
                    status: update.status,
                    prompt_count: update.prompt_count,
                    status_updated_seq: update.status_updated_seq,
                    status_updated_at_utc: effective_status_updated_at,
                }),
                created_at_utc: existing.record.created_at_utc,
                updated_at_utc: effective_updated_at,
            },
        })
    }

    /// Fetches one persisted tab by [`TabId`].
    pub fn get_tab(&self, tab_id: TabId) -> Result<Option<PersistedTab>, DaemonError> {
        get_tab_in_conn(&self.conn, tab_id)
    }

    /// Lists all persisted open tabs ordered deterministically by `(created_at_utc ASC, id ASC)`.
    pub fn list_tabs(&self) -> Result<Vec<PersistedTab>, DaemonError> {
        list_tabs_in_conn(&self.conn)
    }

    /// Removes `tab_id` from `tabs` without altering its parent workspace's `updated_at_utc`.
    pub fn delete_tab(&mut self, tab_id: TabId) -> Result<(), DaemonError> {
        self.delete_tab_inner(tab_id, None)
    }

    /// Atomically removes `tab_id` from `tabs` and advances `meta.last_event_seq` to `event_seq`
    /// within one `IMMEDIATE` transaction.
    pub fn delete_tab_with_event_seq(
        &mut self,
        tab_id: TabId,
        event_seq: SeqNo,
    ) -> Result<(), DaemonError> {
        self.delete_tab_inner(tab_id, Some(event_seq))
    }

    fn delete_tab_inner(
        &mut self,
        tab_id: TabId,
        event_seq: Option<SeqNo>,
    ) -> Result<(), DaemonError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|source| DaemonError::Sqlite {
                context: "beginning delete_tab transaction",
                source,
            })?;

        let deleted = tx
            .execute("DELETE FROM tabs WHERE id = ?1", params![
                tab_id.to_string()
            ])
            .map_err(|source| DaemonError::Sqlite {
                context: "deleting tab row",
                source,
            })?;

        if deleted == 0 {
            return Err(DaemonError::TabNotFound { tab_id });
        }
        if let Some(seq) = event_seq {
            let _ = advance_event_seq_in_tx(&tx, seq)?;
        }

        tx.commit().map_err(|source| DaemonError::Sqlite {
            context: "committing delete_tab transaction",
            source,
        })?;
        Ok(())
    }

    /// Reconstructs and validates a [`SequencedSnapshot`] from SQLite inside one consistent read transaction.
    pub fn load_sequenced_snapshot(
        &mut self,
        configured_harnesses: &[HarnessKind],
    ) -> Result<SequencedSnapshot, DaemonError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .map_err(|source| DaemonError::Sqlite {
                context: "beginning snapshot reconstruction read transaction",
                source,
            })?;
        let stored_seq = read_stored_event_seq_in_conn(&tx)?;
        let workspaces = list_workspaces_in_conn(&tx)?
            .into_iter()
            .map(|ws| ws.record)
            .collect();
        let tabs = list_tabs_in_conn(&tx)?
            .into_iter()
            .map(|tab| tab.record)
            .collect();
        tx.commit().map_err(|source| DaemonError::Sqlite {
            context: "finishing snapshot reconstruction read transaction",
            source,
        })?;
        build_sequenced_snapshot(configured_harnesses, workspaces, tabs, stored_seq)
    }

    /// Reconstructs and validates the current [`DaemonSnapshot`] from SQLite inside one consistent read transaction.
    pub fn load_daemon_snapshot(
        &mut self,
        configured_harnesses: &[HarnessKind],
    ) -> Result<DaemonSnapshot, DaemonError> {
        let (_, snapshot) = self
            .load_sequenced_snapshot(configured_harnesses)?
            .into_parts();
        Ok(snapshot)
    }

    #[cfg(test)]
    fn raw_connection(&self) -> &Connection {
        &self.conn
    }
}

fn initialize_connection(conn: &mut Connection, require_wal: bool) -> Result<(), DaemonError> {
    conn.busy_timeout(SQLITE_BUSY_TIMEOUT)
        .map_err(|source| DaemonError::Sqlite {
            context: "configuring SQLite busy_timeout",
            source,
        })?;

    let mode: String = conn
        .query_row("PRAGMA journal_mode = WAL;", [], |row| row.get(0))
        .map_err(|source| DaemonError::Sqlite {
            context: "setting PRAGMA journal_mode = WAL",
            source,
        })?;
    if require_wal && !mode.eq_ignore_ascii_case("wal") {
        return Err(DaemonError::CorruptPersistedState {
            context: "enabling SQLite WAL journal mode",
            detail: format!("expected journal_mode 'wal', got '{mode}'"),
        });
    }

    conn.execute_batch("PRAGMA synchronous = NORMAL; PRAGMA foreign_keys = ON;")
        .map_err(|source| DaemonError::Sqlite {
            context: "configuring SQLite synchronous and foreign_keys pragmas",
            source,
        })?;

    let fk_enabled: i64 = conn
        .query_row("PRAGMA foreign_keys;", [], |row| row.get(0))
        .map_err(|source| DaemonError::Sqlite {
            context: "verifying PRAGMA foreign_keys",
            source,
        })?;
    if fk_enabled != 1 {
        return Err(DaemonError::CorruptPersistedState {
            context: "verifying PRAGMA foreign_keys",
            detail: format!("expected foreign_keys = 1, got {fk_enabled}"),
        });
    }

    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|source| DaemonError::Sqlite {
            context: "beginning schema initialization transaction",
            source,
        })?;

    let raw_version: i32 = tx
        .query_row("PRAGMA user_version;", [], |row| row.get(0))
        .map_err(|source| DaemonError::Sqlite {
            context: "reading PRAGMA user_version",
            source,
        })?;

    match raw_version {
        0 => {
            tx.execute_batch(SCHEMA_V1_DDL)
                .map_err(|source| DaemonError::Sqlite {
                    context: "initializing state.db schema version 1",
                    source,
                })?;
        },
        v if u32::try_from(v) == Ok(SCHEMA_VERSION) => {
            let table_count: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM sqlite_master
                     WHERE type = 'table' AND name IN ('meta', 'workspaces', 'tabs')",
                    [],
                    |row| row.get(0),
                )
                .map_err(|source| DaemonError::Sqlite {
                    context: "verifying schema version 1 tables",
                    source,
                })?;
            if table_count != 3 {
                return Err(DaemonError::CorruptPersistedState {
                    context: "verifying schema version 1 tables",
                    detail: format!(
                        "user_version is {SCHEMA_VERSION} but found {table_count} of 3 required tables"
                    ),
                });
            }
        },
        other => {
            return Err(DaemonError::UnsupportedSchemaVersion {
                found: other,
                supported: SCHEMA_VERSION,
            });
        },
    }

    tx.commit().map_err(|source| DaemonError::Sqlite {
        context: "committing schema initialization transaction",
        source,
    })?;
    Ok(())
}

fn validate_db_parent_path(db_path: &Path) -> Result<&Path, DaemonError> {
    if !db_path.is_absolute() {
        return Err(DaemonError::InvalidConfig {
            reason: format!(
                "state database path '{}' must be an absolute path",
                db_path.display()
            ),
        });
    }
    db_path
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .ok_or_else(|| DaemonError::InvalidConfig {
            reason: format!(
                "state database path '{}' has no parent directory",
                db_path.display()
            ),
        })
}

fn lock_verified_state_parent(parent_dir: &Path, db_path: &Path) -> Result<fs::File, DaemonError> {
    let parent_meta = fs::symlink_metadata(parent_dir).map_err(|source| DaemonError::PathIo {
        context: "inspecting state database parent directory",
        path: parent_dir.to_path_buf(),
        source,
    })?;
    if parent_meta.file_type().is_symlink() {
        return Err(DaemonError::SymlinkStatePath {
            path: parent_dir.to_path_buf(),
        });
    }
    if !parent_meta.file_type().is_dir() {
        return Err(DaemonError::StatePathNotDirectory {
            path: parent_dir.to_path_buf(),
        });
    }

    let expected_uid = nix::unistd::Uid::effective().as_raw();
    let actual_uid = parent_meta.uid();
    let actual_mode = parent_meta.mode() & 0o777;
    if actual_uid != expected_uid || (actual_mode & 0o077) != 0 {
        return Err(DaemonError::InsecureStateParentDir {
            db_path: db_path.to_path_buf(),
            parent_dir: parent_dir.to_path_buf(),
            expected_uid,
            actual_uid,
            actual_mode,
        });
    }

    let dir_file = fs::File::open(parent_dir).map_err(|source| DaemonError::PathIo {
        context: "opening state database parent directory for synchronization",
        path: parent_dir.to_path_buf(),
        source,
    })?;
    dir_file.lock().map_err(|source| DaemonError::PathIo {
        context: "locking state database parent directory",
        path: parent_dir.to_path_buf(),
        source,
    })?;

    let locked_meta = dir_file.metadata().map_err(|source| DaemonError::PathIo {
        context: "verifying locked state database parent directory",
        path: parent_dir.to_path_buf(),
        source,
    })?;
    if !locked_meta.file_type().is_dir() {
        return Err(DaemonError::StatePathNotDirectory {
            path: parent_dir.to_path_buf(),
        });
    }
    if locked_meta.dev() != parent_meta.dev() || locked_meta.ino() != parent_meta.ino() {
        return Err(DaemonError::SymlinkStatePath {
            path: parent_dir.to_path_buf(),
        });
    }
    let locked_uid = locked_meta.uid();
    let locked_mode = locked_meta.mode() & 0o777;
    if locked_uid != expected_uid || (locked_mode & 0o077) != 0 {
        return Err(DaemonError::InsecureStateParentDir {
            db_path: db_path.to_path_buf(),
            parent_dir: parent_dir.to_path_buf(),
            expected_uid,
            actual_uid: locked_uid,
            actual_mode: locked_mode,
        });
    }

    Ok(dir_file)
}

fn reject_symlink_or_non_regular_db_file(db_path: &Path) -> Result<(), DaemonError> {
    match fs::symlink_metadata(db_path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(DaemonError::SymlinkStatePath {
                    path: db_path.to_path_buf(),
                });
            }
            if !meta.file_type().is_file() {
                return Err(DaemonError::StateDbPathNotRegularFile {
                    path: db_path.to_path_buf(),
                });
            }
            Ok(())
        },
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(source) => Err(DaemonError::PathIo {
            context: "inspecting state.db path metadata",
            path: db_path.to_path_buf(),
            source,
        }),
    }
}

fn reject_symlink_if_exists(path: &Path) -> Result<(), DaemonError> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_symlink() => Err(DaemonError::SymlinkStatePath {
            path: path.to_path_buf(),
        }),
        Ok(_) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(source) => Err(DaemonError::PathIo {
            context: "inspecting SQLite sidecar path metadata",
            path: path.to_path_buf(),
            source,
        }),
    }
}

fn purge_directory_contents(dir: &Path) -> Result<usize, DaemonError> {
    let meta = fs::symlink_metadata(dir).map_err(|source| DaemonError::PathIo {
        context: "inspecting runtime state directory before reboot purge",
        path: dir.to_path_buf(),
        source,
    })?;
    if meta.file_type().is_symlink() {
        return Err(DaemonError::SymlinkStatePath {
            path: dir.to_path_buf(),
        });
    }
    if !meta.file_type().is_dir() {
        return Err(DaemonError::StatePathNotDirectory {
            path: dir.to_path_buf(),
        });
    }

    let entries = fs::read_dir(dir).map_err(|source| DaemonError::PathIo {
        context: "reading runtime state directory during reboot purge",
        path: dir.to_path_buf(),
        source,
    })?;

    let mut removed = 0_usize;
    for entry_res in entries {
        let entry = entry_res.map_err(|source| DaemonError::PathIo {
            context: "iterating runtime state directory entry during reboot purge",
            path: dir.to_path_buf(),
            source,
        })?;
        let child_path = entry.path();
        let file_type = entry.file_type().map_err(|source| DaemonError::PathIo {
            context: "inspecting child entry file type during reboot purge",
            path: child_path.clone(),
            source,
        })?;

        let remove_res = if file_type.is_symlink() || !file_type.is_dir() {
            fs::remove_file(&child_path)
        } else {
            fs::remove_dir_all(&child_path)
        };

        match remove_res {
            Ok(()) => removed += 1,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {},
            Err(source) => {
                return Err(DaemonError::PathIo {
                    context: "removing stale prior-boot entry",
                    path: child_path,
                    source,
                });
            },
        }
    }

    Ok(removed)
}

fn query_row_count(conn: &Connection, sql: &'static str) -> Result<usize, DaemonError> {
    let raw: i64 = conn
        .query_row(sql, [], |row| row.get(0))
        .map_err(|source| DaemonError::Sqlite {
            context: "counting persisted rows",
            source,
        })?;
    usize::try_from(raw).map_err(|_| DaemonError::CorruptPersistedState {
        context: "counting persisted rows",
        detail: format!("negative row count {raw}"),
    })
}

fn ensure_workspace_exists_and_tab_absent(
    conn: &Connection,
    workspace_id: WorkspaceId,
    tab_id: TabId,
) -> Result<(), DaemonError> {
    let ws_exists: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM workspaces WHERE id = ?1",
            params![workspace_id.to_string()],
            |row| row.get(0),
        )
        .optional()
        .map_err(|source| DaemonError::Sqlite {
            context: "verifying workspace existence for tab insertion",
            source,
        })?;
    if ws_exists.is_none() {
        return Err(DaemonError::WorkspaceNotFound { workspace_id });
    }

    let tab_exists: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM tabs WHERE id = ?1",
            params![tab_id.to_string()],
            |row| row.get(0),
        )
        .optional()
        .map_err(|source| DaemonError::Sqlite {
            context: "checking duplicate tab id before insertion",
            source,
        })?;
    if tab_exists.is_some() {
        return Err(DaemonError::DuplicateTabId { tab_id });
    }
    Ok(())
}

fn bump_workspace_updated_in_tx(
    conn: &Connection,
    workspace_id: WorkspaceId,
    updated_at_utc: &UtcTimestamp,
) -> Result<(), DaemonError> {
    let affected = conn
        .execute(
            "UPDATE workspaces SET updated_at_utc = MAX(updated_at_utc, ?2) WHERE id = ?1",
            params![workspace_id.to_string(), updated_at_utc.as_str()],
        )
        .map_err(|source| DaemonError::Sqlite {
            context: "advancing parent workspace updated_at_utc",
            source,
        })?;
    if affected == 0 {
        return Err(DaemonError::WorkspaceNotFound { workspace_id });
    }
    Ok(())
}

fn advance_event_seq_in_tx(conn: &Connection, candidate: SeqNo) -> Result<SeqNo, DaemonError> {
    let current = read_stored_event_seq_in_conn(conn)?;
    let next = current.max(candidate);
    conn.execute(
        "INSERT INTO meta (key, value) VALUES (?1, ?2)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        params![META_KEY_LAST_EVENT_SEQ, next.get().to_string()],
    )
    .map_err(|source| DaemonError::Sqlite {
        context: "updating meta.last_event_seq",
        source,
    })?;
    Ok(next)
}

fn read_stored_event_seq_in_conn(conn: &Connection) -> Result<SeqNo, DaemonError> {
    let raw: Option<String> = conn
        .query_row(
            "SELECT value FROM meta WHERE key = ?1",
            params![META_KEY_LAST_EVENT_SEQ],
            |row| row.get(0),
        )
        .optional()
        .map_err(|source| DaemonError::Sqlite {
            context: "reading meta.last_event_seq",
            source,
        })?;

    match raw {
        Some(val) => {
            let parsed = val
                .parse::<u64>()
                .map_err(|err| DaemonError::CorruptPersistedState {
                    context: "parsing meta.last_event_seq",
                    detail: format!("invalid unsigned 64-bit integer '{val}': {err}"),
                })?;
            Ok(SeqNo::new(parsed))
        },
        None => Ok(SeqNo::ZERO),
    }
}

fn list_workspaces_in_conn(conn: &Connection) -> Result<Vec<PersistedWorkspace>, DaemonError> {
    let mut stmt = conn
        .prepare(
            "SELECT id, path, sub_path, created_at_utc, updated_at_utc
             FROM workspaces
             ORDER BY created_at_utc ASC, id ASC",
        )
        .map_err(|source| DaemonError::Sqlite {
            context: "preparing list_workspaces query",
            source,
        })?;

    let rows = stmt
        .query_map([], RawWorkspaceRow::from_row)
        .map_err(|source| DaemonError::Sqlite {
            context: "executing list_workspaces query",
            source,
        })?;

    let mut out = Vec::new();
    for row_res in rows {
        let raw = row_res.map_err(|source| DaemonError::Sqlite {
            context: "reading workspace row",
            source,
        })?;
        out.push(raw.into_persisted()?);
    }
    Ok(out)
}

fn list_tabs_in_conn(conn: &Connection) -> Result<Vec<PersistedTab>, DaemonError> {
    let mut stmt = conn
        .prepare(
            "SELECT id, workspace_id, kind, title, harness, acp_session_id,
                    agent_status, prompt_count, status_updated_seq, status_updated_at_utc,
                    holder_pid, created_at_utc, updated_at_utc
             FROM tabs
             ORDER BY created_at_utc ASC, id ASC",
        )
        .map_err(|source| DaemonError::Sqlite {
            context: "preparing list_tabs query",
            source,
        })?;

    let rows = stmt
        .query_map([], RawTabRow::from_row)
        .map_err(|source| DaemonError::Sqlite {
            context: "executing list_tabs query",
            source,
        })?;

    let mut out = Vec::new();
    for row_res in rows {
        let raw = row_res.map_err(|source| DaemonError::Sqlite {
            context: "reading tab row",
            source,
        })?;
        out.push(raw.into_persisted()?);
    }
    Ok(out)
}

fn get_tab_in_conn(conn: &Connection, tab_id: TabId) -> Result<Option<PersistedTab>, DaemonError> {
    let raw = conn
        .query_row(
            "SELECT id, workspace_id, kind, title, harness, acp_session_id,
                    agent_status, prompt_count, status_updated_seq, status_updated_at_utc,
                    holder_pid, created_at_utc, updated_at_utc
             FROM tabs WHERE id = ?1",
            params![tab_id.to_string()],
            RawTabRow::from_row,
        )
        .optional()
        .map_err(|source| DaemonError::Sqlite {
            context: "querying tab by id",
            source,
        })?;
    raw.map(RawTabRow::into_persisted).transpose()
}

const fn encode_harness_kind(harness: HarnessKind) -> &'static str {
    match harness {
        HarnessKind::Agy => "agy",
        HarnessKind::Opencode => "opencode",
    }
}

fn decode_harness_kind(raw: &str) -> Result<HarnessKind, DaemonError> {
    match raw {
        "agy" => Ok(HarnessKind::Agy),
        "opencode" => Ok(HarnessKind::Opencode),
        other => Err(DaemonError::CorruptPersistedState {
            context: "decoding tabs.harness",
            detail: format!("unknown harness '{other}'"),
        }),
    }
}

const fn encode_activity_status(status: ActivityStatus) -> &'static str {
    match status {
        ActivityStatus::Idle => "idle",
        ActivityStatus::Working => "working",
        ActivityStatus::Done => "done",
        ActivityStatus::NeedsInput => "needs_input",
    }
}

fn decode_activity_status(raw: &str) -> Result<ActivityStatus, DaemonError> {
    match raw {
        "idle" => Ok(ActivityStatus::Idle),
        "working" => Ok(ActivityStatus::Working),
        "done" => Ok(ActivityStatus::Done),
        "needs_input" => Ok(ActivityStatus::NeedsInput),
        other => Err(DaemonError::CorruptPersistedState {
            context: "decoding tabs.agent_status",
            detail: format!("unknown agent_status '{other}'"),
        }),
    }
}

fn u64_to_sqlite_i64(field: &'static str, value: u64) -> Result<i64, DaemonError> {
    i64::try_from(value).map_err(|_| DaemonError::CorruptPersistedState {
        context: field,
        detail: format!("unsigned integer {value} exceeds SQLite 64-bit signed INTEGER maximum"),
    })
}

fn sqlite_i64_to_u64(field: &'static str, value: i64) -> Result<u64, DaemonError> {
    u64::try_from(value).map_err(|_| DaemonError::CorruptPersistedState {
        context: field,
        detail: format!("expected non-negative SQLite INTEGER, found {value}"),
    })
}

struct RawWorkspaceRow {
    id: String,
    path: String,
    sub_path: String,
    created_at_utc: String,
    updated_at_utc: String,
}

impl RawWorkspaceRow {
    fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(0)?,
            path: row.get(1)?,
            sub_path: row.get(2)?,
            created_at_utc: row.get(3)?,
            updated_at_utc: row.get(4)?,
        })
    }

    fn into_persisted(self) -> Result<PersistedWorkspace, DaemonError> {
        let workspace_id = WorkspaceId::try_new(&self.id).map_err(|source| {
            DaemonError::InvalidPersistedProtocolValue {
                context: "parsing workspaces.id",
                source,
            }
        })?;
        let canonical_path = CanonicalWorkspacePath::try_new(&self.path)?;
        let sub_path = HomeSubPath::try_new(&self.sub_path).map_err(|source| {
            DaemonError::InvalidPersistedProtocolValue {
                context: "parsing workspaces.sub_path",
                source,
            }
        })?;
        let created_at_utc = UtcTimestamp::try_new(&self.created_at_utc).map_err(|source| {
            DaemonError::InvalidPersistedProtocolValue {
                context: "parsing workspaces.created_at_utc",
                source,
            }
        })?;
        let updated_at_utc = UtcTimestamp::try_new(&self.updated_at_utc).map_err(|source| {
            DaemonError::InvalidPersistedProtocolValue {
                context: "parsing workspaces.updated_at_utc",
                source,
            }
        })?;

        Ok(PersistedWorkspace {
            canonical_path,
            record: WorkspaceRecord {
                workspace_id,
                sub_path,
                git_summary: None,
                created_at_utc,
                updated_at_utc,
            },
        })
    }
}

struct RawTabRow {
    id: String,
    workspace_id: String,
    kind: String,
    title: String,
    harness: Option<String>,
    acp_session_id: Option<String>,
    agent_status: Option<String>,
    prompt_count: Option<i64>,
    status_updated_seq: Option<i64>,
    status_updated_at_utc: Option<String>,
    holder_pid: Option<i64>,
    created_at_utc: String,
    updated_at_utc: String,
}

impl RawTabRow {
    fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(0)?,
            workspace_id: row.get(1)?,
            kind: row.get(2)?,
            title: row.get(3)?,
            harness: row.get(4)?,
            acp_session_id: row.get(5)?,
            agent_status: row.get(6)?,
            prompt_count: row.get(7)?,
            status_updated_seq: row.get(8)?,
            status_updated_at_utc: row.get(9)?,
            holder_pid: row.get(10)?,
            created_at_utc: row.get(11)?,
            updated_at_utc: row.get(12)?,
        })
    }

    fn into_persisted(self) -> Result<PersistedTab, DaemonError> {
        let tab_id = TabId::try_new(&self.id).map_err(|source| {
            DaemonError::InvalidPersistedProtocolValue {
                context: "parsing tabs.id",
                source,
            }
        })?;
        let workspace_id = WorkspaceId::try_new(&self.workspace_id).map_err(|source| {
            DaemonError::InvalidPersistedProtocolValue {
                context: "parsing tabs.workspace_id",
                source,
            }
        })?;
        let holder_pid = self
            .holder_pid
            .map(HolderPid::try_from_sqlite_i64)
            .transpose()?;
        let created_at_utc = UtcTimestamp::try_new(&self.created_at_utc).map_err(|source| {
            DaemonError::InvalidPersistedProtocolValue {
                context: "parsing tabs.created_at_utc",
                source,
            }
        })?;
        let updated_at_utc = UtcTimestamp::try_new(&self.updated_at_utc).map_err(|source| {
            DaemonError::InvalidPersistedProtocolValue {
                context: "parsing tabs.updated_at_utc",
                source,
            }
        })?;

        let details = match self.kind.as_str() {
            "terminal" => {
                if self.harness.is_some()
                    || self.acp_session_id.is_some()
                    || self.agent_status.is_some()
                    || self.prompt_count.is_some()
                    || self.status_updated_seq.is_some()
                    || self.status_updated_at_utc.is_some()
                {
                    return Err(DaemonError::CorruptPersistedState {
                        context: "validating terminal tab row",
                        detail: format!("terminal tab '{tab_id}' carries non-NULL agent metadata"),
                    });
                }
                TabDetails::Terminal
            },
            "agent" => {
                let raw_harness =
                    self.harness
                        .ok_or_else(|| DaemonError::CorruptPersistedState {
                            context: "validating agent tab row",
                            detail: format!("agent tab '{tab_id}' is missing harness"),
                        })?;
                let harness = decode_harness_kind(&raw_harness)?;

                let raw_status =
                    self.agent_status
                        .ok_or_else(|| DaemonError::CorruptPersistedState {
                            context: "validating agent tab row",
                            detail: format!("agent tab '{tab_id}' is missing agent_status"),
                        })?;
                let status = decode_activity_status(&raw_status)?;

                let raw_prompt_count =
                    self.prompt_count
                        .ok_or_else(|| DaemonError::CorruptPersistedState {
                            context: "validating agent tab row",
                            detail: format!("agent tab '{tab_id}' is missing prompt_count"),
                        })?;
                let prompt_count = sqlite_i64_to_u64("tabs.prompt_count", raw_prompt_count)?;

                let raw_seq =
                    self.status_updated_seq
                        .ok_or_else(|| DaemonError::CorruptPersistedState {
                            context: "validating agent tab row",
                            detail: format!("agent tab '{tab_id}' is missing status_updated_seq"),
                        })?;
                let status_updated_seq =
                    SeqNo::new(sqlite_i64_to_u64("tabs.status_updated_seq", raw_seq)?);

                let raw_status_at = self.status_updated_at_utc.ok_or_else(|| {
                    DaemonError::CorruptPersistedState {
                        context: "validating agent tab row",
                        detail: format!("agent tab '{tab_id}' is missing status_updated_at_utc"),
                    }
                })?;
                let status_updated_at_utc =
                    UtcTimestamp::try_new(&raw_status_at).map_err(|source| {
                        DaemonError::InvalidPersistedProtocolValue {
                            context: "parsing tabs.status_updated_at_utc",
                            source,
                        }
                    })?;

                TabDetails::Agent(AgentTabMeta {
                    harness,
                    acp_session_id: self.acp_session_id,
                    status,
                    prompt_count,
                    status_updated_seq,
                    status_updated_at_utc,
                })
            },
            other => {
                return Err(DaemonError::CorruptPersistedState {
                    context: "decoding tabs.kind",
                    detail: format!("unknown tab kind '{other}'"),
                });
            },
        };

        Ok(PersistedTab {
            holder_pid,
            record: TabRecord {
                tab_id,
                workspace_id,
                title: self.title,
                details,
                created_at_utc,
                updated_at_utc,
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        atc_protocol::{AgentUpdate, DaemonEvent, PromptBlock, workspace_activity_status},
        std::sync::{Arc, Barrier},
    };

    fn make_temp_root(prefix: &str) -> Result<PathBuf, Box<dyn core::error::Error>> {
        let nanos = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let root =
            std::env::temp_dir().join(format!("atc-{prefix}-{}-{nanos}", std::process::id()));
        fs::create_dir_all(&root)?;
        Ok(root)
    }

    #[test]
    fn pure_newtypes_and_boot_classifier_enforce_spec_invariants()
    -> Result<(), Box<dyn core::error::Error>> {
        // 1. `CanonicalWorkspacePath` normalization and invalid-input rejection.
        let p = CanonicalWorkspacePath::try_new("/Users/alice/workspace/atc/")?;
        assert_eq!(p.as_str(), "/Users/alice/workspace/atc");
        assert_eq!(CanonicalWorkspacePath::try_new("/")?.as_str(), "/");

        for invalid in [
            "",
            "relative/workspace",
            "/Users/alice/./atc",
            "/Users/alice/../bob",
            "/Users/alice/\0atc",
        ] {
            assert!(
                matches!(
                    CanonicalWorkspacePath::try_new(invalid),
                    Err(DaemonError::InvalidCanonicalWorkspacePath { .. })
                ),
                "expected '{invalid:?}' to be rejected"
            );
        }

        // 2. `HolderPid` strictly positive 32-bit process IDs.
        let pid = HolderPid::try_new(42_123)?;
        assert_eq!(pid.as_raw(), 42_123);
        assert!(matches!(
            HolderPid::try_new(0),
            Err(DaemonError::InvalidHolderPid { raw: 0 })
        ));
        assert!(matches!(
            HolderPid::try_new(-1),
            Err(DaemonError::InvalidHolderPid { raw: -1 })
        ));
        assert!(matches!(
            HolderPid::try_from_sqlite_i64(i64::from(i32::MAX) + 1),
            Err(DaemonError::InvalidHolderPid { .. })
        ));

        // 3. Pure boot-transition classifier.
        let boot_a = BootId::try_new("boot-alpha-111")?;
        let boot_b = BootId::try_new("boot-beta-222")?;
        assert_eq!(
            classify_boot_transition(None, &boot_a),
            BootTransition::NewBoot {
                reason: NewBootReason::InitialBootRecord
            }
        );
        assert_eq!(
            classify_boot_transition(Some(&boot_a), &boot_a),
            BootTransition::SameBoot
        );
        assert_eq!(
            classify_boot_transition(Some(&boot_a), &boot_b),
            BootTransition::NewBoot {
                reason: NewBootReason::RebootDetected
            }
        );

        // 4. UUIDv4 and UTC clock helpers.
        let ws_a = generate_workspace_id();
        let ws_b = generate_workspace_id();
        assert_ne!(ws_a, ws_b);
        let tab_a = generate_tab_id();
        let tab_b = generate_tab_id();
        assert_ne!(tab_a, tab_b);
        let ts = current_utc_timestamp()?;
        assert_eq!(ts.as_str().len(), 24);

        // 5. Pure snapshot builder rejects orphan tabs and deduplicates harnesses.
        let t0 = UtcTimestamp::try_new("2026-12-30T18:00:00.000Z").expect("valid timestamp");
        let orphan_tab = TabRecord {
            tab_id: tab_a,
            workspace_id: ws_a,
            title: "Terminal".to_owned(),
            details: TabDetails::Terminal,
            created_at_utc: t0.clone(),
            updated_at_utc: t0,
        };
        assert!(matches!(
            build_sequenced_snapshot(
                &[HarnessKind::Agy, HarnessKind::Agy],
                Vec::new(),
                vec![orphan_tab],
                SeqNo::ZERO,
            ),
            Err(DaemonError::InvalidPersistedProtocolValue { .. })
        ));
        Ok(())
    }

    #[test]
    fn on_disk_sqlite_enforces_wal_0600_mode_symlink_guards_and_user_version()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = make_temp_root("store-wal")?;

        // 1. Insecure `0755` parent directory must be refused before opening SQLite.
        let open_dir = root.join("insecure");
        fs::create_dir_all(&open_dir)?;
        fs::set_permissions(&open_dir, fs::Permissions::from_mode(0o755))?;
        assert!(matches!(
            StateStore::open(&open_dir.join("state.db")),
            Err(DaemonError::InsecureStateParentDir { .. })
        ));

        // 2. Proper `0700` state directories enforce mode `0600`, WAL journal mode, and symlink guards.
        let paths = AtcdPaths::from_roots(root.clone(), root.join("cfg/atc"), root.join("st/atc"));
        paths.ensure_state_dirs()?;

        // Symlink at `state.db` must be rejected.
        let outside_file = root.join("outside.db");
        fs::write(&outside_file, b"")?;
        std::os::unix::fs::symlink(&outside_file, &paths.state_db_path)?;
        assert!(matches!(
            StateStore::open(&paths.state_db_path),
            Err(DaemonError::SymlinkStatePath { .. })
        ));
        fs::remove_file(&paths.state_db_path)?;

        // Directory at `state.db` must be rejected.
        fs::create_dir(&paths.state_db_path)?;
        assert!(matches!(
            StateStore::open(&paths.state_db_path),
            Err(DaemonError::StateDbPathNotRegularFile { .. })
        ));
        fs::remove_dir(&paths.state_db_path)?;

        let store = StateStore::open(&paths.state_db_path)?;
        assert_eq!(store.journal_mode()?.to_ascii_lowercase(), "wal");
        assert_eq!(store.schema_version()?, SCHEMA_VERSION);
        let db_mode = fs::symlink_metadata(&paths.state_db_path)?
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(db_mode, 0o600);
        drop(store);

        // Symlink at `state.db-wal` sidecar must also be rejected.
        let wal_path = PathBuf::from(format!("{}-wal", paths.state_db_path.display()));
        let _ = fs::remove_file(&wal_path);
        std::os::unix::fs::symlink(&outside_file, &wal_path)?;
        assert!(matches!(
            StateStore::open(&paths.state_db_path),
            Err(DaemonError::SymlinkStatePath { .. })
        ));
        fs::remove_file(&wal_path)?;

        // Future `PRAGMA user_version = 99` must fail closed with `UnsupportedSchemaVersion`.
        let raw_conn = Connection::open(&paths.state_db_path)?;
        raw_conn.execute_batch("PRAGMA user_version = 99;")?;
        drop(raw_conn);
        assert!(matches!(
            StateStore::open(&paths.state_db_path),
            Err(DaemonError::UnsupportedSchemaVersion {
                found: 99,
                supported: SCHEMA_VERSION,
            })
        ));

        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn workspaces_and_tabs_enforce_immutability_restrict_delete_and_reducer_parity()
    -> Result<(), Box<dyn core::error::Error>> {
        let mut store = StateStore::open_in_memory()?;

        // Steady state with 0 workspaces is valid.
        let empty = store.load_daemon_snapshot(&[HarnessKind::Agy, HarnessKind::Opencode])?;
        assert!(empty.workspaces.is_empty());
        assert!(empty.tabs.is_empty());
        assert_eq!(empty.configured_harnesses, vec![
            HarnessKind::Agy,
            HarnessKind::Opencode,
        ]);

        let ws_id = WorkspaceId::from_bytes([0x11; 16]);
        let canon = CanonicalWorkspacePath::try_new("/Users/alice/workspace/atc")?;
        let sub = HomeSubPath::try_new("workspace/atc")?;
        let t0 = UtcTimestamp::try_new("2026-12-30T18:00:00.000Z")?;
        let t1 = UtcTimestamp::try_new("2026-12-30T18:01:00.000Z")?;
        let t2 = UtcTimestamp::try_new("2026-12-30T18:02:00.000Z")?;
        let t3 = UtcTimestamp::try_new("2026-12-30T18:03:00.000Z")?;

        let persisted_ws = store.insert_workspace(ws_id, &canon, &sub, &t0)?;
        assert_eq!(persisted_ws.canonical_path, canon);
        assert_eq!(
            store.find_workspace_by_canonical_path(&canon)?,
            Some(persisted_ws.clone())
        );

        // Duplicate canonical path or duplicate sub_path must be rejected as `WorkspaceAlreadyOpen`.
        assert!(matches!(
            store.insert_workspace(
                WorkspaceId::from_bytes([0x22; 16]),
                &canon,
                &HomeSubPath::try_new("workspace/other")?,
                &t1,
            ),
            Err(DaemonError::WorkspaceAlreadyOpen {
                existing_workspace_id,
                ..
            }) if existing_workspace_id == ws_id
        ));

        // SQLite `BEFORE UPDATE` trigger forbids mutating `path`, `sub_path`, or `created_at_utc`.
        assert!(
            store
                .raw_connection()
                .execute(
                    "UPDATE workspaces SET path = '/Users/alice/workspace/mutated' WHERE id = ?1",
                    params![ws_id.to_string()],
                )
                .is_err()
        );
        assert!(
            store
                .raw_connection()
                .execute(
                    "UPDATE workspaces SET sub_path = 'workspace/mutated' WHERE id = ?1",
                    params![ws_id.to_string()],
                )
                .is_err()
        );

        // Mirror mutations into an in-memory `SequencedSnapshot` via `atc_protocol` reducer to verify exact parity.
        let mut expected_replica = SequencedSnapshot::try_new(SeqNo::ZERO, DaemonSnapshot {
            configured_harnesses: vec![HarnessKind::Agy, HarnessKind::Opencode],
            workspaces: Vec::new(),
            tabs: Vec::new(),
        })?;
        expected_replica.apply(SeqNo::new(1), &DaemonEvent::WorkspaceUpserted {
            workspace: persisted_ws.record.clone(),
        })?;

        let term_id = TabId::from_bytes([0xa1; 16]);
        let agent_id = TabId::from_bytes([0xa2; 16]);

        let term_tab = store.insert_terminal_tab(
            term_id,
            ws_id,
            "Terminal",
            Some(HolderPid::try_new(1001)?),
            &t1,
        )?;
        expected_replica.apply(SeqNo::new(2), &DaemonEvent::TabUpserted {
            tab: term_tab.record.clone(),
        })?;

        let agent_tab = store.insert_agent_tab(
            agent_id,
            ws_id,
            HarnessKind::Agy,
            Some("acp-sess-1"),
            Some(HolderPid::try_new(1002)?),
            SeqNo::new(3),
            &t1,
        )?;
        expected_replica.apply(SeqNo::new(3), &DaemonEvent::TabUpserted {
            tab: agent_tab.record.clone(),
        })?;

        // While open tabs exist, BOTH `delete_workspace` and raw SQL `DELETE FROM workspaces` (`ON DELETE RESTRICT`) fail!
        assert!(matches!(
            store.delete_workspace(ws_id),
            Err(DaemonError::WorkspaceHasOpenTabs {
                workspace_id,
                open_tabs: 2,
            }) if workspace_id == ws_id
        ));
        assert!(
            store
                .raw_connection()
                .execute("DELETE FROM workspaces WHERE id = ?1", params![
                    ws_id.to_string()
                ],)
                .is_err(),
            "SQLite ON DELETE RESTRICT foreign key must block raw workspace deletion"
        );

        // SQLite `tabs` trigger and CHECK constraints forbid mutating `kind`/`harness` or invalid idle agent titles.
        assert!(
            store
                .raw_connection()
                .execute(
                    "UPDATE tabs SET harness = 'opencode' WHERE id = ?1",
                    params![agent_id.to_string()],
                )
                .is_err()
        );
        assert!(
            store
                .raw_connection()
                .execute(
                    "UPDATE tabs SET title = 'Renamed while idle' WHERE id = ?1",
                    params![agent_id.to_string()],
                )
                .is_err()
        );
        // Raw agent inserts missing `harness`, missing `agent_status`, or missing both must fail `CHECK`.
        for (bad_id, bad_harness, bad_status) in [
            (TabId::from_bytes([0xe1; 16]), None, Some("idle")),
            (TabId::from_bytes([0xe2; 16]), Some("agy"), None),
            (TabId::from_bytes([0xe3; 16]), None, None),
        ] {
            assert!(
                store
                    .raw_connection()
                    .execute(
                        "INSERT INTO tabs (
                            id, workspace_id, kind, title, harness, acp_session_id,
                            agent_status, prompt_count, status_updated_seq, status_updated_at_utc,
                            holder_pid, created_at_utc, updated_at_utc
                         ) VALUES (?1, ?2, 'agent', 'New agent', ?3, NULL, ?4, 0, 1, ?5, NULL, ?5, ?5)",
                        params![
                            bad_id.to_string(),
                            ws_id.to_string(),
                            bad_harness,
                            bad_status,
                            t1.as_str(),
                        ],
                    )
                    .is_err(),
                "expected SQLite CHECK to reject raw agent tab with harness={bad_harness:?}, agent_status={bad_status:?}"
            );
        }

        // Update terminal title (OSC 0/2), start and finish an agent prompt turn, and remove the terminal tab.
        let renamed_term =
            store.update_terminal_tab_title(term_id, "zsh — ~/workspace/atc", &t2)?;
        expected_replica.apply(SeqNo::new(4), &DaemonEvent::TabUpserted {
            tab: renamed_term.record,
        })?;

        expected_replica.apply(SeqNo::new(5), &DaemonEvent::AgentUpdated {
            tab_id: agent_id,
            updated_at_utc: t2.clone(),
            update: AgentUpdate::TurnStarted {
                entry_id: "p1".to_owned(),
                blocks: vec![PromptBlock::Text {
                    text: "Implement SQLite WAL persistence".to_owned(),
                }],
                submitted_at_utc: t2.clone(),
            },
        })?;
        store.update_agent_tab(agent_id, &AgentTabUpdate {
            title: "Implement SQLite WAL persistence",
            acp_session_id: Some("acp-sess-1"),
            status: ActivityStatus::Working,
            prompt_count: 1,
            status_updated_seq: SeqNo::new(5),
            status_updated_at_utc: &t2,
            updated_at_utc: &t2,
        })?;

        expected_replica.apply(SeqNo::new(6), &DaemonEvent::AgentUpdated {
            tab_id: agent_id,
            updated_at_utc: t3.clone(),
            update: AgentUpdate::TurnFinished,
        })?;
        store.update_agent_tab(agent_id, &AgentTabUpdate {
            title: "Implement SQLite WAL persistence",
            acp_session_id: Some("acp-sess-1"),
            status: ActivityStatus::Done,
            prompt_count: 1,
            status_updated_seq: SeqNo::new(6),
            status_updated_at_utc: &t3,
            updated_at_utc: &t3,
        })?;

        store.delete_tab(term_id)?;
        expected_replica.apply(SeqNo::new(7), &DaemonEvent::TabRemoved { tab_id: term_id })?;
        store.record_event_seq(SeqNo::new(7))?;

        let reconstructed =
            store.load_sequenced_snapshot(&[HarnessKind::Agy, HarnessKind::Opencode])?;
        assert_eq!(reconstructed, expected_replica);
        assert_eq!(
            workspace_activity_status(ws_id, &reconstructed.snapshot().tabs),
            ActivityStatus::Done
        );

        // Once the final open tab closes, `delete_workspace` succeeds.
        store.delete_tab(agent_id)?;
        assert_eq!(store.count_workspace_tabs(ws_id)?, 0);
        store.delete_workspace(ws_id)?;
        assert!(store.list_workspaces()?.is_empty());
        assert!(matches!(
            store.delete_workspace(ws_id),
            Err(DaemonError::WorkspaceNotFound { .. })
        ));
        Ok(())
    }

    #[test]
    fn boot_reconciliation_preserves_same_boot_tabs_and_purges_on_simulated_reboot()
    -> Result<(), Box<dyn core::error::Error>> {
        let root = make_temp_root("store-boot")?;
        let paths = AtcdPaths::from_roots(root.clone(), root.join("cfg/atc"), root.join("st/atc"));
        let boot_1 = BootId::try_new("boot-uuid-0001")?;
        let boot_2 = BootId::try_new("boot-uuid-0002")?;

        // 1. Initial boot records `boot_1`.
        let (mut store, first_report) = StateStore::open_and_reconcile(&paths, &boot_1)?;
        assert_eq!(first_report.transition, BootTransition::NewBoot {
            reason: NewBootReason::InitialBootRecord,
        });
        assert_eq!(store.stored_boot_id()?, Some(boot_1.clone()));

        let ws1_id = WorkspaceId::from_bytes([0x31; 16]);
        let ws2_id = WorkspaceId::from_bytes([0x32; 16]);
        let ws1_canon = CanonicalWorkspacePath::try_new("/Users/alice/workspace/one")?;
        let ws2_canon = CanonicalWorkspacePath::try_new("/Users/alice/workspace/two")?;
        let ws1_sub = HomeSubPath::try_new("workspace/one")?;
        let ws2_sub = HomeSubPath::try_new("workspace/two")?;
        let t0 = UtcTimestamp::try_new("2026-12-30T19:00:00.000Z")?;
        let t1 = UtcTimestamp::try_new("2026-12-30T19:05:00.000Z")?;

        store.insert_workspace(ws1_id, &ws1_canon, &ws1_sub, &t0)?;
        store.insert_workspace(ws2_id, &ws2_canon, &ws2_sub, &t0)?;

        let term_id = TabId::from_bytes([0xb1; 16]);
        let agent_id = TabId::from_bytes([0xb2; 16]);
        store.insert_terminal_tab(
            term_id,
            ws1_id,
            "Terminal",
            Some(HolderPid::try_new(2201)?),
            &t1,
        )?;
        store.insert_agent_tab(
            agent_id,
            ws1_id,
            HarnessKind::Opencode,
            Some("sess-opencode"),
            Some(HolderPid::try_new(2202)?),
            SeqNo::new(4),
            &t1,
        )?;

        let ws1_before_restart = store.get_workspace(ws1_id)?.expect("ws1 exists");
        let ws2_before_restart = store.get_workspace(ws2_id)?.expect("ws2 exists");

        // Create simulated holder socket markers and scrollback segments, plus a symlink inside
        // `holders/` pointing outside `state_dir` to verify reboot purge never traverses symlinks.
        let term_holder = paths.holder_socket_path(term_id);
        let agent_holder = paths.holder_socket_path(agent_id);
        fs::write(&term_holder, b"holder-1")?;
        fs::write(&agent_holder, b"holder-2")?;

        let term_scrollback = paths.tab_scrollback_dir(term_id);
        fs::create_dir_all(&term_scrollback)?;
        fs::write(term_scrollback.join("a.log"), b"ATCRING1-payload")?;

        let outside_dir = root.join("preserve-outside");
        fs::create_dir_all(&outside_dir)?;
        let outside_sentinel = outside_dir.join("sentinel.txt");
        fs::write(&outside_sentinel, b"must-survive")?;
        std::os::unix::fs::symlink(&outside_dir, paths.holders_dir.join("stray-link"))?;
        drop(store);

        // 2. Same-boot daemon restart (`b_curr == boot_1`): tabs, holder markers, and scrollback survive.
        let (mut same_boot_store, same_report) = StateStore::open_and_reconcile(&paths, &boot_1)?;
        assert_eq!(same_report.transition, BootTransition::SameBoot);
        assert_eq!(same_report.restored_workspaces, 2);
        assert_eq!(same_report.surviving_tabs, 2);
        assert_eq!(same_report.purged_tab_rows, 0);
        assert_eq!(same_report.purged_holder_entries, 0);
        assert_eq!(same_report.purged_scrollback_entries, 0);
        assert!(term_holder.exists());
        assert!(agent_holder.exists());
        assert!(term_scrollback.join("a.log").exists());
        assert_eq!(same_boot_store.list_tabs()?.len(), 2);
        assert_eq!(
            same_boot_store
                .load_daemon_snapshot(&[HarnessKind::Opencode])?
                .tabs
                .len(),
            2
        );
        drop(same_boot_store);

        // 3. Simulated OS reboot (`b_curr == boot_2 != boot_1`): purges tabs, `holders/`, and `scrollback/`,
        //    while restoring both workspaces with `n_tabs(W) == 0` and identical IDs, paths, and timestamps.
        let (mut reboot_store, reboot_report) = StateStore::open_and_reconcile(&paths, &boot_2)?;
        assert_eq!(reboot_report.transition, BootTransition::NewBoot {
            reason: NewBootReason::RebootDetected,
        });
        assert_eq!(reboot_report.previous_boot_id, Some(boot_1));
        assert_eq!(reboot_report.active_boot_id, boot_2);
        assert_eq!(reboot_report.restored_workspaces, 2);
        assert_eq!(reboot_report.surviving_tabs, 0);
        assert_eq!(reboot_report.purged_tab_rows, 2);
        assert_eq!(reboot_report.purged_holder_entries, 3);
        assert_eq!(reboot_report.purged_scrollback_entries, 1);

        assert_eq!(reboot_store.stored_boot_id()?, Some(boot_2));
        assert_eq!(reboot_store.stored_event_seq()?, SeqNo::ZERO);
        assert_eq!(fs::read_dir(&paths.holders_dir)?.count(), 0);
        assert_eq!(fs::read_dir(&paths.scrollback_dir)?.count(), 0);
        assert!(
            outside_sentinel.exists(),
            "reboot purge must unlink symlinks without deleting external targets"
        );

        let restored = reboot_store.list_workspaces()?;
        assert_eq!(restored, vec![ws1_before_restart, ws2_before_restart]);
        assert_eq!(reboot_store.count_workspace_tabs(ws1_id)?, 0);
        assert_eq!(reboot_store.count_workspace_tabs(ws2_id)?, 0);

        let post_reboot_snap = reboot_store.load_daemon_snapshot(&[HarnessKind::Opencode])?;
        assert_eq!(post_reboot_snap.workspaces.len(), 2);
        assert!(post_reboot_snap.tabs.is_empty());

        drop(reboot_store);
        fs::remove_dir_all(&root)?;
        Ok(())
    }

    #[test]
    fn concurrent_open_and_reconcile_on_reboot_purges_exactly_once()
    -> Result<(), Box<dyn core::error::Error>> {
        const STARTERS: usize = 6;

        let root = make_temp_root("store-conc")?;
        let paths = AtcdPaths::from_roots(root.clone(), root.join("cfg/atc"), root.join("st/atc"));
        let boot_1 = BootId::try_new("boot-initial-1")?;
        let boot_2 = BootId::try_new("boot-rebooted-2")?;

        let (mut store, _) = StateStore::open_and_reconcile(&paths, &boot_1)?;
        let ws_id = WorkspaceId::from_bytes([0x41; 16]);
        let tab_id = TabId::from_bytes([0xc1; 16]);
        let t0 = UtcTimestamp::try_new("2026-12-30T19:10:00.000Z")?;
        store.insert_workspace(
            ws_id,
            &CanonicalWorkspacePath::try_new("/Users/alice/workspace/conc")?,
            &HomeSubPath::try_new("workspace/conc")?,
            &t0,
        )?;
        store.insert_terminal_tab(tab_id, ws_id, "Terminal", None, &t0)?;
        fs::write(paths.holder_socket_path(tab_id), b"stale-sock")?;
        drop(store);

        let barrier = Arc::new(Barrier::new(STARTERS));
        let mut handles = Vec::with_capacity(STARTERS);
        for _ in 0..STARTERS {
            let barrier = Arc::clone(&barrier);
            let paths = paths.clone();
            let boot_2 = boot_2.clone();
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                StateStore::open_and_reconcile(&paths, &boot_2).map(|(_, report)| report)
            }));
        }

        let mut new_boot_count = 0_usize;
        let mut same_boot_count = 0_usize;
        for handle in handles {
            let report = handle.join().expect("thread should not panic")?;
            match report.transition {
                BootTransition::NewBoot {
                    reason: NewBootReason::RebootDetected,
                } => {
                    assert_eq!(report.purged_tab_rows, 1);
                    assert_eq!(report.purged_holder_entries, 1);
                    new_boot_count += 1;
                },
                BootTransition::SameBoot => {
                    assert_eq!(report.purged_tab_rows, 0);
                    assert_eq!(report.purged_holder_entries, 0);
                    same_boot_count += 1;
                },
                other => panic!("unexpected boot transition: {other:?}"),
            }
        }

        assert_eq!(new_boot_count, 1);
        assert_eq!(same_boot_count, STARTERS - 1);

        fs::remove_dir_all(&root)?;
        Ok(())
    }
}
