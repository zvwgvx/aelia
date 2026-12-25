use crate::storage::pressure::{StoragePressure, WRITE_HEADROOM_BYTES};
use aelia_core::ports::canonical::CanonicalStore;
use aelia_domain::{
    CanonicalCommand, CanonicalHead, CommitError, CommitOutcome, CommitStatus, EntityId,
    EventDraft, EventPayload, Retention, RetentionClass, StorageConfig,
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions, TryLockError},
    path::Path,
    time::Duration,
};

pub(super) const APPLICATION_ID: i64 = 1095060545;
pub(super) const BUSY_TIMEOUT: Duration = Duration::from_millis(250);
const MIGRATION: &str = include_str!("../../migrations/0001_canonical.sql");
const TASK_MIGRATION: &str = include_str!("../../migrations/0002_tasks.sql");
const RETENTION_MIGRATION: &str = include_str!("../../migrations/0003_retention.sql");
const DEADLINE_MIGRATION: &str = include_str!("../../migrations/0004_delivery_deadline.sql");
const GOAL_MIGRATION: &str = include_str!("../../migrations/0005_goals.sql");
const IDENTITY_MIGRATION: &str = include_str!("../../migrations/0006_identity.sql");
const ENVELOPE_MIGRATION: &str = include_str!("../../migrations/0007_event_envelope_outbox.sql");
const COGNITIVE_STATE_MIGRATION: &str = include_str!("../../migrations/0008_cognitive_state.sql");
const SCOPED_EVENTS_MIGRATION: &str = include_str!("../../migrations/0016_scoped_events.sql");
const PARTICIPATION_MIGRATION: &str =
    include_str!("../../migrations/0017_participation_ingress.sql");
const PLATFORM_DELIVERY_MIGRATION: &str =
    include_str!("../../migrations/0018_platform_delivery.sql");
const REPLY_REVOCATION_MIGRATION: &str = include_str!("../../migrations/0019_reply_revocation.sql");
const STATE_PROVENANCE_MIGRATION: &str = include_str!("../../migrations/0020_state_provenance.sql");
const TASK_CONTEXT_MIGRATION: &str =
    include_str!("../../migrations/0021_task_execution_context.sql");
const MEMORY_PROJECTION_MIGRATION: &str =
    include_str!("../../migrations/0022_memory_projection.sql");
const IDENTITY_BELIEFS_MIGRATION: &str =
    include_str!("../../migrations/0023_identity_and_beliefs.sql");
const GOAL_POLICY_MIGRATION: &str = include_str!("../../migrations/0024_goal_policy.sql");
const MEMORY_PORTABILITY_MIGRATION: &str =
    include_str!("../../migrations/0025_memory_portability.sql");
const ENGINE_SETTLEMENT_MIGRATION: &str =
    include_str!("../../migrations/0026_engine_settlement.sql");
const MEMORY_POLICY_MIGRATION: &str = include_str!("../../migrations/0027_memory_policy.sql");
const REPLY_GRANTS_MIGRATION: &str = include_str!("../../migrations/0028_reply_grants.sql");
const BELIEF_REVISIONS_MIGRATION: &str = include_str!("../../migrations/0029_belief_revisions.sql");
const MEMORY_TIMING_MIGRATION: &str = include_str!("../../migrations/0030_memory_timing.sql");
const LOCAL_PRESENTATION_MIGRATION: &str =
    include_str!("../../migrations/0031_local_presentation.sql");
const SCOPED_SOCIAL_MIGRATION: &str =
    include_str!("../../migrations/0032_scoped_social_observations.sql");
const SOCIAL_LINEAGE_MIGRATION: &str =
    include_str!("../../migrations/0033_social_message_lineage.sql");
pub(super) const BELIEF_HISTORY_SCHEMA: i64 = 29;
const MEMORY_TIMING_SCHEMA: i64 = 30;
const LOCAL_PRESENTATION_SCHEMA: i64 = 31;
const SCOPED_SOCIAL_SCHEMA: i64 = 32;
pub(super) const SCHEMA_VERSION: i64 = 33;

pub struct SqliteStore {
    pub(super) conn: Connection,
    pub(super) entity: EntityId,
    pub(super) store_identity: std::sync::Arc<()>,
    pub(super) writer_lock: Option<File>,
    pub(super) state_dir: Option<std::path::PathBuf>,
    pub(super) pressure: Option<StoragePressure>,
    pub(super) participation_timing: Option<crate::storage::ParticipationTiming>,
    pub(super) ingress_prefix: Option<bool>,
}

impl SqliteStore {
    pub fn open(state_dir: &Path, entity: &EntityId) -> Result<Self, CommitError> {
        Self::open_inner(state_dir, entity, None)
    }

    pub fn open_with_storage(
        state_dir: &Path,
        entity: &EntityId,
        limits: StorageConfig,
    ) -> Result<Self, CommitError> {
        Self::open_inner(state_dir, entity, Some(StoragePressure::new(limits)?))
    }

    fn open_inner(
        state_dir: &Path,
        entity: &EntityId,
        pressure: Option<StoragePressure>,
    ) -> Result<Self, CommitError> {
        if !valid_id(entity.as_str()) {
            return Err(CommitError::InvalidInput);
        }
        super::private_dir::ensure(state_dir, true)?;
        let state_dir = fs::canonicalize(state_dir).map_err(unavailable)?;
        let lock_path = state_dir.join("canonical-writer.lock");
        let db_path = state_dir.join("canonical.sqlite3");
        for path in [
            &lock_path,
            &db_path,
            &state_dir.join("canonical.sqlite3-wal"),
            &state_dir.join("canonical.sqlite3-shm"),
            &state_dir.join("canonical.sqlite3-journal"),
        ] {
            match fs::symlink_metadata(path) {
                Ok(meta) if !meta.is_file() => return Err(CommitError::WrongDatabase),
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(unavailable(error)),
            }
        }
        let writer_lock = Self::lock_writer(&lock_path)?;
        if !db_path.exists() {
            match fs::symlink_metadata(state_dir.join("canonical.partial")) {
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                _ => return Err(CommitError::WrongDatabase),
            }
        }
        let conn = Connection::open_with_flags(
            db_path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE
                | rusqlite::OpenFlags::SQLITE_OPEN_CREATE
                | rusqlite::OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )
        .map_err(unavailable)?;
        let mut store = Self::initialize(conn, entity, Some(writer_lock))?;
        store.state_dir = Some(state_dir);
        store.pressure = pressure;
        if store.pressure.is_some() {
            store.start_storage_accounting()?;
        }
        Ok(store)
    }

    pub(super) fn lock_writer(path: &Path) -> Result<File, CommitError> {
        match fs::symlink_metadata(path) {
            Ok(meta) if !meta.is_file() => return Err(CommitError::WrongDatabase),
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(unavailable(error)),
        }
        let lock = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .map_err(unavailable)?;
        lock.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => CommitError::WriterAlreadyOpen,
            TryLockError::Error(_) => CommitError::Unavailable,
        })?;
        Ok(lock)
    }

    pub fn begin_ingress_prefix(&mut self) -> Result<(), CommitError> {
        if self.ingress_prefix.is_some() {
            return Err(CommitError::Busy);
        }
        self.conn
            .execute_batch("BEGIN IMMEDIATE")
            .map_err(crate::storage::perception::ingress::db_error)?;
        self.ingress_prefix = Some(false);
        Ok(())
    }

    pub fn finish_ingress_prefix(&mut self, commit: bool) -> Result<(), CommitError> {
        let failed = self.ingress_prefix.ok_or(CommitError::InvalidInput)?;
        if commit && !failed {
            self.check_storage_commit(WRITE_HEADROOM_BYTES * 4)?;
        }
        if !self.conn.is_autocommit() || (commit && !failed) {
            self.conn
                .execute_batch(if commit && !failed {
                    "COMMIT"
                } else {
                    "ROLLBACK"
                })
                .map_err(crate::storage::perception::ingress::db_error)?;
        }
        self.ingress_prefix = None;
        if commit && failed {
            return Err(CommitError::InvalidInput);
        }
        Ok(())
    }

    pub fn in_memory(entity: &EntityId) -> Result<Self, CommitError> {
        if !valid_id(entity.as_str()) {
            return Err(CommitError::InvalidInput);
        }
        Self::initialize(
            Connection::open_in_memory().map_err(unavailable)?,
            entity,
            None,
        )
    }

    fn initialize(
        mut conn: Connection,
        entity: &EntityId,
        writer_lock: Option<File>,
    ) -> Result<Self, CommitError> {
        conn.busy_timeout(BUSY_TIMEOUT).map_err(unavailable)?;
        let application_id: i64 = conn
            .pragma_query_value(None, "application_id", |row| row.get(0))
            .map_err(unavailable)?;
        let version: i64 = conn
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .map_err(unavailable)?;
        if application_id == 0 && version == 0 {
            let schema_items: i64 = conn
                .query_row("SELECT count(*) FROM sqlite_schema", [], |row| row.get(0))
                .map_err(unavailable)?;
            if schema_items != 0 {
                return Err(CommitError::WrongDatabase);
            }
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(unavailable)?;
            tx.execute_batch(MIGRATION).map_err(unavailable)?;
            tx.execute_batch(TASK_MIGRATION).map_err(unavailable)?;
            tx.execute_batch(RETENTION_MIGRATION).map_err(unavailable)?;
            tx.execute_batch(DEADLINE_MIGRATION).map_err(unavailable)?;
            tx.execute_batch(GOAL_MIGRATION).map_err(unavailable)?;
            tx.execute_batch(IDENTITY_MIGRATION).map_err(unavailable)?;
            tx.execute_batch(ENVELOPE_MIGRATION).map_err(unavailable)?;
            tx.execute_batch(COGNITIVE_STATE_MIGRATION)
                .map_err(unavailable)?;
            tx.execute_batch(SCOPED_EVENTS_MIGRATION)
                .map_err(unavailable)?;
            tx.execute_batch(PARTICIPATION_MIGRATION)
                .map_err(unavailable)?;
            tx.execute_batch(PLATFORM_DELIVERY_MIGRATION)
                .map_err(unavailable)?;
            tx.execute_batch(REPLY_REVOCATION_MIGRATION)
                .map_err(unavailable)?;
            tx.execute_batch(STATE_PROVENANCE_MIGRATION)
                .map_err(unavailable)?;
            tx.execute_batch(TASK_CONTEXT_MIGRATION)
                .map_err(unavailable)?;
            tx.execute_batch(MEMORY_PROJECTION_MIGRATION)
                .map_err(unavailable)?;
            tx.execute_batch(IDENTITY_BELIEFS_MIGRATION)
                .map_err(unavailable)?;
            tx.execute_batch(GOAL_POLICY_MIGRATION)
                .map_err(unavailable)?;
            tx.execute_batch(MEMORY_PORTABILITY_MIGRATION)
                .map_err(unavailable)?;
            tx.execute_batch(ENGINE_SETTLEMENT_MIGRATION)
                .map_err(unavailable)?;
            tx.execute_batch(MEMORY_POLICY_MIGRATION)
                .map_err(unavailable)?;
            tx.execute_batch(REPLY_GRANTS_MIGRATION)
                .map_err(unavailable)?;
            tx.execute_batch(BELIEF_REVISIONS_MIGRATION)
                .map_err(unavailable)?;
            tx.execute_batch(MEMORY_TIMING_MIGRATION)
                .map_err(unavailable)?;
            tx.execute_batch(LOCAL_PRESENTATION_MIGRATION)
                .map_err(unavailable)?;
            tx.execute_batch(SCOPED_SOCIAL_MIGRATION)
                .map_err(unavailable)?;
            tx.execute_batch(SOCIAL_LINEAGE_MIGRATION)
                .map_err(unavailable)?;
            tx.execute(
                "INSERT INTO canonical_head VALUES (1, ?1, 0, 0, 1, 0)",
                [entity.as_str()],
            )
            .map_err(unavailable)?;
            tx.commit().map_err(unavailable)?;
        } else if application_id != APPLICATION_ID
            || !matches!(version, 1..=8 | 16..=SCHEMA_VERSION)
        {
            return Err(CommitError::WrongDatabase);
        }
        let recorded_entity: String = conn
            .query_row(
                "SELECT entity_id FROM canonical_head WHERE singleton = 1",
                [],
                |row| row.get(0),
            )
            .map_err(unavailable)?;
        if recorded_entity != entity.as_str() {
            return Err(CommitError::EntityMismatch);
        }
        if (1..SCHEMA_VERSION).contains(&version) {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(unavailable)?;
            if version == 1 {
                tx.execute_batch(TASK_MIGRATION).map_err(unavailable)?;
            }
            if version < 3 {
                tx.execute_batch(RETENTION_MIGRATION).map_err(unavailable)?;
            }
            if version < 4 {
                tx.execute_batch(DEADLINE_MIGRATION).map_err(unavailable)?;
            }
            if version < 5 {
                tx.execute_batch(GOAL_MIGRATION).map_err(unavailable)?;
            }
            if version < 6 {
                tx.execute_batch(IDENTITY_MIGRATION).map_err(unavailable)?;
            }
            if version < 7 {
                tx.execute_batch(ENVELOPE_MIGRATION).map_err(unavailable)?;
            }
            if version < 8 {
                tx.execute_batch(COGNITIVE_STATE_MIGRATION)
                    .map_err(unavailable)?;
                tx.execute(
                    "UPDATE cognitive_state SET
                        revision=(SELECT state_revision FROM canonical_head),
                        payload=json_set(payload, '$.state_value', (SELECT state_value FROM canonical_head))",
                    [],
                ).map_err(unavailable)?;
            }
            if version < 16 {
                tx.execute_batch(SCOPED_EVENTS_MIGRATION)
                    .map_err(unavailable)?;
            }
            if version < 17 {
                tx.execute_batch(PARTICIPATION_MIGRATION)
                    .map_err(unavailable)?;
            }
            if version < 18 {
                tx.execute_batch(PLATFORM_DELIVERY_MIGRATION)
                    .map_err(unavailable)?;
            }
            if version < 19 {
                tx.execute_batch(REPLY_REVOCATION_MIGRATION)
                    .map_err(unavailable)?;
            }
            if version < 20 {
                tx.execute_batch(STATE_PROVENANCE_MIGRATION)
                    .map_err(unavailable)?;
            }
            if version < 21 {
                tx.execute_batch(TASK_CONTEXT_MIGRATION)
                    .map_err(unavailable)?;
            }
            if version < 22 {
                tx.execute_batch(MEMORY_PROJECTION_MIGRATION)
                    .map_err(unavailable)?;
            }
            if version < 23 {
                tx.execute_batch(IDENTITY_BELIEFS_MIGRATION)
                    .map_err(unavailable)?;
            }
            if version < 24 {
                tx.execute_batch(GOAL_POLICY_MIGRATION)
                    .map_err(unavailable)?;
            }
            if version < 25 {
                tx.execute_batch(MEMORY_PORTABILITY_MIGRATION)
                    .map_err(unavailable)?;
            }
            if version < 26 {
                tx.execute_batch(ENGINE_SETTLEMENT_MIGRATION)
                    .map_err(unavailable)?;
            }
            if version < 27 {
                tx.execute_batch(MEMORY_POLICY_MIGRATION)
                    .map_err(unavailable)?;
            }
            if version < 28 {
                tx.execute_batch(REPLY_GRANTS_MIGRATION)
                    .map_err(unavailable)?;
            }
            upgrade_recent_schema(&tx, version)?;
            verify_revision_alignment(&tx)?;
            let foreign_key_violation = tx
                .query_row("PRAGMA foreign_key_check", [], |_| Ok(()))
                .optional()
                .map_err(unavailable)?;
            if foreign_key_violation.is_some() {
                return Err(CommitError::Unavailable);
            }
            tx.commit().map_err(unavailable)?;
        }
        // Revision cross-check (freeze audit): cognitive_state.revision
        // and canonical_head.state_revision are ONE counter. A store
        // written before the unification (legacy SetState advanced only
        // the head) cannot be repaired silently, so refuse it until its
        // operator reconciles the row. Missing row likewise.
        verify_revision_alignment(&conn)?;
        let mode: String = conn
            .query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))
            .map_err(unavailable)?;
        let expected_mode = if writer_lock.is_some() {
            "wal"
        } else {
            "memory"
        };
        if !mode.eq_ignore_ascii_case(expected_mode) {
            return Err(CommitError::Unavailable);
        }
        conn.execute_batch("PRAGMA foreign_keys = ON; PRAGMA synchronous = FULL;")
            .map_err(unavailable)?;
        Ok(Self {
            conn,
            entity: entity.clone(),
            store_identity: std::sync::Arc::new(()),
            writer_lock,
            state_dir: None,
            pressure: None,
            participation_timing: None,
            ingress_prefix: None,
        })
    }

    pub fn inspect_existing(state_dir: &Path) -> Result<(EntityId, CanonicalHead), CommitError> {
        super::private_dir::verify(state_dir)?;
        let path = state_dir.join("canonical.sqlite3");
        if !fs::symlink_metadata(&path).map_err(unavailable)?.is_file() {
            return Err(CommitError::WrongDatabase);
        }
        // macOS temporary directories can be rooted at /var, a system symlink.
        // Resolve the directory, not the database name: NOFOLLOW still protects
        // the final database component from replacement with a symlink.
        let directory = fs::canonicalize(state_dir).map_err(unavailable)?;
        let conn = Connection::open_with_flags(
            directory.join("canonical.sqlite3"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )
        .map_err(unavailable)?;
        let application_id: i64 = conn
            .pragma_query_value(None, "application_id", |row| row.get(0))
            .map_err(unavailable)?;
        let version: i64 = conn
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .map_err(unavailable)?;
        if application_id != APPLICATION_ID || !matches!(version, 1..=8 | 16..=SCHEMA_VERSION) {
            return Err(CommitError::WrongDatabase);
        }
        let entity: String = conn
            .query_row(
                "SELECT entity_id FROM canonical_head WHERE singleton = 1",
                [],
                |row| row.get(0),
            )
            .map_err(unavailable)?;
        if version >= 8 {
            verify_revision_alignment(&conn)?;
        }
        Ok((EntityId::new(entity), read_head(&conn)?))
    }

    pub fn entity(&self) -> &EntityId {
        &self.entity
    }

    pub fn head(&self) -> Result<CanonicalHead, CommitError> {
        read_head(&self.conn)
    }

    pub fn current_revisions(&self) -> Result<(u64, u64), CommitError> {
        self.conn
            .query_row(
                "SELECT state_revision, identity_revision FROM canonical_head WHERE singleton = 1",
                [],
                |row| Ok((nonnegative(row, 0)?, nonnegative(row, 1)?)),
            )
            .map_err(unavailable)
    }

    /// Advance the cognitive row in lockstep with a legacy state write.
    /// Legacy `SetState`/`StateChanged` payloads carry only a scalar
    /// `state_value` (no cognitive snapshot), so the adopted attention/
    /// affect/scheduler fields are preserved and the scalar is recorded
    /// under `state_value` in the payload JSON — the revision, however,
    /// always moves together with `canonical_head.state_revision`, so
    /// the two writers share one revision space. Runs inside the
    /// caller's transaction; a missing cognitive row is Unavailable
    /// (the store is not a Task-7 database and must not be half-written).
    pub(super) fn advance_cognitive_revision(
        conn: &Connection,
        new_revision: i64,
        state_value: i64,
    ) -> Result<(), CommitError> {
        let payload: String = conn
            .query_row(
                "SELECT payload FROM cognitive_state WHERE singleton = 1",
                [],
                |row| row.get(0),
            )
            .map_err(unavailable)?;
        let mut value: serde_json::Value = serde_json::from_str(&payload).map_err(unavailable)?;
        let object = value.as_object_mut().ok_or(CommitError::Unavailable)?;
        object.insert("state_value".into(), serde_json::Value::from(state_value));
        let payload = value.to_string();
        let changed = conn
            .execute(
                "UPDATE cognitive_state SET revision = ?1, payload = ?2 WHERE singleton = 1",
                params![new_revision, payload],
            )
            .map_err(unavailable)?;
        if changed != 1 {
            return Err(CommitError::Unavailable);
        }
        Ok(())
    }

    pub fn commit(&mut self, command: &CanonicalCommand) -> Result<CommitOutcome, CommitError> {
        if !valid_id(command.key())
            || command.key() == crate::storage::recovery::restore::RETAINED_RECOVERY_KEY
        {
            return Err(CommitError::InvalidInput);
        }
        // Full-envelope validation happens before any transaction: a missing
        // scope (or kind/source/provenance) is InvalidInput and moves nothing.
        if let CanonicalCommand::Envelope { draft, jobs, .. } = command {
            draft.validate()?;
            for job in jobs {
                job.validate()?;
            }
            if draft.entity_id != self.entity {
                return Err(CommitError::EntityMismatch);
            }
            validate_payload(draft)?;
            if draft.is_transient() {
                return self.transient_outcome(command.key());
            }
        }
        if let CanonicalCommand::Experience {
            source,
            text,
            retention,
            ..
        } = command
        {
            if !valid_id(source) || text.len() > 64_000 {
                return Err(CommitError::InvalidInput);
            }
            if *retention == Retention::Transient {
                return self.transient_outcome(command.key());
            }
        }
        match command {
            CanonicalCommand::CorrectLocalExperience { .. }
            | CanonicalCommand::CorrectScopedExperience { .. } => self.commit_correction(command),
            CanonicalCommand::RetainLocalPresentation { .. }
            | CanonicalCommand::RetainScopedPresentation { .. } => {
                self.commit_presentation_experience(command)
            }
            CanonicalCommand::RetainScopedReport { .. } => self.commit_scoped_report(command),
            _ => self.commit_durable(command, false),
        }
    }

    pub(super) fn commit_control(
        &mut self,
        command: &CanonicalCommand,
    ) -> Result<CommitOutcome, CommitError> {
        if !matches!(command, CanonicalCommand::SetState { .. }) {
            return self.commit(command);
        }
        if !valid_id(command.key())
            || command.key() == crate::storage::recovery::restore::RETAINED_RECOVERY_KEY
        {
            return Err(CommitError::InvalidInput);
        }
        self.commit_durable(command, true)
    }

    fn commit_durable(
        &self,
        command: &CanonicalCommand,
        reserved: bool,
    ) -> Result<CommitOutcome, CommitError> {
        if matches!(command, CanonicalCommand::Envelope { .. }) {
            return self.commit_envelope(command);
        }
        let digest = legacy_fingerprint(command);
        let tx = rusqlite::Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)
            .map_err(unavailable)?;
        if let Some(previous) = duplicate_request(&tx, command.key(), |_| digest)? {
            return Ok(previous);
        }
        let (records, content_bytes) = match command {
            CanonicalCommand::Experience {
                text, retention, ..
            } => (
                2 + u64::from(*retention == Retention::IndexEligible),
                text.len() as u64,
            ),
            _ => (3, 0),
        };
        let write_bytes = WRITE_HEADROOM_BYTES.saturating_add(content_bytes);
        if !reserved {
            self.admit_storage(records, write_bytes)?;
        }
        let (sequence, revision, identity_revision): (i64, i64, i64) = tx.query_row(
            "SELECT sequence, state_revision, identity_revision FROM canonical_head WHERE singleton = 1", [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        ).map_err(unavailable)?;
        let sequence = sequence.checked_add(1).ok_or(CommitError::Unavailable)?;
        let (kind, source, result_revision, base, value, approved_text, job) = match command {
            CanonicalCommand::SetState {
                expected_revision,
                value,
                ..
            } => {
                let actual = u64::try_from(revision).map_err(unavailable)?;
                if *expected_revision != actual {
                    return Err(CommitError::RevisionConflict { actual });
                }
                let result = revision.checked_add(1).ok_or(CommitError::Unavailable)?;
                tx.execute("UPDATE canonical_head SET sequence = ?1, state_revision = ?2, state_value = ?3 WHERE singleton = 1", params![sequence, result, value]).map_err(unavailable)?;
                // Same revision space as cognitive adoption: the
                // cognitive row's revision advances in the same
                // transaction, never in parallel.
                Self::advance_cognitive_revision(&tx, result, *value)?;
                (
                    "state.changed",
                    "core",
                    result,
                    Some(revision),
                    Some(*value),
                    None,
                    Some("projection"),
                )
            }
            CanonicalCommand::Experience {
                source,
                text,
                retention,
                ..
            } => {
                tx.execute(
                    "UPDATE canonical_head SET sequence = ?1 WHERE singleton = 1",
                    [sequence],
                )
                .map_err(unavailable)?;
                (
                    "experience.recorded",
                    source.as_str(),
                    revision,
                    None,
                    None,
                    Some(text.as_str()),
                    (*retention == Retention::IndexEligible).then_some("memory"),
                )
            }
            // Routed to `commit_envelope` above; unreachable here.
            CanonicalCommand::Envelope { .. } => return Err(CommitError::Unavailable),
            CanonicalCommand::CorrectLocalExperience { .. }
            | CanonicalCommand::RetainLocalPresentation { .. }
            | CanonicalCommand::CorrectScopedExperience { .. }
            | CanonicalCommand::RetainScopedPresentation { .. }
            | CanonicalCommand::RetainScopedReport { .. } => {
                return Err(CommitError::InvalidInput);
            }
        };
        let event_id = format!("{}:{sequence}", self.entity.as_str());
        tx.execute("INSERT INTO events(sequence, event_id, schema_version, kind, source, scope, state_revision, identity_revision, base_state_revision, state_value, approved_text, entity_id, retention_class, memory_eligible, content_history, ingested_at_ms) VALUES (?1, ?2, 1, ?3, ?4, 'local', ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, CASE WHEN ?13 THEN CAST(round(unixepoch('subsec')*1000) AS INTEGER) END)", params![sequence, event_id, kind, source, result_revision, identity_revision, base, value, approved_text, self.entity.as_str(), if job == Some("memory") { "index_eligible" } else { "journal" }, job == Some("memory"), approved_text.is_some()]).map_err(unavailable)?;
        if job == Some("memory") {
            crate::storage::memory::retention::avoid_imported_source_alias(
                &tx,
                u64::try_from(sequence).map_err(unavailable)?,
            )?;
        }
        tx.execute(
            "INSERT INTO command_results(request_key, digest, sequence, state_revision, identity_revision) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![command.key(), &digest[..], sequence, result_revision, identity_revision],
        )
        .map_err(unavailable)?;
        if let Some(destination) = job {
            tx.execute(
                "INSERT INTO outbox(source_sequence, destination) VALUES (?1, ?2)",
                params![sequence, destination],
            )
            .map_err(unavailable)?;
        }
        let outcome = CommitOutcome {
            status: CommitStatus::Applied,
            sequence: Some(u64::try_from(sequence).map_err(unavailable)?),
            state_revision: u64::try_from(result_revision).map_err(unavailable)?,
            identity_revision: u64::try_from(identity_revision).map_err(unavailable)?,
        };
        if !reserved {
            self.check_storage_commit(write_bytes)?;
        }
        tx.commit().map_err(unavailable)?;
        Ok(outcome)
    }

    fn transient_outcome(&self, key: &str) -> Result<CommitOutcome, CommitError> {
        let used: bool = self
            .conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM command_results WHERE request_key=?1)",
                [key],
                |row| row.get(0),
            )
            .map_err(unavailable)?;
        if used {
            return Err(CommitError::IdempotencyConflict);
        }
        let (state_revision, identity_revision) = self.current_revisions()?;
        Ok(CommitOutcome {
            status: CommitStatus::Transient,
            sequence: None,
            state_revision,
            identity_revision,
        })
    }

    fn commit_envelope(&self, command: &CanonicalCommand) -> Result<CommitOutcome, CommitError> {
        let CanonicalCommand::Envelope { key, draft, jobs } = command else {
            return Err(CommitError::Unavailable);
        };
        let source_key = stable_source_key(draft);
        let source_digest = source_key.map(|_| source_fingerprint(draft));
        let digest = source_digest.unwrap_or_else(|| envelope_fingerprint(draft, jobs));
        let tx = rusqlite::Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)
            .map_err(unavailable)?;
        if let Some(previous) = duplicate_request(&tx, key, |version| {
            if version == 1 {
                legacy_fingerprint(command)
            } else {
                digest
            }
        })? {
            return Ok(previous);
        }
        if let Some((source_key, source_digest)) = source_key.zip(source_digest) {
            let previous = tx.query_row(
                "SELECT r.fingerprint, e.sequence, e.state_revision, e.identity_revision
                 FROM source_event_results r JOIN events e ON e.sequence=r.sequence WHERE r.source_key=?1",
                [&source_key[..]],
                decode_duplicate,
            ).optional().map_err(unavailable)?;
            if let Some((previous_digest, previous)) = previous {
                if previous_digest.as_slice() != source_digest {
                    return Err(CommitError::IdempotencyConflict);
                }
                self.admit_storage(1, WRITE_HEADROOM_BYTES)?;
                tx.execute(
                    "INSERT INTO command_results(request_key,digest,sequence,state_revision,identity_revision) VALUES (?1,?2,?3,?4,?5)",
                    params![key, &digest[..], option_u64(previous.sequence)?, u64_to_i64(previous.state_revision)?, u64_to_i64(previous.identity_revision)?],
                ).map_err(unavailable)?;
                self.check_storage_commit(WRITE_HEADROOM_BYTES)?;
                tx.commit().map_err(unavailable)?;
                return Ok(previous);
            }
        }
        let event_id_used: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM events WHERE event_id=?1 OR (?2 AND portable_source_id=?1))",
                params![draft.event_id, draft.scope.memory_eligible && matches!(draft.payload, EventPayload::Experience { .. })],
                |row| row.get(0),
            )
            .map_err(unavailable)?;
        if event_id_used {
            return Err(CommitError::IdempotencyConflict);
        }
        let (sequence, revision, identity_revision): (i64, i64, i64) = tx.query_row(
            "SELECT sequence, state_revision, identity_revision FROM canonical_head WHERE singleton = 1", [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        ).map_err(unavailable)?;
        let actual = u64::try_from(revision).map_err(unavailable)?;
        match (&draft.payload, draft.base_state_revision) {
            (EventPayload::StateChanged { .. }, Some(expected)) if expected != actual => {
                return Err(CommitError::RevisionConflict { actual });
            }
            _ => {}
        }
        let payload_bytes = match &draft.payload {
            EventPayload::StateChanged { .. } => 0,
            EventPayload::Experience { text } => text.len() as u64,
            EventPayload::Generic { json, .. } => json.len() as u64,
        };
        let write_bytes = jobs.iter().fold(
            WRITE_HEADROOM_BYTES.saturating_add(payload_bytes),
            |size, job| {
                size.saturating_add(1024)
                    .saturating_add(
                        job.lease_token
                            .as_ref()
                            .map_or(0, |value| value.len() as u64),
                    )
                    .saturating_add(
                        job.last_error_class
                            .as_ref()
                            .map_or(0, |value| value.len() as u64),
                    )
            },
        );
        self.admit_storage(2u64.saturating_add(jobs.len() as u64), write_bytes)?;
        let sequence = sequence.checked_add(1).ok_or(CommitError::Unavailable)?;
        let result_revision = match &draft.payload {
            EventPayload::StateChanged { .. } => {
                let result = revision.checked_add(1).ok_or(CommitError::Unavailable)?;
                let EventPayload::StateChanged { value } = &draft.payload else {
                    unreachable!();
                };
                tx.execute("UPDATE canonical_head SET sequence = ?1, state_revision = ?2, state_value = ?3 WHERE singleton = 1", params![sequence, result, value]).map_err(unavailable)?;
                // Same one-revision-space rule as `commit`'s SetState.
                Self::advance_cognitive_revision(&tx, result, *value)?;
                result
            }
            _ => {
                tx.execute(
                    "UPDATE canonical_head SET sequence = ?1 WHERE singleton = 1",
                    [sequence],
                )
                .map_err(unavailable)?;
                revision
            }
        };
        let entity = self.entity.as_str();
        let event_id = draft.event_id.as_str();
        let kind = draft.kind.as_str();
        let source = draft.source.adapter_id.as_str();
        let scope = draft.scope.conversation.as_ref();
        let base = option_u64(draft.base_state_revision)?;
        let state_value = match &draft.payload {
            EventPayload::StateChanged { value } => Some(*value),
            _ => None,
        };
        let approved_text = match &draft.payload {
            EventPayload::Experience { text } => Some(text.as_str()),
            _ => None,
        };
        let payload_json = payload_json(&draft.payload);
        let memory_eligible = i64::from(draft.scope.memory_eligible);
        let content_history = !matches!(&draft.payload, EventPayload::StateChanged { .. });
        tx.execute(
            "INSERT INTO events(sequence, event_id, schema_version, kind, source, scope, state_revision, identity_revision, base_state_revision, state_value, approved_text, entity_id, task_ref, context_ref, occurred_at, observed_at, source_kind, actor_type, actor_id, correlation_id, causation_id, provenance_ref, verification, retention_class, memory_eligible, payload_json, visibility, conversation_platform, conversation_account, conversation_kind, conversation_id, conversation_thread, task_attempt_ref, source_event_id, ingested_at_ms, fingerprint_version, content_history)
             VALUES (?1, ?2, ?3, ?4, ?5, 'local', ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25, ?26, ?27, ?28, ?29, ?30, ?31, ?32, ?33, ?34, 2, ?35)",
            params![
                sequence,
                event_id,
                i64::from(draft.schema_version),
                kind,
                source,
                result_revision,
                identity_revision,
                base,
                state_value,
                approved_text,
                entity,
                draft.task_ref.as_deref(),
                draft.context_ref.as_deref(),
                option_u64(draft.occurred_at)?,
                u64_to_i64(draft.observed_at)?,
                draft.source.source_kind.as_str(),
                draft.source.actor_type.as_str(),
                draft.source.actor_id.as_deref(),
                draft.correlation_id.as_deref(),
                draft.causation_id.as_deref(),
                draft.provenance.source_ref.as_str(),
                draft.provenance.verification.as_str(),
                draft.scope.retention_class.as_str(),
                memory_eligible,
                payload_json.as_deref(),
                draft.scope.visibility,
                scope.map(|scope| scope.platform.as_str()),
                scope.map(|scope| scope.account.as_str()),
                scope.map(|scope| scope.kind.as_str()),
                scope.map(|scope| scope.conversation.as_str()),
                scope.and_then(|scope| scope.thread.as_deref()),
                draft.task_attempt_ref.as_deref(),
                draft.source_identity.stable_id(),
                u64_to_i64(draft.ingested_at)?,
                content_history,
            ],
        )
        .map_err(unavailable)?;
        tx.execute(
            "INSERT INTO command_results(request_key, digest, sequence, state_revision, identity_revision) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![key.as_str(), &digest[..], sequence, result_revision, identity_revision],
        )
        .map_err(unavailable)?;
        if let Some((source_key, source_digest)) = source_key.zip(source_digest) {
            tx.execute(
                "INSERT INTO source_event_results(source_key, fingerprint, sequence) VALUES (?1, ?2, ?3)",
                params![&source_key[..], &source_digest[..], sequence],
            ).map_err(unavailable)?;
        }
        for job in jobs {
            let source_revision = if job.source_revision == 0 {
                result_revision
            } else {
                i64::try_from(job.source_revision).map_err(|_| CommitError::Unavailable)?
            };
            let idempotency_key = if job.idempotency_key.is_empty() {
                format!("{entity}:{sequence}:{}", job.destination)
            } else {
                job.idempotency_key.clone()
            };
            tx.execute(
                "INSERT INTO outbox(source_sequence, destination, attempt, lease_token, lease_expires_at, next_retry_at, last_error_class, source_revision, deletion_generation, scope_revision, bank_revision, config_revision, idempotency_key) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
                params![
                    sequence,
                    job.destination.as_str(),
                    u64_to_i64(job.attempt)?,
                    job.lease_token.as_deref(),
                    option_u64(job.lease_expires_at)?,
                    option_u64(job.next_retry_at)?,
                    job.last_error_class.as_deref(),
                    source_revision,
                    u64_to_i64(job.deletion_generation)?,
                    u64_to_i64(job.scope_revision)?,
                    u64_to_i64(job.bank_revision)?,
                    u64_to_i64(job.config_revision)?,
                    idempotency_key.as_str(),
                ],
            )
            .map_err(unavailable)?;
        }
        self.check_storage_commit(write_bytes)?;
        tx.commit().map_err(unavailable)?;
        Ok(CommitOutcome {
            status: CommitStatus::Applied,
            sequence: Some(u64::try_from(sequence).map_err(unavailable)?),
            state_revision: u64::try_from(result_revision).map_err(unavailable)?,
            identity_revision: u64::try_from(identity_revision).map_err(unavailable)?,
        })
    }
}

impl CanonicalStore for SqliteStore {
    fn entity(&self) -> &EntityId {
        &self.entity
    }

    fn commit(&mut self, command: CanonicalCommand) -> Result<CommitOutcome, CommitError> {
        SqliteStore::commit(self, &command)
    }
}

fn validate_payload(draft: &EventDraft) -> Result<(), CommitError> {
    match &draft.payload {
        EventPayload::Experience { text } if text.len() > 64_000 => Err(CommitError::InvalidInput),
        EventPayload::StateChanged { .. }
            if draft.kind != "state.changed" || draft.scope.conversation.is_some() =>
        {
            Err(CommitError::InvalidInput)
        }
        EventPayload::Generic { kind, json }
            if !valid_id(kind)
                || json.len() > 64_000
                || serde_json::from_str::<serde_json::Value>(json).is_err() =>
        {
            Err(CommitError::InvalidInput)
        }
        _ => Ok(()),
    }
}

fn payload_json(payload: &EventPayload) -> Option<String> {
    match payload {
        EventPayload::Experience { .. } => None,
        EventPayload::StateChanged { value } => {
            Some(serde_json::json!({ "value": value }).to_string())
        }
        EventPayload::Generic { kind, json } => {
            Some(format!("{{\"payload\":\"{kind}\",\"data\":{json}}}"))
        }
    }
}

fn decode_duplicate(row: &rusqlite::Row<'_>) -> rusqlite::Result<(Vec<u8>, CommitOutcome)> {
    Ok((
        row.get(0)?,
        CommitOutcome {
            status: CommitStatus::Duplicate,
            sequence: Some(nonnegative(row, 1)?),
            state_revision: nonnegative(row, 2)?,
            identity_revision: nonnegative(row, 3)?,
        },
    ))
}

pub(super) fn duplicate_request(
    conn: &Connection,
    key: &str,
    fingerprint: impl FnOnce(i64) -> [u8; 32],
) -> Result<Option<CommitOutcome>, CommitError> {
    let row = conn.query_row(
        "SELECT r.digest, e.sequence, e.state_revision, e.identity_revision, e.fingerprint_version
         FROM command_results r JOIN events e ON e.sequence=r.sequence WHERE r.request_key=?1",
        [key],
        |row| Ok((decode_duplicate(row)?, row.get::<_, i64>(4)?)),
    ).optional().map_err(unavailable)?;
    match row {
        Some(((digest, result), version)) if digest.as_slice() == fingerprint(version) => {
            Ok(Some(result))
        }
        Some(_) => Err(CommitError::IdempotencyConflict),
        None => Ok(None),
    }
}

fn u64_to_i64(value: u64) -> Result<i64, CommitError> {
    i64::try_from(value).map_err(|_| CommitError::Unavailable)
}

fn option_u64(value: Option<u64>) -> Result<Option<i64>, CommitError> {
    value.map(u64_to_i64).transpose()
}

fn valid_id(value: &str) -> bool {
    (1..=128).contains(&value.len())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':'))
}

fn stable_source_key(draft: &EventDraft) -> Option<[u8; 32]> {
    let source_id = draft.source_identity.stable_id()?;
    let mut hasher = Sha256::new();
    hasher.update(b"aelia-source-event-v1\0");
    digest_string(&mut hasher, draft.entity_id.as_str());
    digest_string(&mut hasher, &draft.source.adapter_id);
    digest_string(&mut hasher, &draft.kind);
    digest_string(&mut hasher, source_id);
    if let Some(scope) = &draft.scope.conversation {
        hasher.update([1]);
        digest_string(&mut hasher, scope.platform.as_str());
        digest_string(&mut hasher, &scope.account);
        digest_string(&mut hasher, scope.kind.as_str());
        digest_string(&mut hasher, &scope.conversation);
        digest_string_opt(&mut hasher, scope.thread.as_deref());
    } else {
        hasher.update([0]);
    }
    Some(hasher.finalize().into())
}

fn source_fingerprint(draft: &EventDraft) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(b"aelia-source-content-v1\0");
    hasher.update(stable_source_key(draft).expect("stable source"));
    digest_string(&mut hasher, &draft.scope.visibility);
    hasher.update(draft.occurred_at.unwrap_or(u64::MAX).to_le_bytes());
    digest_string_opt(&mut hasher, draft.source.actor_id.as_deref());
    digest_string(&mut hasher, &draft.source.actor_type);
    digest_string(&mut hasher, &draft.source.source_kind);
    digest_payload(&mut hasher, &draft.payload);
    hasher.finalize().into()
}

fn envelope_fingerprint(draft: &EventDraft, jobs: &[aelia_domain::OutboxJobSpec]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(b"aelia-envelope-v2\0");
    digest_envelope(&mut hasher, draft, jobs, false);
    digest_string_opt(&mut hasher, draft.task_attempt_ref.as_deref());
    if let Some(scope) = &draft.scope.conversation {
        hasher.update([1]);
        digest_string(&mut hasher, scope.platform.as_str());
        digest_string(&mut hasher, &scope.account);
        digest_string(&mut hasher, scope.kind.as_str());
        digest_string(&mut hasher, &scope.conversation);
        digest_string_opt(&mut hasher, scope.thread.as_deref());
    } else {
        hasher.update([0]);
    }
    hasher.finalize().into()
}

pub(super) fn legacy_fingerprint(command: &CanonicalCommand) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(b"aelia-command-v1\0");
    match command {
        CanonicalCommand::SetState {
            expected_revision,
            value,
            ..
        } => {
            hasher.update([1]);
            hasher.update(expected_revision.to_le_bytes());
            hasher.update(value.to_le_bytes());
        }
        CanonicalCommand::Experience {
            source,
            text,
            retention,
            ..
        } => {
            hasher.update([
                2,
                match retention {
                    Retention::Transient => 0,
                    Retention::Journal => 1,
                    Retention::IndexEligible => 2,
                },
            ]);
            hasher.update((source.len() as u64).to_le_bytes());
            hasher.update(source);
            hasher.update(text);
        }
        CanonicalCommand::Envelope { draft, jobs, .. } => {
            hasher.update([3]);
            digest_envelope(&mut hasher, draft, jobs, true);
        }
        CanonicalCommand::CorrectLocalExperience {
            source_sequence,
            text,
            ..
        } => {
            hasher.update([4]);
            hasher.update(source_sequence.to_le_bytes());
            digest_string(&mut hasher, text);
        }
        CanonicalCommand::RetainLocalPresentation {
            delivery,
            rendered_text,
            purpose,
            ..
        } => {
            hasher.update([5]);
            hasher.update(delivery.0.to_le_bytes());
            digest_string(&mut hasher, rendered_text);
            digest_string(&mut hasher, purpose);
        }
        CanonicalCommand::RetainScopedReport {
            binding,
            speaker,
            text,
            ..
        } => {
            hasher.update([6]);
            digest_memory_binding(&mut hasher, binding);
            digest_string(&mut hasher, speaker.as_str());
            digest_string(&mut hasher, text);
        }
        CanonicalCommand::CorrectScopedExperience {
            binding,
            source_sequence,
            text,
            ..
        } => {
            hasher.update([7]);
            digest_memory_binding(&mut hasher, binding);
            hasher.update(source_sequence.to_le_bytes());
            digest_string(&mut hasher, text);
        }
        CanonicalCommand::RetainScopedPresentation {
            binding,
            delivery,
            rendered_text,
            purpose,
            ..
        } => {
            hasher.update([8]);
            digest_memory_binding(&mut hasher, binding);
            hasher.update(delivery.0.to_le_bytes());
            digest_string(&mut hasher, rendered_text);
            digest_string(&mut hasher, purpose);
        }
    }
    hasher.finalize().into()
}

fn digest_memory_binding(hasher: &mut Sha256, binding: &aelia_domain::MemoryBinding) {
    digest_string(hasher, &binding.bank);
    if let Some(scope) = &binding.conversation {
        hasher.update([1]);
        digest_string(hasher, scope.platform.as_str());
        digest_string(hasher, &scope.account);
        digest_string(hasher, scope.kind.as_str());
        digest_string(hasher, &scope.conversation);
        digest_string_opt(hasher, scope.thread.as_deref());
    } else {
        hasher.update([0]);
    }
}

fn digest_payload(hasher: &mut Sha256, payload: &EventPayload) {
    match payload {
        EventPayload::Experience { text } => {
            hasher.update([1]);
            digest_string(hasher, text);
        }
        EventPayload::StateChanged { value } => {
            hasher.update([2]);
            hasher.update(value.to_le_bytes());
        }
        EventPayload::Generic { kind, json } => {
            hasher.update([3]);
            digest_string(hasher, kind);
            digest_string(hasher, json);
        }
    }
}

fn digest_envelope(
    hasher: &mut Sha256,
    draft: &EventDraft,
    jobs: &[aelia_domain::OutboxJobSpec],
    legacy: bool,
) {
    digest_string(hasher, &draft.event_id);
    digest_string(hasher, draft.entity_id.as_str());
    digest_string(hasher, &draft.kind);
    hasher.update(draft.schema_version.to_le_bytes());
    hasher.update(draft.base_state_revision.unwrap_or(u64::MAX).to_le_bytes());
    digest_string_opt(hasher, draft.task_ref.as_deref());
    digest_string_opt(hasher, draft.context_ref.as_deref());
    hasher.update(draft.occurred_at.unwrap_or(u64::MAX).to_le_bytes());
    if legacy {
        hasher.update(draft.observed_at.to_le_bytes());
        hasher.update(draft.ingested_at.to_le_bytes());
    }
    digest_string(hasher, &draft.source.adapter_id);
    digest_string_opt(hasher, draft.source.actor_id.as_deref());
    digest_string(hasher, &draft.source.actor_type);
    digest_string(hasher, &draft.source.source_kind);
    digest_string_opt(hasher, draft.correlation_id.as_deref());
    digest_string_opt(hasher, draft.causation_id.as_deref());
    digest_string(hasher, &draft.provenance.source_ref);
    digest_string(hasher, &draft.provenance.verification);
    digest_string(hasher, &draft.scope.visibility);
    hasher.update([
        match draft.scope.retention_class {
            RetentionClass::Transient => 0,
            RetentionClass::Journal => 1,
            RetentionClass::IndexEligible => 2,
        },
        u8::from(draft.scope.memory_eligible),
    ]);
    digest_payload(hasher, &draft.payload);
    hasher.update((jobs.len() as u64).to_le_bytes());
    for job in jobs {
        digest_string(hasher, &job.destination);
        digest_string(hasher, &job.idempotency_key);
        hasher.update(job.attempt.to_le_bytes());
        digest_string_opt(hasher, job.lease_token.as_deref());
        hasher.update(job.lease_expires_at.unwrap_or(u64::MAX).to_le_bytes());
        hasher.update(job.next_retry_at.unwrap_or(u64::MAX).to_le_bytes());
        digest_string_opt(hasher, job.last_error_class.as_deref());
        hasher.update(job.source_revision.to_le_bytes());
        hasher.update(job.deletion_generation.to_le_bytes());
        hasher.update(job.scope_revision.to_le_bytes());
        hasher.update(job.bank_revision.to_le_bytes());
        hasher.update(job.config_revision.to_le_bytes());
    }
}

/// Freeze-audit revision cross-check: `cognitive_state.revision` must
/// equal `canonical_head.state_revision` (one revision space). A missing
/// cognitive row or a mismatch means the store predates the unification
/// (or was tampered with) and is refused as `Unavailable` rather than
/// operated on with forked counters.
pub(super) fn upgrade_recent_schema(conn: &Connection, version: i64) -> Result<(), CommitError> {
    if version < BELIEF_HISTORY_SCHEMA {
        conn.execute_batch(BELIEF_REVISIONS_MIGRATION)
            .map_err(unavailable)?;
    }
    if version < MEMORY_TIMING_SCHEMA {
        conn.execute_batch(MEMORY_TIMING_MIGRATION)
            .map_err(unavailable)?;
    }
    if version < LOCAL_PRESENTATION_SCHEMA {
        conn.execute_batch(LOCAL_PRESENTATION_MIGRATION)
            .map_err(unavailable)?;
    }
    if version < SCOPED_SOCIAL_SCHEMA {
        conn.execute_batch(SCOPED_SOCIAL_MIGRATION)
            .map_err(unavailable)?;
    }
    if version < SCHEMA_VERSION {
        conn.execute_batch(SOCIAL_LINEAGE_MIGRATION)
            .map_err(unavailable)?;
    }
    Ok(())
}

pub(super) fn verify_revision_alignment(conn: &Connection) -> Result<(), CommitError> {
    let (cognitive_revision, head_revision): (i64, i64) = conn
        .query_row(
            "SELECT c.revision, h.state_revision FROM cognitive_state c \
             JOIN canonical_head h ON h.singleton = 1 WHERE c.singleton = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(unavailable)?;
    if cognitive_revision != head_revision {
        return Err(CommitError::Unavailable);
    }
    Ok(())
}

fn read_head(conn: &Connection) -> Result<CanonicalHead, CommitError> {
    conn.query_row(
        "SELECT sequence, state_revision, state_value, (SELECT count(*) FROM outbox WHERE status = 'pending') FROM canonical_head WHERE singleton = 1",
        [], |row| Ok(CanonicalHead { sequence: nonnegative(row, 0)?, state_revision: nonnegative(row, 1)?, state_value: row.get(2)?, pending_jobs: nonnegative(row, 3)? }),
    ).map_err(unavailable)
}

fn digest_string(hasher: &mut Sha256, value: &str) {
    hasher.update((value.len() as u64).to_le_bytes());
    hasher.update(value.as_bytes());
}

fn digest_string_opt(hasher: &mut Sha256, value: Option<&str>) {
    match value {
        Some(text) => {
            hasher.update([1]);
            digest_string(hasher, text);
        }
        None => hasher.update([0]),
    }
}

pub(super) fn nonnegative(row: &rusqlite::Row<'_>, column: usize) -> rusqlite::Result<u64> {
    let value: i64 = row.get(column)?;
    u64::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(column, value))
}

fn unavailable<E>(_error: E) -> CommitError {
    CommitError::Unavailable
}
