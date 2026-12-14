use aelia_core::ports::canonical::CanonicalStore;
use aelia_domain::{
    CanonicalCommand, CanonicalHead, CommitError, CommitOutcome, CommitStatus, EntityId,
    EventPayload, Retention, RetentionClass,
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions, TryLockError},
    path::Path,
    time::Duration,
};

const APPLICATION_ID: i64 = 1095060545;
const MIGRATION: &str = include_str!("../../migrations/0001_canonical.sql");
const TASK_MIGRATION: &str = include_str!("../../migrations/0002_tasks.sql");
const RETENTION_MIGRATION: &str = include_str!("../../migrations/0003_retention.sql");
const DEADLINE_MIGRATION: &str = include_str!("../../migrations/0004_delivery_deadline.sql");
const GOAL_MIGRATION: &str = include_str!("../../migrations/0005_goals.sql");
const IDENTITY_MIGRATION: &str = include_str!("../../migrations/0006_identity.sql");
const ENVELOPE_MIGRATION: &str = include_str!("../../migrations/0007_event_envelope_outbox.sql");
const SCHEMA_VERSION: i64 = 7;

pub struct SqliteStore {
    pub(super) conn: Connection,
    pub(super) entity: EntityId,
    _writer_lock: File,
}

impl SqliteStore {
    pub fn open(state_dir: &Path, entity: &EntityId) -> Result<Self, CommitError> {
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
        let writer_lock = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock_path)
            .map_err(unavailable)?;
        writer_lock.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => CommitError::WriterAlreadyOpen,
            TryLockError::Error(_) => CommitError::Unavailable,
        })?;
        let mut conn = Connection::open_with_flags(
            db_path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE
                | rusqlite::OpenFlags::SQLITE_OPEN_CREATE
                | rusqlite::OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )
        .map_err(unavailable)?;
        conn.busy_timeout(Duration::from_secs(2))
            .map_err(unavailable)?;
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
            tx.execute(
                "INSERT INTO canonical_head VALUES (1, ?1, 0, 0, 1, 0)",
                [entity.as_str()],
            )
            .map_err(unavailable)?;
            tx.commit().map_err(unavailable)?;
        } else if application_id != APPLICATION_ID || !(1..=SCHEMA_VERSION).contains(&version) {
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
            tx.commit().map_err(unavailable)?;
        }
        let mode: String = conn
            .query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))
            .map_err(unavailable)?;
        if !mode.eq_ignore_ascii_case("wal") {
            return Err(CommitError::Unavailable);
        }
        conn.execute_batch("PRAGMA foreign_keys = ON; PRAGMA synchronous = FULL;")
            .map_err(unavailable)?;
        Ok(Self {
            conn,
            entity: entity.clone(),
            _writer_lock: writer_lock,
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
        if application_id != APPLICATION_ID || !(1..=SCHEMA_VERSION).contains(&version) {
            return Err(CommitError::WrongDatabase);
        }
        let entity: String = conn
            .query_row(
                "SELECT entity_id FROM canonical_head WHERE singleton = 1",
                [],
                |row| row.get(0),
            )
            .map_err(unavailable)?;
        Ok((EntityId::new(entity), read_head(&conn)?))
    }

    pub fn entity(&self) -> &EntityId {
        &self.entity
    }

    pub fn head(&self) -> Result<CanonicalHead, CommitError> {
        read_head(&self.conn)
    }

    fn current_revisions(&self) -> Result<(u64, u64), CommitError> {
        self.conn
            .query_row(
                "SELECT state_revision, identity_revision FROM canonical_head WHERE singleton = 1",
                [],
                |row| Ok((nonnegative(row, 0)?, nonnegative(row, 1)?)),
            )
            .map_err(unavailable)
    }

    pub fn commit(&mut self, command: &CanonicalCommand) -> Result<CommitOutcome, CommitError> {
        if !valid_id(command.key()) {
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
            validate_payload(&draft.payload)?;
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
        if matches!(command, CanonicalCommand::Envelope { .. }) {
            return self.commit_envelope(command);
        }
        let digest = fingerprint(command);
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(unavailable)?;
        let previous = tx.query_row(
            "SELECT digest, sequence, state_revision FROM command_results WHERE request_key = ?1", [command.key()],
            |row| Ok((row.get::<_, Vec<u8>>(0)?, nonnegative(row, 1)?, nonnegative(row, 2)?)),
        ).optional().map_err(unavailable)?;
        if let Some((previous_digest, sequence, state_revision)) = previous {
            if previous_digest.as_slice() != digest {
                return Err(CommitError::IdempotencyConflict);
            }
            let identity_revision: i64 = tx
                .query_row(
                    "SELECT identity_revision FROM events WHERE sequence = ?1",
                    [i64::try_from(sequence).map_err(|_| CommitError::Unavailable)?],
                    |row| row.get(0),
                )
                .map_err(unavailable)?;
            return Ok(CommitOutcome {
                status: CommitStatus::Duplicate,
                sequence: Some(sequence),
                state_revision,
                identity_revision: u64::try_from(identity_revision)
                    .map_err(|_| CommitError::Unavailable)?,
            });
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
        };
        let event_id = format!("{}:{sequence}", self.entity.as_str());
        tx.execute("INSERT INTO events(sequence, event_id, schema_version, kind, source, scope, state_revision, identity_revision, base_state_revision, state_value, approved_text) VALUES (?1, ?2, 1, ?3, ?4, 'local', ?5, ?6, ?7, ?8, ?9)", params![sequence, event_id, kind, source, result_revision, identity_revision, base, value, approved_text]).map_err(unavailable)?;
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

    fn commit_envelope(
        &mut self,
        command: &CanonicalCommand,
    ) -> Result<CommitOutcome, CommitError> {
        let CanonicalCommand::Envelope { key, draft, jobs } = command else {
            return Err(CommitError::Unavailable);
        };
        let digest = fingerprint(command);
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(unavailable)?;
        let previous = tx.query_row(
            "SELECT digest, sequence, state_revision FROM command_results WHERE request_key = ?1",
            [key.as_str()],
            |row| Ok((row.get::<_, Vec<u8>>(0)?, nonnegative(row, 1)?, nonnegative(row, 2)?)),
        ).optional().map_err(unavailable)?;
        if let Some((previous_digest, sequence, state_revision)) = previous {
            if previous_digest.as_slice() != digest {
                return Err(CommitError::IdempotencyConflict);
            }
            let identity_revision: i64 = tx
                .query_row(
                    "SELECT identity_revision FROM events WHERE sequence = ?1",
                    [i64::try_from(sequence).map_err(|_| CommitError::Unavailable)?],
                    |row| row.get(0),
                )
                .map_err(unavailable)?;
            return Ok(CommitOutcome {
                status: CommitStatus::Duplicate,
                sequence: Some(sequence),
                state_revision,
                identity_revision: u64::try_from(identity_revision)
                    .map_err(|_| CommitError::Unavailable)?,
            });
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
        let sequence = sequence.checked_add(1).ok_or(CommitError::Unavailable)?;
        let result_revision = match &draft.payload {
            EventPayload::StateChanged { .. } => {
                let result = revision.checked_add(1).ok_or(CommitError::Unavailable)?;
                let EventPayload::StateChanged { value } = &draft.payload else {
                    unreachable!();
                };
                tx.execute("UPDATE canonical_head SET sequence = ?1, state_revision = ?2, state_value = ?3 WHERE singleton = 1", params![sequence, result, value]).map_err(unavailable)?;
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
        let scope = draft.scope.visibility.as_str();
        let base = draft.base_state_revision.map(|value| value as i64);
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
        tx.execute(
            "INSERT INTO events(sequence, event_id, schema_version, kind, source, scope, state_revision, identity_revision, base_state_revision, state_value, approved_text, entity_id, task_ref, context_ref, occurred_at, observed_at, source_kind, actor_type, actor_id, correlation_id, causation_id, provenance_ref, verification, retention_class, memory_eligible, payload_json) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25, ?26)",
            params![
                sequence,
                event_id,
                i64::from(draft.schema_version),
                kind,
                source,
                scope,
                result_revision,
                identity_revision,
                base,
                state_value,
                approved_text,
                entity,
                draft.task_ref.as_deref(),
                draft.context_ref.as_deref(),
                i64::try_from(draft.occurred_at).map_err(|_| CommitError::Unavailable)?,
                i64::try_from(draft.observed_at).map_err(|_| CommitError::Unavailable)?,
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
            ],
        )
        .map_err(unavailable)?;
        tx.execute(
            "INSERT INTO command_results(request_key, digest, sequence, state_revision, identity_revision) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![key.as_str(), &digest[..], sequence, result_revision, identity_revision],
        )
        .map_err(unavailable)?;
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

fn validate_payload(payload: &EventPayload) -> Result<(), CommitError> {
    match payload {
        EventPayload::Experience { text } if text.len() > 64_000 => Err(CommitError::InvalidInput),
        EventPayload::Generic { kind, json } if kind.trim().is_empty() || json.is_empty() => {
            Err(CommitError::InvalidInput)
        }
        _ => Ok(()),
    }
}

fn payload_json(payload: &EventPayload) -> Option<String> {
    match payload {
        EventPayload::Experience { text } => Some(serde_json::json!({ "text": text }).to_string()),
        EventPayload::StateChanged { value } => {
            Some(serde_json::json!({ "value": value }).to_string())
        }
        EventPayload::Generic { kind, json } => {
            Some(format!("{{\"payload\":\"{kind}\",\"data\":{json}}}"))
        }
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

fn fingerprint(command: &CanonicalCommand) -> [u8; 32] {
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
            digest_string(&mut hasher, &draft.event_id);
            digest_string(&mut hasher, draft.entity_id.as_str());
            digest_string(&mut hasher, &draft.kind);
            hasher.update(draft.schema_version.to_le_bytes());
            hasher.update(draft.base_state_revision.unwrap_or(u64::MAX).to_le_bytes());
            digest_string_opt(&mut hasher, draft.task_ref.as_deref());
            digest_string_opt(&mut hasher, draft.context_ref.as_deref());
            hasher.update(draft.occurred_at.to_le_bytes());
            hasher.update(draft.observed_at.to_le_bytes());
            hasher.update(draft.ingested_at.to_le_bytes());
            digest_string(&mut hasher, &draft.source.adapter_id);
            digest_string_opt(&mut hasher, draft.source.actor_id.as_deref());
            digest_string(&mut hasher, &draft.source.actor_type);
            digest_string(&mut hasher, &draft.source.source_kind);
            digest_string_opt(&mut hasher, draft.correlation_id.as_deref());
            digest_string_opt(&mut hasher, draft.causation_id.as_deref());
            digest_string(&mut hasher, &draft.provenance.source_ref);
            digest_string(&mut hasher, &draft.provenance.verification);
            digest_string(&mut hasher, &draft.scope.visibility);
            hasher.update([
                match draft.scope.retention_class {
                    RetentionClass::Transient => 0,
                    RetentionClass::Journal => 1,
                    RetentionClass::IndexEligible => 2,
                },
                u8::from(draft.scope.memory_eligible),
            ]);
            match &draft.payload {
                EventPayload::Experience { text } => {
                    hasher.update([1]);
                    digest_string(&mut hasher, text);
                }
                EventPayload::StateChanged { value } => {
                    hasher.update([2]);
                    hasher.update(value.to_le_bytes());
                }
                EventPayload::Generic { kind, json } => {
                    hasher.update([3]);
                    digest_string(&mut hasher, kind);
                    digest_string(&mut hasher, json);
                }
            }
            hasher.update((jobs.len() as u64).to_le_bytes());
            for job in jobs {
                digest_string(&mut hasher, &job.destination);
                digest_string(&mut hasher, &job.idempotency_key);
                hasher.update(job.attempt.to_le_bytes());
                digest_string_opt(&mut hasher, job.lease_token.as_deref());
                hasher.update(job.lease_expires_at.unwrap_or(u64::MAX).to_le_bytes());
                hasher.update(job.next_retry_at.unwrap_or(u64::MAX).to_le_bytes());
                digest_string_opt(&mut hasher, job.last_error_class.as_deref());
                hasher.update(job.source_revision.to_le_bytes());
                hasher.update(job.deletion_generation.to_le_bytes());
                hasher.update(job.scope_revision.to_le_bytes());
                hasher.update(job.bank_revision.to_le_bytes());
                hasher.update(job.config_revision.to_le_bytes());
            }
        }
    }
    hasher.finalize().into()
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

fn nonnegative(row: &rusqlite::Row<'_>, column: usize) -> rusqlite::Result<u64> {
    let value: i64 = row.get(column)?;
    u64::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(column, value))
}

fn unavailable<E>(_error: E) -> CommitError {
    CommitError::Unavailable
}
