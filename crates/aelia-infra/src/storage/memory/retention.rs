use crate::storage::{
    SqliteStore,
    perception::ingress::{ensure_unpaused, signed},
    pressure::WRITE_HEADROOM_BYTES,
    sqlite::{duplicate_request, legacy_fingerprint},
};
use aelia_domain::{CanonicalCommand, CommitError, CommitOutcome, CommitStatus, ConversationScope};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeletionProgress {
    /// Bytes could still exist in SQLite pages and snapshots. No provider or
    /// physical deletion is claimed by this status.
    CanonicalSuppressed { generation: u64 },
}

impl SqliteStore {
    pub(in crate::storage) fn commit_correction(
        &self,
        command: &CanonicalCommand,
    ) -> Result<CommitOutcome, CommitError> {
        let CanonicalCommand::CorrectLocalExperience {
            key,
            source_sequence,
            text,
        } = command
        else {
            return Err(CommitError::InvalidInput);
        };
        if text.trim().is_empty() || text.len() > 64_000 {
            return Err(CommitError::InvalidInput);
        }
        let source = signed(*source_sequence)?;
        let digest = legacy_fingerprint(command);
        let tx = rusqlite::Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)
            .map_err(db_error)?;
        if let Some(duplicate) = duplicate_request(&tx, key, |_| digest)? {
            return Ok(duplicate);
        }
        ensure_unpaused(&tx)?;
        let (source_id, indexed, needs_delete): (String, bool, bool) = tx.query_row(
            "SELECT e.event_id, e.memory_eligible,
             EXISTS(SELECT 1 FROM memory_projection_links l WHERE l.source_sequence=e.sequence AND l.state IN ('current','stale'))
                AND NOT EXISTS(SELECT 1 FROM outbox o WHERE o.source_sequence=e.sequence AND o.destination='memory_delete')
             FROM events e WHERE e.sequence=?1 AND e.kind='experience.recorded' AND e.entity_id=?2
              AND e.approved_text IS NOT NULL AND e.payload_json IS NULL AND e.content_history=1
              AND e.visibility='local' AND e.conversation_platform IS NULL AND e.conversation_account IS NULL
              AND e.conversation_kind IS NULL AND e.conversation_id IS NULL AND e.conversation_thread IS NULL
              AND e.portable_source_id IS NULL AND e.portable_origin_lineage IS NULL
              AND ((e.retention_class='journal' AND NOT e.memory_eligible)
                   OR (e.retention_class='index_eligible' AND e.memory_eligible))
              AND NOT EXISTS(SELECT 1 FROM suppressions s WHERE s.source_sequence=e.sequence)",
            params![source, self.entity.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        ).optional().map_err(db_error)?.ok_or(CommitError::InvalidInput)?;
        let write_bytes = WRITE_HEADROOM_BYTES.saturating_add(text.len() as u64);
        self.admit_storage(
            3 + u64::from(indexed) + u64::from(needs_delete),
            write_bytes,
        )?;
        suppress_in_transaction(&tx, &self.entity, source)?;
        let (sequence, state_revision, identity_revision): (i64, i64, i64) = tx.query_row(
            "UPDATE canonical_head SET sequence=sequence+1 WHERE singleton=1 RETURNING sequence,state_revision,identity_revision",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        ).map_err(db_error)?;
        tx.execute("INSERT INTO events(sequence,event_id,schema_version,kind,source,scope,state_revision,identity_revision,
            approved_text,entity_id,retention_class,memory_eligible,content_history,provenance_ref,causation_id,ingested_at_ms)
            VALUES (?1,?2,1,'experience.recorded','core','local',?3,?4,?5,?6,?7,?8,1,?9,?9,
                CAST(round(unixepoch('subsec')*1000) AS INTEGER))",
            params![sequence, format!("{}:{sequence}", self.entity.as_str()), state_revision, identity_revision,
                text, self.entity.as_str(), if indexed { "index_eligible" } else { "journal" }, indexed, source_id],
        ).map_err(db_error)?;
        tx.execute(
            "INSERT INTO command_results(request_key,digest,sequence,state_revision,identity_revision) VALUES (?1,?2,?3,?4,?5)",
            params![key, &digest[..], sequence, state_revision, identity_revision],
        ).map_err(db_error)?;
        if indexed {
            tx.execute(
                "INSERT INTO outbox(source_sequence,destination) VALUES (?1,'memory')",
                [sequence],
            )
            .map_err(db_error)?;
        }
        let outcome = CommitOutcome {
            status: CommitStatus::Applied,
            sequence: Some(u64::try_from(sequence).map_err(|_| CommitError::Unavailable)?),
            state_revision: u64::try_from(state_revision).map_err(|_| CommitError::Unavailable)?,
            identity_revision: u64::try_from(identity_revision)
                .map_err(|_| CommitError::Unavailable)?,
        };
        self.check_storage_commit(write_bytes)?;
        tx.commit().map_err(db_error)?;
        Ok(outcome)
    }

    pub(in crate::storage) fn commit_presentation_experience(
        &self,
        command: &CanonicalCommand,
    ) -> Result<CommitOutcome, CommitError> {
        let CanonicalCommand::RetainLocalPresentation {
            key,
            delivery,
            rendered_text,
            purpose,
        } = command
        else {
            return Err(CommitError::InvalidInput);
        };
        if rendered_text.trim().is_empty()
            || rendered_text.len() > crate::storage::LocalPresentationDraft::MAX_TEXT_BYTES
            || purpose.trim() != purpose
            || !(1..=128).contains(&purpose.len())
            || !purpose
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b' ' | b'-' | b'_'))
        {
            return Err(CommitError::InvalidInput);
        }
        let text = format!(
            "Canonical local presentation receipt: {} displayed the message '{}' for the {}.",
            self.entity.as_str(),
            rendered_text,
            purpose
        );
        if text.len() > 64_000 {
            return Err(CommitError::InvalidInput);
        }
        let tx = rusqlite::Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)
            .map_err(db_error)?;
        if let Some(duplicate) = duplicate_request(&tx, key, |_| legacy_fingerprint(command))? {
            return Ok(duplicate);
        }
        ensure_unpaused(&tx)?;
        let (receipt, attempt) = crate::storage::perception::presentation::approve_receipted_text(
            &tx,
            *delivery,
            &self.entity,
            rendered_text,
        )?;
        let write_bytes = WRITE_HEADROOM_BYTES.saturating_add(text.len() as u64);
        self.admit_storage(3, write_bytes)?;
        let sequence = crate::storage::perception::participation::append_event(
            &tx,
            &self.entity,
            "experience.recorded",
            None,
        )?;
        let sequence_sql = signed(sequence)?;
        let receipt_ref = format!("{}:{receipt}", self.entity.as_str());
        tx.execute("UPDATE events SET source='local-presentation-experience',source_kind='approved_renderer_experience',
            approved_text=?1,retention_class='index_eligible',memory_eligible=1,content_history=1,
            provenance_ref=?2,causation_id=?2,verification='renderer_text_verified',task_ref=?3,task_attempt_ref=?4,
            (context_ref,observed_at)=(SELECT context_ref,observed_at FROM events WHERE sequence=?5),
            ingested_at_ms=CAST(round(unixepoch('subsec')*1000) AS INTEGER) WHERE sequence=?6",
            params![text, receipt_ref, format!("task:{}", attempt.task_id.0),
                format!("{}:{}:{}", attempt.task_id.0, attempt.attempt_id, attempt.fence), signed(receipt)?, sequence_sql],
        ).map_err(db_error)?;
        tx.execute(
            "UPDATE local_presentations SET experience_sequence=?1 WHERE delivery_id=?2",
            params![sequence_sql, signed(delivery.0)?],
        )
        .map_err(db_error)?;
        tx.execute("INSERT INTO command_results(request_key,digest,sequence,state_revision,identity_revision)
            SELECT ?1,?2,sequence,state_revision,identity_revision FROM events WHERE sequence=?3",
            params![key, &legacy_fingerprint(command)[..], sequence_sql]).map_err(db_error)?;
        tx.execute("INSERT INTO outbox(source_sequence,destination,source_revision) VALUES (?1,'memory',?1)",
            [sequence_sql]).map_err(db_error)?;
        let (state_revision, identity_revision) = tx
            .query_row(
                "SELECT state_revision,identity_revision FROM canonical_head WHERE singleton=1",
                [],
                |row| {
                    Ok((
                        crate::storage::sqlite::nonnegative(row, 0)?,
                        crate::storage::sqlite::nonnegative(row, 1)?,
                    ))
                },
            )
            .map_err(db_error)?;
        self.check_storage_commit(write_bytes)?;
        tx.commit().map_err(db_error)?;
        Ok(CommitOutcome {
            status: CommitStatus::Applied,
            sequence: Some(sequence),
            state_revision,
            identity_revision,
        })
    }

    /// Only the trusted local coordinator can read eligible canonical sources.
    pub fn read_retained(&self, source: u64) -> Result<Option<String>, CommitError> {
        self.read_retained_for(source, None)
    }

    pub fn read_scoped_retained(
        &self,
        source: u64,
        scope: &ConversationScope,
    ) -> Result<Option<String>, CommitError> {
        if !scope.is_valid() {
            return Err(CommitError::InvalidInput);
        }
        self.read_retained_for(source, Some(scope))
    }

    fn read_retained_for(
        &self,
        source: u64,
        scope: Option<&ConversationScope>,
    ) -> Result<Option<String>, CommitError> {
        let source = i64::try_from(source).map_err(|_| CommitError::InvalidInput)?;
        self.conn.query_row(
            "SELECT approved_text FROM events WHERE sequence=?1 AND approved_text IS NOT NULL
             AND conversation_platform IS ?2 AND conversation_account IS ?3 AND conversation_kind IS ?4
             AND conversation_id IS ?5 AND conversation_thread IS ?6
             AND NOT EXISTS(SELECT 1 FROM suppressions WHERE source_sequence=?1)",
            params![source, scope.map(|s| s.platform.as_str()), scope.map(|s| s.account.as_str()),
                scope.map(|s| s.kind.as_str()), scope.map(|s| s.conversation.as_str()), scope.and_then(|s| s.thread.as_deref())],
            |row| row.get(0),
        ).optional().map_err(db_error)
    }

    pub fn suppression_generation(&self, source: u64) -> Result<u64, CommitError> {
        let source = i64::try_from(source).map_err(|_| CommitError::InvalidInput)?;
        let generation: Option<i64> = self
            .conn
            .query_row(
                "SELECT deletion_generation FROM suppressions WHERE source_sequence=?1",
                [source],
                |row| row.get(0),
            )
            .optional()
            .map_err(db_error)?;
        Ok(generation.map_or(0, |value| value.max(0) as u64))
    }

    /// Suppression is deliberately not exposed through the CLI or an external
    /// provider endpoint. Callers must first authorize the local deletion.
    pub fn suppress_source(&mut self, source: u64) -> Result<DeletionProgress, CommitError> {
        let source = i64::try_from(source).map_err(|_| CommitError::InvalidInput)?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        let outcome = suppress_in_transaction(&tx, &self.entity, source)?;
        tx.commit().map_err(db_error)?;
        Ok(outcome)
    }
}

pub(in crate::storage) fn suppress_in_transaction(
    tx: &Connection,
    entity: &aelia_domain::EntityId,
    source: i64,
) -> Result<DeletionProgress, CommitError> {
    let previous: Option<i64> = tx
        .query_row(
            "SELECT deletion_generation FROM suppressions WHERE source_sequence=?1",
            [source],
            |row| row.get(0),
        )
        .optional()
        .map_err(db_error)?;
    if let Some(generation) = previous {
        return Ok(DeletionProgress::CanonicalSuppressed {
            generation: u64::try_from(generation).map_err(|_| CommitError::Unavailable)?,
        });
    }
    let generation = next_deletion_generation(tx)?;
    let state_base = if apply_suppression(tx, source, generation)? {
        Some(crate::storage::memory::beliefs::advance_belief_state(tx)?)
    } else {
        None
    };
    let sequence: i64 = tx
        .query_row(
            "UPDATE canonical_head SET sequence=sequence+1 WHERE singleton=1 RETURNING sequence",
            [],
            |row| row.get(0),
        )
        .map_err(db_error)?;
    let event_id = format!("{}:{sequence}", entity.as_str());
    tx.execute("INSERT INTO events(sequence,event_id,schema_version,kind,source,scope,state_revision,identity_revision,base_state_revision) SELECT ?1,?2,1,'experience.suppressed',?3,'local',state_revision,identity_revision,?4 FROM canonical_head WHERE singleton=1", params![sequence,event_id, format!("source:{source}"), state_base]).map_err(db_error)?;
    let generation = u64::try_from(generation).map_err(|_| CommitError::Unavailable)?;
    Ok(DeletionProgress::CanonicalSuppressed { generation })
}

fn next_deletion_generation(tx: &Connection) -> Result<i64, CommitError> {
    let generation: i64 = tx
        .query_row(
            "SELECT coalesce(max(deletion_generation),0) FROM suppressions",
            [],
            |row| row.get(0),
        )
        .map_err(db_error)?;
    generation.checked_add(1).ok_or(CommitError::Unavailable)
}

pub(in crate::storage) fn apply_suppression(
    tx: &Connection,
    source: i64,
    generation: i64,
) -> Result<bool, CommitError> {
    let changed = tx.execute("UPDATE events SET approved_text=NULL, payload_json=NULL, memory_eligible=0, content_history=1
            WHERE sequence=?1 AND content_history=1 AND (approved_text IS NOT NULL OR payload_json IS NOT NULL)", [source]).map_err(db_error)?;
    if changed != 1 {
        return Err(CommitError::InvalidInput);
    }
    tx.execute(
        "INSERT INTO suppressions VALUES (?1,?2)",
        params![source, generation],
    )
    .map_err(db_error)?;
    tx.execute("UPDATE outbox SET status='suppressed' WHERE source_sequence=?1 AND destination<>'memory_delete'
             AND status IN ('pending','retryable_failed') AND (destination<>'memory' OR operation_ref IS NULL)", [source]).map_err(db_error)?;
    tx.execute("INSERT OR IGNORE INTO outbox(source_sequence,destination,source_revision,deletion_generation,bank_revision,idempotency_key)
            SELECT source_sequence,'memory_delete',source_revision,deletion_generation,bank_revision,'memory-delete:'||source_sequence
            FROM memory_projection_links WHERE source_sequence=?1 AND state IN ('current','stale')", [source]).map_err(db_error)?;
    tx.execute("UPDATE memory_projection_links SET state='provider_pending' WHERE source_sequence=?1 AND state IN ('current','stale')", [source]).map_err(db_error)?;
    redact_dependent_beliefs(tx, source)
}

pub(in crate::storage) fn redact_dependent_beliefs(
    tx: &Connection,
    source: i64,
) -> Result<bool, CommitError> {
    tx.execute("UPDATE belief_revisions SET proposition=NULL WHERE proposition IS NOT NULL AND EXISTS(
        SELECT 1 FROM json_each(evidence_json) item
        WHERE json_extract(item.value,'$.source_id')=(SELECT coalesce(portable_source_id,event_id) FROM events WHERE sequence=?1)
        UNION ALL
        SELECT 1 FROM json_each(contradicting_json) item
        WHERE json_extract(item.value,'$.source_id')=(SELECT coalesce(portable_source_id,event_id) FROM events WHERE sequence=?1)
        )", [source]).map_err(db_error)?;
    let active: bool = tx.query_row(&format!("SELECT EXISTS(SELECT 1 FROM adopted_beliefs b
        WHERE b.claim<>'' AND NOT {} AND EXISTS(
            SELECT 1 FROM json_each(b.evidence_json) item
            WHERE json_extract(item.value,'$.source_id')=(SELECT coalesce(portable_source_id,event_id) FROM events WHERE sequence=?1)))",
        crate::storage::memory::beliefs::IMPORT_INVALIDATED), [source], |row| row.get(0)).map_err(db_error)?;
    tx.execute("UPDATE adopted_beliefs SET claim='' WHERE claim<>'' AND EXISTS(
            SELECT 1 FROM json_each(adopted_beliefs.evidence_json) item
            WHERE json_extract(item.value,'$.source_id')=(SELECT coalesce(portable_source_id,event_id) FROM events WHERE sequence=?1)
        )", [source]).map_err(db_error)?;
    Ok(active)
}

fn db_error(_: rusqlite::Error) -> CommitError {
    CommitError::Unavailable
}
