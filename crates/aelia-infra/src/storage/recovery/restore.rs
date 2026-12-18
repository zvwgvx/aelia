use crate::storage::{
    CheckpointKind, CheckpointManifest, RestoreError, SqliteStore,
    memory::beliefs::{canonical_evidence_source, projections_consistent},
    memory::retention::{apply_suppression, redact_dependent_beliefs},
    perception::participation::append_event,
    recovery::checkpoints::{
        check_history, copy_to_staging, hash_file, inspect_manifest, open_database,
        upgrade_archive, verified_checkpoint,
    },
};
use aelia_domain::{CommitError, EntityId};
use rusqlite::{Connection, OpenFlags, TransactionBehavior, params, types::ValueRef};
use std::path::Path;

const RETAINED_RECOVERY_EVENT: &str = "recovery.retained";
pub(in crate::storage) const RETAINED_RECOVERY_KEY: &str = "aelia:internal:retained-restore";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetainedRestoreReport {
    pub sequence: u64,
    pub state_revision: u64,
    pub identity_revision: u64,
}

impl SqliteStore {
    pub fn restore_retained_checkpoint(
        &mut self,
        checkpoint: &Path,
        destination: &Path,
    ) -> Result<RetainedRestoreReport, RestoreError> {
        let (image, manifest) = verified_checkpoint(checkpoint)?;
        if manifest.kind != CheckpointKind::RetainedLocal {
            return Err(RestoreError::UnsupportedHistory);
        }
        if self.entity != manifest.entity {
            return Err(CommitError::EntityMismatch.into());
        }
        if !self.conn.is_autocommit() {
            return Err(CommitError::Busy.into());
        }
        let ledger = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(integrity)?;
        let stage = copy_to_staging(&image, destination, &manifest.sha256)?;
        {
            let mut target = open_database(&stage, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
            target
                .execute_batch(
                    "PRAGMA foreign_keys=ON; PRAGMA synchronous=FULL; PRAGMA secure_delete=ON",
                )
                .map_err(integrity)?;
            let tx = target
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(integrity)?;
            validate_ledger(&ledger, &tx, &manifest)?;
            upgrade_archive(&tx, &manifest)?;
            apply_ledger(&ledger, &tx, &manifest.entity)?;
            validate_beliefs(&tx)?;
            quarantine_provider_state(&ledger, &tx)?;
            tx.execute(
                "UPDATE controller_control SET paused=1 WHERE singleton=1",
                [],
            )
            .map_err(integrity)?;
            let sequence = i64::try_from(append_event(
                &tx,
                &manifest.entity,
                RETAINED_RECOVERY_EVENT,
                None,
            )?)
            .map_err(integrity)?;
            tx.execute("INSERT INTO command_results(request_key,digest,sequence,state_revision,identity_revision)
                SELECT ?1,zeroblob(32),sequence,state_revision,identity_revision FROM events WHERE sequence=?2
                ON CONFLICT(request_key) DO UPDATE SET digest=excluded.digest,sequence=excluded.sequence,
                    state_revision=excluded.state_revision,identity_revision=excluded.identity_revision",
                params![RETAINED_RECOVERY_KEY, sequence])
                .map_err(integrity)?;
            tx.pragma_update(
                None,
                "application_id",
                crate::storage::sqlite::APPLICATION_ID,
            )
            .map_err(integrity)?;
            tx.commit().map_err(integrity)?;
            target.execute_batch("VACUUM").map_err(integrity)?;
        }
        let restored = inspect_manifest(
            &stage,
            hash_file(&stage)?,
            CheckpointKind::RetainedLocal,
            crate::storage::sqlite::APPLICATION_ID,
        )?;
        stage.install()?;
        drop(ledger);
        Ok(RetainedRestoreReport {
            sequence: restored.sequence,
            state_revision: restored.state_revision,
            identity_revision: restored.identity_revision,
        })
    }
}

fn validate_ledger(
    authority: &Connection,
    checkpoint: &Connection,
    manifest: &CheckpointManifest,
) -> Result<(), RestoreError> {
    check_history(authority, CheckpointKind::RetainedLocal)?;
    if ledger_lineage(authority)? != ledger_lineage(checkpoint)? {
        return Err(RestoreError::Integrity);
    }
    let (head, count, last, first): (i64, i64, i64, i64) = authority.query_row(
        "SELECT sequence,(SELECT count(*) FROM events),(SELECT coalesce(max(sequence),0) FROM events),
            (SELECT coalesce(min(sequence),1) FROM events) FROM canonical_head WHERE singleton=1",
        [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    ).map_err(integrity)?;
    let sequence = i64::try_from(manifest.sequence).map_err(integrity)?;
    if head < sequence || head != count || head != last || first != 1 {
        return Err(RestoreError::JournalGap);
    }
    let bindings = |conn: &Connection| -> Result<_, RestoreError> {
        conn.query_row(
            "SELECT (SELECT bank FROM memory_bindings WHERE scope_key='null'),
            (SELECT revision FROM memory_bindings WHERE scope_key='null'),
            (SELECT policy_fingerprint FROM memory_bindings WHERE scope_key='null')",
            [],
            |row| {
                Ok((
                    row.get::<_, Option<String>>(0)?,
                    row.get::<_, Option<i64>>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            },
        )
        .map_err(integrity)
    };
    if bindings(authority)? != bindings(checkpoint)? {
        return Err(RestoreError::UnsupportedHistory);
    }
    let mut left = authority.prepare(PREFIX).map_err(integrity)?;
    let mut right = checkpoint.prepare(PREFIX).map_err(integrity)?;
    let mut current = left.query([sequence]).map_err(integrity)?;
    let mut base = right.query([sequence]).map_err(integrity)?;
    while let Some(before) = base.next().map_err(integrity)? {
        let after = current
            .next()
            .map_err(integrity)?
            .ok_or(RestoreError::JournalGap)?;
        for field in 0..11 {
            if before.get_ref(field).map_err(integrity)?
                != after.get_ref(field).map_err(integrity)?
            {
                return Err(RestoreError::Integrity);
            }
        }
        let prior_deleted: Option<i64> = before.get(11).map_err(integrity)?;
        let now_deleted: Option<i64> = after.get(11).map_err(integrity)?;
        let prior_text = before.get_ref(12).map_err(integrity)?;
        let prior_payload = before.get_ref(13).map_err(integrity)?;
        let prior_eligible: bool = before.get(14).map_err(integrity)?;
        let now_text = after.get_ref(12).map_err(integrity)?;
        let now_payload = after.get_ref(13).map_err(integrity)?;
        let now_eligible: bool = after.get(14).map_err(integrity)?;
        if (prior_deleted.is_some() && now_deleted != prior_deleted)
            || (now_deleted.is_some()
                && (now_text != ValueRef::Null || now_payload != ValueRef::Null || now_eligible))
            || (now_deleted.is_none()
                && (prior_text != now_text
                    || prior_payload != now_payload
                    || prior_eligible != now_eligible))
        {
            return Err(RestoreError::Integrity);
        }
    }
    Ok(())
}

const PREFIX: &str = "SELECT e.sequence,e.event_id,e.kind,e.source,e.ingested_at,e.state_revision,e.identity_revision,
    e.base_state_revision,e.state_value,e.provenance_ref,e.retention_class,s.deletion_generation,e.approved_text,e.payload_json,e.memory_eligible
    FROM events e LEFT JOIN suppressions s ON s.source_sequence=e.sequence
    WHERE e.sequence<=?1 ORDER BY e.sequence";

fn ledger_lineage(conn: &Connection) -> Result<String, RestoreError> {
    let lineage: String = conn
        .query_row(
            "SELECT lineage FROM memory_export_authority WHERE singleton=1",
            [],
            |r| r.get(0),
        )
        .map_err(integrity)?;
    if lineage.len() != 32 || !lineage.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(RestoreError::Integrity);
    }
    Ok(lineage)
}

fn apply_ledger(
    authority: &Connection,
    target: &Connection,
    entity: &EntityId,
) -> Result<(), RestoreError> {
    let cutoff: i64 = target
        .query_row(
            "SELECT sequence FROM canonical_head WHERE singleton=1",
            [],
            |r| r.get(0),
        )
        .map_err(integrity)?;
    let mut statement = authority
        .prepare(
            "SELECT source_sequence,deletion_generation FROM suppressions
        WHERE source_sequence<=?1 ORDER BY deletion_generation",
        )
        .map_err(integrity)?;
    let mut rows = statement.query([cutoff]).map_err(integrity)?;
    while let Some(row) = rows.next().map_err(integrity)? {
        let source: i64 = row.get(0).map_err(integrity)?;
        let generation: i64 = row.get(1).map_err(integrity)?;
        let already_suppressed: bool = target
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM suppressions WHERE source_sequence=?1)",
                [source],
                |r| r.get(0),
            )
            .map_err(integrity)?;
        if already_suppressed {
            redact_dependent_beliefs(target, source)?;
        } else {
            let base = if apply_suppression(target, source, generation)? {
                Some(crate::storage::memory::beliefs::advance_belief_state(
                    target,
                )?)
            } else {
                None
            };
            let sequence = append_event(target, entity, "recovery.suppression_applied", None)?;
            target
                .execute(
                    "UPDATE events SET provenance_ref=?1,base_state_revision=?2 WHERE sequence=?3",
                    params![
                        format!("source:{source}#{generation}"),
                        base,
                        i64::try_from(sequence).map_err(integrity)?
                    ],
                )
                .map_err(integrity)?;
        }
    }
    Ok(())
}

pub(in crate::storage) fn validate_beliefs(target: &Connection) -> Result<(), RestoreError> {
    if !projections_consistent(target).map_err(integrity)? {
        return Err(RestoreError::Integrity);
    }
    let mut statement = target
        .prepare(
            "SELECT b.bank,r.status,r.evidence_json,r.contradicting_json,r.metadata_json,
            e.kind,e.entity_id=h.entity_id AND e.approved_text IS NULL AND e.payload_json IS NULL
             AND e.content_history=1 AND e.sequence<=h.sequence
            FROM belief_revisions r JOIN adopted_beliefs b USING(belief_id)
            JOIN events e ON e.sequence=r.event_sequence CROSS JOIN canonical_head h
            WHERE h.singleton=1 AND r.proposition IS NOT NULL",
        )
        .map_err(integrity)?;
    let mut rows = statement.query([]).map_err(integrity)?;
    while let Some(row) = rows.next().map_err(integrity)? {
        let bank: String = row.get(0).map_err(integrity)?;
        let status: String = row.get(1).map_err(integrity)?;
        let supporting: String = row.get(2).map_err(integrity)?;
        let contradicting: String = row.get(3).map_err(integrity)?;
        let metadata: String = row.get(4).map_err(integrity)?;
        let kind: String = row.get(5).map_err(integrity)?;
        let valid_event: Option<bool> = row.get(6).map_err(integrity)?;
        let _: aelia_domain::BeliefReview = serde_json::from_str(&metadata).map_err(integrity)?;
        let supporting: Vec<aelia_domain::Provenance> =
            serde_json::from_str(&supporting).map_err(integrity)?;
        let contradicting: Vec<aelia_domain::Provenance> =
            serde_json::from_str(&contradicting).map_err(integrity)?;
        if valid_event != Some(true)
            || !matches!(
                (status.as_str(), kind.as_str()),
                ("adopted", "belief.adopted") | ("contested", "belief.contested")
            )
            || supporting.is_empty()
            || (contradicting.is_empty() == (status == "contested"))
            || supporting.len() + contradicting.len() > 64
        {
            return Err(RestoreError::Integrity);
        }
        for source in supporting.iter().chain(&contradicting) {
            if !canonical_evidence_source(target, &bank, None, source)? {
                return Err(RestoreError::UnsupportedHistory);
            }
        }
    }
    Ok(())
}

fn quarantine_provider_state(
    authority: &Connection,
    target: &Connection,
) -> Result<(), RestoreError> {
    let mut statement = authority
        .prepare(
            "SELECT source_sequence,destination FROM outbox
        WHERE destination IN ('memory','memory_delete') AND (attempt>0 OR operation_ref IS NOT NULL)
        ORDER BY source_sequence,destination",
        )
        .map_err(integrity)?;
    let mut rows = statement.query([]).map_err(integrity)?;
    let mut fence = target.prepare("UPDATE outbox SET status='uncertain',lease_token=NULL,lease_expires_at=NULL
        WHERE source_sequence=?1 AND destination=?2 AND status IN ('pending','leased','retryable_failed')")
        .map_err(integrity)?;
    while let Some(row) = rows.next().map_err(integrity)? {
        let source: i64 = row.get(0).map_err(integrity)?;
        let destination: String = row.get(1).map_err(integrity)?;
        fence
            .execute(params![source, destination])
            .map_err(integrity)?;
    }
    target.execute_batch("UPDATE memory_projection_links SET state='stale' WHERE state='current';
        UPDATE memory_model_refreshes SET state='uncertain' WHERE state IN ('submitting','pending');
        UPDATE memory_model_refreshes SET state='stale' WHERE state IN ('succeeded','failed');
        UPDATE outbox SET status='uncertain', lease_token=NULL, lease_expires_at=NULL
         WHERE destination IN ('memory','memory_delete') AND status IN ('pending','leased','retryable_failed')
          AND (attempt>0 OR operation_ref IS NOT NULL OR destination='memory_delete');
        UPDATE memory_export_authority SET lineage=lower(hex(randomblob(16))) WHERE singleton=1;")
        .map_err(integrity)
}

fn integrity<E>(_: E) -> RestoreError {
    RestoreError::Integrity
}
