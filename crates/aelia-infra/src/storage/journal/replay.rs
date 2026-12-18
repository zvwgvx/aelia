use crate::storage::{
    RestoreError, SqliteStore,
    recovery::checkpoints::{
        CheckpointKind, copy_to_staging, open_database, upgrade_archive, verified_checkpoint,
    },
};
use aelia_domain::{CanonicalCommand, CommitError};
use rusqlite::{Connection, OpenFlags, TransactionBehavior, params};
use std::path::Path;

const MAX_TAIL: usize = 1_024;

type ScalarEvent = (i64, String, String, i64, i64, i64, i64, String, Option<i64>);

impl SqliteStore {
    pub fn replay_scalar_checkpoint(
        &self,
        checkpoint: &Path,
        destination: &Path,
        through: u64,
    ) -> Result<u64, RestoreError> {
        let (image, manifest) = verified_checkpoint(checkpoint)?;
        if manifest.kind == CheckpointKind::RetainedLocal {
            return Err(RestoreError::LedgerRequired);
        }
        if manifest.entity != self.entity {
            return Err(CommitError::EntityMismatch.into());
        }
        let first = i64::try_from(manifest.sequence).map_err(|_| RestoreError::Integrity)?;
        let end = i64::try_from(through).map_err(|_| RestoreError::JournalGap)?;
        let count = through
            .checked_sub(manifest.sequence)
            .ok_or(RestoreError::JournalGap)?;
        if count > MAX_TAIL as u64 || !self.conn.is_autocommit() {
            return Err(RestoreError::UnsupportedHistory);
        }
        let source_head = self.head()?;
        if through > source_head.sequence {
            return Err(RestoreError::JournalGap);
        }
        let tip = self
            .conn
            .query_row(
                "SELECT lineage FROM memory_export_authority WHERE singleton=1",
                [],
                |row| row.get::<_, String>(0),
            )
            .map_err(|_| RestoreError::Integrity)?;
        let snapshot = open_database(&image, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        let base_lineage = snapshot
            .query_row(
                "SELECT lineage FROM memory_export_authority WHERE singleton=1",
                [],
                |row| row.get::<_, String>(0),
            )
            .map_err(|_| RestoreError::Integrity)?;
        if tip != base_lineage {
            return Err(RestoreError::Integrity);
        }
        if first > 0 && journal_tip(&snapshot, first)? != journal_tip(&self.conn, first)? {
            return Err(RestoreError::Integrity);
        }
        let tail = read_tail(&self.conn, first, end)?;
        if tail.len() as u64 != count {
            return Err(RestoreError::JournalGap);
        }
        let mut revision =
            i64::try_from(manifest.state_revision).map_err(|_| RestoreError::Integrity)?;
        let identity =
            i64::try_from(manifest.identity_revision).map_err(|_| RestoreError::Integrity)?;
        for (index, event) in tail.iter().enumerate() {
            let (sequence, id, kind, base, after, event_identity, _value, _timestamp, _ingested) =
                event;
            let expected_sequence = first
                .checked_add(index as i64)
                .and_then(|value| value.checked_add(1))
                .ok_or(RestoreError::JournalGap)?;
            if *sequence != expected_sequence {
                return Err(RestoreError::JournalGap);
            }
            if kind != "state.changed" || id != &format!("{}:{sequence}", self.entity.as_str()) {
                return Err(RestoreError::UnsupportedHistory);
            }
            if *base != revision
                || revision.checked_add(1) != Some(*after)
                || *event_identity != identity
            {
                return Err(RestoreError::Integrity);
            }
            revision = *after;
        }
        drop(snapshot);
        let stage = copy_to_staging(&image, destination, &manifest.sha256)?;
        {
            let mut target = open_database(&stage, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
            target
                .execute_batch("PRAGMA foreign_keys=ON; PRAGMA synchronous=FULL")
                .map_err(|_| RestoreError::Integrity)?;
            let tx = target
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|_| RestoreError::Integrity)?;
            upgrade_archive(&tx, &manifest)?;
            for (sequence, id, kind, base, after, identity, value, timestamp, ingested) in tail {
                SqliteStore::advance_cognitive_revision(&tx, after, value)?;
                tx.execute("UPDATE canonical_head SET sequence=?1,state_revision=?2,state_value=?3 WHERE singleton=1",params![sequence,after,value]).map_err(|_|RestoreError::Integrity)?;
                tx.execute("INSERT INTO events(sequence,event_id,schema_version,kind,source,scope,state_revision,identity_revision,base_state_revision,ingested_at,state_value,entity_id,ingested_at_ms)
                    VALUES(?1,?2,1,?3,'core','local',?4,?5,?6,?7,?8,?9,?10)",
                    params![sequence,id,kind,after,identity,base,timestamp,value,manifest.entity.as_str(),ingested],
                ).map_err(|_|RestoreError::Integrity)?;
                let mut statement=self.conn.prepare_cached("SELECT request_key,digest,state_revision,identity_revision FROM command_results WHERE sequence=?1")
                    .map_err(|_|RestoreError::Integrity)?;
                let receipts = statement
                    .query_map([sequence], |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, Vec<u8>>(1)?,
                            row.get::<_, i64>(2)?,
                            row.get::<_, i64>(3)?,
                        ))
                    })
                    .map_err(|_| RestoreError::Integrity)?
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(|_| RestoreError::Integrity)?;
                let [(key, digest, receipt_state, receipt_identity)] = receipts.as_slice() else {
                    return Err(RestoreError::Integrity);
                };
                let command = CanonicalCommand::SetState {
                    key: key.clone(),
                    expected_revision: u64::try_from(base).map_err(|_| RestoreError::Integrity)?,
                    value,
                };
                if *receipt_state != after
                    || *receipt_identity != identity
                    || digest.as_slice() != crate::storage::sqlite::legacy_fingerprint(&command)
                {
                    return Err(RestoreError::Integrity);
                }
                tx.execute("INSERT INTO command_results(request_key,digest,sequence,state_revision,identity_revision) VALUES(?1,?2,?3,?4,?5)",
                    params![key,digest,sequence,after,identity],
                ).map_err(|_|RestoreError::Integrity)?;
                let mut jobs = self
                    .conn
                    .prepare_cached(
                        "SELECT destination,status,attempt FROM outbox WHERE source_sequence=?1",
                    )
                    .map_err(|_| RestoreError::Integrity)?;
                let jobs = jobs
                    .query_map([sequence], |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, i64>(2)?,
                        ))
                    })
                    .map_err(|_| RestoreError::Integrity)?
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(|_| RestoreError::Integrity)?;
                let [(destination, status, attempt)] = jobs.as_slice() else {
                    return Err(RestoreError::UnsupportedHistory);
                };
                if destination != "projection"
                    || !matches!(status.as_str(), "pending" | "succeeded")
                    || *attempt != 0
                {
                    return Err(RestoreError::UnsupportedHistory);
                }
                tx.execute("INSERT INTO outbox(source_sequence,destination,status) VALUES(?1,'projection',?2)",params![sequence,status])
                    .map_err(|_|RestoreError::Integrity)?;
            }
            tx.commit().map_err(|_| RestoreError::Integrity)?;
        }
        stage.install()?;
        Ok(through)
    }
}

fn journal_tip(connection: &Connection, sequence: i64) -> Result<(String, i64, i64), RestoreError> {
    connection
        .query_row(
            "SELECT event_id,state_revision,identity_revision FROM events WHERE sequence=?1",
            [sequence],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .map_err(|_| RestoreError::JournalGap)
}

fn read_tail(
    connection: &Connection,
    first: i64,
    end: i64,
) -> Result<Vec<ScalarEvent>, RestoreError> {
    let mut statement=connection.prepare("SELECT sequence,event_id,kind,base_state_revision,state_revision,identity_revision,state_value,ingested_at,ingested_at_ms
        FROM events WHERE sequence>?1 AND sequence<=?2 AND source='core' AND visibility='local' AND conversation_platform IS NULL
        AND fingerprint_version=1 AND content_history=0 AND kind='state.changed' AND base_state_revision IS NOT NULL AND state_value IS NOT NULL ORDER BY sequence")
        .map_err(|_|RestoreError::Integrity)?;
    let tail = statement
        .query_map(params![first, end], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
                row.get(5)?,
                row.get(6)?,
                row.get(7)?,
                row.get(8)?,
            ))
        })
        .map_err(|_| RestoreError::Integrity)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(|_| RestoreError::Integrity)?;
    let expected = end - first;
    if i64::try_from(tail.len()).map_err(|_| RestoreError::Integrity)? != expected {
        let actual: i64 = connection
            .query_row(
                "SELECT count(*) FROM events WHERE sequence>?1 AND sequence<=?2",
                params![first, end],
                |row| row.get(0),
            )
            .map_err(|_| RestoreError::Integrity)?;
        return Err(if actual != expected {
            RestoreError::JournalGap
        } else {
            RestoreError::UnsupportedHistory
        });
    }
    Ok(tail)
}
