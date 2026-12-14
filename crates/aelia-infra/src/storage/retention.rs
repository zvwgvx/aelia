use super::SqliteStore;
use aelia_domain::CommitError;
use rusqlite::{OptionalExtension, TransactionBehavior, params};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeletionProgress {
    /// Bytes could still exist in SQLite pages and snapshots. No provider or
    /// physical deletion is claimed by this status.
    CanonicalSuppressed { generation: u64 },
}

impl SqliteStore {
    /// Only the trusted local coordinator can read eligible canonical sources.
    pub fn read_retained(&self, source: u64) -> Result<Option<String>, CommitError> {
        let source = i64::try_from(source).map_err(|_| CommitError::InvalidInput)?;
        self.conn.query_row(
            "SELECT approved_text FROM events WHERE sequence=?1 AND kind='experience.recorded' AND approved_text IS NOT NULL AND NOT EXISTS(SELECT 1 FROM suppressions WHERE source_sequence=?1)",
            [source], |row| row.get(0),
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
        let changed = tx.execute("UPDATE events SET approved_text=NULL WHERE sequence=?1 AND kind='experience.recorded' AND approved_text IS NOT NULL", [source]).map_err(db_error)?;
        if changed != 1 {
            return Err(CommitError::InvalidInput);
        }
        let generation: i64 = tx
            .query_row(
                "SELECT coalesce(max(deletion_generation),0) FROM suppressions",
                [],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        let generation = generation.checked_add(1).ok_or(CommitError::Unavailable)?;
        tx.execute(
            "INSERT INTO suppressions VALUES (?1,?2)",
            params![source, generation],
        )
        .map_err(db_error)?;
        tx.execute("UPDATE outbox SET status='suppressed' WHERE source_sequence=?1 AND destination='memory' AND status='pending'", [source]).map_err(db_error)?;
        let sequence: i64 = tx.query_row("UPDATE canonical_head SET sequence=sequence+1 WHERE singleton=1 RETURNING sequence", [], |row| row.get(0)).map_err(db_error)?;
        let event_id = format!("{}:{sequence}", self.entity.as_str());
        tx.execute("INSERT INTO events(sequence,event_id,schema_version,kind,source,scope,state_revision,identity_revision) SELECT ?1,?2,1,'experience.suppressed',?3,'local',state_revision,identity_revision FROM canonical_head WHERE singleton=1", params![sequence,event_id, format!("source:{source}")]).map_err(db_error)?;
        let generation = u64::try_from(generation).map_err(|_| CommitError::Unavailable)?;
        tx.commit().map_err(db_error)?;
        Ok(DeletionProgress::CanonicalSuppressed { generation })
    }
}

fn db_error(_: rusqlite::Error) -> CommitError {
    CommitError::Unavailable
}
