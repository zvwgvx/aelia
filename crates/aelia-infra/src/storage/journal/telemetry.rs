use crate::storage::{SqliteStore, sqlite::nonnegative};
use aelia_core::observability::{
    CanonicalMetrics, DecisionMetrics, EngineUsageMetrics, MemoryDiagnostics,
};
use aelia_domain::CommitError;
use rusqlite::OptionalExtension;

impl SqliteStore {
    pub fn last_decision_metrics(&self) -> Result<Option<DecisionMetrics>, CommitError> {
        self.conn
            .query_row(
                "SELECT event_sequence,json_extract(decision_json,'$.outcome'),
                 json_extract(decision_json,'$.reason') FROM participation
                 ORDER BY event_sequence DESC LIMIT 1",
                [],
                |row| {
                    Ok((
                        nonnegative(row, 0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                },
            )
            .optional()
            .map_err(|_| CommitError::Unavailable)?
            .map(|(event_sequence, outcome, reason)| {
                Ok(DecisionMetrics {
                    event_sequence,
                    outcome: serde_json::from_value(serde_json::Value::String(outcome))
                        .map_err(|_| CommitError::Unavailable)?,
                    reason: serde_json::from_value(serde_json::Value::String(reason))
                        .map_err(|_| CommitError::Unavailable)?,
                })
            })
            .transpose()
    }

    pub fn canonical_metrics(&self) -> Result<CanonicalMetrics, CommitError> {
        self.conn.query_row("SELECT h.sequence, h.state_revision, h.identity_revision,
            coalesce(sum(o.status IN ('pending','retryable_failed')),0),
            coalesce(sum(o.status='leased'),0), coalesce(sum(o.status='uncertain'),0),
            coalesce(sum(o.status='dead_letter'),0),
            (SELECT count(*) FROM platform_deliveries WHERE state='uncertain') +
            (SELECT count(*) FROM local_presentations WHERE state='uncertain')
            FROM canonical_head h JOIN cognitive_state c ON c.singleton=h.singleton AND c.revision=h.state_revision
            JOIN identity_revisions i ON i.revision=h.identity_revision
            LEFT JOIN outbox o ON TRUE WHERE h.singleton=1
            GROUP BY h.singleton", [], |r| {
            let number = |i: usize| {
                u64::try_from(r.get::<_, i64>(i)?).map_err(|_| rusqlite::Error::InvalidQuery)
            };
            Ok(CanonicalMetrics {
                sequence: number(0)?, state_revision: number(1)?, identity_revision: number(2)?,
                pending_jobs: number(3)?, leased_jobs: number(4)?, uncertain_jobs: number(5)?,
                dead_letter_jobs: number(6)?, uncertain_deliveries: number(7)?,
            })
        }).map_err(|_| CommitError::Unavailable)
    }

    pub fn memory_diagnostics(&self, now_ms: u64) -> Result<MemoryDiagnostics, CommitError> {
        self.conn.query_row(
            "WITH jobs AS (
                SELECT o.destination,o.status,
                    o.destination='memory' AND o.status IN ('pending','retryable_failed','leased') AS active_retain,
                    coalesce(e.ingested_at_ms,CAST(round(unixepoch(e.ingested_at,'subsec')*1000) AS INTEGER)) AS recorded_at
                FROM outbox o JOIN events e ON e.sequence=o.source_sequence
                WHERE o.destination IN ('memory','memory_delete')
                  AND o.status IN ('pending','retryable_failed','leased','uncertain','dead_letter')
            ), work AS (
                SELECT count(*) FILTER(WHERE active_retain AND status<>'leased') AS queued_retains,
                    count(*) FILTER(WHERE active_retain AND status='leased') AS leased_retains,
                    count(*) FILTER(WHERE active_retain AND status='retryable_failed') AS retrying_retains,
                    CASE WHEN count(*) FILTER(WHERE active_retain AND recorded_at IS NULL)=0
                         THEN min(recorded_at) FILTER(WHERE active_retain) END AS oldest_retain,
                    count(*) FILTER(WHERE destination='memory_delete') AS delete_backlog,
                    count(*) FILTER(WHERE status='uncertain') AS uncertain_jobs,
                    count(*) FILTER(WHERE status='dead_letter') AS dead_letter_jobs
                FROM jobs
            ), quarantine AS (
                SELECT EXISTS(SELECT 1 FROM command_results WHERE request_key=?1) AS active
            ), current_sources AS (
                SELECT e.sequence,o.enqueued_at_ms,o.observed_indexed_at_ms
                FROM memory_projection_links l JOIN memory_bindings b ON b.bank=l.bank AND b.revision=l.bank_revision
                JOIN events e ON e.sequence=l.source_sequence
                LEFT JOIN outbox o ON o.source_sequence=e.sequence AND o.destination='memory' AND o.status='succeeded'
                  AND o.bank_revision=l.bank_revision AND o.source_revision=l.source_revision AND o.deletion_generation=l.deletion_generation
                WHERE l.state='current' AND e.memory_eligible=1 AND e.approved_text IS NOT NULL
                  AND NOT EXISTS(SELECT 1 FROM suppressions s WHERE s.source_sequence=e.sequence)
                  AND NOT (SELECT active FROM quarantine)
            ), projections AS (
                SELECT count(*) AS current_projections,max(sequence) AS latest FROM current_sources
            ), last_observed AS (
                SELECT observed_indexed_at_ms,enqueued_at_ms FROM current_sources
                WHERE observed_indexed_at_ms IS NOT NULL ORDER BY observed_indexed_at_ms DESC,sequence DESC LIMIT 1
            )
            SELECT queued_retains,leased_retains,retrying_retains,oldest_retain,delete_backlog,uncertain_jobs,dead_letter_jobs,
                   current_projections,latest,active,last_observed.observed_indexed_at_ms,last_observed.enqueued_at_ms
            FROM work CROSS JOIN projections CROSS JOIN quarantine LEFT JOIN last_observed ON TRUE",
            [crate::storage::recovery::restore::RETAINED_RECOVERY_KEY],
            |row| {
                let optional = |column| {
                    row.get::<_, Option<i64>>(column)?.map(|value| {
                        u64::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(column, value))
                    }).transpose()
                };
                let last_observation = optional(10)?.filter(|at| *at <= now_ms);
                let enqueued_at = optional(11)?;
                Ok(MemoryDiagnostics {
                    queued_retains: nonnegative(row, 0)?,
                    leased_retains: nonnegative(row, 1)?,
                    retrying_retains: nonnegative(row, 2)?,
                    oldest_active_retain_age_ms: optional(3)?.and_then(|at| now_ms.checked_sub(at)),
                    delete_backlog: nonnegative(row, 4)?,
                    uncertain_jobs: nonnegative(row, 5)?,
                    dead_letter_jobs: nonnegative(row, 6)?,
                    current_projections: nonnegative(row, 7)?,
                    latest_current_source_sequence: optional(8)?,
                    last_current_index_observation_age_ms: last_observation.map(|at| now_ms - at),
                    last_current_retain_settlement_lag_ms: last_observation.zip(enqueued_at)
                        .and_then(|(observed, enqueued)| observed.checked_sub(enqueued)),
                    projections_quarantined: row.get(9)?,
                })
            },
        ).map_err(|_| CommitError::Unavailable)
    }

    pub fn engine_usage_metrics(&self) -> Result<EngineUsageMetrics, CommitError> {
        self.conn
            .query_row(
                "SELECT count(*),count(*)-count(total_tokens),coalesce(sum(total_tokens),0)
            FROM engine_attempt_usage",
                [],
                |r| {
                    let number = |i: usize| {
                        u64::try_from(r.get::<_, i64>(i)?)
                            .map_err(|_| rusqlite::Error::InvalidQuery)
                    };
                    Ok(EngineUsageMetrics {
                        engine_attempts: number(0)?,
                        unknown_usage_attempts: number(1)?,
                        known_tokens: number(2)?,
                    })
                },
            )
            .map_err(|_| CommitError::Unavailable)
    }
}
