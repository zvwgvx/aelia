use crate::storage::{
    SqliteStore,
    perception::ingress::{db_error, ensure_unpaused, signed},
};
use aelia_domain::{
    CommitError, ConversationScope, CurrentMemorySource, MemoryBinding, MemoryOperationStatus,
    MemorySourceTime, Provenance,
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use sha2::{Digest, Sha256};

const MAX_RECONCILIATION_ATTEMPTS: i64 = 8;

macro_rules! current_evidence_scope {
    () => {
        "FROM memory_projection_links l JOIN events e ON e.sequence=l.source_sequence
         WHERE l.bank=?1 AND l.state='current' AND l.bank_revision=?2
         AND coalesce(e.portable_source_id,e.event_id)=?3 AND l.source_revision=?4
         AND l.deletion_generation=?5 AND e.approved_text IS NOT NULL AND e.memory_eligible=1
         AND NOT EXISTS(SELECT 1 FROM suppressions s WHERE s.source_sequence=e.sequence)"
    };
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MemoryWorkKind {
    Submit,
    Poll,
    Delete,
}

pub struct MemoryJob {
    source_sequence: u64,
    provenance: Provenance,
    binding_revision: u64,
    attempt: i64,
    operation_ref: Option<String>,
    kind: MemoryWorkKind,
    destination: &'static str,
    lease: String,
    claimed_at: u64,
    lease_expires_at: u64,
}

impl MemoryJob {
    pub fn provenance(&self) -> &Provenance {
        &self.provenance
    }
    pub fn kind(&self) -> MemoryWorkKind {
        self.kind
    }
    pub fn operation_ref(&self) -> Option<&str> {
        self.operation_ref.as_deref()
    }
    pub(crate) fn previously_claimed(&self) -> bool {
        self.attempt > 1
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MemoryJobResult {
    Retain {
        operation_ref: String,
        status: MemoryOperationStatus,
    },
    Deleted,
    Uncertain,
    Retryable,
}

impl SqliteStore {
    pub fn bind_memory(&mut self, binding: &MemoryBinding) -> Result<(), CommitError> {
        if !binding.is_valid() {
            return Err(CommitError::InvalidInput);
        }
        let scope = scope_key(binding)?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        let previous = tx
            .query_row(
                "SELECT scope_key,revision FROM memory_bindings WHERE bank=?1",
                [&binding.bank],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
            )
            .optional()
            .map_err(db_error)?;
        let revision = signed(binding.revision)?;
        match previous {
            Some((stored, prior)) if stored != scope || prior > revision => {
                return Err(CommitError::IdempotencyConflict);
            }
            Some((_, prior)) if prior == revision => return Ok(()),
            Some(_) => {
                tx.execute(
                    "UPDATE memory_bindings SET revision=?1,policy_fingerprint=NULL WHERE bank=?2",
                    params![revision, binding.bank],
                )
                .map_err(db_error)?;
                tx.execute("UPDATE memory_projection_links SET state='stale' WHERE bank=?1 AND state='current'", [&binding.bank]).map_err(db_error)?;
                tx.execute("UPDATE memory_model_refreshes SET state='stale' WHERE bank=?1 AND state IN ('succeeded','failed')",[&binding.bank]).map_err(db_error)?;
            }
            None => {
                let used: bool = tx
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM memory_bindings WHERE scope_key=?1)",
                        [&scope],
                        |row| row.get(0),
                    )
                    .map_err(db_error)?;
                if used {
                    return Err(CommitError::IdempotencyConflict);
                }
                tx.execute(
                    "INSERT INTO memory_bindings(bank,scope_key,revision) VALUES(?1,?2,?3)",
                    params![binding.bank, scope, revision],
                )
                .map_err(db_error)?;
            }
        }
        tx.commit().map_err(db_error)
    }

    pub fn local_memory_binding(&self) -> Result<Option<MemoryBinding>, CommitError> {
        self.memory_binding_for_scope(None)
    }

    pub fn memory_binding_for_scope(
        &self,
        scope: Option<&ConversationScope>,
    ) -> Result<Option<MemoryBinding>, CommitError> {
        if scope.is_some_and(|scope| !scope.is_valid()) {
            return Err(CommitError::InvalidInput);
        }
        let key = serde_json::to_string(&scope).map_err(|_| CommitError::InvalidInput)?;
        read_binding(
            &self.conn,
            "SELECT bank,scope_key,revision FROM memory_bindings WHERE scope_key=?1",
            &key,
        )
    }

    pub fn memory_binding_for_bank(
        &self,
        bank: &str,
    ) -> Result<Option<MemoryBinding>, CommitError> {
        if !aelia_domain::valid_perception_id(bank) {
            return Err(CommitError::InvalidInput);
        }
        read_binding(
            &self.conn,
            "SELECT bank,scope_key,revision FROM memory_bindings WHERE bank=?1",
            bank,
        )
    }

    pub fn validate_memory_binding(&self, binding: &MemoryBinding) -> Result<(), CommitError> {
        validate_binding(&self.conn, binding)
    }

    pub fn validate_provider_binding(&self, binding: &MemoryBinding) -> Result<(), CommitError> {
        validate_provider_binding(&self.conn, binding)
    }

    pub fn claim_memory_job(
        &mut self,
        binding: &MemoryBinding,
        now: u64,
        lease_ms: u64,
    ) -> Result<Option<MemoryJob>, CommitError> {
        let expiry = now
            .checked_add(lease_ms)
            .filter(|expiry| *expiry > now)
            .ok_or(CommitError::InvalidInput)?;
        let tx = rusqlite::Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)
            .map_err(db_error)?;
        validate_provider_binding(&tx, binding)?;
        ensure_unpaused(&tx)?;
        let scope = binding.conversation.as_ref();
        let now_sql = signed(now)?;
        let row = tx.query_row(
            "SELECT o.source_sequence,o.destination,o.status,o.attempt,o.operation_ref,o.source_revision,o.deletion_generation,o.bank_revision,coalesce(e.portable_source_id,e.event_id)
             FROM outbox o JOIN events e ON e.sequence=o.source_sequence
             WHERE o.destination IN ('memory','memory_delete') AND coalesce(o.next_retry_at,0)<=?1
              AND (o.status IN ('pending','retryable_failed') OR (o.status='leased' AND o.lease_expires_at<=?1))
              AND e.conversation_platform IS ?2 AND e.conversation_account IS ?3 AND e.conversation_kind IS ?4
              AND e.conversation_id IS ?5 AND e.conversation_thread IS ?6
              AND (o.destination='memory_delete' OR o.operation_ref IS NOT NULL OR o.status='leased' OR (e.memory_eligible=1 AND e.approved_text IS NOT NULL
                AND NOT EXISTS(SELECT 1 FROM suppressions s WHERE s.source_sequence=e.sequence)))
             ORDER BY (o.destination='memory_delete') DESC,
              (o.operation_ref IS NOT NULL OR o.status='leased') DESC,o.source_sequence LIMIT 1",
            params![now_sql,scope.map(|s|s.platform.as_str()),scope.map(|s|s.account.as_str()),scope.map(|s|s.kind.as_str()),
                scope.map(|s|s.conversation.as_str()),scope.and_then(|s|s.thread.as_deref())],
            |r| Ok((r.get::<_,i64>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,i64>(3)?,r.get::<_,Option<String>>(4)?,
                r.get::<_,i64>(5)?,r.get::<_,i64>(6)?,r.get::<_,i64>(7)?,r.get::<_,String>(8)?)),
        ).optional().map_err(db_error)?;
        let Some((
            sequence,
            destination,
            state,
            attempt,
            operation_ref,
            source_revision,
            generation,
            bank_revision,
            source_id,
        )) = row
        else {
            return Ok(None);
        };
        let source_revision = if source_revision == 0 {
            sequence
        } else {
            source_revision
        };
        let provenance = Provenance {
            source_id,
            source_revision: unsigned(source_revision)?,
            deletion_generation: unsigned(generation)?,
            scope: binding.bank.clone(),
        };
        let mut operation_ref = operation_ref;
        let kind = match destination.as_str() {
            "memory_delete" => MemoryWorkKind::Delete,
            _ if operation_ref.is_some() => MemoryWorkKind::Poll,
            _ if state == "leased" => {
                operation_ref = Some(crate::memory::hindsight::HindsightConfig::operation_id_for(
                    &binding.bank,
                    &provenance,
                ));
                MemoryWorkKind::Poll
            }
            _ => MemoryWorkKind::Submit,
        };
        match kind {
            MemoryWorkKind::Submit => self.check_storage_admission()?,
            MemoryWorkKind::Poll | MemoryWorkKind::Delete => self.reserve_available()?,
        }
        let revision = if bank_revision == 0 || kind == MemoryWorkKind::Submit {
            signed(binding.revision)?
        } else {
            bank_revision
        };
        if kind == MemoryWorkKind::Delete && attempt >= MAX_RECONCILIATION_ATTEMPTS {
            tx.execute(
                "UPDATE outbox SET status='uncertain',next_retry_at=NULL,lease_token=NULL,lease_expires_at=NULL
                 WHERE source_sequence=?1 AND destination='memory_delete'",
                [sequence],
            )
            .map_err(db_error)?;
            tx.execute(
                "UPDATE memory_projection_links SET state='blocked' WHERE bank=?1 AND source_sequence=?2
                 AND source_revision=?3 AND deletion_generation=?4 AND bank_revision=?5 AND state='provider_pending'",
                params![binding.bank, sequence, source_revision, generation, revision],
            )
            .map_err(db_error)?;
            self.check_reconciliation_claim()?;
            tx.commit().map_err(db_error)?;
            return Ok(None);
        }
        let attempt = attempt.checked_add(1).ok_or(CommitError::Unavailable)?;
        let token = format!(
            "{:x}",
            Sha256::digest(format!(
                "{}:{sequence}:{destination}:{attempt}",
                self.entity.as_str()
            ))
        );
        tx.execute("UPDATE outbox SET status='leased',attempt=?1,lease_token=?2,lease_expires_at=?3,source_revision=?4,bank_revision=?5,operation_ref=?6
                    WHERE source_sequence=?7 AND destination=?8",
            params![attempt, token, signed(expiry)?, source_revision, revision, operation_ref, sequence, destination]).map_err(db_error)?;
        match kind {
            MemoryWorkKind::Submit => {
                self.check_storage_commit(crate::storage::pressure::WRITE_HEADROOM_BYTES)?
            }
            MemoryWorkKind::Poll | MemoryWorkKind::Delete => self.check_reconciliation_claim()?,
        }
        tx.commit().map_err(db_error)?;
        Ok(Some(MemoryJob {
            source_sequence: unsigned(sequence)?,
            provenance,
            binding_revision: unsigned(revision)?,
            attempt,
            operation_ref,
            kind,
            destination: if kind == MemoryWorkKind::Delete {
                "memory_delete"
            } else {
                "memory"
            },
            lease: token,
            claimed_at: now,
            lease_expires_at: expiry,
        }))
    }

    pub fn memory_job_text(
        &self,
        binding: &MemoryBinding,
        job: &MemoryJob,
        now: u64,
    ) -> Result<Option<String>, CommitError> {
        validate_provider_binding(&self.conn, binding)?;
        if job.kind != MemoryWorkKind::Submit
            || now >= job.lease_expires_at
            || job.provenance.scope != binding.bank
            || !owns_lease(&self.conn, job)?
        {
            return Err(CommitError::Busy);
        }
        if self.suppression_generation(job.source_sequence)? != job.provenance.deletion_generation {
            return Ok(None);
        }
        match &binding.conversation {
            None => self.read_retained(job.source_sequence),
            Some(scope) => self.read_scoped_retained(job.source_sequence, scope),
        }
    }

    pub fn finish_memory_job(
        &mut self,
        job: MemoryJob,
        result: MemoryJobResult,
        now: u64,
    ) -> Result<(), CommitError> {
        self.settle_memory_job(&job, result, now)
            .map_err(|error| match error {
                CommitError::RevisionConflict { .. } => CommitError::Busy,
                other => other,
            })
    }

    pub(crate) fn settle_memory_job(
        &mut self,
        job: &MemoryJob,
        result: MemoryJobResult,
        now: u64,
    ) -> Result<(), CommitError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        if now >= job.lease_expires_at || !owns_lease(&tx, job)? {
            return Err(CommitError::RevisionConflict {
                actual: job.binding_revision,
            });
        }
        let seq = signed(job.source_sequence)?;
        let suppressed = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM suppressions WHERE source_sequence=?1)",
                [seq],
                |row| row.get::<_, bool>(0),
            )
            .map_err(db_error)?;
        let revision: i64 = tx
            .query_row(
                "SELECT revision FROM memory_bindings WHERE bank=?1",
                [&job.provenance.scope],
                |row| row.get(0),
            )
            .map_err(db_error)?;
        let invalidated = suppressed || unsigned(revision)? != job.binding_revision;
        let mut op = job.operation_ref.clone();
        let mut retry = None;
        let retry_after = || signed(now.saturating_add(500));
        let status = match result {
            MemoryJobResult::Retain {
                operation_ref,
                status,
            } if job.kind != MemoryWorkKind::Delete => {
                if !aelia_domain::valid_perception_id(&operation_ref) {
                    return Err(CommitError::InvalidInput);
                }
                op = Some(operation_ref);
                match status {
                    MemoryOperationStatus::Completed => {
                        write_link(
                            &tx,
                            job,
                            if invalidated {
                                "provider_pending"
                            } else {
                                "current"
                            },
                        )?;
                        if invalidated {
                            enqueue_provider_delete(
                                &tx,
                                seq,
                                &job.provenance,
                                job.binding_revision,
                            )?;
                        }
                        if invalidated {
                            "suppressed"
                        } else {
                            "succeeded"
                        }
                    }
                    MemoryOperationStatus::Pending | MemoryOperationStatus::Processing => {
                        retry = Some(retry_after()?);
                        "pending"
                    }
                    MemoryOperationStatus::Failed | MemoryOperationStatus::Cancelled => {
                        "dead_letter"
                    }
                    MemoryOperationStatus::NotFound => {
                        write_link(&tx, job, "blocked")?;
                        "uncertain"
                    }
                }
            }
            MemoryJobResult::Deleted if job.kind == MemoryWorkKind::Delete => {
                write_link(&tx, job, "provider_reconciled")?;
                "succeeded"
            }
            MemoryJobResult::Uncertain if job.kind == MemoryWorkKind::Submit => {
                op = Some(crate::memory::hindsight::HindsightConfig::operation_id_for(
                    &job.provenance.scope,
                    &job.provenance,
                ));
                retry = Some(retry_after()?);
                write_link(&tx, job, "blocked")?;
                "pending"
            }
            MemoryJobResult::Uncertain => {
                write_link(&tx, job, "blocked")?;
                "uncertain"
            }
            MemoryJobResult::Retryable
                if matches!(job.kind, MemoryWorkKind::Poll | MemoryWorkKind::Delete) =>
            {
                if job.attempt >= MAX_RECONCILIATION_ATTEMPTS {
                    write_link(&tx, job, "blocked")?;
                    "uncertain"
                } else {
                    retry = Some(signed(
                        now.saturating_add(500u64 << (job.attempt as u32).min(3)),
                    )?);
                    "retryable_failed"
                }
            }
            _ => return Err(CommitError::InvalidInput),
        };
        let observed_indexed_at =
            (status == "succeeded" && job.kind != MemoryWorkKind::Delete && now >= job.claimed_at)
                .then_some(now)
                .map(signed)
                .transpose()?;
        tx.execute("UPDATE outbox SET status=?1,operation_ref=?2,next_retry_at=?3,lease_token=NULL,lease_expires_at=NULL,
            observed_indexed_at_ms=?4 WHERE source_sequence=?5 AND destination=?6",
            params![status,op,retry,observed_indexed_at,seq,job.destination]).map_err(db_error)?;
        tx.commit().map_err(db_error)
    }

    pub fn memory_evidence_current(
        &self,
        binding: &MemoryBinding,
        provenance: &Provenance,
    ) -> Result<bool, CommitError> {
        validate_binding(&self.conn, binding)?;
        if provider_blocked(&self.conn)? {
            return Ok(false);
        }
        evidence_current(&self.conn, binding, provenance)
    }

    pub fn current_memory_source_text(
        &self,
        binding: &MemoryBinding,
        provenance: &Provenance,
    ) -> Result<Option<String>, CommitError> {
        Ok(self
            .current_memory_source(binding, provenance)?
            .map(|source| source.approved_text))
    }

    pub fn current_memory_source(
        &self,
        binding: &MemoryBinding,
        provenance: &Provenance,
    ) -> Result<Option<CurrentMemorySource>, CommitError> {
        validate_binding(&self.conn, binding)?;
        if provenance.scope != binding.bank || provider_blocked(&self.conn)? {
            return Ok(None);
        }
        self.conn
            .query_row(
                concat!(
                    "SELECT e.approved_text,e.occurred_at,e.observed_at,e.ingested_at_ms ",
                    current_evidence_scope!()
                ),
                params![
                    binding.bank,
                    signed(binding.revision)?,
                    provenance.source_id,
                    signed(provenance.source_revision)?,
                    signed(provenance.deletion_generation)?
                ],
                |row| {
                    let time = |index| {
                        row.get::<_, Option<i64>>(index)?
                            .map(|value| {
                                u64::try_from(value).map_err(|_| {
                                    rusqlite::Error::IntegralValueOutOfRange(index, value)
                                })
                            })
                            .transpose()
                    };
                    Ok(CurrentMemorySource {
                        approved_text: row.get(0)?,
                        time: MemorySourceTime {
                            occurred_at_ms: time(1)?,
                            observed_at_ms: time(2)?,
                            recorded_at_ms: time(3)?,
                        },
                    })
                },
            )
            .optional()
            .map_err(db_error)
    }
}

fn provider_blocked(conn: &Connection) -> Result<bool, CommitError> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM command_results WHERE request_key=?1)",
        [crate::storage::recovery::restore::RETAINED_RECOVERY_KEY],
        |row| row.get(0),
    )
    .map_err(db_error)
}

pub(in crate::storage) fn validate_provider_binding(
    conn: &Connection,
    binding: &MemoryBinding,
) -> Result<(), CommitError> {
    validate_binding(conn, binding)?;
    if provider_blocked(conn)? {
        return Err(CommitError::Unavailable);
    }
    Ok(())
}

pub(in crate::storage) fn evidence_current(
    conn: &Connection,
    binding: &MemoryBinding,
    provenance: &Provenance,
) -> Result<bool, CommitError> {
    if provenance.scope != binding.bank {
        return Ok(false);
    }
    conn.query_row(
        concat!("SELECT EXISTS(SELECT 1 ", current_evidence_scope!(), ")"),
        params![
            binding.bank,
            signed(binding.revision)?,
            provenance.source_id,
            signed(provenance.source_revision)?,
            signed(provenance.deletion_generation)?
        ],
        |row| row.get(0),
    )
    .map_err(db_error)
}

fn read_binding(
    conn: &Connection,
    sql: &str,
    key: &str,
) -> Result<Option<MemoryBinding>, CommitError> {
    let row: Option<(String, String, i64)> = conn
        .query_row(sql, [key], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .optional()
        .map_err(db_error)?;
    row.map(|(bank, scope, revision)| {
        let binding = MemoryBinding {
            bank,
            revision: unsigned(revision)?,
            conversation: serde_json::from_str(&scope).map_err(|_| CommitError::Unavailable)?,
        };
        if !binding.is_valid() || scope_key(&binding)? != scope {
            return Err(CommitError::Unavailable);
        }
        Ok(binding)
    })
    .transpose()
}

fn scope_key(binding: &MemoryBinding) -> Result<String, CommitError> {
    serde_json::to_string(&binding.conversation).map_err(|_| CommitError::InvalidInput)
}

pub(in crate::storage) fn validate_binding(
    conn: &Connection,
    binding: &MemoryBinding,
) -> Result<(), CommitError> {
    if !binding.is_valid() {
        return Err(CommitError::InvalidInput);
    }
    let valid: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM memory_bindings WHERE bank=?1 AND scope_key=?2 AND revision=?3)",
        params![binding.bank,scope_key(binding)?,signed(binding.revision)?], |row| row.get(0)).map_err(db_error)?;
    if valid {
        Ok(())
    } else {
        Err(CommitError::InvalidInput)
    }
}

fn owns_lease(conn: &Connection, job: &MemoryJob) -> Result<bool, CommitError> {
    conn.query_row("SELECT EXISTS(SELECT 1 FROM outbox WHERE source_sequence=?1 AND destination=?2 AND status='leased' AND lease_token=?3)",
        params![signed(job.source_sequence)?,job.destination,job.lease], |row| row.get(0)).map_err(db_error)
}

fn write_link(conn: &Connection, job: &MemoryJob, state: &str) -> Result<(), CommitError> {
    conn.execute("INSERT INTO memory_projection_links VALUES(?1,?2,?3,?4,?5,?6)
        ON CONFLICT(bank,source_sequence) DO UPDATE SET source_revision=excluded.source_revision,deletion_generation=excluded.deletion_generation,bank_revision=excluded.bank_revision,state=excluded.state",
        params![job.provenance.scope,signed(job.source_sequence)?,signed(job.provenance.source_revision)?,
            signed(job.provenance.deletion_generation)?,signed(job.binding_revision)?,state]).map_err(db_error)?;
    Ok(())
}

pub(in crate::storage) fn enqueue_provider_delete(
    conn: &Connection,
    sequence: i64,
    provenance: &Provenance,
    bank_revision: u64,
) -> Result<(), CommitError> {
    conn.execute("INSERT OR IGNORE INTO outbox(source_sequence,destination,source_revision,deletion_generation,bank_revision,idempotency_key)
        VALUES(?1,'memory_delete',?2,?3,?4,?5)",
        params![sequence,signed(provenance.source_revision)?,signed(provenance.deletion_generation)?,signed(bank_revision)?,format!("memory-delete:{sequence}")]).map_err(db_error)?;
    Ok(())
}

fn unsigned(number: i64) -> Result<u64, CommitError> {
    u64::try_from(number).map_err(|_| CommitError::Unavailable)
}
