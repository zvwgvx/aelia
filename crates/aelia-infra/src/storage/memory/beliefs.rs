use crate::storage::{
    SqliteStore,
    perception::ingress::{db_error, ensure_unpaused, signed},
    perception::participation,
};
use aelia_core::memory::beliefs::{PriorBelief, confidence, validate_update};
use aelia_domain::{
    BeliefConfidence, BeliefConfidenceMethod, BeliefReason, BeliefReview, BeliefStatus,
    BeliefUpdate, BeliefValidity, CommitError, ConversationScope, MemoryBinding, Provenance,
    RecalledBeliefReview, ReflectionProposal, valid_perception_id,
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

#[derive(Clone, PartialEq, Eq)]
pub struct AdoptedBelief {
    pub revision: u64,
    pub event_sequence: u64,
    pub bank_revision: u64,
    pub claim: String,
    pub evidence: Vec<Provenance>,
}

#[derive(Clone, PartialEq, Eq)]
pub struct BeliefRevision {
    pub revision: u64,
    pub event_sequence: u64,
    pub bank_revision: u64,
    pub status: BeliefStatus,
    pub reason: BeliefReason,
    pub reviewed_at_ms: Option<u64>,
    pub validity: BeliefValidity,
    pub confidence: BeliefConfidence,
    pub confidence_method: Option<BeliefConfidenceMethod>,
    pub redacted: bool,
    pub proposition: Option<String>,
    pub supporting: Vec<Provenance>,
    pub contradicting: Vec<Provenance>,
}

impl SqliteStore {
    pub fn adopt_reflection(
        &mut self,
        request: BeliefAdoption<'_>,
    ) -> Result<AdoptedBelief, CommitError> {
        if request.proposal.bank_revision != request.binding.revision {
            return Err(CommitError::InvalidInput);
        }
        let revision = self.commit_belief_change(
            BeliefChange {
                binding: request.binding,
                id: request.id,
                expected_revision: request.expected_revision,
                expected_state: request.expected_state,
                expected_identity: request.expected_identity,
                attempt: request.attempt,
                now_ms: request.now_ms,
                max_bytes: request.max_bytes,
                update: BeliefUpdate::Adopt {
                    proposition: request.proposal.text,
                    supporting: request.proposal.evidence,
                    validity: BeliefValidity::default(),
                },
            },
            true,
        )?;
        Ok(AdoptedBelief {
            revision: revision.revision,
            bank_revision: revision.bank_revision,
            event_sequence: revision.event_sequence,
            claim: revision.proposition.ok_or(CommitError::Unavailable)?,
            evidence: revision.supporting,
        })
    }

    pub fn adopt_local_report(
        &mut self,
        binding: &MemoryBinding,
        id: &str,
        source_sequence: u64,
        now_ms: u64,
    ) -> Result<BeliefRevision, CommitError> {
        if binding.conversation.is_some() {
            return Err(CommitError::InvalidInput);
        }
        self.review_operator_report(binding, id, 0, source_sequence, now_ms)
    }

    pub fn review_scoped_report(
        &mut self,
        binding: &MemoryBinding,
        id: &str,
        expected_revision: u64,
        source_sequence: u64,
        now_ms: u64,
    ) -> Result<BeliefRevision, CommitError> {
        if binding
            .conversation
            .as_ref()
            .is_none_or(|scope| scope.platform != aelia_domain::Platform::LocalChat)
        {
            return Err(CommitError::InvalidInput);
        }
        self.review_operator_report(binding, id, expected_revision, source_sequence, now_ms)
    }

    pub fn contest_scoped_report(
        &mut self,
        binding: &MemoryBinding,
        id: &str,
        expected_revision: u64,
        counter_source_sequence: u64,
        now_ms: u64,
    ) -> Result<BeliefRevision, CommitError> {
        if binding
            .conversation
            .as_ref()
            .is_none_or(|scope| scope.platform != aelia_domain::Platform::LocalChat)
        {
            return Err(CommitError::InvalidInput);
        }
        let (counter, _) = self.operator_report(binding, counter_source_sequence)?;
        let (expected_state, expected_identity) = self.current_revisions()?;
        self.revise_belief(BeliefChange {
            binding,
            id,
            expected_revision,
            expected_state,
            expected_identity,
            attempt: None,
            now_ms,
            update: BeliefUpdate::Contest {
                contradicting: vec![counter],
            },
            max_bytes: 16_384,
        })
    }

    fn review_operator_report(
        &mut self,
        binding: &MemoryBinding,
        id: &str,
        expected_revision: u64,
        source_sequence: u64,
        now_ms: u64,
    ) -> Result<BeliefRevision, CommitError> {
        let (source, proposition) = self.operator_report(binding, source_sequence)?;
        let (expected_state, expected_identity) = self.current_revisions()?;
        self.revise_belief(BeliefChange {
            binding,
            id,
            expected_revision,
            expected_state,
            expected_identity,
            attempt: None,
            now_ms,
            update: BeliefUpdate::Adopt {
                proposition,
                supporting: vec![source],
                validity: BeliefValidity::default(),
            },
            max_bytes: 16_384,
        })
    }

    fn operator_report(
        &self,
        binding: &MemoryBinding,
        source_sequence: u64,
    ) -> Result<(Provenance, String), CommitError> {
        crate::storage::memory::outbox::validate_binding(&self.conn, binding)?;
        let scope = binding.conversation.as_ref();
        let (source_id, source_revision, proposition): (String, i64, String) = self
            .conn
            .query_row(
                "SELECT e.event_id,coalesce(nullif(o.source_revision,0),e.sequence),e.approved_text
                 FROM events e JOIN outbox o ON o.source_sequence=e.sequence AND o.destination='memory'
                 WHERE e.sequence=?1 AND e.entity_id=?2 AND e.kind='experience.recorded'
                 AND e.visibility=?3 AND e.conversation_platform IS ?4 AND e.conversation_account IS ?5
                 AND e.conversation_kind IS ?6 AND e.conversation_id IS ?7 AND e.conversation_thread IS ?8
                 AND ((?4 IS NULL AND e.source='local-operator-report') OR (?4 IS NOT NULL AND e.verification='reported'
                      AND ((e.source='local-operator-report' AND e.source_kind='approved_operator_report')
                        OR (e.source='local-operator-correction' AND e.source_kind='approved_operator_correction'))))
                 AND e.portable_source_id IS NULL AND e.portable_origin_lineage IS NULL
                 AND e.retention_class='index_eligible' AND e.memory_eligible=1 AND e.approved_text IS NOT NULL
                 AND NOT EXISTS(SELECT 1 FROM suppressions WHERE source_sequence=e.sequence)",
                params![signed(source_sequence)?, self.entity.as_str(), if scope.is_some() { "private" } else { "local" },
                    scope.map(|s| s.platform.as_str()), scope.map(|s| s.account.as_str()), scope.map(|s| s.kind.as_str()),
                    scope.map(|s| s.conversation.as_str()), scope.and_then(|s| s.thread.as_deref())],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(db_error)?
            .ok_or(CommitError::InvalidInput)?;
        Ok((
            Provenance {
                source_id,
                source_revision: u64::try_from(source_revision)
                    .map_err(|_| CommitError::Unavailable)?,
                deletion_generation: 0,
                scope: binding.bank.clone(),
            },
            proposition,
        ))
    }

    pub fn revise_belief(
        &mut self,
        change: BeliefChange<'_>,
    ) -> Result<BeliefRevision, CommitError> {
        self.commit_belief_change(change, false)
    }

    fn commit_belief_change(
        &mut self,
        request: BeliefChange<'_>,
        reflection: bool,
    ) -> Result<BeliefRevision, CommitError> {
        let BeliefChange {
            binding,
            id,
            expected_revision,
            expected_state,
            expected_identity,
            attempt,
            now_ms,
            update,
            max_bytes,
        } = request;
        if !valid_perception_id(id)
            || (attempt.is_some()
                && !reflection
                && !matches!(&update, BeliefUpdate::Contest { .. }))
        {
            return Err(CommitError::InvalidInput);
        }
        let tx = rusqlite::Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)
            .map_err(db_error)?;
        ensure_unpaused(&tx)?;
        crate::storage::memory::outbox::validate_binding(&tx, binding)?;
        if reflection {
            crate::storage::memory::outbox::validate_provider_binding(&tx, binding)?;
        }
        let mut task_context_ref = None;
        if let Some(attempt) = attempt {
            let task = crate::storage::canonical::tasks::read_task(&tx, attempt.task_id)
                .map_err(|_| CommitError::Unavailable)?
                .ok_or(CommitError::InvalidInput)?;
            if task.state != aelia_domain::TaskState::Running
                || task.attempt != attempt.attempt_id
                || task.fence != attempt.fence
                || now_ms >= task.deadline
                || task.context.as_ref().is_none_or(|ctx| {
                    ctx.scope != binding.conversation
                        || ctx.state_revision != expected_state
                        || ctx.identity_revision != expected_identity
                        || !ctx
                            .grant_refs
                            .contains(&format!("memory:{}:{}", binding.bank, binding.revision))
                })
            {
                return Err(CommitError::InvalidInput);
            }
            task_context_ref = task.context.and_then(|context| context.context_ref);
        }
        let (state, identity): (i64, i64) = tx
            .query_row(
                "SELECT state_revision,identity_revision FROM canonical_head WHERE singleton=1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(db_error)?;
        if state != signed(expected_state)? || identity != signed(expected_identity)? {
            return Err(CommitError::Busy);
        }
        let current: Option<(i64, String)> = tx
            .query_row(
                "SELECT revision,bank FROM adopted_beliefs WHERE belief_id=?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .map_err(db_error)?;
        if current
            .as_ref()
            .is_some_and(|(_, bank)| bank != &binding.bank)
        {
            return Err(CommitError::InvalidInput);
        }
        let actual = current
            .map(|(rev, _)| u64::try_from(rev))
            .transpose()
            .map_err(|_| CommitError::Unavailable)?
            .unwrap_or(0);
        if actual != expected_revision {
            return Err(CommitError::RevisionConflict { actual });
        }
        let prior = if actual == 0 {
            None
        } else {
            let prior =
                read_revision(&tx, &binding.bank, id, actual)?.ok_or(CommitError::Unavailable)?;
            ensure_current_projection(&tx, id)?;
            Some(prior)
        };
        let prior_invalidated = if actual != 0 && matches!(&update, BeliefUpdate::Contest { .. }) {
            tx.query_row(
                &format!("SELECT {IMPORT_INVALIDATED} FROM adopted_beliefs b WHERE b.belief_id=?1"),
                [id],
                |r| r.get(0),
            )
            .map_err(db_error)?
        } else {
            false
        };
        let validated = validate_update(
            prior.as_ref().map(|prior| PriorBelief {
                status: prior.status,
                proposition: prior
                    .proposition
                    .as_deref()
                    .filter(|_| prior.bank_revision == binding.revision && !prior_invalidated),
                supporting: &prior.supporting,
                contradicting: &prior.contradicting,
                validity: prior.validity,
                reviewed_at_ms: prior.reviewed_at_ms,
            }),
            update,
            now_ms,
            max_bytes,
            reflection,
        )?;
        let dependencies = validated
            .supporting()
            .iter()
            .chain(validated.contradicting());
        if validated.status() != BeliefStatus::Retracted {
            for source in dependencies.clone() {
                let current = if reflection {
                    crate::storage::memory::outbox::evidence_current(&tx, binding, source)?
                } else {
                    canonical_evidence_source(
                        &tx,
                        &binding.bank,
                        binding.conversation.as_ref(),
                        source,
                    )?
                };
                if !current {
                    return Err(CommitError::InvalidInput);
                }
            }
        }
        let revision = actual.checked_add(1).ok_or(CommitError::Unavailable)?;
        let evidence =
            serde_json::to_string(validated.supporting()).map_err(|_| CommitError::InvalidInput)?;
        let counter = serde_json::to_string(validated.contradicting())
            .map_err(|_| CommitError::InvalidInput)?;
        let category = confidence(validated.status(), validated.reason());
        let metadata = BeliefReview {
            reason: validated.reason(),
            validity: validated.validity(),
            reviewed_at_ms: Some(now_ms),
            confidence: category,
            confidence_method: (category != BeliefConfidence::Unknown)
                .then_some(BeliefConfidenceMethod::EvidenceReviewV1),
        };
        let encoded = serde_json::to_string(&metadata).map_err(|_| CommitError::InvalidInput)?;
        let text = validated.proposition();
        let write_bytes = crate::storage::pressure::WRITE_HEADROOM_BYTES.saturating_add(
            (text.map_or(0, str::len) + evidence.len() + counter.len() + encoded.len()) as u64 * 3,
        );
        self.admit_storage(2 + u64::from(actual == 0), write_bytes)?;
        let kind = match validated.status() {
            BeliefStatus::Adopted => "belief.adopted",
            BeliefStatus::Contested => "belief.contested",
            BeliefStatus::Retracted => "belief.retracted",
        };
        let event_sequence = append_belief_event(&tx, &self.entity, binding, kind)?;
        tx.execute("UPDATE events SET content_history=1,evidence_refs_json=?1,provenance_ref=?2,task_ref=?3,task_attempt_ref=?4,context_ref=?5,ingested_at_ms=?6 WHERE sequence=?7",
            params![serde_json::to_string(&dependencies.map(|source| &source.source_id).collect::<Vec<_>>()).map_err(|_| CommitError::InvalidInput)?,
                id, attempt.map(|a| format!("task:{}", a.task_id.0)),
                attempt.map(|a| format!("{}:{}:{}", a.task_id.0, a.attempt_id, a.fence)), task_context_ref, signed(now_ms)?, signed(event_sequence)?]).map_err(db_error)?;
        let active = text
            .filter(|_| validated.status() == BeliefStatus::Adopted)
            .unwrap_or_default();
        tx.execute("INSERT INTO adopted_beliefs VALUES(?1,?2,?3,?4,?5,?6,?7)
             ON CONFLICT(belief_id) DO UPDATE SET revision=excluded.revision,bank_revision=excluded.bank_revision,claim=excluded.claim,
             evidence_json=excluded.evidence_json,event_sequence=excluded.event_sequence",
            params![id,signed(revision)?,binding.bank,signed(binding.revision)?,active,evidence,signed(event_sequence)?]).map_err(db_error)?;
        let label = match validated.status() {
            BeliefStatus::Adopted => "adopted",
            BeliefStatus::Contested => "contested",
            BeliefStatus::Retracted => "retracted",
        };
        tx.execute(
            "INSERT INTO belief_revisions VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
            params![
                id,
                signed(revision)?,
                signed(event_sequence)?,
                signed(binding.revision)?,
                label,
                text,
                evidence,
                counter,
                encoded
            ],
        )
        .map_err(db_error)?;
        let result =
            read_revision(&tx, &binding.bank, id, revision)?.ok_or(CommitError::Unavailable)?;
        self.check_storage_commit(write_bytes)?;
        tx.commit().map_err(db_error)?;
        Ok(result)
    }

    pub fn adopted_belief(
        &self,
        binding: &MemoryBinding,
        id: &str,
    ) -> Result<Option<AdoptedBelief>, CommitError> {
        crate::storage::memory::outbox::validate_binding(&self.conn, binding)?;
        let row = read_belief(&self.conn, binding, id)?;
        if let Some(belief) = &row {
            for source in &belief.evidence {
                if !canonical_belief_source(&self.conn, binding, source)? {
                    return Ok(None);
                }
            }
        }
        Ok(row)
    }

    pub fn recalled_belief_reviews(
        &self,
        binding: &MemoryBinding,
        sources: &[&Provenance],
        now_ms: u64,
    ) -> Result<Vec<RecalledBeliefReview>, CommitError> {
        crate::storage::memory::outbox::validate_provider_binding(&self.conn, binding)?;
        if sources.is_empty() {
            return Ok(Vec::new());
        }
        if sources.len() > aelia_domain::MemoryReadBudget::MAX_ITEMS
            || sources.iter().any(|source| source.scope != binding.bank)
        {
            return Err(CommitError::InvalidInput);
        }
        let source_ids = serde_json::to_string(
            &sources
                .iter()
                .map(|source| &source.source_id)
                .collect::<Vec<_>>(),
        )
        .map_err(|_| CommitError::InvalidInput)?;
        let candidates = self
            .conn
            .prepare_cached(&format!(
                "SELECT b.belief_id,b.revision,({PROJECTION_MATCH}) IS TRUE {PROJECTION_JOIN}
             WHERE b.bank=?1 AND b.bank_revision=?2 AND r.proposition IS NOT NULL
               AND r.status IN ('adopted','contested') AND NOT {IMPORT_INVALIDATED}
               AND EXISTS (SELECT 1 FROM json_each(r.evidence_json) ref
                   JOIN json_each(?3) source ON source.value=json_extract(ref.value,'$.source_id'))
             ORDER BY b.revision DESC,b.belief_id LIMIT 16"
            ))
            .map_err(db_error)?
            .query_map(
                params![binding.bank, signed(binding.revision)?, source_ids],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        crate::storage::sqlite::nonnegative(row, 1)?,
                        row.get::<_, bool>(2)?,
                    ))
                },
            )
            .map_err(db_error)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(db_error)?;
        let mut reviews = Vec::new();
        for (id, revision, aligned) in candidates {
            if !aligned {
                return Err(CommitError::Unavailable);
            }
            let row = read_revision(&self.conn, &binding.bank, &id, revision)?
                .ok_or(CommitError::Unavailable)?;
            let Some(reviewed_at_ms) = row.reviewed_at_ms.filter(|&at| at <= now_ms) else {
                continue;
            };
            if row.supporting.is_empty()
                || (row.status == BeliefStatus::Contested && row.contradicting.is_empty())
                || !row
                    .supporting
                    .iter()
                    .chain(&row.contradicting)
                    .all(|source| sources.contains(&source))
            {
                continue;
            }
            let mut current = true;
            for source in row.supporting.iter().chain(&row.contradicting) {
                if !crate::storage::memory::outbox::evidence_current(&self.conn, binding, source)? {
                    current = false;
                    break;
                }
            }
            if current {
                reviews.push(RecalledBeliefReview {
                    belief_id: id,
                    revision,
                    status: row.status,
                    outside_validity_window: row.validity.excludes(now_ms),
                    review: BeliefReview {
                        reason: row.reason,
                        reviewed_at_ms: Some(reviewed_at_ms),
                        validity: row.validity,
                        confidence: row.confidence,
                        confidence_method: row.confidence_method,
                    },
                    supporting: row.supporting,
                    contradicting: row.contradicting,
                });
            }
            if reviews.len() == 4 {
                break;
            }
        }
        Ok(reviews)
    }

    pub fn belief_revision(
        &self,
        binding: &MemoryBinding,
        id: &str,
        revision: u64,
    ) -> Result<Option<BeliefRevision>, CommitError> {
        crate::storage::memory::outbox::validate_binding(&self.conn, binding)?;
        let Some(mut row) = read_revision(&self.conn, &binding.bank, id, revision)? else {
            return Ok(None);
        };
        if row.bank_revision != binding.revision {
            return Ok(None);
        }
        if row.proposition.is_some() {
            for dependency in row.supporting.iter().chain(&row.contradicting) {
                if !canonical_evidence_source(
                    &self.conn,
                    &binding.bank,
                    binding.conversation.as_ref(),
                    dependency,
                )? {
                    row.proposition = None;
                    row.redacted = true;
                    break;
                }
            }
        }
        Ok(Some(row))
    }
}

pub struct BeliefChange<'a> {
    pub binding: &'a MemoryBinding,
    pub id: &'a str,
    pub expected_revision: u64,
    pub expected_state: u64,
    pub expected_identity: u64,
    pub attempt: Option<aelia_domain::AttemptRef>,
    pub now_ms: u64,
    pub update: BeliefUpdate,
    pub max_bytes: usize,
}

pub struct BeliefAdoption<'a> {
    pub binding: &'a MemoryBinding,
    pub id: &'a str,
    pub expected_revision: u64,
    pub expected_state: u64,
    pub expected_identity: u64,
    pub attempt: Option<aelia_domain::AttemptRef>,
    pub now_ms: u64,
    pub proposal: ReflectionProposal,
    pub max_bytes: usize,
}

pub(in crate::storage) fn append_belief_event(
    conn: &Connection,
    entity: &aelia_domain::EntityId,
    binding: &MemoryBinding,
    kind: &str,
) -> Result<u64, CommitError> {
    let base = advance_belief_state(conn)?;
    let sequence = participation::append_event(conn, entity, kind, None)?;
    let scope = binding.conversation.as_ref();
    conn.execute("UPDATE events SET base_state_revision=?1,visibility=?2,conversation_platform=?3,
        conversation_account=?4,conversation_kind=?5,conversation_id=?6,conversation_thread=?7 WHERE sequence=?8",
        params![base, if scope.is_some() { "private" } else { "local" }, scope.map(|s| s.platform.as_str()),
            scope.map(|s| s.account.as_str()), scope.map(|s| s.kind.as_str()), scope.map(|s| s.conversation.as_str()),
            scope.and_then(|s| s.thread.as_deref()), signed(sequence)?],
    ).map_err(db_error)?;
    Ok(sequence)
}

pub(in crate::storage) fn advance_belief_state(conn: &Connection) -> Result<i64, CommitError> {
    let base: i64 = conn.query_row(
        "SELECT h.state_revision FROM canonical_head h JOIN cognitive_state c ON c.singleton=h.singleton AND c.revision=h.state_revision WHERE h.singleton=1",
        [], |row| row.get(0),
    ).map_err(db_error)?;
    let revision = base.checked_add(1).ok_or(CommitError::Unavailable)?;
    conn.execute(
        "UPDATE canonical_head SET state_revision=?1 WHERE singleton=1",
        [revision],
    )
    .map_err(db_error)?;
    conn.execute(
        "UPDATE cognitive_state SET revision=?1 WHERE singleton=1",
        [revision],
    )
    .map_err(db_error)?;
    Ok(base)
}

pub(in crate::storage) fn canonical_belief_source(
    conn: &Connection,
    binding: &MemoryBinding,
    source: &Provenance,
) -> Result<bool, CommitError> {
    if crate::storage::memory::outbox::evidence_current(conn, binding, source)? {
        return Ok(true);
    }
    canonical_evidence_source(conn, &binding.bank, binding.conversation.as_ref(), source)
}

pub(in crate::storage) fn canonical_evidence_source(
    conn: &Connection,
    bank: &str,
    scope: Option<&ConversationScope>,
    source: &Provenance,
) -> Result<bool, CommitError> {
    if source.scope != bank || source.deletion_generation != 0 {
        return Ok(false);
    }
    conn.query_row("SELECT EXISTS(SELECT 1 FROM events e
        LEFT JOIN outbox o ON o.source_sequence=e.sequence AND o.destination='memory'
        WHERE coalesce(e.portable_source_id,e.event_id)=?1
        AND coalesce(e.portable_source_revision,NULLIF(o.source_revision,0),e.sequence)=?2
        AND e.approved_text IS NOT NULL AND e.memory_eligible=1
        AND NOT EXISTS(SELECT 1 FROM suppressions WHERE source_sequence=e.sequence)
        AND e.conversation_platform IS ?3 AND e.conversation_account IS ?4 AND e.conversation_kind IS ?5
        AND e.conversation_id IS ?6 AND e.conversation_thread IS ?7)",
        params![source.source_id,signed(source.source_revision)?,scope.map(|s|s.platform.as_str()),scope.map(|s|s.account.as_str()),
            scope.map(|s|s.kind.as_str()),scope.map(|s|s.conversation.as_str()),scope.and_then(|s|s.thread.as_deref())],
        |row|row.get(0),
    ).map_err(db_error)
}

pub(in crate::storage) fn read_revision(
    conn: &Connection,
    bank: &str,
    id: &str,
    revision: u64,
) -> Result<Option<BeliefRevision>, CommitError> {
    let row = conn.query_row(
        "SELECT r.event_sequence,r.bank_revision,r.status,r.proposition,r.evidence_json,r.contradicting_json,r.metadata_json
        FROM belief_revisions r JOIN adopted_beliefs b USING(belief_id) WHERE b.bank=?1 AND r.belief_id=?2 AND r.revision=?3",
        params![bank,id,signed(revision)?],
        |r| Ok((crate::storage::sqlite::nonnegative(r,0)?,crate::storage::sqlite::nonnegative(r,1)?,r.get::<_,String>(2)?,r.get::<_,Option<String>>(3)?,r.get::<_,String>(4)?,r.get::<_,String>(5)?,r.get::<_,String>(6)?)),
    ).optional().map_err(db_error)?;
    row.map(
        |(
            event_sequence,
            bank_revision,
            status,
            proposition,
            supporting,
            contradicting,
            metadata,
        )| {
            let BeliefReview {
                reason,
                reviewed_at_ms,
                validity,
                confidence,
                confidence_method,
            } = serde_json::from_str(&metadata).map_err(|_| CommitError::Unavailable)?;
            let status = match status.as_str() {
                "adopted" => BeliefStatus::Adopted,
                "contested" => BeliefStatus::Contested,
                "retracted" => BeliefStatus::Retracted,
                _ => return Err(CommitError::Unavailable),
            };
            Ok(BeliefRevision {
                revision,
                event_sequence,
                bank_revision,
                status,
                reason,
                reviewed_at_ms,
                validity,
                confidence,
                confidence_method,
                redacted: status != BeliefStatus::Retracted && proposition.is_none(),
                proposition,
                supporting: serde_json::from_str(&supporting)
                    .map_err(|_| CommitError::Unavailable)?,
                contradicting: serde_json::from_str(&contradicting)
                    .map_err(|_| CommitError::Unavailable)?,
            })
        },
    )
    .transpose()
}

const PROJECTION_MATCH: &str = "r.bank_revision=b.bank_revision AND r.event_sequence=b.event_sequence
    AND r.evidence_json=b.evidence_json
    AND b.claim=CASE WHEN r.status='adopted' THEN coalesce(r.proposition,'') ELSE '' END
    AND NOT EXISTS(SELECT 1 FROM belief_revisions later WHERE later.belief_id=b.belief_id AND later.revision>b.revision)";
const PROJECTION_JOIN: &str =
    "FROM adopted_beliefs b LEFT JOIN belief_revisions r USING(belief_id,revision)";
pub(in crate::storage) const IMPORT_INVALIDATED: &str = "EXISTS(SELECT 1 FROM events i
    WHERE i.portable_source_id='@belief-invalidated:'||b.event_sequence
      AND i.kind='belief.import_invalidated' AND i.causation_id=(
          SELECT event_id FROM events WHERE sequence=b.event_sequence))";

pub(in crate::storage) fn ensure_current_projection(
    conn: &Connection,
    id: &str,
) -> Result<(), CommitError> {
    let consistent = conn
        .query_row(
            &format!("SELECT ({PROJECTION_MATCH}) IS TRUE {PROJECTION_JOIN} WHERE b.belief_id=?1"),
            [id],
            |r| r.get::<_, bool>(0),
        )
        .map_err(db_error)?;
    if !consistent {
        return Err(CommitError::Unavailable);
    }
    Ok(())
}

pub(in crate::storage) fn projections_consistent(conn: &Connection) -> Result<bool, CommitError> {
    conn.query_row(
        &format!(
            "SELECT NOT EXISTS(SELECT 1 {PROJECTION_JOIN} WHERE ({PROJECTION_MATCH}) IS NOT TRUE)"
        ),
        [],
        |r| r.get(0),
    )
    .map_err(db_error)
}

pub(in crate::storage) fn read_belief(
    conn: &Connection,
    binding: &MemoryBinding,
    id: &str,
) -> Result<Option<AdoptedBelief>, CommitError> {
    let row = conn
        .query_row(
            &format!(
                "SELECT b.revision,b.event_sequence,b.claim,b.evidence_json,
        ({PROJECTION_MATCH}) IS TRUE, {IMPORT_INVALIDATED} {PROJECTION_JOIN}
        WHERE b.belief_id=?1 AND b.bank=?2 AND b.bank_revision=?3 AND b.claim<>''"
            ),
            params![id, binding.bank, signed(binding.revision)?],
            |r| {
                Ok((
                    crate::storage::sqlite::nonnegative(r, 0)?,
                    crate::storage::sqlite::nonnegative(r, 1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, bool>(4)?,
                    r.get::<_, bool>(5)?,
                ))
            },
        )
        .optional()
        .map_err(db_error)?;
    let Some((revision, event_sequence, claim, evidence, matches_history, invalidated)) = row
    else {
        return Ok(None);
    };
    if !matches_history {
        return Err(CommitError::Unavailable);
    }
    if invalidated {
        return Ok(None);
    }
    Ok(Some(AdoptedBelief {
        revision,
        event_sequence,
        bank_revision: binding.revision,
        claim,
        evidence: serde_json::from_str(&evidence).map_err(|_| CommitError::Unavailable)?,
    }))
}
