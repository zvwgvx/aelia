#![forbid(unsafe_code)]

//! SQLite-backed [`StateStore`] (Task 7, migration 0008).
//!
//! Adoption is one Immediate transaction:
//!   1. read the adopted `cognitive_state` row;
//!   2. if `revision != expected_revision`, roll back (stale — the kernel
//!      reports `StaleRevision` with the actual revision);
//!   3. upsert the new snapshot at `expected + 1`;
//!   4. bump `canonical_head.sequence` and insert the `state.adopted`
//!      journal event (kind `state.adopted`, source `core`, scope =
//!      proposal scope) in the same transaction.
//!
//! Identity revision is read (for the executive view) but never written:
//! affect/attention adoption cannot revise identity by construction.
//!
//! Payload schema carries `affect_updated_at` and scheduler
//! `window_started_at` (ms epoch); rows written before those fields
//! existed decode with cold-start defaults (`None` window, anchor 0 →
//! `updated_at` fallback in the dynamics).

use crate::storage::SqliteStore;
use aelia_core::state::kernel::{StateKernelError, StateStore, ValidatedAdoption};
use aelia_domain::{
    AffectState, AttentionScope, AttentionState, CognitiveState, ProposalOrigin, SchedulerState,
    StateProposal,
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use std::collections::BTreeMap;

pub struct StateSnapshot {
    entity: aelia_domain::EntityId,
    store_identity: std::sync::Arc<()>,
    state: CognitiveState,
}

impl StateSnapshot {
    pub fn state(&self) -> &CognitiveState {
        &self.state
    }
    pub(in crate::storage) fn belongs_to(&self, store: &SqliteStore) -> bool {
        self.entity == store.entity
            && std::sync::Arc::ptr_eq(&self.store_identity, &store.store_identity)
    }
}

impl SqliteStore {
    pub fn state_snapshot(&self) -> Result<StateSnapshot, StateKernelError> {
        Ok(StateSnapshot {
            entity: self.entity.clone(),
            store_identity: std::sync::Arc::clone(&self.store_identity),
            state: self.current_state()?,
        })
    }
}

impl StateStore for SqliteStore {
    fn current_state(&self) -> Result<CognitiveState, StateKernelError> {
        // The migration seeds revision 0; a missing/corrupt row is a
        // broken store, not a healthy default. Surface Unavailable so
        // callers never adopt against a fabricated snapshot/revision.
        read_state(&self.conn)?.ok_or(StateKernelError::Unavailable)
    }

    fn adopt(&mut self, adoption: ValidatedAdoption<'_>) -> Result<Option<u64>, StateKernelError> {
        if adoption.proposal().attention_scope != AttentionScope::OwnerLocal {
            return Err(StateKernelError::InvalidProposal);
        }
        let tx = rusqlite::Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)
            .map_err(unavailable)?;
        let current = read_state(&tx)?.ok_or(StateKernelError::Unavailable)?;
        if current != *adoption.base() {
            return Ok(None);
        }
        self.admit_storage(1, crate::storage::pressure::WRITE_HEADROOM_BYTES)
            .map_err(admission_error)?;
        let sequence = adopt_in_transaction(
            &tx,
            &self.entity,
            adoption.after(),
            adoption.proposal(),
            adoption.commit_now(),
        )?;
        self.check_storage_commit(crate::storage::pressure::WRITE_HEADROOM_BYTES)
            .map_err(admission_error)?;
        tx.commit().map_err(unavailable)?;
        Ok(sequence)
    }

    fn identity_revision(&self) -> Result<u64, StateKernelError> {
        let value: i64 = self
            .conn
            .prepare_cached("SELECT identity_revision FROM canonical_head WHERE singleton=1")
            .map_err(unavailable)?
            .query_row([], |row| row.get(0))
            .map_err(unavailable)?;
        u64::try_from(value).map_err(unavailable)
    }
}

pub(in crate::storage) fn adopt_in_transaction(
    tx: &Connection,
    entity: &aelia_domain::EntityId,
    after: &CognitiveState,
    proposal: &StateProposal,
    commit_now: u64,
) -> Result<Option<u64>, StateKernelError> {
    let expected_revision = proposal.expected_revision;
    let (revision, head_revision, state_value): (i64, i64, i64) = tx.prepare_cached(
        "SELECT c.revision,h.state_revision,h.state_value FROM cognitive_state c CROSS JOIN canonical_head h WHERE c.singleton=1 AND h.singleton=1",
    ).map_err(unavailable)?.query_row([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?))).map_err(unavailable)?;
    let current_revision = u64::try_from(revision).map_err(unavailable)?;
    if current_revision != expected_revision {
        // Stale: no writes at all — the transaction rolls back on drop.
        return Ok(None);
    }
    let new_revision = expected_revision
        .checked_add(1)
        .ok_or(StateKernelError::Unavailable)?;
    // Cross-check the two revision counters inside the transaction:
    // canonical_head.state_revision is the same revision space as the
    // cognitive row (legacy SetState writes advance both). A mismatch
    // (e.g. a database written before this unification) is refused
    // rather than silently forked into parallel spaces.
    if head_revision != revision || after.revision != new_revision {
        return Err(StateKernelError::Unavailable);
    }
    let payload = encode_state(after, state_value);
    tx.prepare_cached(
        "UPDATE cognitive_state SET revision=?1, updated_at=?2, payload=?3 WHERE singleton=1",
    )
    .map_err(unavailable)?
    .execute(params![
        i64::try_from(new_revision).map_err(unavailable)?,
        i64::try_from(after.updated_at).map_err(unavailable)?,
        payload,
    ])
    .map_err(unavailable)?;
    let sequence: i64 = tx
        .prepare_cached(
            "UPDATE canonical_head SET sequence=sequence+1, state_revision=?1 WHERE singleton=1 RETURNING sequence",
        )
        .map_err(unavailable)?
        .query_row([i64::try_from(new_revision).map_err(unavailable)?], |row| row.get(0))
        .map_err(unavailable)?;
    let event_id = format!("{}:{sequence}", entity.as_str());
    let origin = proposal.origin.as_str();
    // Journal event: state-mutating events carry base_state_revision
    // (the expected revision) and the resulting state_revision, per
    // the transactional-persistence contract. Provenance carries
    // origin/evidence for audit.
    tx.prepare_cached(
            "INSERT INTO events(sequence,event_id,schema_version,kind,source,scope,state_revision,identity_revision,base_state_revision,provenance_ref,entity_id,source_kind,verification,occurred_at,observed_at,ingested_at_ms,evidence_refs_json) \
             SELECT ?1,?2,1,'state.adopted','core',?3,state_revision,identity_revision,?4,?5,entity_id,?6,'validated_proposal',?7,?7,?8,?9 \
             FROM canonical_head WHERE singleton=1",
        ).map_err(unavailable)?.execute(
            params![
                sequence, event_id, proposal.scope,
                i64::try_from(expected_revision).map_err(unavailable)?, event_id, origin,
                i64::try_from(proposal.at).map_err(unavailable)?, i64::try_from(commit_now).map_err(unavailable)?,
                serde_json::to_string(&proposal.evidence_refs).map_err(unavailable)?,
            ],
        )
        .map_err(unavailable)?;
    Ok(Some(u64::try_from(sequence).map_err(unavailable)?))
}

pub(in crate::storage) fn adopt_semantic_state(
    tx: &Connection,
    entity: &aelia_domain::EntityId,
    attempt: aelia_domain::AttemptRef,
    decision: &aelia_domain::ParticipationDecision,
    proposal: &StateProposal,
    cognition: &aelia_domain::CognitionConfig,
    now: u64,
) -> Result<(), StateKernelError> {
    if !matches!(
        proposal.origin,
        aelia_domain::ProposalOrigin::SemanticAttention
            | aelia_domain::ProposalOrigin::SemanticAffect
    ) || proposal.expected_revision != decision.state_revision
        || proposal.evidence_refs.as_slice() != [decision.decision_id.as_str()]
        || decision.context_ref.is_none()
    {
        return Err(StateKernelError::InvalidProposal);
    }
    let scope = super::social::local_scope(tx, &decision.decision_id).map_err(unavailable)?;
    if proposal.attention_scope
        != AttentionScope::for_conversation(scope.as_ref(), &decision.audience)
    {
        return Err(StateKernelError::InvalidProposal);
    }
    let current = read_state(tx)?.ok_or(StateKernelError::Unavailable)?;
    let after =
        aelia_core::state::kernel::StateKernel::project(&current, proposal, now, cognition)?;
    let sequence = adopt_in_transaction(tx, entity, &after, proposal, now)?
        .ok_or(StateKernelError::Unavailable)?;
    let changed = tx.execute(
        "UPDATE events SET task_ref=?1, task_attempt_ref=?2, context_ref=?3,
           causation_id=(SELECT e.event_id FROM events e JOIN participation p ON p.event_sequence=e.sequence WHERE p.decision_id=?4)
           WHERE sequence=?5",
        params![format!("task:{}", attempt.task_id.0), format!("{}:{}:{}", attempt.task_id.0, attempt.attempt_id, attempt.fence), decision.context_ref,
            decision.decision_id, i64::try_from(sequence).map_err(unavailable)?],
    ).map_err(unavailable)?;
    if changed != 1 {
        return Err(StateKernelError::Unavailable);
    }
    if let Some(scope) = scope {
        super::social::scope_event(tx, sequence, &scope).map_err(unavailable)?;
    }
    Ok(())
}

pub(in crate::storage) fn read_state(
    conn: &Connection,
) -> Result<Option<CognitiveState>, StateKernelError> {
    let row = conn
        .prepare_cached(
            "SELECT c.revision,c.updated_at,c.payload,h.state_revision FROM cognitive_state c CROSS JOIN canonical_head h WHERE c.singleton=1 AND h.singleton=1",
        )
        .map_err(unavailable)?
        .query_row([], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, i64>(3)?,
                ))
            },
        )
        .optional()
        .map_err(unavailable)?;
    let Some((revision, updated_at, payload, head_revision)) = row else {
        return Ok(None);
    };
    if revision != head_revision {
        return Err(StateKernelError::Unavailable);
    }
    let state = decode_state(&payload, revision, updated_at)?;
    Ok(Some(state))
}

fn encode_state(state: &CognitiveState, state_value: i64) -> String {
    serde_json::json!({
        "attention": state.attention,
        "conversation_attention": state.conversation_attention,
        "affect": { "valence": state.affect.valence, "arousal": state.affect.arousal },
        "affect_updated_at": state.affect_updated_at,
        "scheduler": {
            "last_formed_at": state.scheduler.last_formed_at,
            "quota_remaining": state.scheduler.quota_remaining,
            "depth": state.scheduler.depth,
            "window_started_at": state.scheduler.window_started_at,
        },
        "updated_at": state.updated_at,
        "state_value": state_value,
    })
    .to_string()
}

fn decode_state(
    payload: &str,
    revision: i64,
    updated_at: i64,
) -> Result<CognitiveState, StateKernelError> {
    let value: serde_json::Value = serde_json::from_str(payload).map_err(unavailable)?;
    let object = value.as_object().ok_or(StateKernelError::Unavailable)?;
    let attention = object
        .get("attention")
        .and_then(|value| value.as_object())
        .ok_or(StateKernelError::Unavailable)?;
    let focus_topic = match attention.get("focus_topic") {
        Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::String(value)) => Some(value.clone()),
        _ => return Err(StateKernelError::Unavailable),
    };
    let mut salience = BTreeMap::new();
    let map = attention
        .get("salience")
        .and_then(|value| value.as_object())
        .ok_or(StateKernelError::Unavailable)?;
    for (topic, value) in map {
        let number = value.as_f64().ok_or(StateKernelError::Unavailable)?;
        if topic.trim().is_empty() || !(0.0..=1.0).contains(&number) {
            return Err(StateKernelError::Unavailable);
        }
        salience.insert(topic.clone(), number as f32);
    }
    if focus_topic
        .as_ref()
        .is_some_and(|topic| !salience.get(topic).is_some_and(|value| *value > 0.0))
    {
        return Err(StateKernelError::Unavailable);
    }
    let affect = object
        .get("affect")
        .and_then(|value| value.as_object())
        .ok_or(StateKernelError::Unavailable)?;
    let valence = affect
        .get("valence")
        .and_then(|value| value.as_f64())
        .ok_or(StateKernelError::Unavailable)?;
    let arousal = affect
        .get("arousal")
        .and_then(|value| value.as_f64())
        .ok_or(StateKernelError::Unavailable)?;
    // Persisted payloads must already satisfy the kernel's ranges:
    // out-of-range/non-finite affect is corrupt store data, surfaced as
    // Unavailable rather than silently clamped on read.
    if !(-1.0..=1.0).contains(&valence) || !(-1.0..=1.0).contains(&arousal) {
        return Err(StateKernelError::Unavailable);
    }
    let scheduler = object
        .get("scheduler")
        .and_then(|value| value.as_object())
        .ok_or(StateKernelError::Unavailable)?;
    let last_formed_at = optional_clock(scheduler.get("last_formed_at"))?;
    let quota_remaining = scheduler
        .get("quota_remaining")
        .and_then(|value| value.as_u64())
        .ok_or(StateKernelError::Unavailable)?;
    let depth = scheduler
        .get("depth")
        .and_then(|value| value.as_u64())
        .ok_or(StateKernelError::Unavailable)?;
    // Legacy payloads (pre-windowed-quota) lack these fields; default to
    // cold-start semantics (no window open, affect anchor at updated_at).
    let window_started_at = optional_clock(scheduler.get("window_started_at"))?;
    let affect_updated_at = optional_clock(object.get("affect_updated_at"))?.unwrap_or(0);
    let updated_at = u64::try_from(updated_at).map_err(unavailable)?;
    if object.get("updated_at").and_then(|value| value.as_u64()) != Some(updated_at)
        || affect_updated_at > updated_at
        || last_formed_at.is_some_and(|last| last > updated_at)
        || window_started_at.is_some_and(|start| last_formed_at.is_none_or(|last| start > last))
    {
        return Err(StateKernelError::Unavailable);
    }
    let (attention, conversation_attention) = match object.get("conversation_attention") {
        Some(entries) => (
            AttentionState {
                focus_topic,
                salience,
            },
            serde_json::from_value(entries.clone()).map_err(unavailable)?,
        ),
        None => (AttentionState::default(), Vec::new()),
    };
    let state = CognitiveState {
        revision: u64::try_from(revision).map_err(unavailable)?,
        attention,
        conversation_attention,
        affect: AffectState {
            valence: valence as f32,
            arousal: arousal as f32,
        },
        affect_updated_at,
        scheduler: SchedulerState {
            last_formed_at,
            quota_remaining: u16::try_from(quota_remaining).map_err(unavailable)?,
            depth: u16::try_from(depth).map_err(unavailable)?,
            window_started_at,
        },
        updated_at,
    };
    if !state.valid_conversation_attention() {
        return Err(StateKernelError::Unavailable);
    }
    Ok(state)
}

fn optional_clock(value: Option<&serde_json::Value>) -> Result<Option<u64>, StateKernelError> {
    match value {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(value) => value
            .as_u64()
            .map(Some)
            .ok_or(StateKernelError::Unavailable),
    }
}

fn admission_error(error: aelia_domain::CommitError) -> StateKernelError {
    if error == aelia_domain::CommitError::Busy {
        StateKernelError::Busy
    } else {
        StateKernelError::Unavailable
    }
}

fn unavailable<E>(_error: E) -> StateKernelError {
    StateKernelError::Unavailable
}

// Keep ProposalOrigin referenced for the journal `provenance_ref` audit
// token (origin string) — documented here so the import is load-bearing.
#[allow(dead_code)]
fn _origin_token(origin: ProposalOrigin) -> &'static str {
    origin.as_str()
}
