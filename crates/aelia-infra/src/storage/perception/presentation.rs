use crate::storage::{
    ActionGateway, DeliveryError, SqliteStore,
    canonical::tasks,
    perception::ingress::{ensure_unpaused, signed},
    perception::participation,
    pressure::WRITE_HEADROOM_BYTES,
    sqlite::nonnegative,
};
use aelia_core::action_gateway::local_reply_authorized;
use aelia_domain::{
    AttemptRef, AttemptResult, CommitError, ConversationScope, DecisionReason, DeliveryId,
    EntityId, LOCAL_STDOUT_GRANT_REVISION, LocalPresentationIntent, LocalPresentationReceipt,
    LocalReplyTarget, LocalTerminal, ParticipationDecision, ResponseId, TaskCommand, TaskId,
    TaskOutcome, TaskRecord, TaskState,
};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use sha2::{Digest, Sha256};
use std::{
    io::{self, Write},
    sync::Arc,
};

const MAX_LOCAL_OUTPUT_BYTES: usize = LocalPresentationDraft::MAX_TEXT_BYTES;
const GREETING: &str = "Hello.";

pub struct LocalPresentationDraft<'a> {
    pub decision_id: &'a str,
    pub terminal: LocalTerminal,
    pub text: &'a str,
    pub engine: Option<(AttemptRef, Option<u64>)>,
}

impl LocalPresentationDraft<'_> {
    pub const MAX_TEXT_BYTES: usize = 64_000;
}

pub struct LocalDispatchClaim {
    intent: LocalPresentationIntent,
    store_identity: Arc<()>,
    text: String,
}

impl LocalDispatchClaim {
    pub fn intent(&self) -> &LocalPresentationIntent {
        &self.intent
    }

    pub fn render<W: Write>(
        self,
        output: &mut W,
        write: impl FnOnce(&mut W, &str) -> io::Result<()>,
    ) -> (io::Result<()>, LocalRenderCompletion) {
        let result = write(output, &self.text).and_then(|_| output.flush());
        let flushed = result.is_ok();
        (
            result,
            LocalRenderCompletion {
                claim: self,
                flushed,
            },
        )
    }
}

pub struct LocalRenderCompletion {
    claim: LocalDispatchClaim,
    flushed: bool,
}

impl LocalRenderCompletion {
    pub fn intent(&self) -> &LocalPresentationIntent {
        &self.claim.intent
    }

    pub fn text(&self) -> Option<&str> {
        self.flushed.then_some(self.claim.text.as_str())
    }
}

impl ActionGateway<'_> {
    pub fn prepare_local(
        &mut self,
        draft: LocalPresentationDraft<'_>,
        now: u64,
    ) -> Result<LocalPresentationIntent, DeliveryError> {
        if draft.text.trim().is_empty() || draft.text.len() > MAX_LOCAL_OUTPUT_BYTES {
            return Err(DeliveryError::Denied);
        }
        let entity = &self.store.entity;
        let tx = Transaction::new_unchecked(&self.store.conn, TransactionBehavior::Immediate)?;
        ensure_unpaused(&tx)?;
        let (decision, decision_sequence) = local_decision(&tx, draft.decision_id)?;
        let target = target(&decision, draft.terminal)?;
        let deadline = decision.expiry.ok_or(DeliveryError::Denied)?;
        if !local_reply_authorized(&decision, &target, now)
            || (decision.needs_reasoning != draft.engine.is_some())
            || draft.engine.is_none()
                && (decision.reason != DecisionReason::LocalGreeting || draft.text != GREETING)
        {
            return Err(DeliveryError::Denied);
        }
        check_revisions(&tx, &decision)?;
        let digest = output_digest(draft.text);
        if let Some(id) = tx
            .query_row(
                "SELECT delivery_id FROM local_presentations WHERE decision_id=?1",
                [draft.decision_id],
                |row| nonnegative(row, 0),
            )
            .optional()?
        {
            let row = read(&tx, DeliveryId(id))?.ok_or(DeliveryError::NotFound)?;
            if row.digest != digest
                || row.terminal != draft.terminal
                || draft
                    .engine
                    .is_some_and(|(attempt, _)| attempt != row.attempt)
            {
                return Err(DeliveryError::Conflict);
            }
            return Ok(row.intent(decision_sequence, target));
        }
        self.store.admit_storage(
            if draft.engine.is_some() { 4 } else { 6 },
            WRITE_HEADROOM_BYTES,
        )?;
        let attempt = match draft.engine {
            Some((attempt, _)) => {
                let current =
                    tasks::read_task(&tx, attempt.task_id)?.ok_or(DeliveryError::Stale)?;
                let local_scope =
                    crate::storage::canonical::social::local_scope(&tx, draft.decision_id)?;
                if !current_matches(
                    &current,
                    draft.decision_id,
                    attempt,
                    deadline,
                    TaskState::Running,
                ) || !current.context.as_ref().is_some_and(|context| {
                    context.budget.requires_engine
                        && context.scope == local_scope
                        && context.state_revision == decision.state_revision
                        && context.identity_revision == decision.identity_revision
                        && context.grant_refs == decision.grant_refs
                        && context.context_ref == decision.context_ref
                }) {
                    return Err(DeliveryError::Stale);
                }
                attempt
            }
            None => {
                let TaskOutcome::Admitted(task) = tasks::task_in_transaction(
                    &tx,
                    entity,
                    TaskCommand::Admit {
                        decision: draft.decision_id.into(),
                        deadline,
                        now,
                    },
                )??
                else {
                    return Err(DeliveryError::Stale);
                };
                let TaskOutcome::Claimed(attempt) =
                    tasks::task_in_transaction(&tx, entity, TaskCommand::Claim { task, now })??
                else {
                    return Err(DeliveryError::Stale);
                };
                attempt
            }
        };
        let sequence = append_presentation_event(
            &tx,
            entity,
            "presentation.authorized",
            &decision,
            (attempt, decision_sequence),
            now,
        )?;
        let id = DeliveryId(sequence);
        tx.execute(
            "INSERT INTO local_presentations(delivery_id,decision_id,task_id,attempt,fence,terminal_session,deadline,output_digest,state)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,'pending')",
            params![signed(sequence)?, draft.decision_id, signed(attempt.task_id.0)?, signed(attempt.attempt_id)?,
                signed(attempt.fence)?, signed(draft.terminal.0)?, signed(deadline)?, &digest[..]],
        )?;
        tx.execute(
            "INSERT INTO outbox(source_sequence,destination,status,idempotency_key,source_revision,scope_revision)
             VALUES (?1,'local_presentation','pending',?2,?3,?4)",
            params![signed(sequence)?, format!("response:{sequence}:local-stdout"), signed(decision.state_revision)?,
                signed(LOCAL_STDOUT_GRANT_REVISION)?],
        )?;
        let result = AttemptResult::WaitingDelivery(id);
        if let Some((_, usage)) = draft.engine {
            tasks::settle_engine_in_transaction(&tx, entity, attempt, result, now, usage)??;
        } else {
            tasks::task_in_transaction(
                &tx,
                entity,
                TaskCommand::Complete {
                    attempt,
                    result,
                    now,
                },
            )??;
        }
        self.store.check_storage_commit(WRITE_HEADROOM_BYTES)?;
        tx.commit()?;
        Ok(LocalPresentationIntent {
            response_id: ResponseId(sequence),
            delivery_id: id,
            decision_id: draft.decision_id.into(),
            decision_sequence,
            attempt,
            target,
            deadline,
        })
    }

    pub fn claim_local(
        &mut self,
        id: DeliveryId,
        terminal: LocalTerminal,
        text: String,
        now: u64,
    ) -> Result<LocalDispatchClaim, DeliveryError> {
        self.claim_local_with_attention(id, terminal, text, now, None)
    }

    pub fn claim_local_with_attention(
        &mut self,
        id: DeliveryId,
        terminal: LocalTerminal,
        text: String,
        now: u64,
        attention: Option<(&aelia_domain::StateProposal, &aelia_domain::CognitionConfig)>,
    ) -> Result<LocalDispatchClaim, DeliveryError> {
        let entity = &self.store.entity;
        let tx = Transaction::new_unchecked(&self.store.conn, TransactionBehavior::Immediate)?;
        ensure_unpaused(&tx)?;
        let row = read(&tx, id)?.ok_or(DeliveryError::NotFound)?;
        if row.state != State::Pending {
            return Err(DeliveryError::NotPending);
        }
        let (decision, sequence) = local_decision(&tx, &row.decision_id)?;
        let target = target(&decision, terminal)?;
        if row.terminal != terminal
            || decision.expiry != Some(row.deadline)
            || !local_reply_authorized(&decision, &target, now)
            || text.len() > MAX_LOCAL_OUTPUT_BYTES
            || output_digest(&text) != row.digest
        {
            return Err(DeliveryError::Denied);
        }
        check_revisions(&tx, &decision)?;
        if !tasks::read_task(&tx, row.attempt.task_id)?.is_some_and(|current| {
            current_matches(
                &current,
                &row.decision_id,
                row.attempt,
                row.deadline,
                TaskState::WaitingDelivery(id),
            )
        }) {
            return Err(DeliveryError::Stale);
        }
        self.store
            .admit_storage(3 + u64::from(attention.is_some()), WRITE_HEADROOM_BYTES)?;
        transition(&tx, entity, &row, State::Dispatched, now)?;
        if let Some((proposal, cognition)) = attention {
            if !decision.needs_reasoning {
                return Err(DeliveryError::Denied);
            }
            crate::storage::canonical::state::adopt_semantic_state(
                &tx,
                entity,
                row.attempt,
                &decision,
                proposal,
                cognition,
                now,
            )
            .map_err(|error| match error {
                aelia_core::state::kernel::StateKernelError::Busy => {
                    DeliveryError::Store(CommitError::Busy)
                }
                aelia_core::state::kernel::StateKernelError::Unavailable => {
                    DeliveryError::Store(CommitError::Unavailable)
                }
                _ => DeliveryError::Stale,
            })?;
        }
        self.store.check_storage_commit(WRITE_HEADROOM_BYTES)?;
        tx.commit()?;
        Ok(LocalDispatchClaim {
            intent: row.intent(sequence, target),
            store_identity: Arc::clone(&self.store.store_identity),
            text,
        })
    }

    pub fn record_local_render(
        &mut self,
        completion: LocalRenderCompletion,
        now: u64,
    ) -> Result<Option<LocalPresentationReceipt>, DeliveryError> {
        let intent = &completion.claim.intent;
        if !Arc::ptr_eq(&self.store.store_identity, &completion.claim.store_identity) {
            return Err(DeliveryError::Denied);
        }
        let entity = &self.store.entity;
        let tx = Transaction::new_unchecked(&self.store.conn, TransactionBehavior::Immediate)?;
        let row = read(&tx, intent.delivery_id)?.ok_or(DeliveryError::NotFound)?;
        if row.attempt != intent.attempt
            || row.terminal != intent.target.terminal
            || !matches!(row.state, State::Dispatched | State::Uncertain)
        {
            return Err(DeliveryError::Stale);
        }
        if !completion.flushed && row.state == State::Uncertain {
            return Ok(None);
        }
        let (state, command) = if completion.flushed {
            (
                State::Acknowledged,
                TaskCommand::Acknowledge {
                    task: row.attempt.task_id,
                    delivery: row.id,
                    now,
                },
            )
        } else {
            (
                State::Uncertain,
                TaskCommand::InterruptDelivery {
                    task: row.attempt.task_id,
                    delivery: row.id,
                },
            )
        };
        self.store.reserve_available()?;
        let sequence = transition(&tx, entity, &row, state, now)?;
        if let Some(current) = tasks::read_task(&tx, row.attempt.task_id)?
            && current.attempt == row.attempt.attempt_id
            && current.fence == row.attempt.fence
            && (current.state == TaskState::WaitingDelivery(row.id)
                && (completion.flushed || now < row.deadline)
                || completion.flushed && current.state == TaskState::ExpiredDelivery(row.id))
        {
            tasks::task_in_transaction(&tx, entity, command)??;
        }
        tx.commit()?;
        Ok(completion.flushed.then_some(LocalPresentationReceipt {
            response_id: intent.response_id.0,
            delivery_id: row.id.0,
            sequence,
        }))
    }

    pub fn abandon_local(
        &mut self,
        id: DeliveryId,
        terminal: LocalTerminal,
        now: u64,
    ) -> Result<(), DeliveryError> {
        let entity = &self.store.entity;
        let tx = Transaction::new_unchecked(&self.store.conn, TransactionBehavior::Immediate)?;
        let row = read(&tx, id)?.ok_or(DeliveryError::NotFound)?;
        if row.terminal != terminal {
            return Err(DeliveryError::Denied);
        }
        if row.state == State::Pending {
            self.store.reserve_available()?;
            close_without_payload(&tx, entity, &row, now)?;
        }
        tx.commit()?;
        Ok(())
    }
}

impl SqliteStore {
    pub fn recover_local_presentations(&mut self, now: u64) -> Result<(), DeliveryError> {
        self.close_local_presentations(None, now)
    }

    pub fn expire_local_presentations(&mut self, now: u64) -> Result<(), DeliveryError> {
        self.close_local_presentations(Some(now), now)
    }

    pub fn local_render_inflight(&self) -> Result<bool, DeliveryError> {
        Ok(self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM local_presentations WHERE state='dispatched')",
            [],
            |row| row.get(0),
        )?)
    }

    fn close_local_presentations(
        &mut self,
        due: Option<u64>,
        now: u64,
    ) -> Result<(), DeliveryError> {
        let mut sql = String::from(
            "SELECT delivery_id FROM local_presentations WHERE state IN ('pending','dispatched')",
        );
        if due.is_some() {
            sql.push_str(" AND deadline<=?1");
        }
        sql.push_str(" ORDER BY deadline, delivery_id");
        let ids = self
            .conn
            .prepare(&sql)?
            .query_map(
                rusqlite::params_from_iter(due.map(signed).transpose()?),
                |row| nonnegative(row, 0),
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if ids.is_empty() {
            return Ok(());
        }
        self.reserve_available()?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        for id in ids {
            let row = read(&tx, DeliveryId(id))?.ok_or(DeliveryError::NotFound)?;
            close_without_payload(&tx, &self.entity, &row, now)?;
        }
        tx.commit()?;
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    Pending,
    Dispatched,
    Acknowledged,
    Cancelled,
    Uncertain,
}

impl State {
    fn decode(state: &str) -> rusqlite::Result<Self> {
        match state {
            "pending" => Ok(Self::Pending),
            "dispatched" => Ok(Self::Dispatched),
            "acknowledged" => Ok(Self::Acknowledged),
            "cancelled" => Ok(Self::Cancelled),
            "uncertain" => Ok(Self::Uncertain),
            _ => Err(rusqlite::Error::InvalidQuery),
        }
    }
}

struct StoredPresentation {
    id: DeliveryId,
    decision_id: String,
    attempt: AttemptRef,
    terminal: LocalTerminal,
    deadline: u64,
    digest: [u8; 32],
    state: State,
}

impl StoredPresentation {
    fn intent(self, decision_sequence: u64, target: LocalReplyTarget) -> LocalPresentationIntent {
        LocalPresentationIntent {
            response_id: ResponseId(self.id.0),
            delivery_id: self.id,
            decision_id: self.decision_id,
            decision_sequence,
            attempt: self.attempt,
            target,
            deadline: self.deadline,
        }
    }
}

fn read(conn: &Connection, id: DeliveryId) -> Result<Option<StoredPresentation>, DeliveryError> {
    Ok(conn
        .query_row(
            "SELECT decision_id,task_id,attempt,fence,terminal_session,deadline,output_digest,state
         FROM local_presentations WHERE delivery_id=?1",
            [signed(id.0)?],
            |row| {
                Ok(StoredPresentation {
                    id,
                    decision_id: row.get(0)?,
                    attempt: AttemptRef {
                        task_id: TaskId(nonnegative(row, 1)?),
                        attempt_id: nonnegative(row, 2)?,
                        fence: nonnegative(row, 3)?,
                    },
                    terminal: LocalTerminal(nonnegative(row, 4)?),
                    deadline: nonnegative(row, 5)?,
                    digest: row.get(6)?,
                    state: State::decode(row.get_ref(7)?.as_str()?)?,
                })
            },
        )
        .optional()?)
}

fn local_decision(
    conn: &Connection,
    id: &str,
) -> Result<(ParticipationDecision, u64), DeliveryError> {
    let (json, sequence) = conn
        .query_row(
            "SELECT decision_json,event_sequence FROM participation
         WHERE decision_id=?1 AND message_json IS NULL AND policy_revision IS NULL",
            [id],
            |row| Ok((row.get::<_, String>(0)?, nonnegative(row, 1)?)),
        )
        .optional()?
        .ok_or(DeliveryError::Denied)?;
    let decision = serde_json::from_str(&json).map_err(|_| CommitError::Unavailable)?;
    Ok((decision, sequence))
}

fn target(
    decision: &ParticipationDecision,
    terminal: LocalTerminal,
) -> Result<LocalReplyTarget, DeliveryError> {
    Ok(LocalReplyTarget {
        terminal,
        recipient: decision.recipient.clone().ok_or(DeliveryError::Denied)?,
        audience: decision.audience.clone(),
    })
}

fn check_revisions(
    conn: &Connection,
    decision: &ParticipationDecision,
) -> Result<(), DeliveryError> {
    let current = conn.query_row(
        "SELECT state_revision,identity_revision FROM canonical_head WHERE singleton=1",
        [],
        |row| Ok((nonnegative(row, 0)?, nonnegative(row, 1)?)),
    )?;
    if current != (decision.state_revision, decision.identity_revision) {
        return Err(DeliveryError::Stale);
    }
    Ok(())
}

fn current_matches(
    record: &TaskRecord,
    decision: &str,
    attempt: AttemptRef,
    deadline: u64,
    state: TaskState,
) -> bool {
    record.decision == decision
        && record.id == attempt.task_id
        && record.attempt == attempt.attempt_id
        && record.fence == attempt.fence
        && record.deadline == deadline
        && record.state == state
}

fn output_digest(text: &str) -> [u8; 32] {
    Sha256::digest(text.as_bytes()).into()
}

pub(in crate::storage) fn approve_receipted_text(
    conn: &Connection,
    id: DeliveryId,
    entity: &EntityId,
    text: &str,
    scope: Option<&ConversationScope>,
) -> Result<(u64, AttemptRef), CommitError> {
    let key = scope
        .map(crate::storage::canonical::social::encode_scope)
        .transpose()?;
    let (receipt, digest, task, attempt, fence) = conn.query_row(
        "SELECT p.receipt_sequence,p.output_digest,p.task_id,p.attempt,p.fence
         FROM local_presentations p JOIN events e ON e.sequence=p.receipt_sequence
         JOIN participation admission ON admission.decision_id=p.decision_id AND admission.local_scope_json IS ?3
         JOIN outbox o ON o.source_sequence=p.delivery_id AND o.destination='local_presentation'
         WHERE p.delivery_id=?1 AND p.state='acknowledged' AND p.experience_sequence IS NULL
           AND o.status='succeeded' AND o.attempt=1 AND e.entity_id=?2 AND e.kind='presentation.acknowledged'
           AND e.source='local-stdout' AND e.verification='renderer_flushed'
           AND e.task_ref='task:' || p.task_id AND e.task_attempt_ref=p.task_id || ':' || p.attempt || ':' || p.fence
           AND e.visibility=?4 AND e.conversation_platform IS ?5 AND e.conversation_account IS ?6
           AND e.conversation_kind IS ?7 AND e.conversation_id IS ?8 AND e.conversation_thread IS ?9
           AND NOT EXISTS(SELECT 1 FROM suppressions s WHERE s.source_sequence=e.sequence)",
        params![signed(id.0)?, entity.as_str(), key, if scope.is_some() { "private" } else { "local" },
            scope.map(|s| s.platform.as_str()), scope.map(|s| s.account.as_str()),
            scope.map(|s| s.kind.as_str()), scope.map(|s| s.conversation.as_str()),
            scope.and_then(|s| s.thread.as_deref())],
        |row| Ok((nonnegative(row, 0)?, row.get::<_, [u8; 32]>(1)?, nonnegative(row, 2)?, nonnegative(row, 3)?, nonnegative(row, 4)?)),
    ).optional().map_err(crate::storage::perception::ingress::db_error)?.ok_or(CommitError::InvalidInput)?;
    if digest != output_digest(text) {
        return Err(CommitError::InvalidInput);
    }
    Ok((
        receipt,
        AttemptRef {
            task_id: TaskId(task),
            attempt_id: attempt,
            fence,
        },
    ))
}

fn close_without_payload(
    tx: &Transaction<'_>,
    entity: &EntityId,
    row: &StoredPresentation,
    now: u64,
) -> Result<(), DeliveryError> {
    let command = match row.state {
        State::Pending => {
            transition(tx, entity, row, State::Cancelled, now)?;
            TaskCommand::Cancel {
                task: row.attempt.task_id,
            }
        }
        State::Dispatched => {
            transition(tx, entity, row, State::Uncertain, now)?;
            if now >= row.deadline {
                return Ok(());
            }
            TaskCommand::InterruptDelivery {
                task: row.attempt.task_id,
                delivery: row.id,
            }
        }
        _ => return Ok(()),
    };
    if tasks::read_task(tx, row.attempt.task_id)?.is_some_and(|current| {
        current_matches(
            &current,
            &row.decision_id,
            row.attempt,
            row.deadline,
            TaskState::WaitingDelivery(row.id),
        )
    }) {
        tasks::task_in_transaction(tx, entity, command)??;
    }
    Ok(())
}

fn transition(
    tx: &Transaction<'_>,
    entity: &EntityId,
    row: &StoredPresentation,
    state: State,
    now: u64,
) -> Result<u64, DeliveryError> {
    let (name, status) = match (row.state, state) {
        (State::Pending, State::Dispatched) => ("dispatched", "uncertain"),
        (State::Pending, State::Cancelled) => ("cancelled", "suppressed"),
        (State::Dispatched | State::Uncertain, State::Acknowledged) => {
            ("acknowledged", "succeeded")
        }
        (State::Dispatched, State::Uncertain) => ("uncertain", "uncertain"),
        _ => return Err(DeliveryError::Conflict),
    };
    let (decision, _) = local_decision(tx, &row.decision_id)?;
    let sequence = append_presentation_event(
        tx,
        entity,
        &format!("presentation.{name}"),
        &decision,
        (row.attempt, row.id.0),
        now,
    )?;
    tx.execute(
        "UPDATE local_presentations SET state=?1,
            dispatch_sequence=CASE WHEN ?1='dispatched' THEN ?2 ELSE dispatch_sequence END,
            receipt_sequence=CASE WHEN ?1='acknowledged' THEN ?2 ELSE receipt_sequence END
         WHERE delivery_id=?3",
        params![name, signed(sequence)?, signed(row.id.0)?],
    )?;
    if tx.execute(
        "UPDATE outbox SET status=?1,attempt=CASE WHEN ?2='dispatched' THEN 1 ELSE attempt END
            WHERE source_sequence=?3 AND destination='local_presentation'",
        params![status, name, signed(row.id.0)?],
    )? != 1
    {
        return Err(CommitError::Unavailable.into());
    }
    Ok(sequence)
}

fn append_presentation_event(
    tx: &Transaction<'_>,
    entity: &EntityId,
    kind: &str,
    decision: &ParticipationDecision,
    (attempt, cause): (AttemptRef, u64),
    now: u64,
) -> Result<u64, DeliveryError> {
    let sequence = participation::append_event(tx, entity, kind, None)?;
    let receipt = kind == "presentation.acknowledged";
    tx.execute("UPDATE events SET task_ref=?1,task_attempt_ref=?2,context_ref=?3,causation_id=?4,
        observed_at=?5,source=?6,source_kind=?7,provenance_ref=?4,verification=?8 WHERE sequence=?9",
        params![format!("task:{}", attempt.task_id.0), format!("{}:{}:{}", attempt.task_id.0, attempt.attempt_id, attempt.fence),
            decision.context_ref, format!("{}:{cause}", entity.as_str()), signed(now)?,
            if receipt { "local-stdout" } else { "core" }, if receipt { "renderer_receipt" } else { "control" },
            if receipt { "renderer_flushed" } else { "not_a_receipt" }, signed(sequence)?])?;
    if let Some(scope) = crate::storage::canonical::social::local_scope(tx, &decision.decision_id)?
    {
        crate::storage::canonical::social::scope_event(tx, sequence, &scope)?;
    }
    Ok(sequence)
}
