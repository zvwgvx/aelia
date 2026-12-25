use crate::storage::{
    SqliteStore, TaskCommitError,
    canonical::{social, tasks},
    perception::ingress::{db_error, ensure_unpaused, signed},
    perception::participation,
};
use aelia_core::action_gateway::reply_authorized;
use aelia_core::perception::{AcknowledgedExchange, RelationshipContext, RelationshipQuery};
use aelia_core::tasks::TransitionError;
use aelia_domain::{
    AttemptRef, AttemptResult, CommitError, ConversationScope, DecisionOutcome, DecisionReason,
    DeliveryId, DeliveryIntent, EntityId, MessageMetadata, MessageOperation, ParticipationDecision,
    PerceptionConfig, PlatformDeliveryState as State, PlatformReceipt, ReplyTarget, ResponseId,
    TaskCommand, TaskId, TaskOutcome, TaskState, valid_perception_id,
};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};

#[derive(Debug, PartialEq, Eq)]
pub enum DeliveryError {
    NotFound,
    Denied,
    Stale,
    NotPending,
    Conflict,
    Store(CommitError),
}

impl From<CommitError> for DeliveryError {
    fn from(error: CommitError) -> Self {
        Self::Store(error)
    }
}

impl From<rusqlite::Error> for DeliveryError {
    fn from(error: rusqlite::Error) -> Self {
        db_error(error).into()
    }
}

impl From<TaskCommitError> for DeliveryError {
    fn from(error: TaskCommitError) -> Self {
        match error {
            TaskCommitError::Transition(error) => error.into(),
            TaskCommitError::Store(error) => error.into(),
        }
    }
}

impl From<TransitionError> for DeliveryError {
    fn from(_: TransitionError) -> Self {
        Self::Stale
    }
}

pub struct DispatchClaim {
    intent: DeliveryIntent,
}

impl DispatchClaim {
    pub fn intent(&self) -> &DeliveryIntent {
        &self.intent
    }
}

pub trait PlatformSender {
    fn send(&mut self, claim: &DispatchClaim, volatile_text: &str) -> PlatformReceipt;
}

pub struct ActionGateway<'a> {
    pub(in crate::storage) store: &'a mut SqliteStore,
    policy: &'a PerceptionConfig,
}

impl<'a> ActionGateway<'a> {
    pub fn new(store: &'a mut SqliteStore, policy: &'a PerceptionConfig) -> Self {
        Self { store, policy }
    }

    pub fn prepare(
        &mut self,
        decision_id: &str,
        target: &ReplyTarget,
        now: u64,
    ) -> Result<DeliveryIntent, DeliveryError> {
        if !reply_authorized(self.policy, target) {
            return Err(DeliveryError::Denied);
        }
        let entity = self.store.entity.clone();
        let tx = Transaction::new_unchecked(&self.store.conn, TransactionBehavior::Immediate)?;
        ensure_unpaused(&tx)?;
        let (decision, message, policy_revision) = participation_record(&tx, decision_id)?;
        let deadline = decision.expiry.ok_or(DeliveryError::Denied)?;
        let grant = crate::storage::canonical::grants::read_reply_grant(&tx, &target.scope)?;
        if grant
            .as_ref()
            .is_some_and(|grant| !grant.allows(&target.scope, policy_revision, now))
        {
            return Err(DeliveryError::Denied);
        }
        let grant_revision = grant.map(|grant| grant.revision);
        let receipt_grant = decision
            .grant_refs
            .iter()
            .find_map(|reference| reference.strip_prefix("reply-limit:"))
            .and_then(|rev| rev.parse::<u64>().ok());
        if receipt_grant != grant_revision {
            return Err(DeliveryError::Denied);
        }
        if policy_revision != self.policy.revision()
            || now >= deadline
            || &target_for(&decision, &message)? != target
            || !current_decision(&tx, &target.scope, decision_id)?
            || reply_revoked(&tx, &target.scope, policy_revision)?
        {
            return Err(DeliveryError::Denied);
        }
        if let Some(existing) = read_delivery_by_decision(&tx, decision_id)? {
            return Ok(existing.intent);
        }
        self.store
            .admit_storage(5, crate::storage::pressure::WRITE_HEADROOM_BYTES)?;
        let TaskOutcome::Admitted(task) = tasks::task_in_transaction(
            &tx,
            &entity,
            TaskCommand::Admit {
                decision: decision_id.into(),
                deadline,
                now,
            },
        )??
        else {
            return Err(DeliveryError::Stale);
        };
        let TaskOutcome::Claimed(attempt) =
            tasks::task_in_transaction(&tx, &entity, TaskCommand::Claim { task, now })??
        else {
            return Err(DeliveryError::Stale);
        };
        let intent_sequence =
            participation::append_event(&tx, &entity, "delivery.authorized", Some(&message))?;
        let intent = DeliveryIntent {
            response_id: ResponseId(intent_sequence),
            delivery_id: DeliveryId(intent_sequence),
            decision_id: decision_id.into(),
            attempt,
            target: target.clone(),
            policy_revision,
            grant_revision,
            deadline,
        };
        tx.execute(
            "INSERT INTO platform_deliveries(delivery_id,response_id,decision_id,task_id,attempt,fence,policy_revision,deadline,state,external_id,intent_sequence,grant_revision)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,'pending',NULL,?9,?10)",
            params![
                signed(intent.delivery_id.0)?,
                signed(intent.response_id.0)?,
                decision_id,
                signed(task.0)?,
                signed(attempt.attempt_id)?,
                signed(attempt.fence)?,
                &policy_revision.to_le_bytes()[..],
                signed(deadline)?,
                signed(intent_sequence)?,
                grant_revision.map(signed).transpose()?
            ],
        )?;
        tx.execute(
            "UPDATE events SET task_ref=?1,task_attempt_ref=?2,causation_id=?3 WHERE sequence=?4",
            params![
                format!("task:{}", task.0),
                format!("{}:{}:{}", task.0, attempt.attempt_id, attempt.fence),
                decision_id,
                signed(intent_sequence)?
            ],
        )?;
        tx.execute(
            "INSERT INTO outbox(source_sequence,destination,status,idempotency_key,source_revision)
            VALUES(?1,'platform_delivery','pending',?2,?3)",
            params![
                signed(intent_sequence)?,
                intent.idempotency_key(),
                signed(decision.state_revision)?
            ],
        )?;
        tasks::task_in_transaction(
            &tx,
            &entity,
            TaskCommand::Complete {
                attempt,
                result: AttemptResult::WaitingDelivery(intent.delivery_id),
                now,
            },
        )??;
        self.store
            .check_storage_commit(crate::storage::pressure::WRITE_HEADROOM_BYTES)?;
        tx.commit()?;
        Ok(intent)
    }

    pub fn claim(
        &mut self,
        delivery: DeliveryId,
        now: u64,
    ) -> Result<DispatchClaim, DeliveryError> {
        let entity = self.store.entity.clone();
        let tx = Transaction::new_unchecked(&self.store.conn, TransactionBehavior::Immediate)?;
        ensure_unpaused(&tx)?;
        let row = read_delivery(&tx, delivery)?.ok_or(DeliveryError::NotFound)?;
        if row.state != State::Pending {
            return Err(DeliveryError::NotPending);
        }
        let current = tasks::read_task(&tx, row.intent.task())?.ok_or(DeliveryError::Stale)?;
        let current_decision =
            current_decision(&tx, &row.intent.target.scope, &row.intent.decision_id)?;
        let grant =
            crate::storage::canonical::grants::read_reply_grant(&tx, &row.intent.target.scope)?;
        if grant.as_ref().map(|grant| grant.revision) != row.intent.grant_revision
            || grant.as_ref().is_some_and(|grant| {
                !grant.allows(&row.intent.target.scope, row.intent.policy_revision, now)
            })
        {
            return Err(DeliveryError::Denied);
        }
        if row.intent.policy_revision != self.policy.revision()
            || now >= row.intent.deadline
            || !reply_authorized(self.policy, &row.intent.target)
            || !current_decision
            || reply_revoked(&tx, &row.intent.target.scope, row.intent.policy_revision)?
        {
            return Err(DeliveryError::Denied);
        }
        if current.state != TaskState::WaitingDelivery(delivery)
            || current.attempt != row.intent.attempt.attempt_id
            || current.fence != row.intent.attempt.fence
            || current.deadline != row.intent.deadline
        {
            return Err(DeliveryError::Stale);
        }
        self.store
            .admit_storage(1, crate::storage::pressure::WRITE_HEADROOM_BYTES)?;
        transition(&tx, &entity, &row, State::Dispatched, None)?;
        self.store
            .check_storage_commit(crate::storage::pressure::WRITE_HEADROOM_BYTES)?;
        tx.commit()?;
        Ok(DispatchClaim { intent: row.intent })
    }

    pub fn record_receipt(
        &mut self,
        claim: &DispatchClaim,
        receipt: PlatformReceipt,
        now: u64,
    ) -> Result<(), DeliveryError> {
        self.reconcile_receipt(claim.intent.delivery_id, claim.intent.attempt, receipt, now)
    }

    pub fn reconcile_receipt(
        &mut self,
        delivery: DeliveryId,
        attempt: AttemptRef,
        receipt: PlatformReceipt,
        now: u64,
    ) -> Result<(), DeliveryError> {
        let (state, external_id) = match &receipt {
            PlatformReceipt::Acknowledged { external_id } if valid_perception_id(external_id) => {
                (State::Acknowledged, Some(external_id.as_str()))
            }
            PlatformReceipt::Acknowledged { .. } => return Err(DeliveryError::Denied),
            PlatformReceipt::DefinitiveFailure => (State::Failed, None),
            PlatformReceipt::Uncertain => (State::Uncertain, None),
        };
        let entity = self.store.entity.clone();
        let tx = self
            .store
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let row = read_delivery(&tx, delivery)?.ok_or(DeliveryError::NotFound)?;
        if row.intent.attempt != attempt {
            return Err(DeliveryError::Stale);
        }
        if row.state == state && row.external_id.as_deref() == external_id {
            return Ok(());
        }
        if !matches!(row.state, State::Dispatched | State::Uncertain) {
            return Err(DeliveryError::Conflict);
        }
        let receipt_sequence = transition(&tx, &entity, &row, state, external_id)?;
        if state == State::Acknowledged {
            tx.execute(
                "UPDATE events SET ingested_at_ms=?1 WHERE sequence=?2",
                params![signed(now)?, signed(receipt_sequence)?],
            )?;
        }
        if let Some(current) = tasks::read_task(&tx, row.intent.task())?
            && current.attempt == attempt.attempt_id
            && current.fence == attempt.fence
        {
            let command = match (state, current.state) {
                (
                    State::Acknowledged,
                    TaskState::WaitingDelivery(_) | TaskState::ExpiredDelivery(_),
                ) => Some(TaskCommand::Acknowledge {
                    task: current.id,
                    delivery,
                    now,
                }),
                (State::Failed, TaskState::WaitingDelivery(_)) => Some(TaskCommand::FailDelivery {
                    task: current.id,
                    delivery,
                }),
                _ => None,
            };
            if let Some(command) = command {
                tasks::task_in_transaction(&tx, &entity, command)??;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn abandon_pending(&mut self, delivery: DeliveryId) -> Result<(), DeliveryError> {
        let entity = self.store.entity.clone();
        let tx = self
            .store
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let row = read_delivery(&tx, delivery)?.ok_or(DeliveryError::NotFound)?;
        if row.state == State::Cancelled {
            return Ok(());
        }
        if row.state != State::Pending {
            return Err(DeliveryError::NotPending);
        }
        abandon_in_transaction(&tx, &entity, &row)?;
        tx.commit()?;
        Ok(())
    }
}

impl SqliteStore {
    pub fn reply_revoked(
        &self,
        scope: &ConversationScope,
        policy_revision: u64,
    ) -> Result<bool, CommitError> {
        reply_revoked(&self.conn, scope, policy_revision)
    }

    pub fn revoke_reply(
        &mut self,
        scope: &ConversationScope,
        policy_revision: u64,
    ) -> Result<usize, DeliveryError> {
        if !scope.is_valid() {
            return Err(DeliveryError::Denied);
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let changed = tx.execute(
            "INSERT OR IGNORE INTO reply_revocations VALUES (?1,?2,?3,?4,?5,?6)",
            params![
                scope.platform.as_str(),
                scope.account,
                scope.kind.as_str(),
                scope.conversation,
                scope.thread.as_deref().unwrap_or_default(),
                &policy_revision.to_le_bytes()[..]
            ],
        )?;
        if changed == 1 {
            let sequence =
                participation::append_event(&tx, &self.entity, "authority.reply_revoked", None)?;
            tx.execute("UPDATE events SET visibility='private',conversation_platform=?1,conversation_account=?2,
                conversation_kind=?3,conversation_id=?4,conversation_thread=?5 WHERE sequence=?6",
                params![scope.platform.as_str(), scope.account, scope.kind.as_str(), scope.conversation, scope.thread, signed(sequence)?],
            )?;
        }
        let affected = tx.prepare(
            "SELECT d.delivery_id FROM platform_deliveries d JOIN events e ON e.sequence=d.intent_sequence
             WHERE d.state IN ('pending','dispatched','uncertain') AND d.policy_revision=?1
             AND e.conversation_platform=?2 AND e.conversation_account=?3 AND e.conversation_kind=?4
             AND e.conversation_id=?5 AND e.conversation_thread IS ?6",
        )?.query_map(params![&policy_revision.to_le_bytes()[..], scope.platform.as_str(), scope.account,
            scope.kind.as_str(), scope.conversation, scope.thread], |row| row.get::<_, i64>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut inflight = 0;
        for id in affected {
            let id = DeliveryId(u64::try_from(id).map_err(|_| CommitError::Unavailable)?);
            let row = read_delivery(&tx, id)?.ok_or(DeliveryError::NotFound)?;
            if row.state == State::Pending {
                abandon_in_transaction(&tx, &self.entity, &row)?;
            } else {
                inflight += 1;
            }
        }
        tx.commit()?;
        Ok(inflight)
    }

    pub fn delivery_for_decision(&self, id: &str) -> Result<Option<DeliveryIntent>, DeliveryError> {
        Ok(read_delivery_by_decision(&self.conn, id)?.map(|row| row.intent))
    }

    pub fn delivery_state(&self, id: DeliveryId) -> Result<Option<State>, DeliveryError> {
        Ok(read_delivery(&self.conn, id)?.map(|row| row.state))
    }

    pub fn relationship_context(
        &self,
        query: &RelationshipQuery<'_>,
    ) -> Result<Option<RelationshipContext>, DeliveryError> {
        let scope = query.scope();
        let mut statement = self.conn.prepare_cached(
            "WITH recent AS MATERIALIZED (
                 SELECT sequence, causation_id, task_attempt_ref, ingested_at_ms, kind, visibility,
                        entity_id,conversation_platform,conversation_account,conversation_kind,
                        conversation_id,conversation_thread
                 FROM events ORDER BY sequence DESC LIMIT 4096
             )
             SELECT d.delivery_id, p.event_sequence, a.sequence, a.ingested_at_ms
             FROM recent a CROSS JOIN platform_deliveries d ON d.decision_id=a.causation_id
             JOIN participation p ON p.decision_id=d.decision_id
             JOIN events i ON i.sequence=d.intent_sequence AND i.task_attempt_ref=a.task_attempt_ref
             WHERE d.external_id=?1 AND d.state='acknowledged' AND a.kind='delivery.acknowledged'
               AND a.sequence>i.sequence AND a.ingested_at_ms>=?8
               AND a.visibility='private' AND a.entity_id=?2
               AND a.conversation_platform=?3 AND a.conversation_account=?4 AND a.conversation_kind=?5
               AND a.conversation_id=?6 AND a.conversation_thread IS ?7
               AND NOT EXISTS(SELECT 1 FROM suppressions s WHERE s.source_sequence IN (p.event_sequence,i.sequence,a.sequence))
             LIMIT 2",
        )?;
        let mut rows = statement.query(params![
            query.reply_to(),
            self.entity.as_str(),
            scope.platform.as_str(),
            scope.account,
            scope.kind.as_str(),
            scope.conversation,
            scope.thread,
            signed(query.earliest_acknowledgement_ms())?,
        ])?;
        let Some(row) = rows.next()? else {
            return Ok(None);
        };
        let unsigned = |index| -> Result<u64, DeliveryError> {
            u64::try_from(row.get::<_, i64>(index)?).map_err(|_| CommitError::Unavailable.into())
        };
        let id = DeliveryId(unsigned(0)?);
        let opening_sequence = unsigned(1)?;
        let receipt_sequence = unsigned(2)?;
        let acknowledged_at = unsigned(3)?;
        if rows.next()?.is_some() {
            return Ok(None);
        }
        let delivery = read_delivery(&self.conn, id)?.ok_or(CommitError::Unavailable)?;
        let Some(external_id) = delivery.external_id.as_deref() else {
            return Err(CommitError::Unavailable.into());
        };
        let context = query.project(AcknowledgedExchange {
            entity: &self.entity,
            opening: &delivery.message,
            audience: &delivery.intent.target.audience,
            external_id,
            opening_sequence,
            receipt_sequence,
            acknowledged_at,
        });
        if context.is_some()
            && (!current_decision(&self.conn, scope, &delivery.intent.decision_id)?
                || !social::message_unchanged(
                    &self.conn,
                    scope,
                    external_id,
                    signed(receipt_sequence)?,
                )?)
        {
            return Ok(None);
        }
        Ok(context)
    }

    pub fn recover_platform_deliveries(&mut self) -> Result<(), DeliveryError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let ids = tx.prepare("SELECT delivery_id FROM platform_deliveries WHERE state IN ('dispatched','pending') ORDER BY delivery_id")?
            .query_map([], |row| row.get::<_, i64>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
        for id in ids {
            let id = DeliveryId(u64::try_from(id).map_err(|_| CommitError::Unavailable)?);
            let row = read_delivery(&tx, id)?.ok_or(DeliveryError::NotFound)?;
            if row.state == State::Pending {
                abandon_in_transaction(&tx, &self.entity, &row)?;
            } else {
                transition(&tx, &self.entity, &row, State::Uncertain, None)?;
            }
        }
        tx.commit()?;
        Ok(())
    }
}

fn reply_revoked(
    conn: &Connection,
    scope: &ConversationScope,
    policy_revision: u64,
) -> Result<bool, CommitError> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM reply_revocations WHERE platform=?1 AND account=?2 AND conversation_kind=?3
         AND conversation_id=?4 AND thread=?5 AND policy_revision=?6)",
        params![scope.platform.as_str(), scope.account, scope.kind.as_str(), scope.conversation,
            scope.thread.as_deref().unwrap_or_default(), &policy_revision.to_le_bytes()[..]], |row| row.get(0),
    ).map_err(db_error)
}

pub fn target_for(
    decision: &ParticipationDecision,
    message: &MessageMetadata,
) -> Result<ReplyTarget, DeliveryError> {
    if decision.outcome != DecisionOutcome::Respond
        || decision.reason != DecisionReason::LocalGreeting
        || decision.needs_reasoning
        || message.operation != MessageOperation::Create
        || !message.attribution_confident
    {
        return Err(DeliveryError::Denied);
    }
    let recipient = decision
        .recipient
        .clone()
        .filter(|recipient| Some(recipient) == message.speaker.as_ref())
        .ok_or(DeliveryError::Denied)?;
    Ok(ReplyTarget {
        scope: message.scope.clone(),
        recipient,
        audience: decision.audience.clone(),
        reply_to_message: message.message_id.clone(),
    })
}

pub(in crate::storage) fn current_decision(
    conn: &Connection,
    scope: &ConversationScope,
    id: &str,
) -> Result<bool, CommitError> {
    let origin = conn
        .prepare_cached(
            "WITH RECURSIVE lineage(event_sequence, parent) AS (
             SELECT event_sequence, closes_defer FROM participation WHERE decision_id=?1
             UNION ALL SELECT prior.event_sequence, prior.closes_defer FROM participation prior
                 JOIN lineage ON prior.decision_id=lineage.parent
         )
         SELECT json_extract(p.message_json,'$.message_id'),p.event_sequence
         FROM participation p JOIN events e ON e.sequence=p.event_sequence
         WHERE p.event_sequence=(SELECT min(event_sequence) FROM lineage)
           AND e.conversation_platform=?2 AND e.conversation_account=?3 AND e.conversation_kind=?4
           AND e.conversation_id=?5 AND e.conversation_thread IS ?6
           AND NOT EXISTS (SELECT 1 FROM suppressions s
               WHERE s.source_sequence IN (SELECT event_sequence FROM lineage))",
        )
        .map_err(db_error)?
        .query_row(
            params![
                id,
                scope.platform.as_str(),
                scope.account,
                scope.kind.as_str(),
                scope.conversation,
                scope.thread
            ],
            |row| Ok((row.get::<_, Option<String>>(0)?, row.get::<_, i64>(1)?)),
        )
        .optional()
        .map_err(db_error)?;
    let Some((Some(message), sequence)) = origin else {
        return Ok(false);
    };
    social::message_unchanged(conn, scope, &message, sequence)
}

fn participation_record(
    conn: &Connection,
    id: &str,
) -> Result<(ParticipationDecision, MessageMetadata, u64), DeliveryError> {
    let row = conn.query_row("SELECT decision_json,message_json,policy_revision FROM participation WHERE decision_id=?1", [id], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?, row.get::<_, Option<Vec<u8>>>(2)?))
    }).optional()?.ok_or(DeliveryError::NotFound)?;
    let (decision, message, policy) = row;
    Ok((
        serde_json::from_str(&decision).map_err(|_| CommitError::Unavailable)?,
        serde_json::from_str(message.as_deref().ok_or(DeliveryError::Denied)?)
            .map_err(|_| CommitError::Unavailable)?,
        from_revision(policy.ok_or(DeliveryError::Denied)?)?,
    ))
}

struct StoredDelivery {
    intent: DeliveryIntent,
    message: MessageMetadata,
    state: State,
    external_id: Option<String>,
}

fn read_delivery_by_decision(
    conn: &Connection,
    decision: &str,
) -> Result<Option<StoredDelivery>, DeliveryError> {
    let id = conn
        .query_row(
            "SELECT delivery_id FROM platform_deliveries WHERE decision_id=?1",
            [decision],
            |row| row.get::<_, i64>(0),
        )
        .optional()?;
    match id {
        Some(id) => read_delivery(
            conn,
            DeliveryId(u64::try_from(id).map_err(|_| CommitError::Unavailable)?),
        ),
        None => Ok(None),
    }
}

fn read_delivery(
    conn: &Connection,
    id: DeliveryId,
) -> Result<Option<StoredDelivery>, DeliveryError> {
    let row = conn.query_row(
        "SELECT response_id,decision_id,task_id,attempt,fence,policy_revision,deadline,state,external_id,grant_revision FROM platform_deliveries WHERE delivery_id=?1",
        [signed(id.0)?], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?, row.get::<_, i64>(2)?, row.get::<_, i64>(3)?, row.get::<_, i64>(4)?,
            row.get::<_, Vec<u8>>(5)?, row.get::<_, i64>(6)?, row.get::<_, String>(7)?, row.get::<_, Option<String>>(8)?,row.get::<_,Option<i64>>(9)?)),
    ).optional()?;
    let Some((
        response,
        decision_id,
        task,
        attempt,
        fence,
        policy,
        deadline,
        state,
        external_id,
        grant_revision,
    )) = row
    else {
        return Ok(None);
    };
    let (decision, message, _) = participation_record(conn, &decision_id)?;
    let number = |value| u64::try_from(value).map_err(|_| CommitError::Unavailable);
    let state = match state.as_str() {
        "pending" => State::Pending,
        "dispatched" => State::Dispatched,
        "acknowledged" => State::Acknowledged,
        "failed" => State::Failed,
        "cancelled" => State::Cancelled,
        "uncertain" => State::Uncertain,
        _ => return Err(CommitError::Unavailable.into()),
    };
    Ok(Some(StoredDelivery {
        intent: DeliveryIntent {
            response_id: ResponseId(number(response)?),
            delivery_id: id,
            target: target_for(&decision, &message)?,
            decision_id,
            attempt: AttemptRef {
                task_id: TaskId(number(task)?),
                attempt_id: number(attempt)?,
                fence: number(fence)?,
            },
            policy_revision: from_revision(policy)?,
            grant_revision: grant_revision.map(number).transpose()?,
            deadline: number(deadline)?,
        },
        message,
        state,
        external_id,
    }))
}

fn from_revision(value: Vec<u8>) -> Result<u64, CommitError> {
    Ok(u64::from_le_bytes(
        value.try_into().map_err(|_| CommitError::Unavailable)?,
    ))
}

fn abandon_in_transaction(
    tx: &Transaction<'_>,
    entity: &EntityId,
    row: &StoredDelivery,
) -> Result<(), DeliveryError> {
    transition(tx, entity, row, State::Cancelled, None)?;
    tasks::task_in_transaction(
        tx,
        entity,
        TaskCommand::Cancel {
            task: row.intent.task(),
        },
    )??;
    Ok(())
}

fn transition(
    tx: &Transaction<'_>,
    entity: &EntityId,
    row: &StoredDelivery,
    state: State,
    receipt: Option<&str>,
) -> Result<u64, DeliveryError> {
    let id = signed(row.intent.delivery_id.0)?;
    let state_name = state.as_str();
    tx.execute(
        "UPDATE platform_deliveries SET state=?1,external_id=?2 WHERE delivery_id=?3",
        params![state_name, receipt, id],
    )?;
    let job_status = match state {
        State::Dispatched | State::Uncertain => "uncertain",
        State::Acknowledged => "succeeded",
        State::Failed => "dead_letter",
        State::Cancelled => "suppressed",
        State::Pending => "pending",
    };
    if tx.execute("UPDATE outbox SET status=?1,attempt=CASE WHEN ?2='dispatched' THEN 1 ELSE attempt END
         WHERE source_sequence=(SELECT intent_sequence FROM platform_deliveries WHERE delivery_id=?3) AND destination='platform_delivery'",
        params![job_status, state_name, id],
    )? != 1 { return Err(CommitError::Unavailable.into()); }
    let sequence = participation::append_event(
        tx,
        entity,
        &format!("delivery.{state_name}"),
        Some(&row.message),
    )?;
    tx.execute(
        "UPDATE events SET task_ref=?1,task_attempt_ref=?2,causation_id=?3 WHERE sequence=?4",
        params![
            format!("task:{}", row.intent.task().0),
            format!(
                "{}:{}:{}",
                row.intent.task().0,
                row.intent.attempt.attempt_id,
                row.intent.attempt.fence
            ),
            row.intent.decision_id,
            signed(sequence)?,
        ],
    )?;
    Ok(sequence)
}
