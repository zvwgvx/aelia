use crate::storage::SqliteStore;
use aelia_core::tasks::{Executive, TransitionError};
use aelia_domain::{
    CommitError, DeliveryId, ExecutionBudget, TaskCommand, TaskContext, TaskId, TaskOutcome,
    TaskRecord, TaskState,
};
use rusqlite::{OptionalExtension, Row, TransactionBehavior, params};

#[derive(Debug, Eq, PartialEq)]
pub enum TaskCommitError {
    Store(CommitError),
    Transition(TransitionError),
}

impl From<rusqlite::Error> for TaskCommitError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Store(crate::storage::perception::ingress::db_error(error))
    }
}

impl From<TransitionError> for TaskCommitError {
    fn from(error: TransitionError) -> Self {
        Self::Transition(error)
    }
}

const SELECT: &str = "SELECT task_id, decision, deadline, state, attempt, fence, waiting_delivery, acknowledged_delivery, execution_context FROM tasks";
const ACTIVE: &str = "state IN ('queued','running','waiting_delivery','cancelling')";

#[derive(Clone, Copy, Debug)]
pub enum EngineAttemptDiagnostic {
    Terminal(aelia_domain::EngineFailure),
    Rejected,
    InvalidRequest,
    Disabled,
    Uncertain,
    PresentationRefused,
    InvalidSocialProposal,
}

impl EngineAttemptDiagnostic {
    fn fields(self) -> (&'static str, &'static str) {
        match self {
            Self::Terminal(failure) => ("engine", failure.as_str()),
            Self::Rejected => ("engine", "engine_rejected"),
            Self::InvalidRequest => ("engine", "invalid_request"),
            Self::Disabled => ("engine", "engine_disabled"),
            Self::Uncertain => ("engine", "uncertain_completion"),
            Self::PresentationRefused => ("presentation", "presentation_refused"),
            Self::InvalidSocialProposal => ("engine", "invalid_social_proposal"),
        }
    }
}

impl SqliteStore {
    pub fn task_command(&mut self, command: TaskCommand) -> Result<TaskOutcome, TaskCommitError> {
        let new_work = matches!(
            command,
            TaskCommand::Admit { .. }
                | TaskCommand::AdmitBounded { .. }
                | TaskCommand::Claim { .. }
        );
        let tx = rusqlite::Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
        if new_work {
            self.admit_storage(1, crate::storage::pressure::WRITE_HEADROOM_BYTES)
                .map_err(TaskCommitError::Store)?;
        }
        let outcome = task_in_transaction(&tx, &self.entity, command)?;
        if new_work && outcome.is_ok() {
            self.check_storage_commit(crate::storage::pressure::WRITE_HEADROOM_BYTES)
                .map_err(TaskCommitError::Store)?;
        }
        tx.commit()?;
        outcome.map_err(Into::into)
    }

    pub fn settle_engine_attempt(
        &mut self,
        attempt: aelia_domain::AttemptRef,
        result: aelia_domain::AttemptResult,
        now: u64,
        total_tokens: Option<u64>,
        diagnostic: Option<EngineAttemptDiagnostic>,
    ) -> Result<TaskOutcome, TaskCommitError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let outcome =
            settle_engine_in_transaction(&tx, &self.entity, attempt, result, now, total_tokens)?;
        if outcome.is_ok()
            && let Some(diagnostic) = diagnostic
        {
            let (stage, code) = diagnostic.fields();
            let changed = tx.execute(
                "UPDATE events SET source_kind=?1,verification=?2,correlation_id=?3
                 WHERE sequence=(SELECT sequence FROM canonical_head WHERE singleton=1)
                   AND kind IN ('task.failed','task.interrupted') AND task_ref=?4",
                params![
                    stage,
                    code,
                    format!(
                        "{}:{}:{}",
                        attempt.task_id.0, attempt.attempt_id, attempt.fence
                    ),
                    format!("task:{}", attempt.task_id.0),
                ],
            )?;
            if changed != 1 {
                return Err(TaskCommitError::Store(CommitError::Unavailable));
            }
        }
        tx.commit()?;
        outcome.map_err(Into::into)
    }

    pub fn settle_social_silence(
        &mut self,
        attempt: aelia_domain::AttemptRef,
        now: u64,
        total_tokens: Option<u64>,
        decision: &aelia_domain::ParticipationDecision,
        attention: Option<(&aelia_domain::StateProposal, &aelia_domain::CognitionConfig)>,
    ) -> Result<crate::storage::perception::participation::ParticipationRecord, TaskCommitError>
    {
        use aelia_domain::{DecisionOutcome, DecisionReason};
        if !matches!(
            (decision.outcome, decision.reason),
            (
                DecisionOutcome::Observe,
                DecisionReason::SemanticObservation
            ) | (DecisionOutcome::Decline, DecisionReason::SemanticDecline)
        ) || decision.recipient.is_some()
            || !decision.grant_refs.is_empty()
            || decision.revisit_at.is_some()
            || decision.expiry.is_some()
            || !decision.needs_reasoning
        {
            return Err(TaskCommitError::Store(CommitError::InvalidInput));
        }
        self.reserve_available().map_err(TaskCommitError::Store)?;
        let tx = rusqlite::Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
        let task = read_task(&tx, attempt.task_id)?.ok_or(TransitionError::StaleAttempt)?;
        let context = task.context.ok_or(TransitionError::StaleAttempt)?;
        let current: bool = tx.query_row("SELECT state_revision=?1 AND identity_revision=?2 FROM canonical_head WHERE singleton=1",
            params![signed(context.state_revision)?, signed(context.identity_revision)?], |row| row.get(0))?;
        if !current
            || context.context_ref != decision.context_ref
            || decision.state_revision != context.state_revision
            || decision.identity_revision != context.identity_revision
            || task.decision != decision.decision_id
        {
            return Err(TransitionError::StaleAttempt.into());
        }
        crate::storage::perception::ingress::ensure_unpaused(&tx)
            .map_err(TaskCommitError::Store)?;
        let settled = settle_engine_in_transaction(
            &tx,
            &self.entity,
            attempt,
            aelia_domain::AttemptResult::LocalComplete,
            now,
            total_tokens,
        )?;
        if let Err(error) = settled {
            tx.commit()?;
            return Err(error.into());
        }
        if let Some((proposal, cognition)) = attention {
            self.admit_storage(1, crate::storage::pressure::WRITE_HEADROOM_BYTES)
                .map_err(TaskCommitError::Store)?;
            crate::storage::canonical::state::adopt_semantic_state(
                &tx,
                &self.entity,
                attempt,
                decision,
                proposal,
                cognition,
                now,
            )
            .map_err(|error| match error {
                aelia_core::state::kernel::StateKernelError::Busy => {
                    TaskCommitError::Store(CommitError::Busy)
                }
                aelia_core::state::kernel::StateKernelError::Unavailable => {
                    TaskCommitError::Store(CommitError::Unavailable)
                }
                _ => TaskCommitError::Transition(TransitionError::StaleAttempt),
            })?;
            self.check_storage_commit(crate::storage::pressure::WRITE_HEADROOM_BYTES)
                .map_err(TaskCommitError::Store)?;
        }
        let sequence = crate::storage::perception::participation::append_event(
            &tx,
            &self.entity,
            "participation.decided",
            None,
        )
        .map_err(TaskCommitError::Store)?;
        let mut decision = decision.clone();
        let admitted = std::mem::replace(
            &mut decision.decision_id,
            format!("decision:{sequence}:social"),
        );
        let scope = super::social::local_scope(&tx, &admitted).map_err(TaskCommitError::Store)?;
        let scope_json = scope
            .as_ref()
            .map(super::social::encode_scope)
            .transpose()
            .map_err(TaskCommitError::Store)?;
        if let Some(scope) = &scope {
            super::social::scope_event(&tx, sequence, scope).map_err(TaskCommitError::Store)?;
        }
        decision.trigger_refs = vec![admitted];
        let encoded = serde_json::to_string(&decision)
            .map_err(|_| TaskCommitError::Store(CommitError::InvalidInput))?;
        tx.execute(
            "INSERT INTO participation(decision_id,event_sequence,decision_json,local_scope_json) VALUES (?1,?2,?3,?4)",
            params![decision.decision_id, signed(sequence)?, encoded, scope_json],
        )?;
        tx.commit()?;
        Ok(
            crate::storage::perception::participation::ParticipationRecord {
                sequence,
                decision,
                message: None,
            },
        )
    }

    pub fn engine_usage(
        &self,
        attempt: aelia_domain::AttemptRef,
    ) -> Result<Option<Option<u64>>, TaskCommitError> {
        let tokens = self.conn.query_row("SELECT total_tokens FROM engine_attempt_usage WHERE task_id=?1 AND attempt_id=?2 AND fence=?3",
            params![signed(attempt.task_id.0)?,signed(attempt.attempt_id)?,signed(attempt.fence)?],
            |row| row.get::<_,Option<i64>>(0),
        ).optional()?;
        tokens
            .map(|tokens| tokens.map(u64::try_from).transpose())
            .transpose()
            .map_err(|_| TaskCommitError::Store(CommitError::Unavailable))
    }

    pub fn task_usage(
        &self,
        engine_ready: bool,
    ) -> Result<aelia_core::resource_governor::ResourceUsage, CommitError> {
        usage(&self.conn, engine_ready)
    }

    pub fn expire_tasks(&mut self, now: u64) -> Result<(), TaskCommitError> {
        let due = self.conn.query_row(
            &format!("SELECT EXISTS(SELECT 1 FROM tasks WHERE {ACTIVE} AND deadline<=?1)"),
            [signed(now)?],
            |row| row.get::<_, bool>(0),
        )?;
        if due {
            self.task_command(TaskCommand::Expire { now })?;
        }
        Ok(())
    }

    pub fn task_for_decision(&self, decision: &str) -> Result<Option<TaskId>, TaskCommitError> {
        Ok(self
            .task_record_for_decision(decision)?
            .map(|record| record.id))
    }

    pub fn task_record_for_decision(
        &self,
        decision: &str,
    ) -> Result<Option<TaskRecord>, TaskCommitError> {
        read_task_for_decision(&self.conn, decision)
    }

    pub fn task(&self, id: TaskId) -> Result<Option<TaskRecord>, TaskCommitError> {
        read_task(&self.conn, id)
    }

    pub fn task_state(&self, id: TaskId) -> Result<Option<TaskState>, TaskCommitError> {
        let record = self
            .conn
            .query_row(
                &format!("{SELECT} WHERE task_id=?1"),
                [signed(id.0)?],
                decode,
            )
            .optional()?;
        Ok(record.map(|record| record.state))
    }
}

pub(in crate::storage) fn read_task(
    conn: &rusqlite::Connection,
    id: TaskId,
) -> Result<Option<TaskRecord>, TaskCommitError> {
    Ok(conn
        .query_row(
            &format!("{SELECT} WHERE task_id=?1"),
            [signed(id.0)?],
            decode,
        )
        .optional()?)
}

pub(in crate::storage) fn read_task_for_decision(
    conn: &rusqlite::Connection,
    decision: &str,
) -> Result<Option<TaskRecord>, TaskCommitError> {
    Ok(conn
        .query_row(&format!("{SELECT} WHERE decision=?1"), [decision], decode)
        .optional()?)
}

pub(in crate::storage) fn settle_engine_in_transaction(
    tx: &rusqlite::Connection,
    entity: &aelia_domain::EntityId,
    attempt: aelia_domain::AttemptRef,
    result: aelia_domain::AttemptResult,
    now: u64,
    total_tokens: Option<u64>,
) -> Result<Result<TaskOutcome, TransitionError>, TaskCommitError> {
    let outcome = task_in_transaction(
        tx,
        entity,
        TaskCommand::Complete {
            attempt,
            result,
            now,
        },
    )?;
    tx.execute(
        "INSERT INTO engine_attempt_usage VALUES (?1,?2,?3,?4,?5)",
        params![
            signed(attempt.task_id.0)?,
            signed(attempt.attempt_id)?,
            signed(attempt.fence)?,
            total_tokens.map(signed).transpose()?,
            signed(now)?
        ],
    )?;
    Ok(outcome)
}

pub(in crate::storage) fn task_in_transaction(
    tx: &rusqlite::Connection,
    entity: &aelia_domain::EntityId,
    command: TaskCommand,
) -> Result<Result<TaskOutcome, TransitionError>, TaskCommitError> {
    let (rows, counter, context) = transition_inputs(tx, &command)?;
    let mut executive = Executive::restore_with_counter(rows.iter().cloned(), counter)?;
    let outcome = executive.apply(command);
    // Deadline rejection may itself expire a current task; persist that transition.
    if let Err(error) = outcome.as_ref()
        && *error != TransitionError::DeadlineExpired
    {
        return Err((*error).into());
    }
    let previous: std::collections::HashMap<_, _> = rows.iter().map(|row| (row.id, row)).collect();
    let mut changes: Vec<_> = executive
        .records()
        .filter(|row| previous.get(&row.id) != Some(row))
        .collect();
    // Release any old foreground row before another row could claim it.
    changes.sort_by_key(|row| (row.state == TaskState::Running, row.id.0));
    for row in changes {
        let (state, delivery) = encode(row.state);
        let id = signed(row.id.0)?;
        let execution = row
            .context
            .as_ref()
            .or_else(|| context.as_ref().filter(|_| !previous.contains_key(&row.id)));
        let encoded = execution
            .map(serde_json::to_string)
            .transpose()
            .map_err(|_| CommitError::InvalidInput)
            .map_err(TaskCommitError::Store)?;
        tx.execute(
                "INSERT INTO tasks(task_id,decision,deadline,state,attempt,fence,waiting_delivery,acknowledged_delivery,execution_context) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9) ON CONFLICT(task_id) DO UPDATE SET state=excluded.state, attempt=excluded.attempt, fence=excluded.fence, waiting_delivery=excluded.waiting_delivery, acknowledged_delivery=excluded.acknowledged_delivery",
                params![id, row.decision, signed(row.deadline)?, state, signed(row.attempt)?, signed(row.fence)?, delivery.map(signed).transpose()?, row.acknowledged.map(|id| signed(id.0)).transpose()?, encoded],
            )?;
        let sequence: i64 = tx.query_row("UPDATE canonical_head SET sequence = sequence + 1 WHERE singleton=1 RETURNING sequence", [], |row| row.get(0))?;
        let event_id = format!("{}:{sequence}", entity.as_str());
        let attempt_ref = (row.attempt > 0).then(|| format!("{id}:{}:{}", row.attempt, row.fence));
        let message: Option<String> = tx
            .query_row(
                "SELECT message_json FROM participation WHERE decision_id=?1",
                [&row.decision],
                |row| row.get(0),
            )
            .optional()?
            .flatten();
        let message: Option<aelia_domain::MessageMetadata> = message
            .map(|value| serde_json::from_str(&value))
            .transpose()
            .map_err(|_| TaskCommitError::Store(CommitError::Unavailable))?;
        let local_scope =
            super::social::local_scope(tx, &row.decision).map_err(TaskCommitError::Store)?;
        let scope = message
            .as_ref()
            .map(|message| &message.scope)
            .or(local_scope.as_ref());
        tx.execute("INSERT INTO events(sequence,event_id,schema_version,kind,source,scope,state_revision,identity_revision,entity_id,task_ref,task_attempt_ref,
                causation_id,visibility,conversation_platform,conversation_account,conversation_kind,conversation_id,conversation_thread)
                SELECT ?1,?2,1,?3,'core','local',state_revision,identity_revision,entity_id,?4,?5,?6,?7,?8,?9,?10,?11,?12 FROM canonical_head WHERE singleton=1",
                params![sequence, event_id, format!("task.{state}"), format!("task:{id}"), attempt_ref, row.decision,
                    if scope.is_some() { "private" } else { "local" }, scope.map(|s| s.platform.as_str()), scope.map(|s| s.account.as_str()),
                    scope.map(|s| s.kind.as_str()), scope.map(|s| s.conversation.as_str()), scope.and_then(|s| s.thread.as_deref())])?;
    }
    Ok(outcome)
}

fn transition_inputs(
    tx: &rusqlite::Connection,
    command: &TaskCommand,
) -> Result<(Vec<TaskRecord>, u64, Option<TaskContext>), TaskCommitError> {
    let (task, select_running) = match command {
        TaskCommand::Admit { decision, .. } | TaskCommand::AdmitBounded { decision, .. } => {
            crate::storage::perception::ingress::ensure_unpaused(tx)
                .map_err(TaskCommitError::Store)?;
            let previous = read_task_for_decision(tx, decision)?;
            let budget = match command {
                TaskCommand::AdmitBounded { budget, .. } => Some(*budget),
                _ => None,
            };
            if let Some(record) = previous {
                if record.context.as_ref().map(|context| context.budget) != budget {
                    return Err(TransitionError::Conflict.into());
                }
                return Ok((vec![record], 0, None));
            }
            let usage = usage(tx, true).map_err(TaskCommitError::Store)?;
            let governor = aelia_core::resource_governor::ResourceGovernor::default();
            use aelia_core::resource_governor::{ResourceDecision, WorkClass};
            let class = WorkClass::Foreground(budget.unwrap_or(ExecutionBudget {
                max_output_tokens: 1,
                max_wall_ms: 1,
                requires_engine: false,
            }));
            match governor.decide(usage, class) {
                ResourceDecision::Admit => {}
                ResourceDecision::InvalidBudget => {
                    return Err(TransitionError::InvalidBudget.into());
                }
                _ => return Err(TransitionError::Capacity.into()),
            }
            let counter =
                tx.query_row("SELECT coalesce(max(task_id),0) FROM tasks", [], |row| {
                    number(row, 0)
                })?;
            let context = budget
                .map(|budget| task_context(tx, decision, budget))
                .transpose()?;
            return Ok((Vec::new(), counter, context));
        }
        TaskCommand::Expire { now } => {
            let rows = tx
                .prepare(&format!("{SELECT} WHERE {ACTIVE} AND deadline<=?1"))?
                .query_map([signed(*now)?], decode)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            return Ok((rows, 0, None));
        }
        TaskCommand::Recover { .. } => {
            let rows = tx
                .prepare(&format!("{SELECT} WHERE {ACTIVE}"))?
                .query_map([], decode)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            return Ok((rows, 0, None));
        }
        TaskCommand::Claim { task, .. } => {
            crate::storage::perception::ingress::ensure_unpaused(tx)
                .map_err(TaskCommitError::Store)?;
            if let Some(context) = read_task(tx, *task)?.and_then(|record| record.context) {
                let (state, identity): (i64, i64) = tx.query_row(
                    "SELECT state_revision,identity_revision FROM canonical_head WHERE singleton=1",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?;
                if state != signed(context.state_revision)?
                    || identity != signed(context.identity_revision)?
                {
                    return Err(TransitionError::StaleAttempt.into());
                }
            }
            (*task, true)
        }
        TaskCommand::Complete { attempt, .. } => (attempt.task_id, false),
        TaskCommand::Cancel { task }
        | TaskCommand::BeginCancel { task }
        | TaskCommand::FinishCancel { task }
        | TaskCommand::InterruptCancellation { task }
        | TaskCommand::Acknowledge { task, .. }
        | TaskCommand::FailDelivery { task, .. }
        | TaskCommand::InterruptDelivery { task, .. } => (*task, false),
    };
    let predicate = if select_running {
        "task_id=?1 OR state='running'"
    } else {
        "task_id=?1"
    };
    let rows = tx
        .prepare(&format!("{SELECT} WHERE {predicate}"))?
        .query_map([signed(task.0)?], decode)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok((rows, 0, None))
}

fn task_context(
    conn: &rusqlite::Connection,
    id: &str,
    budget: ExecutionBudget,
) -> Result<TaskContext, TaskCommitError> {
    let (decision, message): (String, Option<String>) = conn.query_row(
        "SELECT decision_json,message_json FROM participation WHERE decision_id=?1",
        [id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let decision: aelia_domain::ParticipationDecision = serde_json::from_str(&decision)
        .map_err(|_| TaskCommitError::Store(CommitError::Unavailable))?;
    let message: Option<aelia_domain::MessageMetadata> = message
        .map(|json| serde_json::from_str(&json))
        .transpose()
        .map_err(|_| TaskCommitError::Store(CommitError::Unavailable))?;
    let local_scope = super::social::local_scope(conn, id).map_err(TaskCommitError::Store)?;
    Ok(TaskContext {
        context_ref: decision.context_ref,
        state_revision: decision.state_revision,
        identity_revision: decision.identity_revision,
        grant_refs: decision.grant_refs,
        scope: message.map(|message| message.scope).or(local_scope),
        budget,
    })
}

fn usage(
    conn: &rusqlite::Connection,
    engine_ready: bool,
) -> Result<aelia_core::resource_governor::ResourceUsage, CommitError> {
    conn.query_row(
        "SELECT (SELECT count(*) FROM tasks WHERE state='queued'), (SELECT count(*) FROM tasks WHERE state='running'),
          (SELECT count(*) FROM tasks WHERE state='waiting_delivery'),
          (SELECT count(*) FROM outbox WHERE status IN ('pending','leased','retryable_failed','uncertain'))",
        [], |row| Ok(aelia_core::resource_governor::ResourceUsage {
            queued: number(row, 0)?, running: number(row, 1)?, waiting_delivery: number(row, 2)?, outstanding_jobs: number(row, 3)?,
            store_ready: true, engine_ready,
        }),
    ).map_err(crate::storage::perception::ingress::db_error)
}

fn signed(value: u64) -> Result<i64, TaskCommitError> {
    i64::try_from(value).map_err(|_| TaskCommitError::Store(CommitError::InvalidInput))
}

fn number(row: &Row<'_>, index: usize) -> rusqlite::Result<u64> {
    let number: i64 = row.get(index)?;
    u64::try_from(number).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(index, number))
}

fn delivery(row: &Row<'_>, index: usize) -> rusqlite::Result<Option<DeliveryId>> {
    row.get::<_, Option<i64>>(index)?
        .map(|number| {
            u64::try_from(number)
                .map(DeliveryId)
                .map_err(|_| rusqlite::Error::IntegralValueOutOfRange(index, number))
        })
        .transpose()
}

fn decode(row: &Row<'_>) -> rusqlite::Result<TaskRecord> {
    let value: String = row.get(3)?;
    let state = match value.as_str() {
        "queued" => TaskState::Queued,
        "running" => TaskState::Running,
        "waiting_delivery" => {
            TaskState::WaitingDelivery(delivery(row, 6)?.ok_or(rusqlite::Error::InvalidQuery)?)
        }
        "expired_delivery" => {
            TaskState::ExpiredDelivery(delivery(row, 6)?.ok_or(rusqlite::Error::InvalidQuery)?)
        }
        "succeeded" => TaskState::Succeeded,
        "failed" => TaskState::Failed,
        "interrupted" => TaskState::Interrupted,
        "cancelling" => TaskState::Cancelling,
        "cancelled" => TaskState::Cancelled,
        "expired" => TaskState::Expired,
        _ => return Err(rusqlite::Error::InvalidQuery),
    };
    Ok(TaskRecord {
        id: TaskId(number(row, 0)?),
        decision: row.get(1)?,
        deadline: number(row, 2)?,
        state,
        attempt: number(row, 4)?,
        fence: number(row, 5)?,
        acknowledged: delivery(row, 7)?,
        context: row
            .get::<_, Option<String>>(8)?
            .map(|json| serde_json::from_str(&json))
            .transpose()
            .map_err(|_| rusqlite::Error::InvalidQuery)?,
    })
}

fn encode(state: TaskState) -> (&'static str, Option<u64>) {
    match state {
        TaskState::Queued => ("queued", None),
        TaskState::Running => ("running", None),
        TaskState::WaitingDelivery(id) => ("waiting_delivery", Some(id.0)),
        TaskState::ExpiredDelivery(id) => ("expired_delivery", Some(id.0)),
        TaskState::Succeeded => ("succeeded", None),
        TaskState::Failed => ("failed", None),
        TaskState::Interrupted => ("interrupted", None),
        TaskState::Cancelling => ("cancelling", None),
        TaskState::Cancelled => ("cancelled", None),
        TaskState::Expired => ("expired", None),
    }
}
