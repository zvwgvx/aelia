use super::SqliteStore;
use aelia_core::tasks::{Executive, TransitionError};
use aelia_domain::{
    CommitError, DeliveryId, TaskCommand, TaskId, TaskOutcome, TaskRecord, TaskState,
};
use rusqlite::{OptionalExtension, Row, TransactionBehavior, params};

#[derive(Debug, Eq, PartialEq)]
pub enum TaskCommitError {
    Store(CommitError),
    Transition(TransitionError),
}

impl From<rusqlite::Error> for TaskCommitError {
    fn from(_: rusqlite::Error) -> Self {
        Self::Store(CommitError::Unavailable)
    }
}

impl From<TransitionError> for TaskCommitError {
    fn from(error: TransitionError) -> Self {
        Self::Transition(error)
    }
}

const SELECT: &str = "SELECT task_id, decision, deadline, state, attempt, fence, waiting_delivery, acknowledged_delivery FROM tasks";

impl SqliteStore {
    pub fn task_command(&mut self, command: TaskCommand) -> Result<TaskOutcome, TaskCommitError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let rows = tx
            .prepare(SELECT)?
            .query_map([], decode)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut executive = Executive::restore(rows.iter().cloned())?;
        let outcome = executive.apply(command);
        // Deadline rejection may itself expire a current task; persist that transition.
        if let Err(error) = outcome.as_ref()
            && *error != TransitionError::DeadlineExpired
        {
            return Err((*error).into());
        }
        let previous: std::collections::HashMap<_, _> =
            rows.iter().map(|row| (row.id, row)).collect();
        let mut changes: Vec<_> = executive
            .records()
            .filter(|row| previous.get(&row.id) != Some(row))
            .collect();
        // Release any old foreground row before another row could claim it.
        changes.sort_by_key(|row| (row.state == TaskState::Running, row.id.0));
        for row in changes {
            let (state, delivery) = encode(row.state);
            let id = signed(row.id.0)?;
            tx.execute(
                "INSERT INTO tasks VALUES (?1,?2,?3,?4,?5,?6,?7,?8) ON CONFLICT(task_id) DO UPDATE SET state=excluded.state, attempt=excluded.attempt, fence=excluded.fence, waiting_delivery=excluded.waiting_delivery, acknowledged_delivery=excluded.acknowledged_delivery",
                params![id, row.decision, signed(row.deadline)?, state, signed(row.attempt)?, signed(row.fence)?, delivery.map(signed).transpose()?, row.acknowledged.map(|id| signed(id.0)).transpose()?],
            )?;
            let sequence: i64 = tx.query_row("UPDATE canonical_head SET sequence = sequence + 1 WHERE singleton=1 RETURNING sequence", [], |row| row.get(0))?;
            let event_id = format!("{}:{sequence}", self.entity.as_str());
            tx.execute("INSERT INTO events(sequence,event_id,schema_version,kind,source,scope,state_revision,identity_revision) SELECT ?1,?2,1,?3,?4,'local',state_revision,identity_revision FROM canonical_head WHERE singleton=1", params![sequence, event_id, format!("task.{state}"), format!("task:{id}")])?;
        }
        tx.commit()?;
        outcome.map_err(Into::into)
    }

    pub fn task_for_decision(&self, decision: &str) -> Result<Option<TaskId>, TaskCommitError> {
        let record = self
            .conn
            .query_row(&format!("{SELECT} WHERE decision=?1"), [decision], decode)
            .optional()?;
        Ok(record.map(|record| record.id))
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
        TaskState::Cancelled => ("cancelled", None),
        TaskState::Expired => ("expired", None),
    }
}
