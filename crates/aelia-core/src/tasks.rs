use aelia_domain::{
    AttemptRef, AttemptResult, DeliveryId, TaskCommand, TaskId, TaskOutcome, TaskRecord, TaskState,
};
use std::collections::HashMap;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TransitionError {
    InvalidDecision,
    DeadlineExpired,
    Conflict,
    UnknownTask,
    NotQueued,
    ForegroundBusy,
    StaleAttempt,
    WrongDelivery,
    CounterExhausted,
    Capacity,
    InvalidBudget,
    InvalidTransition,
}

/// Pure state machine; caller owns persistence and may not dispatch a queued
/// attempt until the enclosing canonical mutation has committed.
#[derive(Default)]
pub struct Executive {
    records: HashMap<TaskId, TaskRecord>,
    decisions: HashMap<String, TaskId>,
    next_id: u64,
    foreground: Option<AttemptRef>,
}

impl Executive {
    pub fn restore(rows: impl IntoIterator<Item = TaskRecord>) -> Result<Self, TransitionError> {
        Self::restore_with_counter(rows, 0)
    }

    pub fn restore_with_counter(
        rows: impl IntoIterator<Item = TaskRecord>,
        next_id: u64,
    ) -> Result<Self, TransitionError> {
        let mut executive = Self {
            next_id,
            ..Self::default()
        };
        for row in rows {
            if row.id.0 == 0
                || executive.records.contains_key(&row.id)
                || executive.decisions.contains_key(&row.decision)
            {
                return Err(TransitionError::Conflict);
            }
            if row.state == TaskState::Running {
                let attempt = AttemptRef {
                    task_id: row.id,
                    attempt_id: row.attempt,
                    fence: row.fence,
                };
                if executive.foreground.replace(attempt).is_some() || row.attempt == 0 {
                    return Err(TransitionError::Conflict);
                }
            }
            executive.next_id = executive.next_id.max(row.id.0);
            executive.decisions.insert(row.decision.clone(), row.id);
            executive.records.insert(row.id, row);
        }
        Ok(executive)
    }

    pub fn records(&self) -> impl Iterator<Item = &TaskRecord> {
        self.records.values()
    }

    pub fn apply(&mut self, command: TaskCommand) -> Result<TaskOutcome, TransitionError> {
        match command {
            TaskCommand::Admit {
                decision,
                deadline,
                now,
            } => self
                .admit(&decision, deadline, now)
                .map(TaskOutcome::Admitted),
            TaskCommand::AdmitBounded {
                decision,
                deadline,
                now,
                budget,
            } => {
                if !budget.allows(deadline.saturating_sub(now)) {
                    return Err(TransitionError::InvalidBudget);
                }
                self.admit(&decision, deadline, now)
                    .map(TaskOutcome::Admitted)
            }
            TaskCommand::Claim { task, now } => self.claim(task, now).map(TaskOutcome::Claimed),
            TaskCommand::Complete {
                attempt,
                result,
                now,
            } => self
                .complete(attempt, result, now)
                .map(TaskOutcome::Transition),
            TaskCommand::Cancel { task } => self.cancel_task(task).map(TaskOutcome::Transition),
            TaskCommand::BeginCancel { task } => {
                self.begin_cancel(task).map(TaskOutcome::Transition)
            }
            TaskCommand::FinishCancel { task } => {
                self.finish_cancel(task).map(TaskOutcome::Transition)
            }
            TaskCommand::InterruptCancellation { task } => {
                let record = self
                    .records
                    .get_mut(&task)
                    .ok_or(TransitionError::UnknownTask)?;
                if record.state != TaskState::Cancelling {
                    return Err(TransitionError::InvalidTransition);
                }
                record.state = TaskState::Interrupted;
                Ok(TaskOutcome::Transition(TaskState::Interrupted))
            }
            TaskCommand::Expire { now } => {
                self.expire(now);
                Ok(TaskOutcome::Expired)
            }
            TaskCommand::Acknowledge {
                task,
                delivery,
                now,
            } => self
                .acknowledge_delivery_at(task, delivery, now)
                .map(TaskOutcome::Transition),
            TaskCommand::FailDelivery { task, delivery } => {
                let record = self
                    .records
                    .get_mut(&task)
                    .ok_or(TransitionError::UnknownTask)?;
                if record.state != TaskState::WaitingDelivery(delivery) {
                    return Err(TransitionError::WrongDelivery);
                }
                record.state = TaskState::Failed;
                Ok(TaskOutcome::Transition(record.state))
            }
            TaskCommand::InterruptDelivery { task, delivery } => {
                let record = self
                    .records
                    .get_mut(&task)
                    .ok_or(TransitionError::UnknownTask)?;
                if record.state != TaskState::WaitingDelivery(delivery) {
                    return Err(TransitionError::WrongDelivery);
                }
                record.state = TaskState::Interrupted;
                Ok(TaskOutcome::Transition(record.state))
            }
            TaskCommand::Recover { now } => {
                self.recover(now);
                Ok(TaskOutcome::Recovered)
            }
        }
    }

    pub fn admit(
        &mut self,
        decision: &str,
        deadline: u64,
        now: u64,
    ) -> Result<TaskId, TransitionError> {
        if decision.is_empty() || decision.len() > 128 {
            return Err(TransitionError::InvalidDecision);
        }
        if let Some(id) = self.decisions.get(decision) {
            return if self.records[id].deadline == deadline {
                Ok(*id)
            } else {
                Err(TransitionError::Conflict)
            };
        }
        if now >= deadline {
            return Err(TransitionError::DeadlineExpired);
        }
        self.next_id = self
            .next_id
            .checked_add(1)
            .ok_or(TransitionError::CounterExhausted)?;
        let id = TaskId(self.next_id);
        self.decisions.insert(decision.to_owned(), id);
        self.records.insert(
            id,
            TaskRecord {
                id,
                decision: decision.to_owned(),
                deadline,
                state: TaskState::Queued,
                attempt: 0,
                fence: 0,
                acknowledged: None,
                context: None,
            },
        );
        Ok(id)
    }

    pub fn claim(&mut self, task_id: TaskId, now: u64) -> Result<AttemptRef, TransitionError> {
        let record = self
            .records
            .get_mut(&task_id)
            .ok_or(TransitionError::UnknownTask)?;
        if record.state != TaskState::Queued {
            return Err(TransitionError::NotQueued);
        }
        if now >= record.deadline {
            record.state = TaskState::Expired;
            return Err(TransitionError::DeadlineExpired);
        }
        if self.foreground.is_some() {
            return Err(TransitionError::ForegroundBusy);
        }
        let attempt_id = record
            .attempt
            .checked_add(1)
            .ok_or(TransitionError::CounterExhausted)?;
        let fence = record
            .fence
            .checked_add(1)
            .ok_or(TransitionError::CounterExhausted)?;
        record.attempt = attempt_id;
        record.fence = fence;
        record.state = TaskState::Running;
        let attempt = AttemptRef {
            task_id,
            attempt_id,
            fence,
        };
        self.foreground = Some(attempt);
        Ok(attempt)
    }

    pub fn complete(
        &mut self,
        attempt: AttemptRef,
        result: AttemptResult,
        now: u64,
    ) -> Result<TaskState, TransitionError> {
        if self.foreground != Some(attempt) {
            return Err(TransitionError::StaleAttempt);
        }
        let record = self
            .records
            .get_mut(&attempt.task_id)
            .ok_or(TransitionError::UnknownTask)?;
        self.foreground = None;
        if now >= record.deadline {
            if result == AttemptResult::Uncertain {
                record.state = TaskState::Interrupted;
            } else {
                record.state = TaskState::Expired;
            }
            return Err(TransitionError::DeadlineExpired);
        }
        record.state = match result {
            AttemptResult::LocalComplete => TaskState::Succeeded,
            AttemptResult::WaitingDelivery(id) => TaskState::WaitingDelivery(id),
            AttemptResult::Failed => TaskState::Failed,
            AttemptResult::Uncertain => {
                record.fence = record
                    .fence
                    .checked_add(1)
                    .ok_or(TransitionError::CounterExhausted)?;
                TaskState::Interrupted
            }
        };
        Ok(record.state)
    }

    pub fn cancel_task(&mut self, task: TaskId) -> Result<TaskState, TransitionError> {
        let record = self
            .records
            .get_mut(&task)
            .ok_or(TransitionError::UnknownTask)?;
        if matches!(
            record.state,
            TaskState::Queued | TaskState::Running | TaskState::WaitingDelivery(_)
        ) {
            record.fence = record
                .fence
                .checked_add(1)
                .ok_or(TransitionError::CounterExhausted)?;
            record.state = TaskState::Cancelled;
            if self
                .foreground
                .is_some_and(|attempt| attempt.task_id == task)
            {
                self.foreground = None;
            }
        }
        Ok(record.state)
    }

    fn begin_cancel(&mut self, task: TaskId) -> Result<TaskState, TransitionError> {
        let state = self.state(task).ok_or(TransitionError::UnknownTask)?;
        if state != TaskState::Running {
            return self.cancel_task(task);
        }
        let record = self
            .records
            .get_mut(&task)
            .ok_or(TransitionError::UnknownTask)?;
        record.fence = record
            .fence
            .checked_add(1)
            .ok_or(TransitionError::CounterExhausted)?;
        record.state = TaskState::Cancelling;
        self.foreground = None;
        Ok(record.state)
    }

    fn finish_cancel(&mut self, task: TaskId) -> Result<TaskState, TransitionError> {
        let record = self
            .records
            .get_mut(&task)
            .ok_or(TransitionError::UnknownTask)?;
        if record.state == TaskState::Cancelling {
            record.state = TaskState::Cancelled;
        }
        if record.state != TaskState::Cancelled {
            return Err(TransitionError::InvalidTransition);
        }
        Ok(record.state)
    }

    fn expire(&mut self, now: u64) {
        for record in self
            .records
            .values_mut()
            .filter(|record| now >= record.deadline)
        {
            record.state = match record.state {
                TaskState::Queued => TaskState::Expired,
                TaskState::Running | TaskState::Cancelling => {
                    if self
                        .foreground
                        .is_some_and(|attempt| attempt.task_id == record.id)
                    {
                        self.foreground = None;
                    }
                    record.fence = record.fence.saturating_add(1);
                    TaskState::Expired
                }
                TaskState::WaitingDelivery(id) => TaskState::ExpiredDelivery(id),
                state => state,
            };
        }
    }

    pub fn acknowledge_delivery_at(
        &mut self,
        task: TaskId,
        delivery: DeliveryId,
        now: u64,
    ) -> Result<TaskState, TransitionError> {
        let record = self
            .records
            .get_mut(&task)
            .ok_or(TransitionError::UnknownTask)?;
        if record.acknowledged == Some(delivery) {
            return Ok(record.state);
        }
        record.state = match record.state {
            TaskState::WaitingDelivery(id) if id == delivery => {
                if now < record.deadline {
                    TaskState::Succeeded
                } else {
                    TaskState::ExpiredDelivery(id)
                }
            }
            TaskState::ExpiredDelivery(id) if id == delivery => TaskState::ExpiredDelivery(id),
            _ => return Err(TransitionError::WrongDelivery),
        };
        record.acknowledged = Some(delivery);
        Ok(record.state)
    }

    pub fn recover(&mut self, now: u64) {
        self.foreground = None;
        for record in self.records.values_mut() {
            match record.state {
                TaskState::Running | TaskState::Queued if now >= record.deadline => {
                    record.state = TaskState::Expired
                }
                TaskState::WaitingDelivery(id) if now >= record.deadline => {
                    record.state = TaskState::ExpiredDelivery(id)
                }
                TaskState::Running if record.context.is_none() => record.state = TaskState::Queued,
                TaskState::Running | TaskState::Cancelling => {
                    record.fence = record.fence.saturating_add(1);
                    record.state = TaskState::Interrupted;
                }
                _ => {}
            }
        }
    }

    pub fn state(&self, task: TaskId) -> Option<TaskState> {
        self.records.get(&task).map(|record| record.state)
    }
}
