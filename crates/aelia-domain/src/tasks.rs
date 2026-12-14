use crate::TaskId;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DeliveryId(pub u64);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AttemptRef {
    pub task_id: TaskId,
    pub attempt_id: u64,
    pub fence: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TaskState {
    Queued,
    Running,
    WaitingDelivery(DeliveryId),
    ExpiredDelivery(DeliveryId),
    Succeeded,
    Failed,
    Cancelled,
    Expired,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AttemptResult {
    LocalComplete,
    WaitingDelivery(DeliveryId),
    Failed,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TaskCommand {
    Admit {
        decision: String,
        deadline: u64,
        now: u64,
    },
    Claim {
        task: TaskId,
        now: u64,
    },
    Complete {
        attempt: AttemptRef,
        result: AttemptResult,
        now: u64,
    },
    Cancel {
        task: TaskId,
    },
    Acknowledge {
        task: TaskId,
        delivery: DeliveryId,
        now: u64,
    },
    Recover {
        now: u64,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TaskOutcome {
    Admitted(TaskId),
    Claimed(AttemptRef),
    Transition(TaskState),
    Recovered,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskRecord {
    pub id: TaskId,
    pub decision: String,
    pub deadline: u64,
    pub state: TaskState,
    pub attempt: u64,
    pub fence: u64,
    pub acknowledged: Option<DeliveryId>,
}
