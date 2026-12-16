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
    Interrupted,
    Cancelling,
    Cancelled,
    Expired,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AttemptResult {
    LocalComplete,
    WaitingDelivery(DeliveryId),
    Failed,
    Uncertain,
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
    AdmitBounded {
        decision: String,
        deadline: u64,
        now: u64,
        budget: ExecutionBudget,
    },
    Cancel {
        task: TaskId,
    },
    BeginCancel {
        task: TaskId,
    },
    FinishCancel {
        task: TaskId,
    },
    InterruptCancellation {
        task: TaskId,
    },
    Expire {
        now: u64,
    },
    Acknowledge {
        task: TaskId,
        delivery: DeliveryId,
        now: u64,
    },
    FailDelivery {
        task: TaskId,
        delivery: DeliveryId,
    },
    InterruptDelivery {
        task: TaskId,
        delivery: DeliveryId,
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
    Expired,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct ExecutionBudget {
    pub max_output_tokens: u32,
    pub max_wall_ms: u64,
    pub requires_engine: bool,
}

impl ExecutionBudget {
    pub fn allows(self, remaining_ms: u64) -> bool {
        self.max_wall_ms > 0
            && remaining_ms > 0
            && remaining_ms <= self.max_wall_ms
            && (!self.requires_engine || self.max_output_tokens > 0)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub struct TaskContext {
    pub context_ref: Option<String>,
    pub state_revision: u64,
    pub identity_revision: u64,
    pub scope: Option<crate::ConversationScope>,
    pub grant_refs: Vec<String>,
    pub budget: ExecutionBudget,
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
    pub context: Option<TaskContext>,
}
