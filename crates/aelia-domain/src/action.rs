use crate::{ActorId, AttemptRef, Audience, ConversationScope, DeliveryId, TaskId};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResponseId(pub u64);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplyTarget {
    pub scope: ConversationScope,
    pub recipient: ActorId,
    pub audience: Audience,
    pub reply_to_message: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeliveryIntent {
    pub response_id: ResponseId,
    pub delivery_id: DeliveryId,
    pub decision_id: String,
    pub attempt: AttemptRef,
    pub target: ReplyTarget,
    pub policy_revision: u64,
    pub grant_revision: Option<u64>,
    pub deadline: u64,
}

impl DeliveryIntent {
    pub fn idempotency_key(&self) -> String {
        format!(
            "response:{}:delivery:{}",
            self.response_id.0, self.delivery_id.0
        )
    }
    pub const fn task(&self) -> TaskId {
        self.attempt.task_id
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LocalTerminal(pub u64);

pub const LOCAL_STDOUT_GRANT_REVISION: u64 = 1;

impl LocalTerminal {
    pub fn grant_ref(self) -> String {
        format!("local-stdout:{}:{}", LOCAL_STDOUT_GRANT_REVISION, self.0)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalReplyTarget {
    pub terminal: LocalTerminal,
    pub recipient: ActorId,
    pub audience: Audience,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalPresentationIntent {
    pub response_id: ResponseId,
    pub delivery_id: DeliveryId,
    pub decision_id: String,
    pub decision_sequence: u64,
    pub attempt: AttemptRef,
    pub target: LocalReplyTarget,
    pub deadline: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub struct LocalPresentationReceipt {
    pub response_id: u64,
    pub delivery_id: u64,
    pub sequence: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PlatformDeliveryState {
    Pending,
    Dispatched,
    Acknowledged,
    Failed,
    Cancelled,
    Uncertain,
}

impl PlatformDeliveryState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Dispatched => "dispatched",
            Self::Acknowledged => "acknowledged",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::Uncertain => "uncertain",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PlatformReceipt {
    Acknowledged { external_id: String },
    DefinitiveFailure,
    Uncertain,
}
