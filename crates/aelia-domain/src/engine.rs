use crate::{AttemptRef, EntityId};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EngineRequest {
    pub attempt: AttemptRef,
    pub entity: EntityId,
    pub session_id: String,
    pub prompt: String,
    pub context_ref: String,
    pub identity_revision: u64,
    pub state_revision: u64,
    pub deadline_unix_ms: u64,
    pub max_output_tokens: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EngineResult {
    Completed {
        attempt: AttemptRef,
        text: String,
        finish_reason: Option<String>,
        usage_tokens: Option<u64>,
    },
    Uncertain {
        attempt: AttemptRef,
        reason: String,
    },
    Rejected {
        attempt: AttemptRef,
        reason: String,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EngineHealth {
    Ready,
    Degraded,
    Unavailable,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EngineCancelStatus {
    Cancelled,
    NoPerTurnCancel,
    Uncertain,
}

pub trait EnginePort {
    fn execute(&mut self, request: &EngineRequest) -> Result<EngineResult, crate::ProviderError>;
    fn cancel(&mut self, attempt: AttemptRef) -> Result<EngineCancelStatus, crate::ProviderError>;
    fn health(&self) -> Result<EngineHealth, crate::ProviderError>;
}
