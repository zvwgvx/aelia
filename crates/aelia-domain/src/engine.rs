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

/// Server→client mediation request observed while a turn runs (approval or
/// user-question). Carries no secret material; `call_id`/`request_id`
/// correlate the request back to its wire frame.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MediationRequest {
    pub kind: String,
    pub session_id: String,
    pub tool_name: Option<String>,
    pub call_id: Option<String>,
    pub request_id: Option<String>,
    pub reason: Option<String>,
}

/// Sink for server→client mediation requests. The production client fails
/// closed on any such request (see `ProviderError::UnmediatedRequest`);
/// a sink may observe/record requests but must never answer them with a
/// permissive default from transport code.
pub trait MediationSink {
    fn on_mediation_request(&mut self, request: &MediationRequest);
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
