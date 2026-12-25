use crate::{AttemptRef, EntityId};

pub const ENGINE_MEMORY_MAX_CALLS: usize = 4;
pub const ENGINE_MEMORY_MAX_QUERY_BYTES: usize = 2_048;
pub const ENGINE_MEMORY_MAX_RESULT_BYTES: usize = 24 * 1024;

#[derive(Clone, PartialEq, Eq)]
pub struct EngineRequest {
    pub attempt: AttemptRef,
    pub entity: EntityId,
    pub session_id: String,
    pub system_prompt: Option<String>,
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EngineFailure {
    Failed,
    Exhausted,
    Cancelled,
    TimedOut,
    InvalidOutput,
    MissingFinalResponse,
}

impl EngineFailure {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Failed => "terminal_failure",
            Self::Exhausted => "generation_exhausted",
            Self::Cancelled => "engine_cancelled",
            Self::TimedOut => "provider_timeout",
            Self::InvalidOutput => "invalid_structured_output",
            Self::MissingFinalResponse => "missing_final_response",
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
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
    TerminalFailure {
        attempt: AttemptRef,
        failure: EngineFailure,
        usage_tokens: Option<u64>,
    },
}

impl std::fmt::Debug for EngineResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Completed {
                attempt,
                text,
                usage_tokens,
                ..
            } => f
                .debug_struct("Completed")
                .field("attempt", attempt)
                .field("text_bytes", &text.len())
                .field("usage_tokens", usage_tokens)
                .finish(),
            Self::Uncertain { attempt, .. } => f
                .debug_struct("Uncertain")
                .field("attempt", attempt)
                .finish(),
            Self::Rejected { attempt, .. } => f
                .debug_struct("Rejected")
                .field("attempt", attempt)
                .finish(),
            Self::TerminalFailure {
                attempt,
                failure,
                usage_tokens,
            } => f
                .debug_struct("TerminalFailure")
                .field("attempt", attempt)
                .field("failure", failure)
                .field("usage_tokens", usage_tokens)
                .finish(),
        }
    }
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

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EngineCapabilities {
    pub profile_revision: Option<&'static str>,
    pub native_tools_mediated: bool,
    pub capture_off_verified: bool,
    pub session_retention_verified: bool,
    pub token_budget_verified: bool,
    pub streaming: bool,
    pub per_turn_cancel: bool,
}

impl EngineCapabilities {
    pub const fn allows_transient(self) -> bool {
        self.native_tools_mediated
            && self.capture_off_verified
            && self.session_retention_verified
            && self.token_budget_verified
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CapabilityKind {
    ToolPropose,
    OwnerQuestion,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EngineCapabilityRequest {
    pub attempt: AttemptRef,
    pub session_id: String,
    pub kind: CapabilityKind,
    pub name: Option<String>,
    pub call_id: Option<String>,
}

#[derive(Clone, PartialEq, Eq)]
pub struct EngineMemoryRequest {
    pub attempt: AttemptRef,
    pub session_id: String,
    pub call_id: String,
    pub query: String,
}

#[derive(Clone, PartialEq, Eq)]
pub struct EngineMemoryEvidence {
    pub text: String,
    pub provenance: crate::Provenance,
    pub time: crate::MemorySourceTime,
    pub reviews: Vec<crate::RecalledBeliefReview>,
}

impl EngineMemoryEvidence {
    pub fn render_metadata(&self) -> Option<String> {
        let mut text = self.time.render().unwrap_or_default();
        if !self.reviews.is_empty() {
            let reviews = serde_json::to_string(&self.reviews).ok()?;
            text.push_str("Canonical belief reviews (not verified facts; validity and review times are Unix ms UTC): ");
            text.push_str(&reviews);
            text.push('\n');
        }
        (!text.is_empty()).then_some(text)
    }

    pub fn evidence_bytes(&self) -> usize {
        self.text
            .len()
            .saturating_add(self.provenance.source_id.len())
            .saturating_add(self.render_metadata().map_or(0, |metadata| metadata.len()))
    }
}

#[derive(Clone, PartialEq, Eq)]
pub enum EngineMemoryOutcome {
    Evidence(Vec<EngineMemoryEvidence>),
    Empty,
    Denied,
    Unavailable,
    StaleAttempt,
    Deadline,
    BudgetExhausted,
}

pub trait CapabilitySink: Send {
    fn rejected(&mut self, request: EngineCapabilityRequest);

    fn investigate(
        &mut self,
        _request: EngineMemoryRequest,
        _remaining: std::time::Duration,
    ) -> EngineMemoryOutcome {
        EngineMemoryOutcome::Denied
    }
}

#[derive(Clone, PartialEq, Eq)]
pub enum EngineEvent {
    Chunk {
        attempt: AttemptRef,
        sequence: u64,
        text: String,
    },
    Usage {
        attempt: AttemptRef,
        total_tokens: u64,
    },
}

pub trait EngineEventSink {
    fn observe(&mut self, event: EngineEvent) -> Result<(), crate::ProviderError>;
}

pub trait EnginePort {
    fn capabilities(&self) -> EngineCapabilities {
        EngineCapabilities::default()
    }
    fn prepare_session(
        &mut self,
        _request: &EngineRequest,
    ) -> Result<Option<String>, crate::ProviderError> {
        Ok(None)
    }
    fn execute(&mut self, request: &EngineRequest) -> Result<EngineResult, crate::ProviderError>;
    fn execute_with_capabilities(
        &mut self,
        request: &EngineRequest,
        _sink: &mut dyn CapabilitySink,
    ) -> Result<EngineResult, crate::ProviderError> {
        self.execute(request)
    }
    fn execute_with_events(
        &mut self,
        request: &EngineRequest,
        sink: &mut dyn EngineEventSink,
    ) -> Result<EngineResult, crate::ProviderError> {
        let result = self.execute(request)?;
        if let EngineResult::Completed {
            attempt,
            text,
            usage_tokens,
            ..
        } = &result
        {
            if *attempt != request.attempt {
                return Err(crate::ProviderError::StaleAttempt);
            }
            if !text.is_empty() {
                sink.observe(EngineEvent::Chunk {
                    attempt: *attempt,
                    sequence: 0,
                    text: text.clone(),
                })?;
            }
            if let Some(total_tokens) = usage_tokens {
                sink.observe(EngineEvent::Usage {
                    attempt: *attempt,
                    total_tokens: *total_tokens,
                })?;
            }
        }
        Ok(result)
    }
    fn cancel(&mut self, attempt: AttemptRef) -> Result<EngineCancelStatus, crate::ProviderError>;
    fn health(&self) -> Result<EngineHealth, crate::ProviderError>;
}
