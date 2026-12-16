use aelia_domain::{
    EngineCancelStatus, EngineCapabilities, EngineHealth, EnginePort, EngineRequest, EngineResult,
    ProviderError,
};

pub fn contract_capabilities() -> EngineCapabilities {
    EngineCapabilities {
        native_tools_mediated: true,
        capture_off_verified: true,
        session_retention_verified: true,
        token_budget_verified: true,
        ..EngineCapabilities::default()
    }
}

#[allow(dead_code)]
pub struct Fixture<F>(pub F);

impl<F: FnMut(&EngineRequest) -> Result<EngineResult, ProviderError>> EnginePort for Fixture<F> {
    fn capabilities(&self) -> EngineCapabilities {
        contract_capabilities()
    }

    fn execute(&mut self, request: &EngineRequest) -> Result<EngineResult, ProviderError> {
        self.0(request)
    }
    fn cancel(&mut self, _: aelia_domain::AttemptRef) -> Result<EngineCancelStatus, ProviderError> {
        Ok(EngineCancelStatus::NoPerTurnCancel)
    }
    fn health(&self) -> Result<EngineHealth, ProviderError> {
        Ok(EngineHealth::Ready)
    }
}

pub fn complete(request: &EngineRequest, text: &str) -> EngineResult {
    EngineResult::Completed {
        attempt: request.attempt,
        text: text.into(),
        finish_reason: Some("stop".into()),
        usage_tokens: None,
    }
}
