use super::super::decision::{
    DECISION_MODEL_CEILING, INITIAL_DECISION_TOKENS,
    system_one::{
        MAX_DECISION_BYTES, PROVIDER_FRAMING_RESERVE, decode, encode, invalid_request,
        invalid_response,
    },
};
use super::*;
use aelia_domain::{DecisionPort, DecisionRequest, DecisionResponse, SYSTEM_ONE_MODEL};

pub(super) fn route(
    config: &RouteConfig,
    tokenizer: DecisionTokenizer,
    allow_remote: bool,
) -> Result<Route, String> {
    let invalid = || "cognitive.decision requires the bounded System One model route".to_owned();
    let base = config.base_url.as_deref().ok_or_else(invalid)?;
    let mut endpoint = Url::parse(base).map_err(|_| invalid())?;
    let loopback = endpoint.host_str().is_some_and(|host| {
        host.trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
    });
    if !config.is_enabled()
        || config.model.as_deref() != Some(SYSTEM_ONE_MODEL)
        || config.streaming
        || config.max_output_tokens.is_some()
        || config.fallback_route.is_some()
        || config.context_tokens.is_some_and(|limit| {
            !(INITIAL_DECISION_TOKENS as u64..=DECISION_MODEL_CEILING as u64).contains(&limit)
        })
        || config.deadline_ms == 0
        || !(1..=MAX_CONNECTIONS as u64).contains(&config.concurrency)
        || config.modalities.iter().any(|mode| *mode != Modality::Text)
        || endpoint.host().is_none()
        || !matches!(endpoint.scheme(), "http" | "https")
        || endpoint.password().is_some()
        || !endpoint.username().is_empty()
        || endpoint.query().is_some()
        || endpoint.fragment().is_some()
        || endpoint.path().trim_end_matches('/') != "/v1"
        || (!loopback && (config.locality != Locality::Remote || !allow_remote))
        || crate::transport::resolve_secret(&config.secret_ref).is_none()
    {
        return Err(invalid());
    }
    endpoint.set_path("/v1/systemone");
    Ok(Route {
        id: RouteId::CognitiveDecision,
        endpoint,
        model: SYSTEM_ONE_MODEL.into(),
        config: config.clone(),
        reasoning: ReasoningEffort::None,
        developer_role: false,
        allow_framed_choice_end: false,
        decision_budget: Some(DecisionContextBudget::new(
            tokenizer,
            config
                .context_tokens
                .map_or(DECISION_MODEL_CEILING, |limit| limit as usize),
        )),
        slots: Arc::new(Semaphore::new(config.concurrency as usize)),
        rejected: Default::default(),
    })
}

impl DecisionPort for LlmGateway {
    async fn decide(
        &self,
        request: DecisionRequest,
        deadline: Instant,
        cancelled: impl std::future::Future<Output = ()> + Send,
    ) -> Result<DecisionResponse, InferenceFailure> {
        let route = self
            .routes
            .get(&request.route)
            .filter(|route| route.id == RouteId::CognitiveDecision)
            .ok_or_else(|| failure(Kind::UnconfiguredRoute, "decision route unavailable"))?;
        let mut trace = Trace::new(InferenceCaller::Cognition, route, self.telemetry.clone());
        let timeout = deadline
            .saturating_duration_since(Instant::now())
            .min(Duration::from_millis(route.config.deadline_ms));
        let mut result = if timeout.is_zero() {
            Err(failure(Kind::Timeout, "decision deadline expired"))
        } else {
            tokio::select! {
                biased;
                () = cancelled => Err(failure(Kind::Cancelled, "decision cancelled")),
                response = tokio::time::timeout(timeout, exchange(self, route, &request, &mut trace)) => {
                    response.unwrap_or_else(|_| Err(failure(Kind::Timeout, "decision deadline expired")))
                }
            }
        };
        if let Err(error) = &mut result {
            error.may_have_executed |= trace.dispatch_elapsed_ms.is_some()
                && matches!(error.kind, Kind::Timeout | Kind::Cancelled);
        }
        if let Ok(response) = &result {
            trace.usage = response.usage;
            trace.reported_cost = response.reported_cost;
        }
        trace.end(
            result
                .as_ref()
                .err()
                .map_or("ok", |error| label(error.kind)),
        );
        result
    }
}

async fn exchange(
    gateway: &LlmGateway,
    route: &Route,
    request: &DecisionRequest,
    trace: &mut Trace,
) -> Result<DecisionResponse, InferenceFailure> {
    let budget = route.decision_budget.as_ref().ok_or_else(invalid_request)?;
    let payload = encode(request)?;
    let tokens = budget.wire_tokens(&payload)?;
    trace.decision_wire_tokens = Some(tokens - PROVIDER_FRAMING_RESERVE);
    if tokens > budget.limit {
        return Err(failure(
            Kind::InvalidRequest,
            "decision request exceeds model token ceiling",
        ));
    }
    let _permit = route
        .slots
        .try_acquire()
        .map_err(|_| failure(Kind::Busy, "decision route busy"))?;
    let response = gateway.send(route, payload, trace).await?;
    let status = response.status();
    if !status.is_success() {
        return Err(classify_status(
            status,
            &collect(response, 16 * 1024).await.unwrap_or_default(),
        ));
    }
    if response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_none_or(|v| v.split(';').next() != Some("application/json"))
    {
        return Err(invalid_response());
    }
    decode(request, &collect(response, MAX_DECISION_BYTES).await?)
}

impl LlmGateway {
    pub fn decision_context_budget(&self) -> Option<DecisionContextBudget> {
        self.routes
            .get(&RouteId::CognitiveDecision)?
            .decision_budget
            .clone()
    }
}
