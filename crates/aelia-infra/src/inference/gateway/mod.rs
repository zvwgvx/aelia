use super::decision::{DecisionContextBudget, DecisionTokenizer};
use aelia_domain::{
    InferenceCaller, InferenceFailure, InferenceFailureKind as Kind, InferenceUsage, Locality,
    Modality, ReasoningEffort, RouteConfig, RouteId,
};
use hyper::{
    StatusCode,
    body::Bytes,
    header::{AUTHORIZATION, CONTENT_TYPE},
};
use reqwest::Url;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::Semaphore;

mod endpoint;
mod openai;
mod system_one;

pub use endpoint::{GatewayEndpoint, GatewayIngress, ephemeral_caller_key};

const MAX_BODY: usize = 16 * 1024 * 1024;
const MAX_CONNECTIONS: usize = 32;

static NEXT_REQUEST: AtomicU64 = AtomicU64::new(1);

fn failure(kind: Kind, detail: &'static str) -> InferenceFailure {
    InferenceFailure {
        kind,
        detail,
        upstream_status: None,
        may_have_executed: false,
    }
}

#[derive(Clone)]
pub struct LlmGateway {
    telemetry: Option<crate::runtime_telemetry::RuntimeTelemetry>,
    client: reqwest::Client,
    routes: BTreeMap<RouteId, Arc<Route>>,
}

struct Route {
    id: RouteId,
    endpoint: Url,
    model: String,
    config: RouteConfig,
    reasoning: ReasoningEffort,
    developer_role: bool,
    allow_framed_choice_end: bool,
    decision_budget: Option<DecisionContextBudget>,
    slots: Arc<Semaphore>,
    rejected: std::sync::Mutex<VecDeque<RecentRejection>>,
}

struct RecentRejection {
    caller: InferenceCaller,
    digest: [u8; 32],
    at: Instant,
    error: InferenceFailure,
}

impl Route {
    fn recent_rejection(
        &self,
        caller: InferenceCaller,
        digest: [u8; 32],
    ) -> Option<InferenceFailure> {
        let mut entries = self.rejected.lock().unwrap_or_else(|e| e.into_inner());
        while entries
            .front()
            .is_some_and(|entry| entry.at.elapsed() >= Duration::from_secs(30))
        {
            entries.pop_front();
        }
        entries
            .iter()
            .find(|entry| entry.caller == caller && entry.digest == digest)
            .map(|entry| entry.error)
    }

    fn remember_rejection(
        &self,
        caller: InferenceCaller,
        digest: [u8; 32],
        error: InferenceFailure,
    ) {
        if error.kind != Kind::ProviderRefusal && !error.may_have_executed {
            return;
        }
        let mut entries = self.rejected.lock().unwrap_or_else(|e| e.into_inner());
        if entries.len() == 32 {
            entries.pop_front();
        }
        entries.push_back(RecentRejection {
            caller,
            digest,
            at: Instant::now(),
            error,
        });
    }
}

pub struct OpenAiRoute<'a> {
    pub id: RouteId,
    pub config: &'a RouteConfig,
    pub reasoning: ReasoningEffort,
    pub developer_role: bool,
}

impl LlmGateway {
    pub fn with_runtime_telemetry(
        mut self,
        telemetry: Option<crate::runtime_telemetry::RuntimeTelemetry>,
    ) -> Self {
        self.telemetry = telemetry;
        self
    }

    pub fn new<'a>(
        routes: impl IntoIterator<Item = OpenAiRoute<'a>>,
        allow_remote: bool,
    ) -> Result<Self, String> {
        Self::with_decision(routes, None, allow_remote)
    }

    pub fn with_decision<'a>(
        routes: impl IntoIterator<Item = OpenAiRoute<'a>>,
        decision: Option<(&'a RouteConfig, DecisionTokenizer)>,
        allow_remote: bool,
    ) -> Result<Self, String> {
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .connect_timeout(Duration::from_secs(10))
            .build()
            .map_err(|_| "could not construct gateway HTTP transport")?;
        let mut configured = BTreeMap::new();
        if let Some((config, tokenizer)) = decision {
            configured.insert(
                RouteId::CognitiveDecision,
                Arc::new(system_one::route(config, tokenizer, allow_remote)?),
            );
        }
        for profile in routes {
            let OpenAiRoute {
                id,
                config,
                reasoning,
                developer_role,
            } = profile;
            if id == RouteId::CognitiveDecision {
                return Err("cognitive.decision cannot use Chat Completions".into());
            }
            let invalid = |detail: &str| format!("LLM gateway {}: {detail}", id.as_str());
            let mut endpoint = Url::parse(config.base_url.as_deref().unwrap_or_default())
                .map_err(|_| invalid("invalid provider base URL"))?;
            if !matches!(endpoint.scheme(), "http" | "https")
                || !endpoint.username().is_empty()
                || endpoint.password().is_some()
                || endpoint.query().is_some()
                || endpoint.fragment().is_some()
                || endpoint.host().is_none()
            {
                return Err(invalid(
                    "provider URL must have no credentials, query or fragment",
                ));
            }
            let loopback = endpoint.host_str().is_some_and(|host| {
                host.trim_matches(['[', ']'])
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback())
            });
            if !loopback && (config.locality != Locality::Remote || !allow_remote) {
                return Err(invalid(
                    "non-loopback provider requires explicit remote egress",
                ));
            }
            let path = format!("{}/chat/completions", endpoint.path().trim_end_matches('/'));
            endpoint.set_path(&path);
            if !config.is_enabled()
                || config.fallback_route.is_some()
                || config.deadline_ms == 0
                || config.concurrency == 0
                || config.concurrency > MAX_CONNECTIONS as u64
                || config
                    .modalities
                    .iter()
                    .any(|modality| *modality != Modality::Text)
                || !matches!((config.context_tokens, config.max_output_tokens), (Some(c), Some(o)) if o > 0 && c >= o)
            {
                return Err(invalid(
                    "requires an enabled bounded text route without fallback",
                ));
            }
            if crate::transport::resolve_secret(&config.secret_ref).is_none() {
                return Err(invalid("provider credential cannot be resolved"));
            }
            let model = config
                .model
                .clone()
                .filter(|m| {
                    !m.is_empty() && m.len() <= 200 && m.bytes().all(|c| c.is_ascii_graphic())
                })
                .ok_or_else(|| invalid("invalid model"))?;
            let allow_framed_choice_end = id == RouteId::AgentPrimary
                && model == crate::engine::dsharness::session::LIVE_MODEL
                && config.base_url.as_deref()
                    == Some(crate::engine::dsharness::session::LIVE_GATEWAY);
            let route = Route {
                id,
                endpoint,
                model,
                config: config.clone(),
                reasoning,
                developer_role,
                allow_framed_choice_end,
                decision_budget: None,
                slots: Arc::new(Semaphore::new(config.concurrency as usize)),
                rejected: Default::default(),
            };
            if configured.insert(id, Arc::new(route)).is_some() {
                return Err(invalid("configured more than once"));
            }
        }
        Ok(Self {
            client,
            routes: configured,
            telemetry: None,
        })
    }

    async fn send(
        &self,
        route: &Route,
        payload: Bytes,
        trace: &mut Trace,
    ) -> Result<reqwest::Response, InferenceFailure> {
        let key = crate::transport::resolve_secret(&route.config.secret_ref)
            .ok_or_else(|| failure(Kind::Unavailable, "provider credential unavailable"))?;
        let mut auth = hyper::header::HeaderValue::from_str(&format!("Bearer {key}"))
            .map_err(|_| failure(Kind::Authentication, "invalid provider credential"))?;
        auth.set_sensitive(true);
        let request = self
            .client
            .post(route.endpoint.clone())
            .header(AUTHORIZATION, auth)
            .header(CONTENT_TYPE, "application/json")
            .timeout(Duration::from_millis(route.config.deadline_ms))
            .body(payload);
        let request = if route.id == RouteId::CognitiveDecision && route.endpoint.scheme() == "http"
        {
            request.header(hyper::header::CONNECTION, "close")
        } else {
            request
        };
        let request = request
            .build()
            .map_err(|_| failure(Kind::InvalidRequest, "could not encode provider request"))?;
        trace.dispatch_elapsed_ms = Some(trace.start.elapsed().as_millis());
        trace.sent = trace.requested;
        let response = self
            .client
            .execute(request)
            .await
            .map_err(transport_failure)?;
        trace.status = Some(response.status().as_u16());
        trace.headers_elapsed_ms = Some(trace.start.elapsed().as_millis());
        Ok(response)
    }
}

fn transport_failure(error: reqwest::Error) -> InferenceFailure {
    if error.is_connect() {
        failure(Kind::Unavailable, "could not connect to provider")
    } else if error.is_timeout() {
        after_dispatch(
            Kind::Timeout,
            "provider deadline exceeded; outcome uncertain",
        )
    } else {
        after_dispatch(
            Kind::Uncertain,
            "provider transport interrupted; outcome uncertain",
        )
    }
}

fn after_dispatch(kind: Kind, detail: &'static str) -> InferenceFailure {
    InferenceFailure {
        may_have_executed: true,
        ..failure(kind, detail)
    }
}

fn classify_status(status: StatusCode, bytes: &[u8]) -> InferenceFailure {
    let safety = serde_json::from_slice::<Value>(bytes)
        .ok()
        .is_some_and(|v| {
            let error = v.get("error").unwrap_or(&v);
            error.get("code").and_then(Value::as_str) == Some("content_filter")
                || error
                    .get("message")
                    .and_then(Value::as_str)
                    .is_some_and(|message| {
                        message
                            .to_ascii_lowercase()
                            .contains("input rejected by content safety screening")
                    })
        });
    let mut error = match status.as_u16() {
        401 | 403 => failure(Kind::Authentication, "provider authorization rejected"),
        429 => failure(Kind::RateLimited, "provider rate limit"),
        400 | 422 if safety => failure(
            Kind::ProviderRefusal,
            "input rejected by content safety screening",
        ),
        408 | 504 => after_dispatch(
            Kind::Timeout,
            "provider deadline exceeded; outcome uncertain",
        ),
        500..=599 => after_dispatch(Kind::Uncertain, "provider server error; outcome uncertain"),
        _ => failure(
            Kind::ProviderRejected,
            "provider rejected completion request",
        ),
    };
    error.upstream_status = Some(status.as_u16());
    error
}

async fn collect(mut response: reqwest::Response, limit: usize) -> Result<Bytes, InferenceFailure> {
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(transport_failure)? {
        if chunk.len() > limit - bytes.len() {
            return Err(after_dispatch(
                Kind::InvalidResponse,
                "provider response exceeds byte limit",
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes.into())
}

fn label(kind: Kind) -> &'static str {
    match kind {
        Kind::InvalidRequest => "invalid_request",
        Kind::UnsupportedCapability => "unsupported_capability",
        Kind::DisclosureNotAllowed => "disclosure_not_allowed",
        Kind::UnconfiguredRoute => "unconfigured_route",
        Kind::Authentication => "authentication",
        Kind::Busy => "busy",
        Kind::RateLimited => "rate_limited",
        Kind::ProviderRefusal => "provider_refusal",
        Kind::ProviderRejected => "provider_rejected",
        Kind::Timeout => "timeout",
        Kind::Unavailable => "unavailable",
        Kind::Uncertain => "uncertain",
        Kind::InvalidResponse => "invalid_response",
        Kind::Cancelled => "cancelled",
    }
}

struct Trace {
    telemetry: Option<crate::runtime_telemetry::RuntimeTelemetry>,
    start: Instant,
    number: u64,
    caller: InferenceCaller,
    route: RouteId,
    model: String,
    dispatch_elapsed_ms: Option<u128>,
    headers_elapsed_ms: Option<u128>,
    repeated: bool,
    requested: Option<ReasoningEffort>,
    sent: Option<ReasoningEffort>,
    output_budget: Option<u64>,
    decision_wire_tokens: Option<usize>,
    usage: Option<InferenceUsage>,
    reported_cost: Option<f64>,
    status: Option<u16>,
    finished: bool,
}

impl Trace {
    fn new(
        caller: InferenceCaller,
        route: &Route,
        telemetry: Option<crate::runtime_telemetry::RuntimeTelemetry>,
    ) -> Self {
        Self {
            telemetry,
            start: Instant::now(),
            number: NEXT_REQUEST.fetch_add(1, Ordering::Relaxed),
            caller,
            route: route.id,
            model: route.model.clone(),
            dispatch_elapsed_ms: None,
            headers_elapsed_ms: None,
            repeated: false,
            requested: None,
            sent: None,
            output_budget: None,
            decision_wire_tokens: None,
            usage: None,
            reported_cost: None,
            status: None,
            finished: false,
        }
    }
    fn end(&mut self, outcome: &'static str) {
        self.finished = true;
        let elapsed = self.start.elapsed();
        if let Some(telemetry) = &self.telemetry {
            telemetry.observed_gateway(
                self.number,
                self.dispatch_elapsed_ms,
                self.headers_elapsed_ms,
                elapsed,
                outcome,
            );
        }
        let effort = |value: Option<ReasoningEffort>| value.map(ReasoningEffort::as_str);
        eprintln!(
            "llm_gateway {}",
            json!({"request":self.number, "caller":self.caller.as_str(), "route":self.route.as_str(),
            "model":self.model, "latency_ms":elapsed.as_millis(), "outcome":outcome, "upstream_status":self.status,
            "duplicate_rejected":self.repeated,
            "dispatch_elapsed_ms":self.dispatch_elapsed_ms, "headers_elapsed_ms":self.headers_elapsed_ms,
            "requested_effort":effort(self.requested), "sent_effort":effort(self.sent), "effective_effort":"unknown",
            "max_output_tokens":self.output_budget, "decision_wire_tokens":self.decision_wire_tokens,
            "input_tokens":self.usage.and_then(|u|u.input_tokens),
            "output_tokens":self.usage.and_then(|u|u.output_tokens), "total_tokens":self.usage.and_then(|u|u.total_tokens),
            "reported_cost":self.reported_cost})
        );
    }
}

impl Drop for Trace {
    fn drop(&mut self) {
        if !self.finished {
            let label = if self.dispatch_elapsed_ms.is_some() {
                "client_cancelled_may_have_executed"
            } else {
                "cancelled_before_dispatch"
            };
            self.end(label);
        }
    }
}
