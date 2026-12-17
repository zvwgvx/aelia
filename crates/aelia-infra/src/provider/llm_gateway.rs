use aelia_domain::{
    InferenceCaller, InferenceChoice, InferenceFailure, InferenceFailureKind as Kind,
    InferenceMessage, InferenceOutput, InferencePort, InferenceRequest, InferenceResponse,
    InferenceRole, InferenceToolCall, InferenceToolChoice, InferenceUsage, Locality, Modality,
    ReasoningEffort, RouteConfig, RouteId,
};
use http_body_util::{BodyExt, Full, Limited, StreamBody, combinators::UnsyncBoxBody};
use hyper::{
    Request, Response, StatusCode,
    body::{Bytes, Frame, Incoming},
    header::{AUTHORIZATION, CONTENT_TYPE, RETRY_AFTER},
};
use hyper_util::rt::{TokioIo, TokioTimer};
use reqwest::Url;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, VecDeque},
    net::{Ipv4Addr, SocketAddrV4, TcpListener},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use subtle::ConstantTimeEq;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};

const MAX_BODY: usize = 16 * 1024 * 1024;
const MAX_CONNECTIONS: usize = 32;

#[path = "decision_tokenizer.rs"]
mod decision_tokenizer;
#[path = "system_one.rs"]
mod system_one;
pub use decision_tokenizer::{
    DECISION_MODEL_CEILING, DecisionTokenizer, EXTENDED_DECISION_TOKENS, INITIAL_DECISION_TOKENS,
};
pub use system_one::DecisionContextBudget;

#[cfg(test)]
#[path = "llm_gateway_test.rs"]
mod tests;
static NEXT_REQUEST: AtomicU64 = AtomicU64::new(1);
type Body = UnsyncBoxBody<Bytes, std::io::Error>;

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
            if super::transport::resolve_secret(&config.secret_ref).is_none() {
                return Err(invalid("provider credential cannot be resolved"));
            }
            let model = config
                .model
                .clone()
                .filter(|m| {
                    !m.is_empty() && m.len() <= 200 && m.bytes().all(|c| c.is_ascii_graphic())
                })
                .ok_or_else(|| invalid("invalid model"))?;
            let route = Route {
                id,
                endpoint,
                model,
                config: config.clone(),
                reasoning,
                developer_role,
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
        })
    }

    async fn send(
        &self,
        route: &Route,
        payload: Bytes,
        trace: &mut Trace,
    ) -> Result<reqwest::Response, InferenceFailure> {
        let key = super::transport::resolve_secret(&route.config.secret_ref)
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
        trace.dispatched = true;
        trace.sent = trace.requested;
        let response = self
            .client
            .execute(request)
            .await
            .map_err(transport_failure)?;
        trace.status = Some(response.status().as_u16());
        Ok(response)
    }

    async fn dispatch(
        &self,
        caller: InferenceCaller,
        id: RouteId,
        payload: Bytes,
    ) -> Response<Body> {
        let Some(route) = self.routes.get(&id) else {
            return error_response(failure(Kind::UnconfiguredRoute, "route unavailable"), None);
        };
        let mut trace = Trace::new(caller, route);
        let result = self.exchange(route, payload, &mut trace).await;
        match result {
            Ok(Exchange::Complete {
                bytes,
                status,
                content_type,
            }) => {
                trace.end("ok");
                reply(status, content_type, full(bytes))
            }
            Ok(Exchange::Stream { response, permit }) => {
                let stream = futures_util::stream::unfold(
                    Sse {
                        response,
                        trace,
                        _permit: permit,
                        pending: Vec::new(),
                        done: false,
                    },
                    |mut state| async move {
                        if state.trace.finished {
                            return None;
                        }
                        match state.response.chunk().await {
                            Ok(Some(chunk)) => {
                                state.observe(&chunk);
                                Some((Ok(Frame::data(chunk)), state))
                            }
                            Ok(None) if state.done => {
                                state.trace.end("ok");
                                None
                            }
                            Ok(None) => {
                                state.trace.end("incomplete_stream_may_have_executed");
                                Some((
                                    Err(std::io::Error::other(
                                        "completion stream ended without terminal event",
                                    )),
                                    state,
                                ))
                            }
                            Err(error) => {
                                state.trace.end(label(transport_failure(error).kind));
                                Some((
                                    Err(std::io::Error::other(
                                        "upstream completion stream interrupted",
                                    )),
                                    state,
                                ))
                            }
                        }
                    },
                );
                reply(
                    StatusCode::OK,
                    "text/event-stream",
                    StreamBody::new(stream).boxed_unsync(),
                )
            }
            Err((error, retry_after)) => {
                trace.end(label(error.kind));
                error_response(error, retry_after)
            }
        }
    }

    async fn exchange(
        &self,
        route: &Arc<Route>,
        payload: Bytes,
        trace: &mut Trace,
    ) -> Result<Exchange, (InferenceFailure, Option<u64>)> {
        let to_wire = |err| (err, None);
        if payload.len() > MAX_BODY {
            return Err(to_wire(failure(
                Kind::InvalidRequest,
                "completion body exceeds byte limit",
            )));
        }
        let (request, requested) = inspect(&payload).map_err(to_wire)?;
        trace.requested = requested;
        trace.output_budget = request.output_limit();
        validate(route, &request, requested).map_err(to_wire)?;
        let permit = route
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| to_wire(failure(Kind::Busy, "route concurrency exhausted")))?;
        let digest = Sha256::digest(&payload).into();
        if let Some(error) = route.recent_rejection(trace.caller, digest) {
            trace.repeated = true;
            return Err(to_wire(error));
        }
        let permit = Arc::new(permit);
        let result = self
            .transmit(route, payload, trace, permit.clone(), request.stream)
            .await;
        if let Err((error, _)) = &result {
            route.remember_rejection(trace.caller, digest, *error);
        }
        result
    }

    async fn transmit(
        &self,
        route: &Route,
        payload: Bytes,
        trace: &mut Trace,
        permit: Arc<OwnedSemaphorePermit>,
        streaming: bool,
    ) -> Result<Exchange, (InferenceFailure, Option<u64>)> {
        let to_wire = |err| (err, None);
        let response = self.send(route, payload, trace).await.map_err(to_wire)?;
        let status = response.status();
        if !status.is_success() {
            let retry_after = response
                .headers()
                .get(RETRY_AFTER)
                .and_then(|h| h.to_str().ok())
                .and_then(|h| h.parse().ok());
            let error_body = collect(response, 64 * 1024).await.unwrap_or_default();
            return Err((classify_status(status, &error_body), retry_after));
        }
        let mime = response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|t| t.to_str().ok())
            .and_then(|t| t.split(';').next());
        if streaming && mime == Some("text/event-stream") && status == StatusCode::OK {
            return Ok(Exchange::Stream { response, permit });
        }
        if streaming || mime != Some("application/json") {
            return Err(to_wire(after_dispatch(
                Kind::InvalidResponse,
                "unexpected provider content type",
            )));
        }
        let bytes = collect(response, MAX_BODY).await.map_err(to_wire)?;
        let body: Value = serde_json::from_slice(&bytes).map_err(|_| {
            to_wire(after_dispatch(
                Kind::InvalidResponse,
                "invalid provider JSON response",
            ))
        })?;
        if !body.get("choices").is_some_and(Value::is_array) {
            return Err(to_wire(after_dispatch(
                Kind::InvalidResponse,
                "provider response missing choices",
            )));
        }
        trace.usage = usage(&body);
        Ok(Exchange::Complete {
            bytes,
            status,
            content_type: "application/json",
        })
    }
}

enum Exchange {
    Complete {
        bytes: Bytes,
        status: StatusCode,
        content_type: &'static str,
    },
    Stream {
        response: reqwest::Response,
        permit: Arc<OwnedSemaphorePermit>,
    },
}

#[derive(Deserialize)]
struct Envelope {
    model: String,
    messages: Vec<MessageShape>,
    max_tokens: Option<u64>,
    max_completion_tokens: Option<u64>,
    reasoning_effort: Option<String>,
    #[serde(default)]
    stream: bool,
    response_format: Option<Value>,
    tools: Option<Vec<Value>>,
    tool_choice: Option<Value>,
    #[serde(flatten)]
    extra: BTreeMap<String, Value>,
}

impl Envelope {
    fn output_limit(&self) -> Option<u64> {
        self.max_tokens.or(self.max_completion_tokens)
    }
}

#[derive(Deserialize)]
struct MessageShape {
    role: String,
    content: Option<Value>,
}

fn inspect(bytes: &[u8]) -> Result<(Envelope, Option<ReasoningEffort>), InferenceFailure> {
    let request: Envelope = serde_json::from_slice(bytes)
        .map_err(|_| failure(Kind::InvalidRequest, "invalid completion envelope"))?;
    let effort = request
        .reasoning_effort
        .as_deref()
        .map(|effort| match effort {
            "none" => Ok(ReasoningEffort::None),
            "minimal" => Ok(ReasoningEffort::Minimal),
            "low" => Ok(ReasoningEffort::Low),
            "medium" => Ok(ReasoningEffort::Medium),
            "high" => Ok(ReasoningEffort::High),
            "xhigh" => Ok(ReasoningEffort::Xhigh),
            _ => Err(failure(
                Kind::UnsupportedCapability,
                "unknown reasoning effort",
            )),
        })
        .transpose()?;
    Ok((request, effort))
}

fn validate(
    route: &Route,
    request: &Envelope,
    effort: Option<ReasoningEffort>,
) -> Result<(), InferenceFailure> {
    let invalid = |detail| failure(Kind::InvalidRequest, detail);
    let unsupported = |detail| failure(Kind::UnsupportedCapability, detail);
    if request.model != route.model {
        return Err(invalid("model not authorized on this route"));
    }
    if effort != Some(route.reasoning) {
        return Err(unsupported(
            "route requires explicit configured reasoning effort",
        ));
    }
    if request.max_tokens.is_some() && request.max_completion_tokens.is_some()
        || !matches!(request.output_limit(), Some(n) if n > 0 && Some(n) <= route.config.max_output_tokens)
    {
        return Err(invalid(
            "supply exactly one output budget within route limit",
        ));
    }
    if request.stream && !route.config.streaming {
        return Err(unsupported("streaming not enabled on route"));
    }
    if let Some(format) = &request.response_format {
        match format.get("type").and_then(Value::as_str) {
            Some("text") => (),
            Some("json_object" | "json_schema") if route.config.structured_output => (),
            _ => return Err(unsupported("structured output format not enabled on route")),
        }
    }
    if request.messages.is_empty() {
        return Err(invalid("messages must not be empty"));
    }
    for message in &request.messages {
        match message.role.as_str() {
            "system" | "user" | "assistant" | "tool" => (),
            "developer" if route.developer_role => (),
            _ => return Err(unsupported("message role not enabled on route")),
        }
        if !match &message.content {
            None | Some(Value::String(_)) => true,
            Some(Value::Array(parts)) => parts.iter().all(|part| {
                part.get("type").and_then(Value::as_str) == Some("text")
                    && part.get("text").is_some_and(Value::is_string)
            }),
            _ => false,
        } {
            return Err(unsupported("non-text message content not enabled on route"));
        }
    }
    if request
        .tools
        .iter()
        .flatten()
        .any(|tool| tool.get("type").and_then(Value::as_str) != Some("function"))
        || request.tool_choice.as_ref().is_some_and(|choice| {
            !matches!(choice.as_str(), Some("none" | "auto" | "required"))
                && choice.get("type").and_then(Value::as_str) != Some("function")
        })
    {
        return Err(unsupported(
            "only caller-executed function tools are enabled",
        ));
    }
    if request.extra.keys().any(|key| {
        !matches!(
            key.as_str(),
            "temperature"
                | "top_p"
                | "stop"
                | "seed"
                | "n"
                | "presence_penalty"
                | "frequency_penalty"
                | "logit_bias"
                | "logprobs"
                | "top_logprobs"
                | "parallel_tool_calls"
                | "stream_options"
        )
    }) {
        return Err(unsupported(
            "request contains a parameter outside the route capability profile",
        ));
    }
    if request
        .extra
        .get("n")
        .is_some_and(|n| n.as_u64() != Some(1))
    {
        return Err(unsupported("multiple samples are not enabled on route"));
    }
    Ok(())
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

fn usage(body: &Value) -> Option<InferenceUsage> {
    let usage = body.get("usage")?.as_object()?;
    Some(InferenceUsage {
        input_tokens: usage.get("prompt_tokens").and_then(Value::as_u64),
        output_tokens: usage.get("completion_tokens").and_then(Value::as_u64),
        total_tokens: usage.get("total_tokens").and_then(Value::as_u64),
    })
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
    start: Instant,
    number: u64,
    caller: InferenceCaller,
    route: RouteId,
    model: String,
    dispatched: bool,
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
    fn new(caller: InferenceCaller, route: &Route) -> Self {
        Self {
            start: Instant::now(),
            number: NEXT_REQUEST.fetch_add(1, Ordering::Relaxed),
            caller,
            route: route.id,
            model: route.model.clone(),
            dispatched: false,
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
        let effort = |value: Option<ReasoningEffort>| value.map(ReasoningEffort::as_str);
        eprintln!(
            "llm_gateway {}",
            json!({"request":self.number, "caller":self.caller.as_str(), "route":self.route.as_str(),
            "model":self.model, "latency_ms":self.start.elapsed().as_millis(), "outcome":outcome, "upstream_status":self.status,
            "duplicate_rejected":self.repeated,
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
            let label = if self.dispatched {
                "client_cancelled_may_have_executed"
            } else {
                "cancelled_before_dispatch"
            };
            self.end(label);
        }
    }
}

struct Sse {
    response: reqwest::Response,
    trace: Trace,
    _permit: Arc<OwnedSemaphorePermit>,
    pending: Vec<u8>,
    done: bool,
}

impl Sse {
    fn observe(&mut self, chunk: &[u8]) {
        for line in chunk.split_inclusive(|b| *b == b'\n') {
            if self.pending.len() + line.len() > 256 * 1024 {
                self.pending.clear();
            } else {
                self.pending.extend_from_slice(line);
            }
            if !line.ends_with(b"\n") {
                continue;
            }
            if let Some(data) = self.pending.strip_prefix(b"data:").map(<[u8]>::trim_ascii) {
                if data == b"[DONE]" {
                    self.done = true;
                } else if let Ok(body) = serde_json::from_slice::<Value>(data) {
                    self.trace.usage = usage(&body).or(self.trace.usage);
                }
            }
            self.pending.clear();
        }
    }
}

fn full(bytes: Bytes) -> Body {
    Full::new(bytes)
        .map_err(|never| match never {})
        .boxed_unsync()
}

fn reply(status: StatusCode, content_type: &'static str, body: Body) -> Response<Body> {
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, content_type)
        .header("cache-control", "no-store")
        .body(body)
        .expect("fixed response headers")
}

fn error_response(error: InferenceFailure, retry_after: Option<u64>) -> Response<Body> {
    let status = error
        .upstream_status
        .and_then(|code| StatusCode::from_u16(code).ok())
        .filter(|s| s.is_client_error() || s.is_server_error())
        .unwrap_or(match error.kind {
            Kind::Authentication => StatusCode::UNAUTHORIZED,
            Kind::UnconfiguredRoute => StatusCode::NOT_FOUND,
            Kind::InvalidRequest => StatusCode::BAD_REQUEST,
            Kind::UnsupportedCapability => StatusCode::UNPROCESSABLE_ENTITY,
            Kind::DisclosureNotAllowed => StatusCode::FORBIDDEN,
            Kind::Busy => StatusCode::SERVICE_UNAVAILABLE,
            Kind::Timeout => StatusCode::GATEWAY_TIMEOUT,
            _ => StatusCode::BAD_GATEWAY,
        });
    let body = json!({"error":{"message":error.detail, "type":label(error.kind), "code":label(error.kind),
        "upstream_status":error.upstream_status, "may_have_executed":error.may_have_executed}});
    let mut response = reply(status, "application/json", full(body.to_string().into()));
    if let Some(seconds) = retry_after {
        response.headers_mut().insert(RETRY_AFTER, seconds.into());
    }
    response
}

pub fn ephemeral_caller_key() -> Result<String, getrandom::Error> {
    let mut random = [0u8; 32];
    getrandom::fill(&mut random)?;
    Ok(random.iter().map(|byte| format!("{byte:02x}")).collect())
}

pub struct GatewayIngress {
    caller: InferenceCaller,
    route: RouteId,
    key: String,
}

impl GatewayIngress {
    pub fn new(caller: InferenceCaller, route: RouteId, key: String) -> Result<Self, &'static str> {
        if key.len() < 32 || key.len() > 256 || !key.bytes().all(|b| b.is_ascii_graphic()) {
            return Err("gateway caller key must be 32–256 printable ASCII bytes without spaces");
        }
        Ok(Self { caller, route, key })
    }
}

pub struct GatewayEndpoint {
    library: Arc<LlmGateway>,
    address: SocketAddrV4,
    stop: Option<oneshot::Sender<()>>,
    thread: Option<thread::JoinHandle<()>>,
}

impl GatewayEndpoint {
    pub fn start(
        gateway: LlmGateway,
        port: u16,
        ingress: Vec<GatewayIngress>,
    ) -> std::io::Result<Self> {
        let mut routes = BTreeMap::new();
        for entry in ingress {
            if entry.route == RouteId::CognitiveDecision
                || !gateway.routes.contains_key(&entry.route)
                || routes
                    .values()
                    .any(|other: &GatewayIngress| other.key == entry.key)
                || routes.insert(entry.caller.as_str(), entry).is_some()
            {
                return Err(std::io::Error::other(
                    "invalid or duplicate gateway caller binding",
                ));
            }
        }
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port))?;
        listener.set_nonblocking(true)?;
        let std::net::SocketAddr::V4(address) = listener.local_addr()? else {
            unreachable!()
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let (stop, mut stopped) = oneshot::channel();
        let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
        let routes = Arc::new(routes);
        let library = Arc::new(gateway);
        let gateway = library.clone();
        let thread = thread::Builder::new().name("aelia-llm-gateway".into()).spawn(move || {
            runtime.block_on(async move {
                let Ok(listener) = tokio::net::TcpListener::from_std(listener) else { return; };
                loop {
                    let accepted = tokio::select! { _ = &mut stopped => break, accepted = listener.accept() => accepted };
                    let Ok((stream, _)) = accepted else { break; };
                    let Ok(permit) = slots.clone().try_acquire_owned() else { continue; };
                    let routes = routes.clone();
                    let gateway = gateway.clone();
                    tokio::spawn(async move {
                        let _permit = permit;
                        let service = hyper::service::service_fn(move |request| serve_request(request, gateway.clone(), routes.clone()));
                        let _ = hyper::server::conn::http1::Builder::new()
                            .keep_alive(false).timer(TokioTimer::new())
                            .header_read_timeout(Duration::from_secs(5))
                            .serve_connection(TokioIo::new(stream), service).await;
                    });
                }
            });
        })?;
        Ok(Self {
            library,
            address,
            stop: Some(stop),
            thread: Some(thread),
        })
    }

    pub fn library(&self) -> Arc<LlmGateway> {
        self.library.clone()
    }

    pub fn base_url(&self, caller: InferenceCaller) -> String {
        format!("http://{}/{}/v1", self.address, caller.as_str())
    }
}

impl Drop for GatewayEndpoint {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

async fn serve_request(
    request: Request<Incoming>,
    gateway: Arc<LlmGateway>,
    routes: Arc<BTreeMap<&'static str, GatewayIngress>>,
) -> Result<Response<Body>, std::convert::Infallible> {
    let uri = request.uri();
    let entry = uri
        .path()
        .strip_prefix('/')
        .and_then(|p| p.strip_suffix("/v1/chat/completions"))
        .and_then(|p| routes.get(p));
    let Some(entry) = entry.filter(|_| {
        request.method() == hyper::Method::POST
            && uri.query().is_none()
            && uri.authority().is_none()
    }) else {
        return Ok(error_response(
            failure(Kind::UnconfiguredRoute, "completion endpoint not found"),
            None,
        ));
    };
    let authorized = request
        .headers()
        .get(AUTHORIZATION)
        .and_then(|h| h.as_bytes().strip_prefix(b"Bearer "))
        .is_some_and(|token| bool::from(token.ct_eq(entry.key.as_bytes())));
    if !authorized || request.headers().get_all(AUTHORIZATION).iter().count() != 1 {
        return Ok(error_response(
            failure(Kind::Authentication, "gateway caller authentication failed"),
            None,
        ));
    }
    if request
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|h| h.to_str().ok())
        .is_none_or(|t| t.split(';').next() != Some("application/json"))
    {
        return Ok(error_response(
            failure(Kind::InvalidRequest, "expected a JSON completion request"),
            None,
        ));
    }
    let body = tokio::time::timeout(
        Duration::from_secs(10),
        Limited::new(request.into_body(), MAX_BODY).collect(),
    )
    .await;
    Ok(match body {
        Ok(Ok(bytes)) => {
            gateway
                .dispatch(entry.caller, entry.route, bytes.to_bytes())
                .await
        }
        _ => error_response(
            failure(
                Kind::InvalidRequest,
                "incomplete or oversized completion request",
            ),
            None,
        ),
    })
}

impl InferencePort for LlmGateway {
    async fn complete(
        &self,
        request: InferenceRequest,
    ) -> Result<InferenceResponse, InferenceFailure> {
        if request.route != RouteId::AffectEvaluate {
            return Err(failure(
                Kind::UnconfiguredRoute,
                "direct cognition route not available",
            ));
        }
        let route = self.routes.get(&request.route).ok_or_else(|| {
            failure(
                Kind::UnconfiguredRoute,
                "direct cognition route not configured",
            )
        })?;
        let mut trace = Trace::new(InferenceCaller::Cognition, route);
        let result = async {
            let effort = request.reasoning_effort;
            let payload = encode_request(request);
            let result = self
                .exchange(route, payload, &mut trace)
                .await
                .map_err(|(error, _)| error)?;
            let Exchange::Complete { bytes, .. } = result else {
                return Err(after_dispatch(
                    Kind::InvalidResponse,
                    "unexpected stream for direct completion",
                ));
            };
            decode_response(&bytes, effort)
        }
        .await;
        trace.end(
            result
                .as_ref()
                .err()
                .map_or("ok", |error| label(error.kind)),
        );
        result
    }
}

fn encode_request(request: InferenceRequest) -> Bytes {
    let role = |role| match role {
        InferenceRole::System => "system",
        InferenceRole::Developer => "developer",
        InferenceRole::User => "user",
        InferenceRole::Assistant => "assistant",
        InferenceRole::Tool => "tool",
    };
    let mut messages = Vec::new();
    for message in request.messages {
        let mut msg = json!({"role":role(message.role), "content":message.text});
        if !message.tool_calls.is_empty() {
            msg["tool_calls"] = Value::Array(message.tool_calls.into_iter().map(|call| {
                json!({"id":call.id, "type":"function", "function":{"name":call.name,"arguments":call.arguments}})
            }).collect());
        }
        if let Some(id) = message.tool_result_for {
            msg["tool_call_id"] = json!(id);
        }
        messages.push(msg);
    }
    let mut payload =
        json!({"model":request.model,"messages":messages,"max_tokens":request.max_output_tokens});
    if !request.tools.is_empty() {
        payload["tools"] = Value::Array(
            request
                .tools
                .into_iter()
                .map(|tool| {
                    let mut function = json!({"name":tool.name,"parameters":tool.input_schema});
                    if let Some(description) = tool.description {
                        function["description"] = json!(description);
                    }
                    if let Some(strict) = tool.strict {
                        function["strict"] = json!(strict);
                    }
                    json!({"type":"function","function":function})
                })
                .collect(),
        );
    }
    if let Some(choice) = request.tool_choice {
        payload["tool_choice"] = match choice {
            InferenceToolChoice::None => json!("none"),
            InferenceToolChoice::Auto => json!("auto"),
            InferenceToolChoice::Required => json!("required"),
            InferenceToolChoice::Function(name) => {
                json!({"type":"function","function":{"name":name}})
            }
        };
    }
    if let Some(parallel) = request.parallel_tool_calls {
        payload["parallel_tool_calls"] = json!(parallel);
    }
    match request.output {
        InferenceOutput::Text => (),
        InferenceOutput::JsonObject => payload["response_format"] = json!({"type":"json_object"}),
        InferenceOutput::JsonSchema {
            name,
            description,
            schema,
            strict,
        } => {
            let mut body = json!({"name":name,"schema":schema});
            if let Some(description) = description {
                body["description"] = json!(description);
            }
            if let Some(strict) = strict {
                body["strict"] = json!(strict);
            }
            payload["response_format"] = json!({"type":"json_schema","json_schema":body});
        }
    }
    if let Some(effort) = request.reasoning_effort {
        payload["reasoning_effort"] = json!(effort);
    }
    if let Some(temperature) = request.temperature {
        payload["temperature"] = json!(temperature);
    }
    if let Some(top_p) = request.top_p {
        payload["top_p"] = json!(top_p);
    }
    if !request.stop.is_empty() {
        payload["stop"] = json!(request.stop);
    }
    payload.to_string().into()
}

fn decode_response(
    bytes: &[u8],
    effort: Option<ReasoningEffort>,
) -> Result<InferenceResponse, InferenceFailure> {
    let invalid = || after_dispatch(Kind::InvalidResponse, "invalid direct completion response");
    let result: Value = serde_json::from_slice(bytes).map_err(|_| invalid())?;
    let text = |value: &Value| value.as_str().map(str::to_owned);
    let mut choices = Vec::new();
    for choice in result["choices"].as_array().ok_or_else(invalid)? {
        let msg = &choice["message"];
        if msg["role"].as_str() != Some("assistant")
            || !(msg["content"].is_null() || msg["content"].is_string())
        {
            return Err(invalid());
        }
        let mut calls = Vec::new();
        if !msg["tool_calls"].is_null() {
            for call in msg["tool_calls"].as_array().ok_or_else(invalid)? {
                if call["type"].as_str() != Some("function") {
                    return Err(invalid());
                }
                calls.push(InferenceToolCall {
                    id: text(&call["id"]).ok_or_else(invalid)?,
                    name: text(&call["function"]["name"]).ok_or_else(invalid)?,
                    arguments: text(&call["function"]["arguments"]).ok_or_else(invalid)?,
                });
            }
        }
        choices.push(InferenceChoice {
            index: choice["index"]
                .as_u64()
                .and_then(|n| u32::try_from(n).ok())
                .ok_or_else(invalid)?,
            message: InferenceMessage {
                role: InferenceRole::Assistant,
                text: text(&msg["content"]),
                tool_calls: calls,
                tool_result_for: None,
            },
            refusal: text(&msg["refusal"]),
            reasoning_text: text(&msg["reasoning_content"]).or_else(|| text(&msg["reasoning"])),
            finish_reason: text(&choice["finish_reason"]),
        });
    }
    if choices.is_empty() {
        return Err(invalid());
    }
    Ok(InferenceResponse {
        id: text(&result["id"]),
        model: text(&result["model"]).ok_or_else(invalid)?,
        choices,
        usage: usage(&result),
        requested_effort: effort,
        sent_effort: effort,
        effective_effort: None,
    })
}
