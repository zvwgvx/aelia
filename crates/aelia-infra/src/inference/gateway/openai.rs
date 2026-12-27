use super::endpoint::{Body, error_response, full, reply};
use super::*;
use aelia_domain::{
    InferenceChoice, InferenceMessage, InferenceOutput, InferencePort, InferenceRequest,
    InferenceResponse, InferenceRole, InferenceToolCall, InferenceToolChoice,
};
use http_body_util::{BodyExt, StreamBody};
use hyper::{Response, body::Frame, header::RETRY_AFTER};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio::sync::OwnedSemaphorePermit;

impl LlmGateway {
    pub(super) async fn dispatch(
        &self,
        caller: InferenceCaller,
        id: RouteId,
        payload: Bytes,
    ) -> Response<Body> {
        let Some(route) = self.routes.get(&id) else {
            return error_response(failure(Kind::UnconfiguredRoute, "route unavailable"), None);
        };
        let mut trace = Trace::new(caller, route, self.telemetry.clone());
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
            Ok(Exchange::Stream {
                response,
                permit,
                usage_requested,
            }) => {
                let stream = futures_util::stream::unfold(
                    Sse {
                        response,
                        trace,
                        _permit: permit,
                        progress: SseProgress::default(),
                        allow_framed_choice_end: route.allow_framed_choice_end,
                        usage_requested,
                    },
                    |mut state| async move {
                        if state.trace.finished {
                            return None;
                        }
                        match state.response.chunk().await {
                            Ok(Some(chunk)) => {
                                state.progress.observe(&chunk);
                                state.trace.usage = state.progress.usage;
                                Some((Ok(Frame::data(chunk)), state))
                            }
                            Ok(None) if state.progress.done => {
                                state.trace.end("ok");
                                None
                            }
                            Ok(None)
                                if state.allow_framed_choice_end
                                    && state.progress.framed_choice_end(state.usage_requested) =>
                            {
                                state.trace.end("ok_without_done");
                                Some((
                                    Ok(Frame::data(Bytes::from_static(b"data: [DONE]\n\n"))),
                                    state,
                                ))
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
        let result = self.transmit(route, payload, trace, permit, &request).await;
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
        request: &Envelope,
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
        if request.stream && mime == Some("text/event-stream") && status == StatusCode::OK {
            let usage_requested = request
                .extra
                .get("stream_options")
                .and_then(|options| options.get("include_usage"))
                .and_then(Value::as_bool)
                == Some(true);
            return Ok(Exchange::Stream {
                response,
                permit,
                usage_requested,
            });
        }
        if request.stream || mime != Some("application/json") {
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
        usage_requested: bool,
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

fn usage(body: &Value) -> Option<InferenceUsage> {
    let usage = body.get("usage")?.as_object()?;
    Some(InferenceUsage {
        input_tokens: usage.get("prompt_tokens").and_then(Value::as_u64),
        output_tokens: usage.get("completion_tokens").and_then(Value::as_u64),
        total_tokens: usage.get("total_tokens").and_then(Value::as_u64),
    })
}

struct Sse {
    response: reqwest::Response,
    trace: Trace,
    _permit: Arc<OwnedSemaphorePermit>,
    progress: SseProgress,
    allow_framed_choice_end: bool,
    usage_requested: bool,
}

#[derive(Default)]
struct SseProgress {
    pending: Vec<u8>,
    data: Vec<u8>,
    skipping_line: bool,
    invalid: bool,
    done: bool,
    finished_choice: bool,
    terminal_usage: bool,
    usage: Option<InferenceUsage>,
}

impl SseProgress {
    const MAX_EVENT_BYTES: usize = 256 * 1024;

    fn observe(&mut self, chunk: &[u8]) {
        for segment in chunk.split_inclusive(|b| *b == b'\n') {
            if self.pending.len() + segment.len() > Self::MAX_EVENT_BYTES {
                self.pending.clear();
                self.data.clear();
                self.skipping_line = true;
                self.invalid = true;
            }
            if !self.skipping_line {
                self.pending.extend_from_slice(segment);
            }
            if segment.ends_with(b"\n") && !std::mem::take(&mut self.skipping_line) {
                let mut line = std::mem::take(&mut self.pending);
                line.pop();
                self.line(line.strip_suffix(b"\r").unwrap_or(&line));
                line.clear();
                self.pending = line;
            }
        }
    }

    fn line(&mut self, line: &[u8]) {
        if !line.is_empty() {
            if let Some(data) = line.strip_prefix(b"data:") {
                if self.data.len() + data.len() + 1 > Self::MAX_EVENT_BYTES {
                    self.invalid = true;
                    self.data.clear();
                } else {
                    self.data
                        .extend_from_slice(data.strip_prefix(b" ").unwrap_or(data));
                    self.data.push(b'\n');
                }
            } else if !line.starts_with(b":") && line != b"event: message" {
                self.invalid = true;
            }
            return;
        }
        if self.data.is_empty() {
            return;
        }
        if self.data.trim_ascii() == b"[DONE]" {
            self.done = true;
            self.data.clear();
            return;
        }
        let body = serde_json::from_slice::<Value>(&self.data);
        self.data.clear();
        let Ok(body) = body else {
            self.invalid = true;
            return;
        };
        if body.get("error").is_some_and(|error| !error.is_null()) {
            self.invalid = true;
        }
        match body
            .get("choices")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
        {
            Some([]) => (),
            Some([choice]) if !self.finished_choice && choice["index"].as_u64() == Some(0) => {
                match &choice["finish_reason"] {
                    Value::Null => (),
                    reason
                        if matches!(
                            reason.as_str(),
                            Some(
                                "stop"
                                    | "length"
                                    | "tool_calls"
                                    | "function_call"
                                    | "content_filter"
                            )
                        ) =>
                    {
                        self.finished_choice = true;
                    }
                    _ => self.invalid = true,
                }
            }
            _ => self.invalid = true,
        }
        if let Some(usage) = usage(&body) {
            self.usage = Some(usage);
            self.terminal_usage = self.finished_choice
                && usage.input_tokens.is_some()
                && usage.output_tokens.is_some()
                && usage.total_tokens.is_some();
        }
    }

    fn framed_choice_end(&self, usage_requested: bool) -> bool {
        self.finished_choice
            && !self.invalid
            && !self.skipping_line
            && self.pending.is_empty()
            && self.data.is_empty()
            && (!usage_requested || self.terminal_usage)
    }
}

#[cfg(test)]
#[test]
fn framed_sse_completion_survives_arbitrary_network_chunk_boundaries() {
    let wire = b"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Cedar\"}}]}\r\n\r\ndata: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\r\n\r\ndata: {\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":2,\"total_tokens\":7}}\r\n\r\n";
    let mut progress = SseProgress::default();
    for byte in &wire[..wire.len() - 1] {
        progress.observe(std::slice::from_ref(byte));
        assert!(!progress.framed_choice_end(true));
    }
    progress.observe(&wire[wire.len() - 1..]);
    assert!(progress.framed_choice_end(true));
    assert!(!progress.done);
    assert_eq!(progress.usage.unwrap().total_tokens, Some(7));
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
        let mut trace = Trace::new(InferenceCaller::Cognition, route, self.telemetry.clone());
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
