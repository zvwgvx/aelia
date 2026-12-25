use super::*;
use aelia_domain::{
    InferenceMessage, InferenceOutput, InferencePort, InferenceRequest, InferenceRole,
};
use std::sync::Mutex;

const MODEL: &str = "test-model";
const AGENT_KEY: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const MEMORY_KEY: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const FINISHED_CHOICE: &[u8] =
    b"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n";
const USAGE_EVENT: &[u8] = b"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":2,\"total_tokens\":7}}\n\n";

struct Fixture {
    upstream: GatewayEndpoint,
    got: Arc<Mutex<Vec<(Bytes, String)>>>,
    peer_closed: oneshot::Receiver<()>,
}

impl Fixture {
    fn start() -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        listener.set_nonblocking(true).unwrap();
        let std::net::SocketAddr::V4(address) = listener.local_addr().unwrap() else {
            panic!()
        };
        let (stop, mut stopped) = oneshot::channel();
        let (peer, peer_closed) = oneshot::channel();
        let peer = Arc::new(Mutex::new(Some(peer)));
        let got = Arc::new(Mutex::new(Vec::new()));
        let thread = thread::spawn({
            let got = got.clone();
            let peer = peer.clone();
            move || {
                tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async move {
                    let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                    loop {
                        let accept = tokio::select! { result = listener.accept() => result, _ = &mut stopped => break };
                        let (socket, _) = accept.unwrap();
                        let (got, peer) = (got.clone(), peer.clone());
                        tokio::spawn(async move {
                            let closed = Arc::new(std::sync::atomic::AtomicBool::new(false));
                            let seen = closed.clone();
                            let service = hyper::service::service_fn(move |r: Request<Incoming>| {
                                let (got, seen) = (got.clone(), seen.clone());
                                async move {
                                    let system_one = r.uri().path() == "/v1/systemone";
                                    assert!(system_one || r.uri().path() == "/v1/chat/completions");
                                    let (parts, body) = r.into_parts();
                                    let bytes = body.collect().await.unwrap().to_bytes();
                                    let request: Value = serde_json::from_slice(&bytes).unwrap();
                                    got.lock().unwrap().push((bytes, parts.headers[AUTHORIZATION].to_str().unwrap().into()));
                                    let prompt = if system_one { &request["state"]["observation"] } else { &request["messages"][0]["content"] };
                                    let result = match prompt.as_str() {
                                        Some("timeout") => {
                                            seen.store(true, Ordering::Relaxed);
                                            std::future::pending::<()>().await;
                                            unreachable!();
                                        }
                                        Some("stalled stream") => {
                                            use futures_util::StreamExt;
                                            let frames = futures_util::stream::once(async {
                                                Ok(hyper::body::Frame::data(Bytes::from_static(b": ready\n\n")))
                                            }).chain(futures_util::stream::pending());
                                            reply(StatusCode::OK, "text/event-stream", http_body_util::StreamBody::new(frames).boxed_unsync())
                                        }
                                        Some("framed end") => reply(StatusCode::OK, "text/event-stream", full([FINISHED_CHOICE, USAGE_EVENT].concat().into())),
                                        Some("missing usage") => reply(StatusCode::OK, "text/event-stream", full(Bytes::from_static(FINISHED_CHOICE))),
                                        Some("missing finish") => reply(StatusCode::OK, "text/event-stream", full(Bytes::from_static(USAGE_EVENT))),
                                        Some("partial usage") => reply(StatusCode::OK, "text/event-stream", full([FINISHED_CHOICE, &USAGE_EVENT[..USAGE_EVENT.len()-1]].concat().into())),
                                        Some("error after finish") => reply(StatusCode::OK, "text/event-stream", full([FINISHED_CHOICE, USAGE_EVENT, b"data: {\"error\":{\"message\":\"fixture error\"}}\n\n"].concat().into())),
                                        Some("refusal") => reply(StatusCode::UNPROCESSABLE_ENTITY, "application/json", full(Bytes::from_static(b"{\"error\":{\"message\":\"input rejected by content safety screening\",\"private\":\"not to log\"}}"))),
                                        Some("rate limit") => {
                                            let mut r = reply(StatusCode::TOO_MANY_REQUESTS, "application/json", full(Bytes::from_static(b"{}")));
                                            r.headers_mut().insert(RETRY_AFTER, 2u64.into()); r
                                        }
                                        _ if system_one => reply(StatusCode::OK, "application/json", full(Bytes::from_static(b"{\"id\":\"decision-1\",\"model\":\"nvidia/nemotron-3.5-decision-8b-20261208\",\"answers\":{\"relevant\":{\"type\":\"noul\",\"noul\":0.75}}}"))),
                                        _ if request["stream"] == true => reply(StatusCode::OK, "text/event-stream", full(Bytes::from_static(b"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":2,\"total_tokens\":7}}\n\ndata: [DONE]\n\n"))),
                                        _ => reply(StatusCode::OK, "application/json", full(Bytes::from_static(b"{\"id\":\"completion\",\"model\":\"test-model\",\"choices\":[{\"index\":0,\"message\":{\"role\":\"assistant\",\"content\":\"test reply\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":2,\"total_tokens\":7}}"))),
                                    };
                                    Ok::<_,std::convert::Infallible>(result)
                                }
                            });
                            let _ = hyper::server::conn::http1::Builder::new().serve_connection(TokioIo::new(socket), service).await;
                            if closed.load(Ordering::Relaxed) && let Some(peer) = peer.lock().unwrap().take() { let _ = peer.send(()); }
                        });
                    }
                });
            }
        });
        Self {
            upstream: GatewayEndpoint {
                library: Arc::new(LlmGateway::new([], false).unwrap()),
                address,
                stop: Some(stop),
                thread: Some(thread),
            },
            got,
            peer_closed,
        }
    }
}

fn provider_config(
    base: &str,
    tokens: u64,
    streaming: bool,
) -> (RouteConfig, tempfile::NamedTempFile) {
    use std::io::Write;
    let mut key = tempfile::NamedTempFile::new().unwrap();
    write!(key, "provider-secret-for-loopback-test").unwrap();
    (
        RouteConfig {
            enabled: true,
            model: Some(MODEL.into()),
            base_url: Some(base.into()),
            context_tokens: Some(16_384),
            max_output_tokens: Some(tokens),
            streaming,
            structured_output: true,
            deadline_ms: 300,
            secret_ref: aelia_domain::SecretRef::File(key.path().to_str().unwrap().into()),
            ..RouteConfig::default()
        },
        key,
    )
}

fn profile(id: RouteId, config: &RouteConfig) -> OpenAiRoute<'_> {
    OpenAiRoute {
        id,
        config,
        reasoning: ReasoningEffort::High,
        developer_role: id == RouteId::AgentPrimary,
    }
}

#[tokio::test]
async fn typed_system_one_uses_only_its_wire_and_cancels_without_retry() {
    use aelia_domain::{
        DecisionAnswer, DecisionCriteria, DecisionPort, DecisionQuestion, DecisionRequest,
        SYSTEM_ONE_MODEL,
    };
    let fixture = Fixture::start();
    let base = format!("http://{}/v1", fixture.upstream.address);
    let (mut config, _key) = provider_config(&base, 8192, false);
    config.max_output_tokens = None;
    config.model = Some(SYSTEM_ONE_MODEL.into());
    config.structured_output = false;
    config.context_tokens = None;
    let gateway =
        LlmGateway::with_decision([], Some((&config, DecisionTokenizer::fixture())), false)
            .unwrap();
    let request = |text: &str| DecisionRequest {
        route: RouteId::CognitiveDecision,
        model: SYSTEM_ONE_MODEL.into(),
        state: BTreeMap::from([("observation".into(), text.into())]),
        questions: BTreeMap::from([(
            "relevant".into(),
            DecisionQuestion {
                instructions: "Assess relevance".into(),
                criteria: DecisionCriteria::Boolean,
            },
        )]),
    };
    let until = || Instant::now() + Duration::from_secs(1);
    let answer = gateway
        .decide(request("fictional"), until(), std::future::pending())
        .await
        .unwrap();
    assert_eq!(
        answer.answers["relevant"],
        DecisionAnswer::Boolean {
            probability_true: 0.75
        }
    );
    let cancelled = gateway
        .decide(request("cancelled"), until(), std::future::ready(()))
        .await
        .unwrap_err();
    assert_eq!(cancelled.kind, Kind::Cancelled);
    assert!(!cancelled.may_have_executed);
    let refused = gateway
        .decide(request("refusal"), until(), std::future::pending())
        .await
        .unwrap_err();
    assert_eq!(refused.kind, Kind::ProviderRefusal);
    assert_eq!(refused.upstream_status, Some(422));
    let throttled = gateway
        .decide(request("rate limit"), until(), std::future::pending())
        .await
        .unwrap_err();
    assert_eq!(throttled.kind, Kind::RateLimited);
    let expired = gateway
        .decide(request("timeout"), until(), std::future::pending())
        .await
        .unwrap_err();
    assert_eq!(expired.kind, Kind::Timeout);
    assert!(expired.may_have_executed);
    let requests = fixture.got.lock().unwrap();
    assert_eq!(requests.len(), 4);
    assert!(
        requests
            .iter()
            .all(|(_, auth)| auth == "Bearer provider-secret-for-loopback-test")
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&requests[0].0).unwrap(),
        json!({
            "model": SYSTEM_ONE_MODEL,
            "state": {"observation":"fictional"},
            "questions": {"relevant":{"type":"noul","instructions":"Assess relevance"}},
        })
    );
    let ingress = GatewayIngress::new(
        InferenceCaller::Dsharness,
        RouteId::CognitiveDecision,
        AGENT_KEY.into(),
    )
    .unwrap();
    assert!(GatewayEndpoint::start(gateway, 0, vec![ingress]).is_err());
}

#[tokio::test]
async fn exact_wire_roundtrip_and_lane_authority() {
    let fixture = Fixture::start();
    let base = format!("http://{}/v1", fixture.upstream.address);
    let (agent, _key) = provider_config(&base, 8192, true);
    let mut memory = agent.clone();
    memory.streaming = false;
    memory.max_output_tokens = Some(2048);
    let gateway = LlmGateway::new(
        [
            profile(RouteId::AgentPrimary, &agent),
            profile(RouteId::MemoryExtract, &memory),
        ],
        false,
    )
    .unwrap();
    let endpoint = GatewayEndpoint::start(
        gateway,
        0,
        vec![
            GatewayIngress::new(
                InferenceCaller::Dsharness,
                RouteId::AgentPrimary,
                AGENT_KEY.into(),
            )
            .unwrap(),
            GatewayIngress::new(
                InferenceCaller::HindsightRetain,
                RouteId::MemoryExtract,
                MEMORY_KEY.into(),
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let client = reqwest::Client::new();
    let agent_url = format!(
        "{}/chat/completions",
        endpoint.base_url(InferenceCaller::Dsharness)
    );
    let retain_url = format!(
        "{}/chat/completions",
        endpoint.base_url(InferenceCaller::HindsightRetain)
    );
    let payload = r#"{ "model":"test-model", "reasoning_effort":"high", "max_completion_tokens":8192,
      "messages":[{"role":"system","content":"system"},{"role":"developer","content":"developer"},
      {"role":"user","content":"input"},{"role":"assistant","content":null,"tool_calls":[{"id":"1","type":"function","function":{"name":"inspect","arguments":"{}"}}]},
      {"role":"tool","content":"outcome","tool_call_id":"1"}],
      "tools":[{"type":"function","function":{"name":"inspect","parameters":{"type":"object"}}}],
      "tool_choice":"auto", "response_format":{"type":"json_schema","json_schema":{"name":"fixture","schema":{"type":"object"}}},
      "temperature":0.37, "stream":true, "stream_options":{"include_usage":true} }"#;
    let send = |url: &str, key: &str, body: String| {
        client
            .post(url)
            .bearer_auth(key)
            .header(CONTENT_TYPE, "application/json")
            .body(body)
            .send()
    };
    let wrong = send(&retain_url, AGENT_KEY, payload.into()).await.unwrap();
    assert_eq!(wrong.status(), StatusCode::UNAUTHORIZED);
    let over = send(&retain_url, MEMORY_KEY, payload.into()).await.unwrap();
    assert_eq!(over.status(), StatusCode::BAD_REQUEST);
    let unsupported = send(&agent_url, AGENT_KEY, payload.replace("high", "low"))
        .await
        .unwrap();
    assert_eq!(unsupported.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let fallback = send(
        &agent_url,
        AGENT_KEY,
        payload.replace("test-model", "other-model"),
    )
    .await
    .unwrap();
    assert_eq!(fallback.status(), StatusCode::BAD_REQUEST);
    let ok = send(&agent_url, AGENT_KEY, payload.into()).await.unwrap();
    assert_eq!(ok.status(), StatusCode::OK);
    assert_eq!(ok.headers()[CONTENT_TYPE], "text/event-stream");
    assert!(ok.text().await.unwrap().ends_with("data: [DONE]\n\n"));
    let incomplete = send(
        &agent_url,
        AGENT_KEY,
        payload.replace("\"content\":\"system\"", "\"content\":\"framed end\""),
    )
    .await;
    assert_incomplete_stream(incomplete).await;
    let got = fixture.got.lock().unwrap();
    assert_eq!(got.len(), 2);
    assert_eq!(got[0].0, payload);
    assert_eq!(got[0].1, "Bearer provider-secret-for-loopback-test");
}

#[tokio::test]
async fn approved_luna_stream_requires_a_framed_finish_and_requested_usage() {
    use crate::engine::dsharness::session::{LIVE_GATEWAY, LIVE_MODEL};

    let fixture = Fixture::start();
    let (mut config, _key) = provider_config(LIVE_GATEWAY, 8192, true);
    config.locality = Locality::Remote;
    config.model = Some(LIVE_MODEL.into());
    let mut gateway = LlmGateway::new([profile(RouteId::AgentPrimary, &config)], true).unwrap();
    let route = Arc::get_mut(gateway.routes.get_mut(&RouteId::AgentPrimary).unwrap()).unwrap();
    assert!(route.allow_framed_choice_end);
    route.endpoint = format!("http://{}/v1/chat/completions", fixture.upstream.address)
        .parse()
        .unwrap();
    let endpoint = GatewayEndpoint::start(
        gateway,
        0,
        vec![
            GatewayIngress::new(
                InferenceCaller::Dsharness,
                RouteId::AgentPrimary,
                AGENT_KEY.into(),
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let client = reqwest::Client::new();
    let submit = |text| {
        client
            .post(format!("{}/chat/completions", endpoint.base_url(InferenceCaller::Dsharness)))
            .bearer_auth(AGENT_KEY)
            .header(CONTENT_TYPE, "application/json")
            .body(json!({"model":LIVE_MODEL,"reasoning_effort":"high","max_completion_tokens":8192,
                "messages":[{"role":"user","content":text}],"stream":true,"stream_options":{"include_usage":true}}).to_string())
            .send()
    };
    let completed = submit("framed end").await.unwrap();
    assert_eq!(completed.status(), StatusCode::OK);
    assert_eq!(
        completed.bytes().await.unwrap().as_ref(),
        [FINISHED_CHOICE, USAGE_EVENT, b"data: [DONE]\n\n"].concat()
    );
    for prompt in [
        "missing usage",
        "missing finish",
        "partial usage",
        "error after finish",
    ] {
        assert_incomplete_stream(submit(prompt).await).await;
    }
    assert_eq!(fixture.got.lock().unwrap().len(), 5);
}

async fn assert_incomplete_stream(result: Result<reqwest::Response, reqwest::Error>) {
    match result {
        Ok(response) => {
            assert_eq!(response.status(), StatusCode::OK);
            assert!(!response.bytes().await.unwrap_err().is_timeout());
        }
        Err(error) => assert!(error.is_request() && !error.is_connect() && !error.is_timeout()),
    }
}

#[tokio::test]
async fn relay_distinguishes_a_pre_header_timeout_from_an_interrupted_sse_body() {
    let fixture = Fixture::start();
    let base = format!("http://{}/v1", fixture.upstream.address);
    let (agent, _key) = provider_config(&base, 8192, true);
    let gateway = LlmGateway::new([profile(RouteId::AgentPrimary, &agent)], false).unwrap();
    let endpoint = GatewayEndpoint::start(
        gateway,
        0,
        vec![
            GatewayIngress::new(
                InferenceCaller::Dsharness,
                RouteId::AgentPrimary,
                AGENT_KEY.into(),
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let url = format!(
        "{}/chat/completions",
        endpoint.base_url(InferenceCaller::Dsharness)
    );
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap();
    let submit =
        |text: &str| {
            client
            .post(&url)
            .bearer_auth(AGENT_KEY)
            .header(CONTENT_TYPE, "application/json")
            .body(json!({"model": MODEL, "reasoning_effort": "high", "max_completion_tokens": 8192,
                "messages": [{"role": "user", "content": text}], "stream": true}).to_string())
            .send()
        };
    let timeout = submit("timeout").await.unwrap();
    assert_eq!(timeout.status(), StatusCode::GATEWAY_TIMEOUT);
    let body: Value = serde_json::from_str(&timeout.text().await.unwrap()).unwrap();
    assert_eq!(body["error"]["code"], "timeout");
    assert_eq!(body["error"]["upstream_status"], Value::Null);
    assert_eq!(body["error"]["may_have_executed"], true);

    let mut streamed = submit("stalled stream").await.unwrap();
    assert_eq!(streamed.status(), StatusCode::OK);
    assert_eq!(streamed.headers()[CONTENT_TYPE], "text/event-stream");
    assert_eq!(streamed.chunk().await.unwrap().unwrap(), ": ready\n\n");
    let interrupted = streamed.chunk().await.unwrap_err();
    assert!(
        !interrupted.is_timeout(),
        "the relay should close the incomplete body before the client deadline"
    );
    assert_eq!(fixture.got.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn typed_port_reports_effort_usage_and_provider_failures_without_retry() {
    let fixture = Fixture::start();
    let base = format!("http://{}/v1", fixture.upstream.address);
    let (config, _key) = provider_config(&base, 4096, false);
    let gateway = LlmGateway::new([profile(RouteId::AffectEvaluate, &config)], false).unwrap();
    let make = |text: &str| InferenceRequest {
        route: RouteId::AffectEvaluate,
        model: MODEL.into(),
        messages: vec![InferenceMessage {
            role: InferenceRole::User,
            text: Some(text.into()),
            tool_calls: vec![],
            tool_result_for: None,
        }],
        output: InferenceOutput::JsonSchema {
            name: "fixture".into(),
            description: None,
            schema: json!({"type":"object"}),
            strict: Some(true),
        },
        tools: vec![],
        tool_choice: None,
        parallel_tool_calls: None,
        max_output_tokens: 4096,
        reasoning_effort: Some(ReasoningEffort::High),
        temperature: Some(0.1),
        top_p: None,
        stop: vec![],
    };
    let ok = gateway.complete(make("synthetic test")).await.unwrap();
    assert_eq!(ok.choices[0].message.text.as_deref(), Some("test reply"));
    assert_eq!(ok.choices[0].finish_reason.as_deref(), Some("stop"));
    assert_eq!(ok.usage.unwrap().total_tokens, Some(7));
    assert_eq!(ok.requested_effort, Some(ReasoningEffort::High));
    assert_eq!(ok.sent_effort, ok.requested_effort);
    assert_eq!(ok.effective_effort, None);
    let refused = gateway.complete(make("refusal")).await.unwrap_err();
    assert_eq!(
        (
            refused.kind,
            refused.upstream_status,
            refused.may_have_executed
        ),
        (Kind::ProviderRefusal, Some(422), false)
    );
    let repeated = gateway.complete(make("refusal")).await.unwrap_err();
    assert_eq!(repeated, refused);
    let rate = gateway.complete(make("rate limit")).await.unwrap_err();
    assert_eq!(
        (rate.kind, rate.upstream_status),
        (Kind::RateLimited, Some(429))
    );
    let timeout = gateway.complete(make("timeout")).await.unwrap_err();
    assert_eq!(timeout.kind, Kind::Timeout);
    assert!(timeout.may_have_executed);
    assert_eq!(fixture.got.lock().unwrap().len(), 4);
    tokio::time::timeout(Duration::from_secs(1), fixture.peer_closed)
        .await
        .unwrap()
        .unwrap();
}
