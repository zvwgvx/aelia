use super::*;
use aelia_domain::{
    DecisionAnswer, DecisionCriteria, DecisionPort, DecisionRequest, DecisionResponse,
    SYSTEM_ONE_MODEL, valid_perception_id,
};
use serde::de::{MapAccess, Visitor};

const TOLERANCE: f64 = 1e-5;
const MAX_DECISION_BYTES: usize = 2 * 1024 * 1024;
const PROVIDER_FRAMING_RESERVE: usize = 1024;

#[derive(Clone)]
pub struct DecisionContextBudget {
    tokenizer: DecisionTokenizer,
    limit: usize,
}

impl DecisionContextBudget {
    pub fn initial(&self) -> usize {
        self.limit.min(INITIAL_DECISION_TOKENS)
    }

    pub fn extended(&self) -> usize {
        self.limit.min(EXTENDED_DECISION_TOKENS)
    }

    pub fn text_tokens(&self, text: &str) -> Result<usize, InferenceFailure> {
        self.tokenizer
            .count(text)
            .map_err(|detail| failure(Kind::InvalidRequest, detail))
    }

    pub fn request_tokens(&self, request: &DecisionRequest) -> Result<usize, InferenceFailure> {
        self.wire_tokens(&encode(request)?)
    }

    fn wire_tokens(&self, wire: &[u8]) -> Result<usize, InferenceFailure> {
        let encoded = std::str::from_utf8(wire).map_err(|_| invalid_request())?;
        Ok(self.text_tokens(encoded)? + PROVIDER_FRAMING_RESERVE)
    }
}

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
        || super::super::transport::resolve_secret(&config.secret_ref).is_none()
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
        decision_budget: Some(DecisionContextBudget {
            tokenizer,
            limit: config
                .context_tokens
                .map_or(DECISION_MODEL_CEILING, |limit| limit as usize),
        }),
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
        let mut trace = Trace::new(InferenceCaller::Cognition, route);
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
            error.may_have_executed |=
                trace.dispatched && matches!(error.kind, Kind::Timeout | Kind::Cancelled);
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

fn invalid_request() -> InferenceFailure {
    failure(
        Kind::InvalidRequest,
        "invalid or oversized decision request",
    )
}

fn encode(request: &DecisionRequest) -> Result<Bytes, InferenceFailure> {
    let invalid = invalid_request;
    if request.route != RouteId::CognitiveDecision
        || request.model != SYSTEM_ONE_MODEL
        || request.state.is_empty()
        || request.state.len() > 24
        || request.questions.is_empty()
        || request.questions.len() > 24
        || request
            .state
            .iter()
            .any(|(id, value)| !valid_perception_id(id) || value.len() > MAX_DECISION_BYTES)
    {
        return Err(invalid());
    }
    let mut questions = BTreeMap::new();
    let valid_description = |s: &str| !s.trim().is_empty() && s.len() <= 1024;
    for (id, question) in &request.questions {
        if !valid_perception_id(id) || !valid_description(&question.instructions) {
            return Err(invalid());
        }
        let wire = match &question.criteria {
            DecisionCriteria::Boolean => {
                json!({"type":"noul","instructions":question.instructions})
            }
            DecisionCriteria::Choice(options)
                if (2..=65).contains(&options.len())
                    && options
                        .iter()
                        .all(|(k, v)| valid_perception_id(k) && valid_description(v)) =>
            {
                json!({"type":"choice","instructions":question.instructions,"criteria":options})
            }
            DecisionCriteria::Score(levels)
                if (2..=16).contains(&levels.len())
                    && levels
                        .iter()
                        .enumerate()
                        .all(|(i, v)| valid_description(v) && !levels[..i].contains(v)) =>
            {
                json!({"type":"score","instructions":question.instructions,"criteria":levels})
            }
            _ => return Err(invalid()),
        };
        questions.insert(id, wire);
    }
    let bytes = serde_json::to_vec(
        &json!({"model":request.model,"state":request.state,"questions":questions}),
    )
    .map_err(|_| invalid())?;
    if bytes.len() > MAX_DECISION_BYTES {
        return Err(invalid());
    }
    Ok(bytes.into())
}

fn invalid_response() -> InferenceFailure {
    after_dispatch(
        Kind::InvalidResponse,
        "invalid or incomplete System One answer",
    )
}

struct UniqueMap<T>(BTreeMap<String, T>);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for UniqueMap<T> {
    fn deserialize<D: serde::Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
        struct Unique<T>(std::marker::PhantomData<T>);
        impl<'de, T: Deserialize<'de>> Visitor<'de> for Unique<T> {
            type Value = UniqueMap<T>;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("object with unique keys")
            }
            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
                let mut values = BTreeMap::new();
                while let Some((key, value)) = map.next_entry()? {
                    if values.insert(key, value).is_some() {
                        return Err(serde::de::Error::custom("duplicate decision key"));
                    }
                }
                Ok(UniqueMap(values))
            }
        }
        input.deserialize_map(Unique(std::marker::PhantomData))
    }
}

#[derive(Deserialize)]
struct WireResponse {
    id: String,
    model: String,
    provider: Option<String>,
    answers: UniqueMap<WireAnswer>,
    usage: Option<WireUsage>,
}

#[derive(Deserialize)]
struct WireUsage {
    input_tokens: Option<u64>,
    output_tokens: Option<u64>,
    total_tokens: Option<u64>,
    cost: Option<f64>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum WireAnswer {
    Noul {
        noul: f64,
    },
    Choice {
        choice: String,
        probabilities: UniqueMap<f64>,
        confidence: Option<f64>,
    },
    Score {
        score: f64,
        legend: UniqueMap<String>,
        probabilities: UniqueMap<f64>,
        confidence: Option<f64>,
    },
}

fn probability(value: f64) -> bool {
    (0.0..=1.0).contains(&value)
}

fn distribution(values: &BTreeMap<String, f64>) -> bool {
    values.values().copied().all(probability)
        && (values.values().sum::<f64>() - 1.0).abs() <= TOLERANCE
}

fn decode(request: &DecisionRequest, bytes: &[u8]) -> Result<DecisionResponse, InferenceFailure> {
    let WireResponse {
        id,
        model,
        provider,
        answers,
        usage,
    } = serde_json::from_slice(bytes).map_err(|_| invalid_response())?;
    let label_ok =
        |s: &str| !s.trim().is_empty() && s.len() <= 200 && !s.chars().any(char::is_control);
    let model_matches = model == request.model
        || model
            .strip_prefix("nvidia/nemotron-3.5-decision-8b-")
            .is_some_and(|version| {
                version.len() == 8 && version.bytes().all(|b| b.is_ascii_digit())
            });
    if !label_ok(&id)
        || !model_matches
        || provider.as_deref().is_some_and(|s| !label_ok(s))
        || answers.0.len() != request.questions.len()
    {
        return Err(invalid_response());
    }
    let mut validated = BTreeMap::new();
    for (id, answer) in answers.0 {
        let criteria = &request
            .questions
            .get(&id)
            .ok_or_else(invalid_response)?
            .criteria;
        let answer = match (criteria, answer) {
            (DecisionCriteria::Boolean, WireAnswer::Noul { noul }) if probability(noul) => {
                DecisionAnswer::Boolean {
                    probability_true: noul,
                }
            }
            (
                DecisionCriteria::Choice(options),
                WireAnswer::Choice {
                    choice,
                    probabilities: UniqueMap(values),
                    confidence,
                },
            ) if values.keys().eq(options.keys())
                && distribution(&values)
                && confidence.is_none_or(probability)
                && values.get(&choice).is_some_and(|p| {
                    values.values().all(|other| p + TOLERANCE >= *other)
                        && confidence.is_none_or(|c| (c - p).abs() <= TOLERANCE)
                }) =>
            {
                DecisionAnswer::Choice {
                    winner: choice,
                    probabilities: values,
                    confidence,
                }
            }
            (
                DecisionCriteria::Score(levels),
                WireAnswer::Score {
                    score,
                    legend: UniqueMap(legend),
                    probabilities: UniqueMap(values),
                    confidence,
                },
            ) if values.len() == levels.len()
                && legend.len() == levels.len()
                && distribution(&values)
                && confidence.is_none_or(probability)
                && (0.0..=(levels.len() - 1) as f64).contains(&score) =>
            {
                let mut probabilities = Vec::new();
                for (i, level) in levels.iter().enumerate() {
                    let key = i.to_string();
                    if legend.get(&key) != Some(level) {
                        return Err(invalid_response());
                    }
                    probabilities.push(*values.get(&key).ok_or_else(invalid_response)?);
                }
                let expected: f64 = probabilities
                    .iter()
                    .enumerate()
                    .map(|(i, p)| i as f64 * p)
                    .sum();
                if (expected - score).abs() > TOLERANCE
                    || confidence.is_some_and(|c| {
                        !probabilities.iter().any(|p| {
                            (c - p).abs() <= TOLERANCE
                                && probabilities.iter().all(|q| p + TOLERANCE >= *q)
                        })
                    })
                {
                    return Err(invalid_response());
                }
                DecisionAnswer::Score {
                    expected: score,
                    probabilities,
                    legend: levels.clone(),
                    confidence,
                }
            }
            _ => return Err(invalid_response()),
        };
        validated.insert(id, answer);
    }
    let (usage, reported_cost) = if let Some(usage) = usage {
        if usage
            .cost
            .is_some_and(|cost| !cost.is_finite() || cost < 0.0)
        {
            return Err(invalid_response());
        }
        (
            Some(InferenceUsage {
                input_tokens: usage.input_tokens,
                output_tokens: usage.output_tokens,
                total_tokens: usage.total_tokens,
            }),
            usage.cost,
        )
    } else {
        (None, None)
    };
    Ok(DecisionResponse {
        request_id: id,
        requested_model: request.model.clone(),
        reported_model: model,
        reported_provider: provider,
        answers: validated,
        usage,
        reported_cost,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use aelia_domain::DecisionQuestion;

    fn request() -> DecisionRequest {
        DecisionRequest {
            route: RouteId::CognitiveDecision,
            model: SYSTEM_ONE_MODEL.into(),
            state: BTreeMap::from([("observation".into(), "Fictional greenhouse opens".into())]),
            questions: [
                ("flag", DecisionCriteria::Boolean),
                (
                    "select",
                    DecisionCriteria::Choice(BTreeMap::from([
                        ("meet".into(), "Meet".into()),
                        ("wait".into(), "Wait".into()),
                    ])),
                ),
                (
                    "grade",
                    DecisionCriteria::Score(vec!["routine".into(), "important".into()]),
                ),
            ]
            .into_iter()
            .map(|(id, criteria)| {
                (
                    id.into(),
                    DecisionQuestion {
                        instructions: "Evaluate this fictional observation".into(),
                        criteria,
                    },
                )
            })
            .collect(),
        }
    }

    fn response() -> Value {
        json!({"id":"test-request","model":"nvidia/nemotron-3.5-decision-8b-20261208","provider":"Nvidia",
            "answers":{
                "flag":{"type":"noul","noul":0.9},
                "select":{"type":"choice","choice":"meet","probabilities":{"meet":0.8,"wait":0.2}},
                "grade":{"type":"score","score":0.75,"legend":{"0":"routine","1":"important"},"probabilities":{"0":0.25,"1":0.75},"confidence":0.75}
            },"usage":{"input_tokens":42,"output_tokens":1,"cost":0}})
    }

    #[tokio::test]
    #[ignore = "calls the approved live gateway using AELIA_DECISION_LIVE_CONFIG"]
    async fn live_typed_system_one_uses_the_approved_route() {
        let path =
            std::env::var_os("AELIA_DECISION_LIVE_CONFIG").expect("set the live config path");
        let text = std::fs::read_to_string(path).expect("read live config");
        let config = aelia_domain::AppConfig::load_layered(
            std::env::temp_dir(),
            "synthetic-greenhouse",
            Some(&text),
            &BTreeMap::new(),
            &BTreeMap::new(),
        )
        .unwrap_or_else(|_| panic!("invalid live config"));
        let primary = config.engine.route(RouteId::AgentPrimary);
        let origin = crate::provider::session_client::LIVE_GATEWAY;
        assert!(primary.base_url.as_deref() == Some(origin));
        let route = RouteConfig {
            enabled: true,
            model: Some(SYSTEM_ONE_MODEL.into()),
            base_url: Some(origin.into()),
            deadline_ms: 10_000,
            locality: Locality::Remote,
            secret_ref: primary.secret_ref.clone(),
            ..RouteConfig::default()
        };
        let tokenizer =
            std::env::var_os("AELIA_DECISION_TOKENIZER").expect("set the pinned tokenizer path");
        let tokenizer = DecisionTokenizer::load(std::path::Path::new(&tokenizer)).unwrap();
        let gateway = LlmGateway::with_decision([], Some((&route, tokenizer)), true)
            .expect("approved live route");
        let result = gateway
            .decide(
                request(),
                Instant::now() + Duration::from_secs(10),
                std::future::pending(),
            )
            .await
            .unwrap();
        assert_eq!(result.requested_model, SYSTEM_ONE_MODEL);
        assert!(matches!(
            result.answers["flag"],
            DecisionAnswer::Boolean { .. }
        ));
        assert!(matches!(
            result.answers["select"],
            DecisionAnswer::Choice { .. }
        ));
        assert!(matches!(
            result.answers["grade"],
            DecisionAnswer::Score { .. }
        ));
        println!(
            "typed System One id={} model={} provider={:?} usage={:?} cost={:?}",
            result.request_id,
            result.reported_model,
            result.reported_provider,
            result.usage,
            result.reported_cost
        );
    }

    #[test]
    fn preserves_typed_distributions_optional_usage_and_requested_identity() {
        let response = decode(&request(), response().to_string().as_bytes()).unwrap();
        assert_eq!(response.requested_model, SYSTEM_ONE_MODEL);
        assert_eq!(
            response.reported_model,
            "nvidia/nemotron-3.5-decision-8b-20261208"
        );
        assert_eq!(response.reported_cost, Some(0.0));
        assert_eq!(response.usage.unwrap().input_tokens, Some(42));
        assert!(matches!(
            response.answers["flag"],
            DecisionAnswer::Boolean {
                probability_true: 0.9
            }
        ));
        assert!(
            matches!(&response.answers["select"], DecisionAnswer::Choice { winner, confidence: None, .. } if winner == "meet")
        );
        assert!(
            matches!(&response.answers["grade"], DecisionAnswer::Score { expected: 0.75, legend, probabilities, .. } if legend == &["routine", "important"] && probabilities == &[0.25, 0.75])
        );
    }

    #[test]
    fn rejects_missing_duplicate_or_contradictory_answers_and_unrelated_models() {
        for mutate in [
            |v: &mut Value| {
                v["answers"].as_object_mut().unwrap().remove("flag");
            },
            |v: &mut Value| v["answers"]["flag"] = json!({"type":"score","score":0}),
            |v: &mut Value| v["answers"]["flag"]["noul"] = json!(-0.1),
            |v: &mut Value| v["answers"]["select"]["choice"] = json!("wait"),
            |v: &mut Value| {
                v["answers"]["select"]["probabilities"] = json!({"wait":0.2,"other":0.8})
            },
            |v: &mut Value| v["answers"]["select"]["probabilities"]["wait"] = json!(0.01),
            |v: &mut Value| v["answers"]["grade"]["legend"]["0"] = json!("important"),
            |v: &mut Value| v["answers"]["grade"]["score"] = json!(0.35),
            |v: &mut Value| v["model"] = json!("unrelated-model"),
        ] {
            let mut response = response();
            mutate(&mut response);
            let error = decode(&request(), response.to_string().as_bytes()).unwrap_err();
            assert_eq!(error.kind, Kind::InvalidResponse);
            assert!(error.may_have_executed);
        }
        let duplicate = response()
            .to_string()
            .replace("\"noul\":0.9", "\"noul\":0.9,\"noul\":0.9");
        assert!(decode(&request(), duplicate.as_bytes()).is_err());
        let duplicate = response()
            .to_string()
            .replace("\"meet\":0.8", "\"meet\":0.8,\"meet\":0.8");
        assert!(decode(&request(), duplicate.as_bytes()).is_err());
    }
}
