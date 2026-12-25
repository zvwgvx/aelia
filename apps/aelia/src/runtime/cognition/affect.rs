use aelia_domain::{
    AffectActivation, AffectSignal, AffectValence, InferenceFailureKind, InferenceMessage,
    InferenceOutput, InferencePort, InferenceRequest, InferenceResponse, InferenceRole,
    ReasoningEffort, RouteId,
};
use aelia_infra::inference::gateway::LlmGateway;
use std::{sync::Arc, time::Duration};

pub(crate) const MAX_OBSERVATION_BYTES: usize = 4096;
const REPLY_SETTLEMENT_RESERVE: Duration = Duration::from_millis(250);

pub(crate) struct AffectEvaluator {
    gateway: Arc<LlmGateway>,
    model: String,
    timeout: Duration,
    runtime: tokio::runtime::Runtime,
}

impl AffectEvaluator {
    pub(crate) fn new(
        gateway: Arc<LlmGateway>,
        model: String,
        timeout: Duration,
    ) -> std::io::Result<Self> {
        Ok(Self {
            gateway,
            model,
            timeout,
            runtime: tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?,
        })
    }

    pub(crate) fn evaluate(
        &self,
        observation: String,
        remaining: Duration,
        cancelled: impl std::future::Future<Output = ()>,
    ) -> Option<AffectSignal> {
        let timeout = self
            .timeout
            .min(remaining.saturating_sub(REPLY_SETTLEMENT_RESERVE));
        if observation.len() > MAX_OBSERVATION_BYTES || timeout.is_zero() {
            return None;
        }
        let request = request(self.model.clone(), observation);
        let result = self.runtime.block_on(async {
            tokio::select! {
                biased;
                () = cancelled => None,
                result = tokio::time::timeout(timeout, self.gateway.complete(request)) => Some(result),
            }
        })?;
        let signal = match result {
            Ok(Ok(response)) => signal(&response),
            Ok(Err(error)) => Err(error.kind),
            Err(_) => Err(InferenceFailureKind::Timeout),
        };
        match signal {
            Ok(signal) => Some(signal),
            Err(kind) => {
                eprintln!("Cognitive affect unavailable ({kind:?}); no affect signal was adopted.");
                None
            }
        }
    }
}

fn signal(response: &InferenceResponse) -> Result<AffectSignal, InferenceFailureKind> {
    use InferenceFailureKind::{InvalidResponse, ProviderRefusal};
    let [choice] = response.choices.as_slice() else {
        return Err(InvalidResponse);
    };
    if choice.refusal.is_some() {
        return Err(ProviderRefusal);
    }
    if choice.finish_reason.as_deref() != Some("stop") || !choice.message.tool_calls.is_empty() {
        return Err(InvalidResponse);
    }
    choice
        .message
        .text
        .as_deref()
        .and_then(parse)
        .ok_or(InvalidResponse)
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct WireSignal {
    valence: AffectValence,
    activation: AffectActivation,
}

fn parse(text: &str) -> Option<AffectSignal> {
    if text.len() > 256 {
        return None;
    }
    let signal: WireSignal = serde_json::from_str(text).ok()?;
    Some(AffectSignal {
        valence: signal.valence,
        activation: signal.activation,
        strength_percent: 100,
    })
}

fn request(model: String, observation: String) -> InferenceRequest {
    let message = |role, text| InferenceMessage {
        role,
        text: Some(text),
        tool_calls: Vec::new(),
        tool_result_for: None,
    };
    InferenceRequest {
        route: RouteId::AffectEvaluate,
        model,
        messages: vec![
            message(
                InferenceRole::System,
                aelia_core::context::prompts::AFFECT_EVALUATION.rules.into(),
            ),
            message(InferenceRole::User, observation),
        ],
        tools: Vec::new(),
        tool_choice: None,
        parallel_tool_calls: None,
        output: InferenceOutput::JsonSchema {
            name: "affect_signal".into(),
            description: None,
            strict: Some(true),
            schema: serde_json::json!({
                "type": "object", "additionalProperties": false, "required": ["valence", "activation"],
                "properties": { "valence": {"type":"string","enum":["negative","neutral","positive"]}, "activation": {"type":"string","enum":["calming","neutral","activating"]} }
            }),
        },
        max_output_tokens: 4096,
        reasoning_effort: Some(ReasoningEffort::Medium),
        temperature: None,
        top_p: None,
        stop: Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn evaluator_owns_the_bounded_request_and_rejects_non_signals() {
        let request = request(
            "test".into(),
            "I finally found my misplaced notebook.".into(),
        );
        assert_eq!(request.route, RouteId::AffectEvaluate);
        assert_eq!(request.reasoning_effort, Some(ReasoningEffort::Medium));
        assert_eq!(request.max_output_tokens, 4096);
        assert_eq!(
            request.messages[1].text.as_deref(),
            Some("I finally found my misplaced notebook.")
        );
        assert!(request.tools.is_empty());
        let InferenceOutput::JsonSchema { strict, schema, .. } = &request.output else {
            panic!("affect must request a strict typed object");
        };
        assert_eq!(*strict, Some(true));
        let rules = request.messages[0].text.as_deref().unwrap();
        for axis in ["valence", "activation"] {
            for value in schema["properties"][axis]["enum"].as_array().unwrap() {
                assert!(
                    rules
                        .split(|c: char| !c.is_ascii_lowercase())
                        .any(|word| { word == value.as_str().unwrap() })
                );
            }
        }
        assert_eq!(
            parse(r#"{"valence":"positive","activation":"calming"}"#),
            Some(AffectSignal {
                valence: AffectValence::Positive,
                activation: AffectActivation::Calming,
                strength_percent: 100,
            })
        );
        for invalid in [
            r#"{"valence":"positive","activation":"calming","state":1}"#,
            r#"{"valence":1,"activation":"neutral"}"#,
            r#"{"valence":"negative","activation":"heightened"}"#,
            "```json",
        ] {
            assert_eq!(parse(invalid), None);
        }
    }

    #[test]
    fn completed_http_response_does_not_establish_a_typed_signal() {
        let mut response = InferenceResponse {
            id: None,
            model: "test".into(),
            choices: vec![aelia_domain::InferenceChoice {
                index: 0,
                message: InferenceMessage {
                    role: InferenceRole::Assistant,
                    text: Some(r#"{"valence":"negative","activation":"heightened"}"#.into()),
                    tool_calls: Vec::new(),
                    tool_result_for: None,
                },
                refusal: None,
                reasoning_text: None,
                finish_reason: Some("stop".into()),
            }],
            usage: None,
            requested_effort: Some(ReasoningEffort::Medium),
            sent_effort: Some(ReasoningEffort::Medium),
            effective_effort: None,
        };
        assert_eq!(
            signal(&response),
            Err(InferenceFailureKind::InvalidResponse)
        );
        response.choices[0].message.text =
            Some(r#"{"valence":"negative","activation":"activating"}"#.into());
        assert_eq!(
            signal(&response),
            Ok(AffectSignal {
                valence: AffectValence::Negative,
                activation: AffectActivation::Activating,
                strength_percent: 100,
            })
        );
        response.choices[0].finish_reason = Some("length".into());
        assert_eq!(
            signal(&response),
            Err(InferenceFailureKind::InvalidResponse)
        );
        response.choices[0].refusal = Some("not a signal".into());
        assert_eq!(
            signal(&response),
            Err(InferenceFailureKind::ProviderRefusal)
        );
    }
}
