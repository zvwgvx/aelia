use aelia_domain::{
    AffectSignal, InferenceMessage, InferenceOutput, InferencePort, InferenceRequest,
    InferenceRole, ReasoningEffort, RouteId,
};
use aelia_infra::provider::llm_gateway::LlmGateway;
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
        let response = self.runtime.block_on(async {
            tokio::select! {
                biased;
                () = cancelled => None,
                result = tokio::time::timeout(timeout, self.gateway.complete(request)) => result.ok()?.ok(),
            }
        })?;
        let [choice] = response.choices.as_slice() else {
            return None;
        };
        if choice.refusal.is_some()
            || choice.finish_reason.as_deref() != Some("stop")
            || !choice.message.tool_calls.is_empty()
        {
            return None;
        }
        let text = choice.message.text.as_deref()?;
        parse(text)
    }
}

fn parse(text: &str) -> Option<AffectSignal> {
    if text.len() > 256 {
        return None;
    }
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct WireSignal {
        valence: aelia_domain::AffectValence,
        activation: aelia_domain::AffectActivation,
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
                aelia_core::prompt_registry::AFFECT_EVALUATION.rules.into(),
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
        reasoning_effort: Some(ReasoningEffort::High),
        temperature: None,
        top_p: None,
        stop: Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aelia_domain::{AffectActivation, AffectValence};

    #[test]
    fn evaluator_owns_the_bounded_request_and_rejects_non_signals() {
        let request = request(
            "test".into(),
            "I finally found my misplaced notebook.".into(),
        );
        assert_eq!(request.route, RouteId::AffectEvaluate);
        assert_eq!(request.reasoning_effort, Some(ReasoningEffort::High));
        assert_eq!(request.max_output_tokens, 4096);
        assert_eq!(
            request.messages[1].text.as_deref(),
            Some("I finally found my misplaced notebook.")
        );
        assert!(request.tools.is_empty());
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
            "```json",
        ] {
            assert_eq!(parse(invalid), None);
        }
    }
}
