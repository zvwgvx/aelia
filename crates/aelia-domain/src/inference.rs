use crate::RouteId;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::BTreeMap, future::Future, time::Instant};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InferenceCaller {
    Dsharness,
    HindsightRetain,
    HindsightReflect,
    HindsightDefault,
    Cognition,
}

impl InferenceCaller {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Dsharness => "dsharness",
            Self::HindsightRetain => "hindsight.retain",
            Self::HindsightReflect => "hindsight.reflect",
            Self::HindsightDefault => "hindsight.default",
            Self::Cognition => "cognition",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ReasoningEffort {
    None,
    Minimal,
    Low,
    Medium,
    High,
    Xhigh,
}

impl ReasoningEffort {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Minimal => "minimal",
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
            Self::Xhigh => "xhigh",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum InferenceRole {
    System,
    Developer,
    User,
    Assistant,
    Tool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InferenceToolCall {
    pub id: String,
    pub name: String,
    pub arguments: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InferenceMessage {
    pub role: InferenceRole,
    pub text: Option<String>,
    pub tool_calls: Vec<InferenceToolCall>,
    pub tool_result_for: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct InferenceTool {
    pub name: String,
    pub description: Option<String>,
    pub input_schema: Value,
    pub strict: Option<bool>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum InferenceToolChoice {
    None,
    Auto,
    Required,
    Function(String),
}

#[derive(Clone, Debug, PartialEq)]
pub enum InferenceOutput {
    Text,
    JsonObject,
    JsonSchema {
        name: String,
        description: Option<String>,
        schema: Value,
        strict: Option<bool>,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub struct InferenceRequest {
    pub route: RouteId,
    pub model: String,
    pub messages: Vec<InferenceMessage>,
    pub tools: Vec<InferenceTool>,
    pub tool_choice: Option<InferenceToolChoice>,
    pub parallel_tool_calls: Option<bool>,
    pub output: InferenceOutput,
    pub max_output_tokens: u32,
    pub reasoning_effort: Option<ReasoningEffort>,
    pub temperature: Option<f64>,
    pub top_p: Option<f64>,
    pub stop: Vec<String>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct InferenceUsage {
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub total_tokens: Option<u64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct InferenceChoice {
    pub index: u32,
    pub message: InferenceMessage,
    pub finish_reason: Option<String>,
    pub refusal: Option<String>,
    pub reasoning_text: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct InferenceResponse {
    pub id: Option<String>,
    pub model: String,
    pub choices: Vec<InferenceChoice>,
    pub usage: Option<InferenceUsage>,
    pub requested_effort: Option<ReasoningEffort>,
    pub sent_effort: Option<ReasoningEffort>,
    pub effective_effort: Option<ReasoningEffort>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InferenceFailureKind {
    InvalidRequest,
    UnsupportedCapability,
    DisclosureNotAllowed,
    UnconfiguredRoute,
    Authentication,
    Busy,
    RateLimited,
    ProviderRefusal,
    ProviderRejected,
    Timeout,
    Unavailable,
    Uncertain,
    InvalidResponse,
    Cancelled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InferenceFailure {
    pub kind: InferenceFailureKind,
    pub detail: &'static str,
    pub upstream_status: Option<u16>,
    pub may_have_executed: bool,
}

pub trait InferencePort {
    fn complete(
        &self,
        request: InferenceRequest,
    ) -> impl Future<Output = Result<InferenceResponse, InferenceFailure>> + Send;
}

pub const SYSTEM_ONE_MODEL: &str = "openrouter/nvidia/nemotron-3.5-decision-8b:free";

#[derive(Clone, Debug, PartialEq)]
pub struct DecisionRequest {
    pub route: RouteId,
    pub model: String,
    pub state: BTreeMap<String, String>,
    pub questions: BTreeMap<String, DecisionQuestion>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct DecisionQuestion {
    pub instructions: String,
    pub criteria: DecisionCriteria,
}

#[derive(Clone, Debug, PartialEq)]
pub enum DecisionCriteria {
    Boolean,
    Choice(BTreeMap<String, String>),
    Score(Vec<String>),
}

#[derive(Clone, Debug, PartialEq)]
pub enum DecisionAnswer {
    Boolean {
        probability_true: f64,
    },
    Choice {
        winner: String,
        probabilities: BTreeMap<String, f64>,
        confidence: Option<f64>,
    },
    Score {
        expected: f64,
        probabilities: Vec<f64>,
        legend: Vec<String>,
        confidence: Option<f64>,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub struct DecisionResponse {
    pub request_id: String,
    pub requested_model: String,
    pub reported_model: String,
    pub reported_provider: Option<String>,
    pub answers: BTreeMap<String, DecisionAnswer>,
    pub usage: Option<InferenceUsage>,
    pub reported_cost: Option<f64>,
}

pub trait DecisionPort {
    fn decide(
        &self,
        request: DecisionRequest,
        deadline: Instant,
        cancelled: impl Future<Output = ()> + Send,
    ) -> impl Future<Output = Result<DecisionResponse, InferenceFailure>> + Send;
}
