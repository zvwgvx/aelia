use super::ConfigError;
use crate::SecretRef;
use std::collections::BTreeMap;

/// Logical inference routes from spec §10. The canonical string form is the
/// dotted name used as the `[engine.routes."<id>"]` table key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RouteId {
    AgentPrimary,
    MemoryExtract,
    MemoryReflect,
    Embedding,
    Reranker,
    AffectEvaluate,
    CognitiveDecision,
    PerceptionVision,
    PerceptionStt,
    OutputTts,
}

impl RouteId {
    pub const ALL: [RouteId; 10] = [
        Self::AgentPrimary,
        Self::MemoryExtract,
        Self::MemoryReflect,
        Self::Embedding,
        Self::Reranker,
        Self::AffectEvaluate,
        Self::CognitiveDecision,
        Self::PerceptionVision,
        Self::PerceptionStt,
        Self::OutputTts,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AgentPrimary => "agent.primary",
            Self::MemoryExtract => "memory.extract",
            Self::MemoryReflect => "memory.reflect",
            Self::Embedding => "embedding",
            Self::Reranker => "reranker",
            Self::AffectEvaluate => "affect.evaluate",
            Self::CognitiveDecision => "cognitive.decision",
            Self::PerceptionVision => "perception.vision",
            Self::PerceptionStt => "perception.stt",
            Self::OutputTts => "output.tts",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|route| route.as_str() == value)
    }

    /// Environment variable segment for this route, e.g. `AGENT_PRIMARY`.
    pub const fn env_segment(self) -> &'static str {
        match self {
            Self::AgentPrimary => "AGENT_PRIMARY",
            Self::MemoryExtract => "MEMORY_EXTRACT",
            Self::MemoryReflect => "MEMORY_REFLECT",
            Self::Embedding => "EMBEDDING",
            Self::Reranker => "RERANKER",
            Self::AffectEvaluate => "AFFECT_EVALUATE",
            Self::CognitiveDecision => "COGNITIVE_DECISION",
            Self::PerceptionVision => "PERCEPTION_VISION",
            Self::PerceptionStt => "PERCEPTION_STT",
            Self::OutputTts => "OUTPUT_TTS",
        }
    }

    /// Flag segment for this route, e.g. `agent.primary` (the env segment
    /// lower-cased with `_` -> `.` on the first separator only).
    pub fn flag_segment(self) -> String {
        match self {
            Self::AgentPrimary => "agent.primary".to_owned(),
            Self::MemoryExtract => "memory.extract".to_owned(),
            Self::MemoryReflect => "memory.reflect".to_owned(),
            Self::Embedding => "embedding".to_owned(),
            Self::Reranker => "reranker".to_owned(),
            Self::AffectEvaluate => "affect.evaluate".to_owned(),
            Self::CognitiveDecision => "cognitive.decision".to_owned(),
            Self::PerceptionVision => "perception.vision".to_owned(),
            Self::PerceptionStt => "perception.stt".to_owned(),
            Self::OutputTts => "output.tts".to_owned(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Modality {
    Text,
    Audio,
    Image,
    Video,
}

impl Modality {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Text => "text",
            Self::Audio => "audio",
            Self::Image => "image",
            Self::Video => "video",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "text" => Self::Text,
            "audio" => Self::Audio,
            "image" => Self::Image,
            "video" => Self::Video,
            _ => return None,
        })
    }
}

/// Where a route's inference runs. `Remote` is never a silent fallback: it
/// requires `[core] allow_remote_egress = true`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Locality {
    Local,
    Remote,
}

impl Locality {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Remote => "remote",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "local" => Some(Self::Local),
            "remote" => Some(Self::Remote),
            _ => None,
        }
    }
}

/// One §10 inference route at configuration level. Routing/quota enforcement
/// belongs to Task 13; this type only carries the declared policy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RouteConfig {
    pub enabled: bool,
    pub provider: Option<String>,
    pub model: Option<String>,
    pub model_version: Option<String>,
    pub base_url: Option<String>,
    pub context_tokens: Option<u64>,
    pub max_output_tokens: Option<u64>,
    pub modalities: Vec<Modality>,
    pub streaming: bool,
    pub structured_output: bool,
    pub locality: Locality,
    pub concurrency: u64,
    pub deadline_ms: u64,
    pub quota_tokens_per_minute: Option<u64>,
    pub fallback_route: Option<RouteId>,
    pub secret_ref: SecretRef,
}

impl Default for RouteConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            provider: None,
            model: None,
            model_version: None,
            base_url: None,
            context_tokens: None,
            max_output_tokens: None,
            modalities: Vec::new(),
            streaming: false,
            structured_output: false,
            locality: Locality::Local,
            concurrency: 1,
            deadline_ms: 30_000,
            quota_tokens_per_minute: None,
            fallback_route: None,
            secret_ref: SecretRef::Unavailable,
        }
    }
}

impl RouteConfig {
    /// A route only counts as enabled when it was declared enabled *and* a
    /// usable secret reference is present. A provider without a secret ref
    /// is never silently enabled.
    pub fn is_enabled(&self) -> bool {
        self.enabled && !matches!(self.secret_ref, SecretRef::Unavailable)
    }

    pub(super) fn validate(&self, route: RouteId) -> Result<(), ConfigError> {
        let name = route.as_str();
        if self.concurrency == 0 {
            return Err(ConfigError::InvalidLimit(format!(
                "route {name}: concurrency must be at least 1"
            )));
        }
        if self.deadline_ms == 0 {
            return Err(ConfigError::InvalidLimit(format!(
                "route {name}: deadline_ms must be at least 1"
            )));
        }
        if self.context_tokens == Some(0) {
            return Err(ConfigError::InvalidLimit(format!(
                "route {name}: context_tokens must be at least 1 when set"
            )));
        }
        if self.max_output_tokens == Some(0) {
            return Err(ConfigError::InvalidLimit(format!(
                "route {name}: max_output_tokens must be at least 1 when set"
            )));
        }
        if self.quota_tokens_per_minute == Some(0) {
            return Err(ConfigError::InvalidLimit(format!(
                "route {name}: quota_tokens_per_minute must be at least 1 when set"
            )));
        }
        if let (Some(context), Some(output)) = (self.context_tokens, self.max_output_tokens)
            && output > context
        {
            return Err(ConfigError::InvalidLimit(format!(
                "route {name}: max_output_tokens ({output}) exceeds context_tokens ({context})"
            )));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EngineConfig {
    pub routes: BTreeMap<RouteId, RouteConfig>,
}

impl EngineConfig {
    pub fn route(&self, route: RouteId) -> &RouteConfig {
        &self.routes[&route]
    }
}
