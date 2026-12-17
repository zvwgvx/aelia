//! Typed, layered application configuration (Task 6).
//!
//! `aelia-domain` is pure: it owns the schema, its validation rules and the
//! layering policy, but performs no I/O. TOML parsing (and the fail-closed
//! file read) live in the app composition root (`apps/aelia/src/settings.rs`)
//! which feeds this module plain text / key-value maps. Nothing here reads
//! the process environment or a `.env` file.
//!
//! Precedence: defaults -> selected file -> declared env -> explicit flags.
//! The config file may contain `SecretRef`s only (`env:NAME`, `file:path`, or `json-env:/path#NAME`);
//! a literal secret anywhere (file, env override or flag) is rejected with
//! [`ConfigError::SecretMustBeRef`] and the value is never echoed back.

use crate::{
    AllowedScope, ConversationKind, EntityId, PerceptionConfig, Platform, PlatformConfig,
    SecretRef, valid_perception_id,
};
use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;

/// Hard cap enforced by the app file loader before any parsing happens.
pub const MAX_CONFIG_BYTES: usize = 65_536;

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

    fn validate(&self, route: RouteId) -> Result<(), ConfigError> {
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
pub struct CoreConfig {
    pub entity_id: EntityId,
    pub state_dir: PathBuf,
    pub allow_remote_egress: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StorageConfig {
    pub records_high: u64,
    pub records_low: u64,
    pub bytes_high: u64,
    pub bytes_low: u64,
    pub free_bytes_min: u64,
    pub free_bytes_resume: u64,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            records_high: 1_000_000,
            records_low: 800_000,
            bytes_high: 1 << 30,
            bytes_low: 768 << 20,
            free_bytes_min: 64 << 20,
            free_bytes_resume: 128 << 20,
        }
    }
}

impl StorageConfig {
    pub fn validate(self) -> Result<(), ConfigError> {
        if self.records_low == 0
            || self.records_low >= self.records_high
            || self.bytes_low == 0
            || self.bytes_low >= self.bytes_high
            || self.free_bytes_min == 0
            || self.free_bytes_min >= self.free_bytes_resume
        {
            return Err(ConfigError::InvalidLimit(
                "storage requires 0 < records_low < records_high, 0 < bytes_low < bytes_high, and 0 < free_bytes_min < free_bytes_resume".into(),
            ));
        }
        Ok(())
    }

    fn fields(&mut self) -> [(&'static str, &'static str, &mut u64); 6] {
        [
            (
                "records_high",
                "AELIA_STORAGE_RECORDS_HIGH",
                &mut self.records_high,
            ),
            (
                "records_low",
                "AELIA_STORAGE_RECORDS_LOW",
                &mut self.records_low,
            ),
            (
                "bytes_high",
                "AELIA_STORAGE_BYTES_HIGH",
                &mut self.bytes_high,
            ),
            ("bytes_low", "AELIA_STORAGE_BYTES_LOW", &mut self.bytes_low),
            (
                "free_bytes_min",
                "AELIA_STORAGE_FREE_BYTES_MIN",
                &mut self.free_bytes_min,
            ),
            (
                "free_bytes_resume",
                "AELIA_STORAGE_FREE_BYTES_RESUME",
                &mut self.free_bytes_resume,
            ),
        ]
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

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IdentityConfig {
    pub persona_revision_policy: String,
}

impl Default for IdentityConfig {
    fn default() -> Self {
        Self {
            persona_revision_policy: "protected_pending_review".to_owned(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct ParticipationConfig {
    pub quiet_window_ms: u64,
}

/// The `[cognition]` section of the file config. Interest topics are plain
/// strings here; the app maps them to the domain `Interest` type when
/// building the dynamics config (Task 7), keeping this layer free of
/// dynamics semantics.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct CognitionSectionConfig {
    pub interests: Vec<String>,
    pub decision_public_topics: Vec<String>,
    pub attention_salience_threshold: u64,
    pub decision_policy: DecisionPolicy,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DecisionPolicy {
    pub affect_min_intensity_percent: u64,
    pub affect_min_significance_percent: u64,
    pub substantive_topic_percent: u64,
    pub boolean_acceptance_percent: u64,
}

impl Default for DecisionPolicy {
    fn default() -> Self {
        Self {
            affect_min_intensity_percent: 50,
            affect_min_significance_percent: 33,
            substantive_topic_percent: 50,
            boolean_acceptance_percent: 50,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HindsightRouteConfig {
    pub enabled: bool,
    pub base_url: Option<String>,
    pub bank_id: Option<String>,
    pub secret_ref: SecretRef,
}

impl Default for HindsightRouteConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            base_url: None,
            bank_id: None,
            secret_ref: SecretRef::Unavailable,
        }
    }
}

impl HindsightRouteConfig {
    pub fn is_enabled(&self) -> bool {
        self.enabled && !matches!(self.secret_ref, SecretRef::Unavailable)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct MemoryConfig {
    pub hindsight: HindsightRouteConfig,
}

impl MemoryConfig {
    pub fn hindsight_bank_id(&self) -> Option<&str> {
        self.hindsight.bank_id.as_deref()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct ActionsConfig {
    pub require_grant_for_external_effects: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct EmbodimentConfig {
    pub endpoint: Option<String>,
}

/// The full typed configuration. Sections mirror the TOML tables
/// `[core] [engine] [identity] [participation] [cognition] [memory]
/// [actions] [embodiment]`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AppConfig {
    pub core: CoreConfig,
    pub storage: StorageConfig,
    pub engine: EngineConfig,
    pub identity: IdentityConfig,
    pub participation: ParticipationConfig,
    pub cognition: CognitionSectionConfig,
    pub memory: MemoryConfig,
    pub perception: PerceptionConfig,
    pub actions: ActionsConfig,
    pub embodiment: EmbodimentConfig,
}

impl AppConfig {
    /// Build the effective config from the four layers. `file_text` is the
    /// already-read content of the selected config file (if any); `env` and
    /// `flags` are plain maps so callers/tests never mutate process env.
    /// `state_dir`/`entity_id` are the composition-root-required core values
    /// the caller always supplies (from its own flag parsing), used only
    /// when no layer overrides them.
    pub fn load_layered(
        defaults_state_dir: PathBuf,
        defaults_entity_id: &str,
        file_text: Option<&str>,
        env: &BTreeMap<String, String>,
        flags: &BTreeMap<String, String>,
    ) -> Result<Self, ConfigError> {
        let mut config = AppConfig {
            core: CoreConfig {
                entity_id: EntityId::new(defaults_entity_id),
                state_dir: defaults_state_dir,
                allow_remote_egress: false,
            },
            storage: StorageConfig::default(),
            engine: EngineConfig {
                routes: RouteId::ALL
                    .into_iter()
                    .map(|route| (route, RouteConfig::default()))
                    .collect(),
            },
            identity: IdentityConfig::default(),
            participation: ParticipationConfig::default(),
            cognition: CognitionSectionConfig::default(),
            memory: MemoryConfig::default(),
            perception: PerceptionConfig::default(),
            actions: ActionsConfig {
                // Fail closed: external effects need a current grant unless
                // the operator explicitly declares otherwise.
                require_grant_for_external_effects: true,
            },
            embodiment: EmbodimentConfig::default(),
        };
        if let Some(text) = file_text {
            config.apply_file_text(text)?;
        }
        config.apply_env(env)?;
        config.apply_flags(flags)?;
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<(), ConfigError> {
        if self.core.entity_id.as_str().trim().is_empty() {
            return Err(ConfigError::InvalidLimit(
                "core.entity_id must not be empty".to_owned(),
            ));
        }
        if self.core.state_dir.as_os_str().is_empty() {
            return Err(ConfigError::InvalidLimit(
                "core.state_dir must not be empty".to_owned(),
            ));
        }
        self.storage.validate()?;
        let decision = self.cognition.decision_policy;
        if [
            decision.affect_min_intensity_percent,
            decision.affect_min_significance_percent,
            decision.substantive_topic_percent,
            decision.boolean_acceptance_percent,
        ]
        .into_iter()
        .any(|percent| percent > 100)
        {
            return Err(ConfigError::InvalidLimit(
                "cognition decision thresholds must be percentages in 0..=100".into(),
            ));
        }
        if self.cognition.attention_salience_threshold > 100
            || self.cognition.interests.len() > 64
            || self
                .cognition
                .interests
                .iter()
                .any(|topic| topic.trim().is_empty() || topic.len() > 128)
        {
            return Err(ConfigError::InvalidLimit(
                "invalid cognition interests or salience percentage".to_owned(),
            ));
        }
        if self
            .cognition
            .decision_public_topics
            .iter()
            .enumerate()
            .any(|(i, topic)| {
                !self.cognition.interests.contains(topic)
                    || self.cognition.decision_public_topics[..i].contains(topic)
            })
        {
            return Err(ConfigError::InvalidLimit(
                "cognition.decision_public_topics must be distinct declared public interests"
                    .to_owned(),
            ));
        }
        for (route, route_config) in &self.engine.routes {
            route_config.validate(*route)?;
            if route_config.locality == Locality::Remote && !self.core.allow_remote_egress {
                return Err(ConfigError::RemoteEgressNotAllowed(format!(
                    "route {} declares locality = \"remote\" but core.allow_remote_egress is false",
                    route.as_str()
                )));
            }
            if let Some(fallback) = route_config.fallback_route
                && fallback == *route
            {
                return Err(ConfigError::InvalidLimit(format!(
                    "route {} must not fall back to itself",
                    route.as_str()
                )));
            }
        }
        Ok(())
    }

    /// Effective non-secret configuration, safe to print at startup. Secret
    /// references are shown as references (`env:NAME`); resolved values are
    /// never present in this type, so they cannot leak here.
    pub fn redacted_display(&self) -> String {
        let mut out = String::new();
        out.push_str("[core]\n");
        out.push_str(&format!("entity_id = {}\n", self.core.entity_id.as_str()));
        out.push_str(&format!("state_dir = {}\n", self.core.state_dir.display()));
        out.push_str(&format!(
            "allow_remote_egress = {}\n",
            self.core.allow_remote_egress
        ));
        let mut storage = self.storage;
        out.push_str("[storage]\n");
        for (key, _, value) in storage.fields() {
            out.push_str(&format!("{key} = {value}\n"));
        }
        out.push_str("[engine]\n");
        for (route, route_config) in &self.engine.routes {
            out.push_str(&format!(
                "route {} enabled={} provider={} model={} version={} base_url={} context_tokens={} max_output_tokens={} modalities={} streaming={} structured_output={} locality={} concurrency={} deadline_ms={} quota_tokens_per_minute={} fallback_route={} api_key_ref={}\n",
                route.as_str(),
                route_config.is_enabled(),
                route_config.provider.as_deref().unwrap_or("-"),
                route_config.model.as_deref().unwrap_or("-"),
                route_config.model_version.as_deref().unwrap_or("-"),
                route_config.base_url.as_deref().unwrap_or("-"),
                route_config
                    .context_tokens
                    .map_or("-".to_owned(), |v| v.to_string()),
                route_config
                    .max_output_tokens
                    .map_or("-".to_owned(), |v| v.to_string()),
                if route_config.modalities.is_empty() {
                    "-".to_owned()
                } else {
                    route_config
                        .modalities
                        .iter()
                        .map(|m| m.as_str())
                        .collect::<Vec<_>>()
                        .join(",")
                },
                route_config.streaming,
                route_config.structured_output,
                route_config.locality.as_str(),
                route_config.concurrency,
                route_config.deadline_ms,
                route_config
                    .quota_tokens_per_minute
                    .map_or("-".to_owned(), |v| v.to_string()),
                route_config.fallback_route.map_or("-", |r| r.as_str()),
                route_config.secret_ref,
            ));
        }
        out.push_str("[identity]\n");
        out.push_str(&format!(
            "persona_revision_policy = {}\n",
            self.identity.persona_revision_policy
        ));
        out.push_str("[participation]\n");
        out.push_str(&format!(
            "quiet_window_ms = {}\n",
            self.participation.quiet_window_ms
        ));
        out.push_str("[cognition]\n");
        out.push_str(&format!(
            "attention_salience_threshold = {}\n",
            self.cognition.attention_salience_threshold
        ));
        out.push_str(&format!(
            "interests = {}\n",
            self.cognition.interests.join(",")
        ));
        out.push_str("[memory]\n");
        out.push_str(&format!(
            "hindsight.enabled = {} base_url = {} bank_id = {} api_key_ref = {}\n",
            self.memory.hindsight.is_enabled(),
            self.memory.hindsight.base_url.as_deref().unwrap_or("-"),
            self.memory.hindsight.bank_id.as_deref().unwrap_or("-"),
            self.memory.hindsight.secret_ref,
        ));
        out.push_str("[actions]\n");
        out.push_str(&format!(
            "require_grant_for_external_effects = {}\n",
            self.actions.require_grant_for_external_effects
        ));
        out.push_str("[embodiment]\n");
        out.push_str(&format!(
            "endpoint = {}\n",
            self.embodiment.endpoint.as_deref().unwrap_or("-")
        ));
        out
    }

    // -- layer application -------------------------------------------------

    fn apply_file_text(&mut self, text: &str) -> Result<(), ConfigError> {
        let parsed: toml::Table =
            toml::from_str(text).map_err(|e| ConfigError::Parse(format!("invalid TOML: {e}")))?;
        let root = &parsed;
        for key in root.iter().map(|(k, _)| k) {
            match key.as_str() {
                "entity_id" | "state_dir" | "core" | "engine" | "identity" | "participation"
                | "cognition" | "memory" | "perception" | "actions" | "embodiment" | "storage" => {}
                other => return Err(ConfigError::UnknownKey(other.to_owned())),
            }
        }
        // Legacy flat bootstrap keys (kept for the existing example/tests).
        if let Some(value) = root.get("entity_id") {
            self.core.entity_id = EntityId::new(as_string(value, "entity_id")?);
        }
        if let Some(value) = root.get("state_dir") {
            self.core.state_dir = PathBuf::from(as_string(value, "state_dir")?);
        }
        if let Some(table) = root.get("core") {
            let table = as_table(table, "core")?;
            reject_unknown(
                table,
                "core",
                &["entity_id", "state_dir", "allow_remote_egress"],
            )?;
            if let Some(value) = table.get("entity_id") {
                self.core.entity_id = EntityId::new(as_string(value, "core.entity_id")?);
            }
            if let Some(value) = table.get("state_dir") {
                self.core.state_dir = PathBuf::from(as_string(value, "core.state_dir")?);
            }
            if let Some(value) = table.get("allow_remote_egress") {
                self.core.allow_remote_egress = as_bool(value, "core.allow_remote_egress")?;
            }
        }
        if let Some(table) = root.get("storage") {
            let table = as_table(table, "storage")?;
            let fields = self.storage.fields();
            reject_unknown(table, "storage", &fields.each_ref().map(|field| field.0))?;
            for (key, _, limit) in fields {
                if let Some(value) = table.get(key) {
                    *limit = as_u64(value, &format!("storage.{key}"))?;
                }
            }
        }
        if let Some(table) = root.get("engine") {
            let table = as_table(table, "engine")?;
            reject_unknown(table, "engine", &["routes"])?;
            if let Some(routes) = table.get("routes") {
                let routes = as_table(routes, "engine.routes")?;
                for (name, value) in routes.iter() {
                    let Some(route_id) = RouteId::parse(name) else {
                        return Err(ConfigError::UnknownRoute(name.to_owned()));
                    };
                    let route_table = as_table(value, &format!("engine.routes.{name}"))?;
                    self.apply_route_table(route_id, route_table)?;
                }
            }
        }
        if let Some(table) = root.get("identity") {
            let table = as_table(table, "identity")?;
            reject_unknown(table, "identity", &["persona_revision_policy"])?;
            if let Some(value) = table.get("persona_revision_policy") {
                self.identity.persona_revision_policy =
                    as_string(value, "identity.persona_revision_policy")?;
            }
        }
        if let Some(table) = root.get("participation") {
            let table = as_table(table, "participation")?;
            reject_unknown(table, "participation", &["quiet_window_ms"])?;
            if let Some(value) = table.get("quiet_window_ms") {
                self.participation.quiet_window_ms =
                    as_u64(value, "participation.quiet_window_ms")?;
            }
        }
        if let Some(table) = root.get("cognition") {
            let table = as_table(table, "cognition")?;
            reject_unknown(
                table,
                "cognition",
                &[
                    "interests",
                    "attention_salience_threshold",
                    "decision_public_topics",
                    "decision_policy",
                ],
            )?;
            if let Some(value) = table.get("decision_policy") {
                let path = "cognition.decision_policy";
                let policy = as_table(value, path)?;
                let current = &mut self.cognition.decision_policy;
                let fields = [
                    (
                        "affect_min_intensity_percent",
                        &mut current.affect_min_intensity_percent,
                    ),
                    (
                        "affect_min_significance_percent",
                        &mut current.affect_min_significance_percent,
                    ),
                    (
                        "substantive_topic_percent",
                        &mut current.substantive_topic_percent,
                    ),
                    (
                        "boolean_acceptance_percent",
                        &mut current.boolean_acceptance_percent,
                    ),
                ];
                reject_unknown(policy, path, &fields.each_ref().map(|(name, _)| *name))?;
                for (name, slot) in fields {
                    if let Some(value) = policy.get(name) {
                        *slot = as_u64(value, &format!("{path}.{name}"))?;
                    }
                }
            }
            if let Some(value) = table.get("decision_public_topics") {
                self.cognition.decision_public_topics =
                    as_string_list(value, "cognition.decision_public_topics")?;
            }
            if let Some(value) = table.get("interests") {
                self.cognition.interests = as_string_list(value, "cognition.interests")?;
            }
            if let Some(value) = table.get("attention_salience_threshold") {
                self.cognition.attention_salience_threshold =
                    as_u64(value, "cognition.attention_salience_threshold")?;
            }
        }
        if let Some(table) = root.get("memory") {
            let table = as_table(table, "memory")?;
            reject_unknown(table, "memory", &["hindsight"])?;
            if let Some(value) = table.get("hindsight") {
                let hindsight = as_table(value, "memory.hindsight")?;
                reject_unknown(
                    hindsight,
                    "memory.hindsight",
                    &["enabled", "base_url", "bank_id", "api_key_ref"],
                )?;
                if let Some(v) = hindsight.get("enabled") {
                    self.memory.hindsight.enabled = as_bool(v, "memory.hindsight.enabled")?;
                }
                if let Some(v) = hindsight.get("base_url") {
                    self.memory.hindsight.base_url =
                        Some(as_string(v, "memory.hindsight.base_url")?);
                }
                if let Some(v) = hindsight.get("bank_id") {
                    self.memory.hindsight.bank_id = Some(as_string(v, "memory.hindsight.bank_id")?);
                }
                if let Some(v) = hindsight.get("api_key_ref") {
                    self.memory.hindsight.secret_ref =
                        parse_secret_ref(&as_string(v, "memory.hindsight.api_key_ref")?)?;
                }
            }
        }
        if let Some(table) = root.get("perception") {
            self.apply_perception_table(as_table(table, "perception")?)?;
        }
        if let Some(table) = root.get("actions") {
            let table = as_table(table, "actions")?;
            reject_unknown(table, "actions", &["require_grant_for_external_effects"])?;
            if let Some(value) = table.get("require_grant_for_external_effects") {
                self.actions.require_grant_for_external_effects =
                    as_bool(value, "actions.require_grant_for_external_effects")?;
            }
        }
        if let Some(table) = root.get("embodiment") {
            let table = as_table(table, "embodiment")?;
            reject_unknown(table, "embodiment", &["endpoint"])?;
            if let Some(value) = table.get("endpoint") {
                self.embodiment.endpoint = Some(as_string(value, "embodiment.endpoint")?);
            }
        }
        Ok(())
    }

    fn apply_perception_table(
        &mut self,
        table: &toml::map::Map<String, toml::Value>,
    ) -> Result<(), ConfigError> {
        reject_unknown(table, "perception", &["adapters"])?;
        let Some(value) = table.get("adapters") else {
            return Ok(());
        };
        let entries = value.as_array().ok_or_else(|| {
            ConfigError::InvalidValue("perception.adapters: expected an array".to_owned())
        })?;
        if entries.len() > 64 {
            return Err(ConfigError::InvalidLimit(
                "too many perception adapters".to_owned(),
            ));
        }
        let mut adapters: Vec<PlatformConfig> = Vec::new();
        for entry in entries {
            let item = as_table(entry, "perception.adapters")?;
            reject_unknown(
                item,
                "perception.adapters",
                &[
                    "platform",
                    "account",
                    "enabled",
                    "secret_ref",
                    "allowed_scopes",
                ],
            )?;
            let platform = item
                .get("platform")
                .and_then(toml::Value::as_str)
                .and_then(Platform::parse)
                .ok_or_else(|| {
                    ConfigError::InvalidValue("invalid perception platform".to_owned())
                })?;
            let account = item
                .get("account")
                .and_then(toml::Value::as_str)
                .filter(|value| valid_perception_id(value))
                .ok_or_else(|| ConfigError::InvalidValue("invalid perception account".to_owned()))?
                .to_owned();
            let enabled = item
                .get("enabled")
                .map(|value| as_bool(value, "perception.adapters.enabled"))
                .transpose()?
                .unwrap_or(false);
            let secret_ref = item
                .get("secret_ref")
                .map(|value| {
                    as_string(value, "perception.adapters.secret_ref")
                        .and_then(|value| parse_secret_ref(&value))
                })
                .transpose()?
                .unwrap_or(SecretRef::Unavailable);
            let valid_ref = match &secret_ref {
                SecretRef::Env(name) => {
                    let mut bytes = name.bytes();
                    bytes
                        .next()
                        .is_some_and(|byte| byte.is_ascii_alphabetic() || byte == b'_')
                        && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
                }
                SecretRef::File(path) => {
                    std::path::Path::new(path).is_absolute() && !path.chars().any(char::is_control)
                }
                SecretRef::JsonEnv { .. } => true,
                SecretRef::Unavailable => !enabled,
            };
            if !valid_ref {
                return Err(ConfigError::SecretMustBeRef);
            }
            if adapters
                .iter()
                .any(|adapter| adapter.platform == platform && adapter.account == account)
            {
                return Err(ConfigError::InvalidValue(
                    "duplicate perception adapter".to_owned(),
                ));
            }
            let mut allowed_scopes = Vec::new();
            if let Some(scopes) = item.get("allowed_scopes") {
                let scopes = scopes.as_array().ok_or_else(|| {
                    ConfigError::InvalidValue(
                        "perception.adapters.allowed_scopes: expected an array".to_owned(),
                    )
                })?;
                if scopes.len() > 1024 {
                    return Err(ConfigError::InvalidLimit(
                        "too many allowed scopes".to_owned(),
                    ));
                }
                for scope in scopes {
                    let scope = as_table(scope, "perception.adapters.allowed_scopes")?;
                    reject_unknown(
                        scope,
                        "perception.adapters.allowed_scopes",
                        &[
                            "conversation_kind",
                            "conversation_id",
                            "thread_id",
                            "observe",
                            "reply",
                        ],
                    )?;
                    let kind = scope
                        .get("conversation_kind")
                        .and_then(toml::Value::as_str)
                        .and_then(ConversationKind::parse)
                        .ok_or_else(|| {
                            ConfigError::InvalidValue("invalid conversation kind".to_owned())
                        })?;
                    let conversation = scope
                        .get("conversation_id")
                        .and_then(toml::Value::as_str)
                        .filter(|value| valid_perception_id(value))
                        .ok_or_else(|| {
                            ConfigError::InvalidValue("invalid conversation id".to_owned())
                        })?
                        .to_owned();
                    let thread = scope
                        .get("thread_id")
                        .map(|value| {
                            as_string(value, "perception.adapters.allowed_scopes.thread_id")
                        })
                        .transpose()?;
                    if thread
                        .as_deref()
                        .is_some_and(|value| !valid_perception_id(value))
                    {
                        return Err(ConfigError::InvalidValue("invalid thread id".to_owned()));
                    }
                    let observe = scope
                        .get("observe")
                        .map(|value| as_bool(value, "perception.adapters.allowed_scopes.observe"))
                        .transpose()?
                        .unwrap_or(false);
                    let reply = scope
                        .get("reply")
                        .map(|value| as_bool(value, "perception.adapters.allowed_scopes.reply"))
                        .transpose()?
                        .unwrap_or(false);
                    if reply && !observe {
                        return Err(ConfigError::InvalidValue(
                            "reply requires observe".to_owned(),
                        ));
                    }
                    if allowed_scopes.iter().any(|rule: &AllowedScope| {
                        rule.kind == kind
                            && rule.conversation == conversation
                            && rule.thread == thread
                    }) {
                        return Err(ConfigError::InvalidValue(
                            "duplicate allowed scope".to_owned(),
                        ));
                    }
                    allowed_scopes.push(AllowedScope {
                        kind,
                        conversation,
                        thread,
                        observe,
                        reply,
                    });
                }
            }
            adapters.push(PlatformConfig {
                platform,
                account,
                enabled,
                secret_ref,
                allowed_scopes,
            });
        }
        self.perception.adapters = adapters;
        Ok(())
    }

    fn apply_route_table(
        &mut self,
        route_id: RouteId,
        table: &toml::map::Map<String, toml::Value>,
    ) -> Result<(), ConfigError> {
        const FIELDS: &[&str] = &[
            "enabled",
            "provider",
            "model",
            "model_version",
            "base_url",
            "context_tokens",
            "max_output_tokens",
            "modalities",
            "streaming",
            "structured_output",
            "locality",
            "concurrency",
            "deadline_ms",
            "quota_tokens_per_minute",
            "fallback_route",
            "api_key_ref",
            "api_key",
            "secret",
            "secret_ref",
        ];
        reject_unknown(
            table,
            &format!("engine.routes.{}", route_id.as_str()),
            FIELDS,
        )?;
        let prefix = format!("engine.routes.{}", route_id.as_str());
        let route = self
            .engine
            .routes
            .get_mut(&route_id)
            .expect("all routes present");
        for literal in ["api_key", "secret"] {
            if table.contains_key(literal) {
                return Err(ConfigError::SecretMustBeRef);
            }
        }
        if let Some(value) = table.get("enabled") {
            route.enabled = as_bool(value, &format!("{prefix}.enabled"))?;
        }
        if let Some(value) = table.get("provider") {
            route.provider = Some(as_string(value, &format!("{prefix}.provider"))?);
        }
        if let Some(value) = table.get("model") {
            route.model = Some(as_string(value, &format!("{prefix}.model"))?);
        }
        if let Some(value) = table.get("model_version") {
            route.model_version = Some(as_string(value, &format!("{prefix}.model_version"))?);
        }
        if let Some(value) = table.get("base_url") {
            route.base_url = Some(as_string(value, &format!("{prefix}.base_url"))?);
        }
        if let Some(value) = table.get("context_tokens") {
            route.context_tokens = Some(as_u64(value, &format!("{prefix}.context_tokens"))?);
        }
        if let Some(value) = table.get("max_output_tokens") {
            route.max_output_tokens = Some(as_u64(value, &format!("{prefix}.max_output_tokens"))?);
        }
        if let Some(value) = table.get("modalities") {
            let mut modalities = Vec::new();
            for item in as_string_list(value, &format!("{prefix}.modalities"))? {
                modalities.push(Modality::parse(&item).ok_or_else(|| {
                    ConfigError::InvalidValue(format!(
                        "{prefix}.modalities: unknown modality {item:?}"
                    ))
                })?);
            }
            route.modalities = modalities;
        }
        if let Some(value) = table.get("streaming") {
            route.streaming = as_bool(value, &format!("{prefix}.streaming"))?;
        }
        if let Some(value) = table.get("structured_output") {
            route.structured_output = as_bool(value, &format!("{prefix}.structured_output"))?;
        }
        if let Some(value) = table.get("locality") {
            let raw = as_string(value, &format!("{prefix}.locality"))?;
            route.locality = Locality::parse(&raw).ok_or_else(|| {
                ConfigError::InvalidValue(format!(
                    "{prefix}.locality: expected \"local\" or \"remote\", got {raw:?}"
                ))
            })?;
        }
        if let Some(value) = table.get("concurrency") {
            route.concurrency = as_u64(value, &format!("{prefix}.concurrency"))?;
        }
        if let Some(value) = table.get("deadline_ms") {
            route.deadline_ms = as_u64(value, &format!("{prefix}.deadline_ms"))?;
        }
        if let Some(value) = table.get("quota_tokens_per_minute") {
            route.quota_tokens_per_minute =
                Some(as_u64(value, &format!("{prefix}.quota_tokens_per_minute"))?);
        }
        if let Some(value) = table.get("fallback_route") {
            let raw = as_string(value, &format!("{prefix}.fallback_route"))?;
            route.fallback_route =
                Some(RouteId::parse(&raw).ok_or_else(|| ConfigError::UnknownRoute(raw.clone()))?);
        }
        for key in ["api_key_ref", "secret_ref"] {
            if let Some(value) = table.get(key) {
                route.secret_ref =
                    parse_secret_ref(&as_string(value, &format!("{prefix}.{key}"))?)?;
            }
        }
        Ok(())
    }

    fn apply_env(&mut self, env: &BTreeMap<String, String>) -> Result<(), ConfigError> {
        let get = |key: &str| env.get(key).filter(|v| !v.is_empty());
        if let Some(value) = get("AELIA_ENTITY_ID") {
            self.core.entity_id = EntityId::new(value.clone());
        }
        if let Some(value) = get("AELIA_STATE_DIR") {
            self.core.state_dir = PathBuf::from(value);
        }
        if let Some(value) = get("AELIA_ALLOW_REMOTE_EGRESS") {
            self.core.allow_remote_egress = parse_bool(value, "AELIA_ALLOW_REMOTE_EGRESS")?;
        }
        for (_, key, limit) in self.storage.fields() {
            if let Some(value) = get(key) {
                *limit = parse_u64(value, key)?;
            }
        }
        for route_id in RouteId::ALL {
            let base = format!("AELIA_ENGINE_{}_", route_id.env_segment());
            let route = self
                .engine
                .routes
                .get_mut(&route_id)
                .expect("all routes present");
            let prefix = format!("engine.routes.{}", route_id.as_str());
            if let Some(value) = get(&format!("{base}ENABLED")) {
                route.enabled = parse_bool(value, &format!("{base}ENABLED"))?;
            }
            if let Some(value) = get(&format!("{base}PROVIDER")) {
                route.provider = Some(value.clone());
            }
            if let Some(value) = get(&format!("{base}MODEL")) {
                route.model = Some(value.clone());
            }
            if let Some(value) = get(&format!("{base}MODEL_VERSION")) {
                route.model_version = Some(value.clone());
            }
            if let Some(value) = get(&format!("{base}BASE_URL")) {
                route.base_url = Some(value.clone());
            }
            if let Some(value) = get(&format!("{base}CONTEXT_TOKENS")) {
                route.context_tokens = Some(parse_u64(value, &format!("{base}CONTEXT_TOKENS"))?);
            }
            if let Some(value) = get(&format!("{base}MAX_OUTPUT_TOKENS")) {
                route.max_output_tokens =
                    Some(parse_u64(value, &format!("{base}MAX_OUTPUT_TOKENS"))?);
            }
            if let Some(value) = get(&format!("{base}MODALITIES")) {
                let mut modalities = Vec::new();
                for item in value.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                    modalities.push(Modality::parse(item).ok_or_else(|| {
                        ConfigError::InvalidValue(format!(
                            "{prefix}.modalities: unknown modality {item:?}"
                        ))
                    })?);
                }
                route.modalities = modalities;
            }
            if let Some(value) = get(&format!("{base}STREAMING")) {
                route.streaming = parse_bool(value, &format!("{base}STREAMING"))?;
            }
            if let Some(value) = get(&format!("{base}STRUCTURED_OUTPUT")) {
                route.structured_output = parse_bool(value, &format!("{base}STRUCTURED_OUTPUT"))?;
            }
            if let Some(value) = get(&format!("{base}LOCALITY")) {
                route.locality = Locality::parse(value).ok_or_else(|| {
                    ConfigError::InvalidValue(format!(
                        "{prefix}.locality: expected \"local\" or \"remote\", got {value:?}"
                    ))
                })?;
            }
            if let Some(value) = get(&format!("{base}CONCURRENCY")) {
                route.concurrency = parse_u64(value, &format!("{base}CONCURRENCY"))?;
            }
            if let Some(value) = get(&format!("{base}DEADLINE_MS")) {
                route.deadline_ms = parse_u64(value, &format!("{base}DEADLINE_MS"))?;
            }
            if let Some(value) = get(&format!("{base}QUOTA_TOKENS_PER_MINUTE")) {
                route.quota_tokens_per_minute =
                    Some(parse_u64(value, &format!("{base}QUOTA_TOKENS_PER_MINUTE"))?);
            }
            if let Some(value) = get(&format!("{base}FALLBACK_ROUTE")) {
                route.fallback_route = Some(
                    RouteId::parse(value)
                        .ok_or_else(|| ConfigError::UnknownRoute(value.clone()))?,
                );
            }
            if let Some(value) = get(&format!("{base}API_KEY_REF")) {
                route.secret_ref = parse_secret_ref(value)?;
            }
        }
        if let Some(value) = get("AELIA_MEMORY_HINDSIGHT_ENABLED") {
            self.memory.hindsight.enabled = parse_bool(value, "AELIA_MEMORY_HINDSIGHT_ENABLED")?;
        }
        if let Some(value) = get("AELIA_MEMORY_HINDSIGHT_BASE_URL") {
            self.memory.hindsight.base_url = Some(value.clone());
        }
        if let Some(value) = get("AELIA_MEMORY_HINDSIGHT_BANK_ID") {
            self.memory.hindsight.bank_id = Some(value.clone());
        }
        if let Some(value) = get("AELIA_MEMORY_HINDSIGHT_API_KEY_REF") {
            self.memory.hindsight.secret_ref = parse_secret_ref(value)?;
        }
        if let Some(value) = get("AELIA_EMBODIMENT_ENDPOINT") {
            self.embodiment.endpoint = Some(value.clone());
        }
        Ok(())
    }

    fn apply_flags(&mut self, flags: &BTreeMap<String, String>) -> Result<(), ConfigError> {
        // Flags arrive as dotted paths mirroring the TOML schema, e.g.
        // `core.entity_id`, `engine.agent.primary.model`,
        // `memory.hindsight.api_key_ref`.
        let mut unknown: Vec<String> = Vec::new();
        for (key, value) in flags {
            if value.is_empty() {
                continue;
            }
            match key.as_str() {
                "core.entity_id" | "entity_id" => {
                    self.core.entity_id = EntityId::new(value.clone());
                }
                "core.state_dir" | "state_dir" => {
                    self.core.state_dir = PathBuf::from(value);
                }
                "core.allow_remote_egress" => {
                    self.core.allow_remote_egress = parse_bool(value, "core.allow_remote_egress")?;
                }
                "memory.hindsight.enabled" => {
                    self.memory.hindsight.enabled = parse_bool(value, "memory.hindsight.enabled")?;
                }
                "memory.hindsight.base_url" => {
                    self.memory.hindsight.base_url = Some(value.clone());
                }
                "memory.hindsight.bank_id" => {
                    self.memory.hindsight.bank_id = Some(value.clone());
                }
                "memory.hindsight.api_key_ref" => {
                    self.memory.hindsight.secret_ref = parse_secret_ref(value)?;
                }
                "embodiment.endpoint" => {
                    self.embodiment.endpoint = Some(value.clone());
                }
                other => {
                    if let Some(key) = other.strip_prefix("storage.") {
                        if let Some((_, _, limit)) = self
                            .storage
                            .fields()
                            .into_iter()
                            .find(|field| field.0 == key)
                        {
                            *limit = parse_u64(value, other)?;
                        } else {
                            unknown.push(other.to_owned());
                        }
                    } else if let Some(route_config) = self.apply_route_flag(other, value)? {
                        let _ = route_config;
                    } else {
                        unknown.push(other.to_owned());
                    }
                }
            }
        }
        if let Some(first) = unknown.into_iter().next() {
            return Err(ConfigError::UnknownKey(first));
        }
        Ok(())
    }

    fn apply_route_flag(&mut self, key: &str, value: &str) -> Result<Option<RouteId>, ConfigError> {
        let Some(rest) = key.strip_prefix("engine.") else {
            return Ok(None);
        };
        let Some((route_name, field)) = rest.rsplit_once('.') else {
            return Ok(None);
        };
        let Some(route_id) = RouteId::parse(route_name) else {
            return Err(ConfigError::UnknownRoute(route_name.to_owned()));
        };
        let route = self
            .engine
            .routes
            .get_mut(&route_id)
            .expect("all routes present");
        let prefix = format!("engine.routes.{}", route_id.as_str());
        match field {
            "enabled" => route.enabled = parse_bool(value, key)?,
            "provider" => route.provider = Some(value.to_owned()),
            "model" => route.model = Some(value.to_owned()),
            "model_version" => route.model_version = Some(value.to_owned()),
            "base_url" => route.base_url = Some(value.to_owned()),
            "context_tokens" => {
                route.context_tokens = Some(parse_u64(value, key)?);
            }
            "max_output_tokens" => {
                route.max_output_tokens = Some(parse_u64(value, key)?);
            }
            "modalities" => {
                let mut modalities = Vec::new();
                for item in value.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                    modalities.push(Modality::parse(item).ok_or_else(|| {
                        ConfigError::InvalidValue(format!(
                            "{prefix}.modalities: unknown modality {item:?}"
                        ))
                    })?);
                }
                route.modalities = modalities;
            }
            "streaming" => route.streaming = parse_bool(value, key)?,
            "structured_output" => route.structured_output = parse_bool(value, key)?,
            "locality" => {
                route.locality = Locality::parse(value).ok_or_else(|| {
                    ConfigError::InvalidValue(format!(
                        "{prefix}.locality: expected \"local\" or \"remote\", got {value:?}"
                    ))
                })?;
            }
            "concurrency" => route.concurrency = parse_u64(value, key)?,
            "deadline_ms" => route.deadline_ms = parse_u64(value, key)?,
            "quota_tokens_per_minute" => {
                route.quota_tokens_per_minute = Some(parse_u64(value, key)?);
            }
            "fallback_route" => {
                route.fallback_route = Some(
                    RouteId::parse(value)
                        .ok_or_else(|| ConfigError::UnknownRoute(value.to_owned()))?,
                );
            }
            "api_key_ref" | "secret_ref" => {
                route.secret_ref = parse_secret_ref(value)?;
            }
            "api_key" | "secret" => return Err(ConfigError::SecretMustBeRef),
            _ => return Err(ConfigError::UnknownKey(key.to_owned())),
        }
        Ok(Some(route_id))
    }
}

// -- helpers ---------------------------------------------------------------

fn reject_unknown(
    table: &toml::map::Map<String, toml::Value>,
    prefix: &str,
    allowed: &[&str],
) -> Result<(), ConfigError> {
    for key in table.iter().map(|(k, _)| k) {
        if !allowed.contains(&key.as_str()) {
            return Err(ConfigError::UnknownKey(format!("{prefix}.{key}")));
        }
    }
    Ok(())
}

fn as_table<'a>(
    value: &'a toml::Value,
    path: &str,
) -> Result<&'a toml::map::Map<String, toml::Value>, ConfigError> {
    value
        .as_table()
        .ok_or_else(|| ConfigError::InvalidValue(format!("{path}: expected a table")))
}

fn as_string(value: &toml::Value, path: &str) -> Result<String, ConfigError> {
    value
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| ConfigError::InvalidValue(format!("{path}: expected a string")))
}

fn as_bool(value: &toml::Value, path: &str) -> Result<bool, ConfigError> {
    value
        .as_bool()
        .ok_or_else(|| ConfigError::InvalidValue(format!("{path}: expected a boolean")))
}

fn as_u64(value: &toml::Value, path: &str) -> Result<u64, ConfigError> {
    let raw = value
        .as_integer()
        .ok_or_else(|| ConfigError::InvalidValue(format!("{path}: expected an integer")))?;
    u64::try_from(raw)
        .map_err(|_| ConfigError::InvalidValue(format!("{path}: expected a non-negative integer")))
}

fn as_string_list(value: &toml::Value, path: &str) -> Result<Vec<String>, ConfigError> {
    let array = value.as_array().ok_or_else(|| {
        ConfigError::InvalidValue(format!("{path}: expected an array of strings"))
    })?;
    let mut out = Vec::new();
    for item in array {
        out.push(
            item.as_str().map(str::to_owned).ok_or_else(|| {
                ConfigError::InvalidValue(format!("{path}: expected strings only"))
            })?,
        );
    }
    Ok(out)
}

fn parse_bool(value: &str, path: &str) -> Result<bool, ConfigError> {
    match value {
        "1" | "true" | "yes" => Ok(true),
        "0" | "false" | "no" => Ok(false),
        other => Err(ConfigError::InvalidValue(format!(
            "{path}: expected a boolean, got {other:?}"
        ))),
    }
}

fn parse_u64(value: &str, path: &str) -> Result<u64, ConfigError> {
    value
        .parse::<u64>()
        .map_err(|_| ConfigError::InvalidValue(format!("{path}: expected a non-negative integer")))
}

/// Parse a secret reference. Anything else is a literal
/// secret and is rejected without echoing the value.
pub fn parse_secret_ref(value: &str) -> Result<SecretRef, ConfigError> {
    if let Some(spec) = value.strip_prefix("json-env:") {
        let (path, name) = spec.rsplit_once('#').ok_or(ConfigError::SecretMustBeRef)?;
        let mut bytes = name.bytes();
        if !std::path::Path::new(path).is_absolute()
            || path.chars().any(char::is_control)
            || !bytes
                .next()
                .is_some_and(|byte| byte.is_ascii_alphabetic() || byte == b'_')
            || !bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        {
            return Err(ConfigError::SecretMustBeRef);
        }
        return Ok(SecretRef::JsonEnv {
            path: path.to_owned(),
            name: name.to_owned(),
        });
    }
    if let Some(name) = value.strip_prefix("env:") {
        if name.is_empty() {
            return Err(ConfigError::SecretMustBeRef);
        }
        return Ok(SecretRef::Env(name.to_owned()));
    }
    if let Some(path) = value.strip_prefix("file:") {
        if path.is_empty() {
            return Err(ConfigError::SecretMustBeRef);
        }
        return Ok(SecretRef::File(path.to_owned()));
    }
    if value == "unavailable" {
        return Ok(SecretRef::Unavailable);
    }
    Err(ConfigError::SecretMustBeRef)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConfigError {
    /// Unknown configuration key (full dotted path).
    UnknownKey(String),
    /// Unknown §10 route id.
    UnknownRoute(String),
    /// A literal secret was supplied where a `SecretRef` is required.
    SecretMustBeRef,
    /// A numeric limit is out of range (zero, overflow, output > context...).
    InvalidLimit(String),
    /// A value has the wrong type or an unrecognised enum literal.
    InvalidValue(String),
    /// A `remote` locality route without `core.allow_remote_egress`.
    RemoteEgressNotAllowed(String),
    /// The config file is a symlink; fail closed.
    ConfigSymlink,
    /// The config file exceeds [`MAX_CONFIG_BYTES`].
    ConfigTooLarge { limit: usize },
    /// The config file cannot be read/inspected.
    ConfigUnreadable(String),
    /// Malformed TOML or schema violation reported by the parser.
    Parse(String),
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownKey(path) => write!(f, "unknown configuration key: {path}"),
            Self::UnknownRoute(route) => write!(f, "unknown inference route: {route}"),
            Self::SecretMustBeRef => {
                write!(
                    f,
                    "secret must be a reference (env:NAME, file:path, or json-env:/path#NAME), not a literal value"
                )
            }
            Self::InvalidLimit(message) => write!(f, "invalid config limit: {message}"),
            Self::InvalidValue(message) => write!(f, "invalid config value: {message}"),
            Self::RemoteEgressNotAllowed(message) => {
                write!(f, "remote egress not allowed: {message}")
            }
            Self::ConfigSymlink => write!(f, "config file must not be a symlink"),
            Self::ConfigTooLarge { limit } => {
                write!(f, "config file exceeds the {limit} byte limit")
            }
            Self::ConfigUnreadable(message) => write!(f, "cannot read config: {message}"),
            Self::Parse(message) => write!(f, "invalid config: {message}"),
        }
    }
}

impl std::error::Error for ConfigError {}
