use super::{ConfigError, EngineConfig};
use crate::{EntityId, MemoryBinding, PerceptionConfig, SecretRef, valid_perception_id};
use std::path::PathBuf;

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

    pub(super) fn fields(&mut self) -> [(&'static str, &'static str, &mut u64); 6] {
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
    pub substantive_topic_percent: u64,
    pub boolean_acceptance_percent: u64,
}

impl Default for DecisionPolicy {
    fn default() -> Self {
        Self {
            affect_min_intensity_percent: 50,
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
    pub scoped_banks: Vec<String>,
    pub secret_ref: SecretRef,
}

impl Default for HindsightRouteConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            base_url: None,
            bank_id: None,
            scoped_banks: Vec::new(),
            secret_ref: SecretRef::Unavailable,
        }
    }
}

impl HindsightRouteConfig {
    pub const MAX_BANKS: usize = 64;

    pub fn is_enabled(&self) -> bool {
        self.enabled && !matches!(self.secret_ref, SecretRef::Unavailable)
    }

    pub fn includes_binding(&self, binding: &MemoryBinding) -> bool {
        if binding.conversation.is_some() {
            self.scoped_banks.contains(&binding.bank)
        } else {
            self.bank_id.as_deref() == Some(binding.bank.as_str())
        }
    }

    pub(super) fn validate(&self) -> Result<(), ConfigError> {
        if self.scoped_banks.len() + usize::from(self.bank_id.is_some()) > Self::MAX_BANKS
            || self
                .bank_id
                .as_deref()
                .is_some_and(|id| !valid_perception_id(id))
            || self.scoped_banks.iter().enumerate().any(|(i, bank)| {
                !valid_perception_id(bank)
                    || self.bank_id.as_ref() == Some(bank)
                    || self.scoped_banks[..i].contains(bank)
            })
        {
            return Err(ConfigError::InvalidLimit(
                "Hindsight bank IDs must be valid, distinct and limited to 64".into(),
            ));
        }
        if self.enabled && !self.scoped_banks.is_empty() && !self.is_enabled() {
            return Err(ConfigError::InvalidValue(
                "enabled scoped Hindsight banks require a secret reference".into(),
            ));
        }
        Ok(())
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
