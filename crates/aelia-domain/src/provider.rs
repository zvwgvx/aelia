use crate::{AttemptRef, EntityId};
use std::fmt;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SecretRef {
    Env(String),
    File(String),
    JsonEnv { path: String, name: String },
    Unavailable,
}

impl SecretRef {
    pub fn env(name: &str) -> Self {
        Self::Env(name.to_owned())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InferenceRoute {
    pub base_url: String,
    pub model: String,
    pub secret_ref: SecretRef,
    pub max_output_tokens: u32,
}

impl fmt::Display for SecretRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Env(name) => write!(f, "env:{name}"),
            Self::File(path) => write!(f, "file:{path}"),
            Self::JsonEnv { path, name } => write!(f, "json-env:{path}#{name}"),
            Self::Unavailable => write!(f, "unavailable"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProviderKind {
    Dsharness,
    Hindsight,
    InferenceOnly,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Capabilities {
    pub kind: ProviderKind,
    pub inference: bool,
    /// True only when the pinned profile provably disables/mediates native
    /// tools. Stock `sdk-minimal` advertises shell + read_image, so the DSH
    /// adapter reports `false` (refusal R1) until a boot-verified overlay
    /// empties the advertised list.
    pub native_tools: bool,
    pub auto_capture: bool,
    pub streaming: bool,
    pub requires_local_only: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProviderRequest {
    pub attempt: AttemptRef,
    pub entity: EntityId,
    pub text: String,
    pub max_output_tokens: u32,
}

impl ProviderRequest {
    pub fn chat(attempt: AttemptRef, text: &str, max_output_tokens: u32) -> Self {
        Self {
            attempt,
            entity: EntityId::new("aelia"),
            text: text.to_owned(),
            max_output_tokens,
        }
    }
    pub fn tool(attempt: AttemptRef, name: &str, _args: &str) -> Self {
        Self::chat(attempt, name, 0)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProviderResult {
    pub attempt: AttemptRef,
    pub text: Option<String>,
    pub finish_reason: Option<String>,
    pub usage_tokens: Option<u64>,
    pub uncertain: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProviderError {
    Disabled,
    StaleAttempt,
    ToolForbidden,
    Ambiguous,
    Unavailable,
    InvalidRequest,
    ScopeDenied,
    ProvenanceMissing,
    /// A server→client request (approval / user-question) arrived that this
    /// client cannot mediate. Fail-closed: the operation is never answered
    /// with a permissive default.
    UnmediatedRequest,
    /// A memory operation reached a failed terminal state upstream.
    OperationFailed(String),
    /// A memory operation was cancelled upstream.
    OperationCancelled,
}

impl fmt::Display for ProviderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Disabled => write!(f, "provider route is disabled"),
            Self::StaleAttempt => write!(f, "provider attempt is stale"),
            Self::ToolForbidden => write!(f, "native provider tools are forbidden"),
            Self::Ambiguous => write!(f, "provider outcome is ambiguous; reconcile before retry"),
            Self::Unavailable => write!(f, "provider is unavailable"),
            Self::InvalidRequest => write!(f, "invalid provider request"),
            Self::ScopeDenied => write!(f, "provider scope denied"),
            Self::ProvenanceMissing => write!(f, "provider result lacks required provenance"),
            Self::UnmediatedRequest => {
                write!(f, "server requested mediation this client cannot perform")
            }
            Self::OperationFailed(reason) => write!(f, "provider operation failed: {reason}"),
            Self::OperationCancelled => write!(f, "provider operation was cancelled"),
        }
    }
}
impl std::error::Error for ProviderError {}
