use crate::{ConversationScope, EntityId, SourceEventIdentity, valid_perception_id};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Retention {
    Transient,
    Journal,
    IndexEligible,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetentionClass {
    Transient,
    Journal,
    IndexEligible,
}

impl RetentionClass {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Transient => "transient",
            Self::Journal => "journal",
            Self::IndexEligible => "index_eligible",
        }
    }

    pub const fn from_retention(retention: Retention) -> Self {
        match retention {
            Retention::Transient => Self::Transient,
            Retention::Journal => Self::Journal,
            Retention::IndexEligible => Self::IndexEligible,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventSource {
    pub adapter_id: String,
    pub actor_id: Option<String>,
    pub actor_type: String,
    pub source_kind: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventProvenance {
    pub source_ref: String,
    pub verification: String,
}

/// Retention/scope is decided before write or index. A missing visibility is
/// invalid input and must be rejected before any transaction starts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventScope {
    pub visibility: String,
    pub conversation: Option<ConversationScope>,
    pub retention_class: RetentionClass,
    pub memory_eligible: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EventPayload {
    Experience { text: String },
    StateChanged { value: i64 },
    Generic { kind: String, json: String },
}

/// The full envelope carried by every canonical commit. `sequence`,
/// `state_revision` and `identity_revision` are assigned by the store at
/// commit time (see [`EventEnvelope`]); transient drafts never receive a
/// durable sequence and their payload is never persisted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventDraft {
    pub schema_version: u32,
    pub event_id: String,
    pub entity_id: EntityId,
    pub kind: String,
    pub base_state_revision: Option<u64>,
    pub task_ref: Option<String>,
    pub task_attempt_ref: Option<String>,
    pub context_ref: Option<String>,
    pub occurred_at: Option<u64>,
    pub observed_at: u64,
    pub ingested_at: u64,
    pub source: EventSource,
    pub source_identity: SourceEventIdentity,
    pub correlation_id: Option<String>,
    pub causation_id: Option<String>,
    pub provenance: EventProvenance,
    pub scope: EventScope,
    pub payload: EventPayload,
}

impl EventDraft {
    pub const fn retention_class(&self) -> RetentionClass {
        self.scope.retention_class
    }

    pub const fn is_transient(&self) -> bool {
        matches!(self.scope.retention_class, RetentionClass::Transient)
    }

    /// Pre-transaction validation. Returns `CommitError::InvalidInput` for a
    /// missing/blank scope, kind, source or provenance field.
    pub fn validate(&self) -> Result<(), CommitError> {
        if self.schema_version != 1
            || !valid_envelope_id(&self.event_id)
            || !valid_envelope_id(&self.kind)
            || !valid_envelope_id(&self.source.adapter_id)
            || self.source.actor_type.trim().is_empty()
            || self.source.source_kind.trim().is_empty()
            || self.scope.visibility.trim().is_empty()
            || !valid_envelope_id(&self.scope.visibility)
            || self.provenance.source_ref.trim().is_empty()
            || self.provenance.verification.trim().is_empty()
            || self.task_attempt_ref.is_some() && self.task_ref.is_none()
            || self
                .scope
                .conversation
                .as_ref()
                .is_some_and(|scope| !scope.is_valid())
            || (self.scope.visibility == "local") != self.scope.conversation.is_none()
            || matches!(&self.source_identity, SourceEventIdentity::Stable(id) if !valid_perception_id(id))
            || matches!(&self.payload, EventPayload::StateChanged { .. })
                != self.base_state_revision.is_some()
        {
            return Err(CommitError::InvalidInput);
        }
        Ok(())
    }
}

fn valid_envelope_id(value: &str) -> bool {
    (1..=128).contains(&value.len())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':'))
}

/// A committed [`EventDraft`] with store-assigned sequence and revisions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventEnvelope {
    pub schema_version: u32,
    pub event_id: String,
    pub entity_id: EntityId,
    pub sequence: u64,
    pub kind: String,
    pub state_revision: u64,
    pub identity_revision: u64,
    pub base_state_revision: Option<u64>,
    pub task_ref: Option<String>,
    pub task_attempt_ref: Option<String>,
    pub context_ref: Option<String>,
    pub occurred_at: Option<u64>,
    pub observed_at: u64,
    pub ingested_at: u64,
    pub source: EventSource,
    pub source_identity: SourceEventIdentity,
    pub correlation_id: Option<String>,
    pub causation_id: Option<String>,
    pub provenance: EventProvenance,
    pub scope: EventScope,
    pub payload: EventPayload,
}

/// Shared outbox job schema for every producer (gateway, memory, provider).
/// A `source_revision` of 0 means "the committing event's state revision".
/// An empty `idempotency_key` defaults to `"{entity}:{sequence}:{destination}"`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutboxJobSpec {
    pub destination: String,
    pub idempotency_key: String,
    pub attempt: u64,
    pub lease_token: Option<String>,
    pub lease_expires_at: Option<u64>,
    pub next_retry_at: Option<u64>,
    pub last_error_class: Option<String>,
    pub source_revision: u64,
    pub deletion_generation: u64,
    pub scope_revision: u64,
    pub bank_revision: u64,
    pub config_revision: u64,
}

impl OutboxJobSpec {
    pub fn new(destination: impl Into<String>, idempotency_key: impl Into<String>) -> Self {
        Self {
            destination: destination.into(),
            idempotency_key: idempotency_key.into(),
            attempt: 0,
            lease_token: None,
            lease_expires_at: None,
            next_retry_at: None,
            last_error_class: None,
            source_revision: 0,
            deletion_generation: 0,
            scope_revision: 0,
            bank_revision: 0,
            config_revision: 0,
        }
    }

    pub fn label(&self) -> &str {
        if self.idempotency_key.is_empty() {
            &self.destination
        } else {
            &self.idempotency_key
        }
    }

    /// Destination (and explicit idempotency key, when present) must be
    /// non-blank identifiers; invalid before any transaction starts.
    pub fn validate(&self) -> Result<(), CommitError> {
        if !valid_envelope_id(&self.destination)
            || (!self.idempotency_key.is_empty() && !valid_envelope_id(&self.idempotency_key))
        {
            return Err(CommitError::InvalidInput);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CanonicalCommand {
    SetState {
        key: String,
        expected_revision: u64,
        value: i64,
    },
    Experience {
        key: String,
        source: String,
        text: String,
        retention: Retention,
    },
    CorrectLocalExperience {
        key: String,
        source_sequence: u64,
        text: String,
    },
    RetainLocalPresentation {
        key: String,
        delivery: crate::DeliveryId,
        rendered_text: String,
        purpose: String,
    },
    RetainScopedReport {
        key: String,
        binding: crate::MemoryBinding,
        speaker: crate::ActorId,
        text: String,
    },
    CorrectScopedExperience {
        key: String,
        binding: crate::MemoryBinding,
        source_sequence: u64,
        text: String,
    },
    RetainScopedPresentation {
        key: String,
        binding: crate::MemoryBinding,
        delivery: crate::DeliveryId,
        rendered_text: String,
        purpose: String,
    },
    /// Full-envelope commit. `jobs` are inserted into the shared outbox in
    /// the same transaction as the event.
    Envelope {
        key: String,
        draft: Box<EventDraft>,
        jobs: Vec<OutboxJobSpec>,
    },
}

impl CanonicalCommand {
    pub fn key(&self) -> &str {
        match self {
            Self::SetState { key, .. }
            | Self::Experience { key, .. }
            | Self::CorrectLocalExperience { key, .. }
            | Self::RetainLocalPresentation { key, .. }
            | Self::RetainScopedReport { key, .. }
            | Self::CorrectScopedExperience { key, .. }
            | Self::RetainScopedPresentation { key, .. }
            | Self::Envelope { key, .. } => key,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommitStatus {
    Applied,
    Duplicate,
    Transient,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommitOutcome {
    pub status: CommitStatus,
    pub sequence: Option<u64>,
    pub state_revision: u64,
    pub identity_revision: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CommitError {
    InvalidInput,
    EntityMismatch,
    WrongDatabase,
    InsecureDirectory,
    WriterAlreadyOpen,
    IdempotencyConflict,
    RevisionConflict { actual: u64 },
    Busy,
    Unavailable,
}

impl std::fmt::Display for CommitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::RevisionConflict { actual } => {
                write!(f, "state revision conflict; current revision is {actual}")
            }
            error => write!(f, "canonical store: {error:?}"),
        }
    }
}

impl std::error::Error for CommitError {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CanonicalHead {
    pub sequence: u64,
    pub state_revision: u64,
    pub state_value: i64,
    pub pending_jobs: u64,
}
