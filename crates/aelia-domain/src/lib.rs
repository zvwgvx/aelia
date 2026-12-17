#![forbid(unsafe_code)]

mod action;
mod config;
mod engine;
mod events;
mod grants;
mod identity;
mod inference;
mod memory;
mod perception;
mod provider;
mod state;
mod tasks;

pub use action::*;
pub use config::*;
pub use engine::*;
pub use events::*;
pub use grants::*;
pub use identity::*;
pub use inference::*;
pub use memory::*;
pub use perception::*;
pub use provider::*;
pub use state::*;
pub use tasks::*;

macro_rules! identifier {
    ($name:ident) => {
        #[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
        pub struct $name(String);

        impl $name {
            pub fn new(value: impl Into<String>) -> Self {
                Self(value.into())
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }
    };
}

identifier!(ActorId);
identifier!(EntityId);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct TaskId(pub u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum DecisionOutcome {
    Observe,
    Defer,
    Decline,
    Respond,
    Act,
}

impl DecisionOutcome {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Observe => "observe",
            Self::Defer => "defer",
            Self::Decline => "decline",
            Self::Respond => "respond",
            Self::Act => "act",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Audience {
    Participant(ActorId),
    Group,
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum DecisionReason {
    ContentUnavailable,
    VolatileInputLost,
    ReplyNotGranted,
    ReasoningUnavailable,
    PendingGoals,
    AttributionUnknown,
    NotAddressed,
    QuietWindow,
    OutsideInterests,
    LocalGreeting,
    AddressedRequest,
    SemanticObservation,
    SemanticDecline,
    ExplicitSilence,
    SemanticDefer,
    SemanticReassessmentUnavailable,
    /// Speaker is the entity itself (own output): observed, never answered.
    OwnOutput,
}

/// One named factor behind a participation decision. Factors are
/// deterministic tokens (`addressed`, `interest:<topic>`, `salience:0.50`,
/// `quiet_window`, `outside_interests`, ...), never free text, so a
/// decision is auditable without persisting raw input.
#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct DecisionFactor(pub String);

impl DecisionFactor {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// What caused an observation/intention evaluation cycle.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TriggerKind {
    External,
    Timer,
    OwnOutput,
}

impl TriggerKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::External => "external",
            Self::Timer => "timer",
            Self::OwnOutput => "own_output",
        }
    }
}

/// Whether the input is our own output (never self-exciting), an external
/// message, or an internal timer. Own output is recorded in the origin
/// but produces no salience and no intention.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Origin {
    External,
    OwnOutput,
    Timer,
}

impl Origin {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::External => "external",
            Self::OwnOutput => "own_output",
            Self::Timer => "timer",
        }
    }
}

/// A scheduler-formed intention candidate. Forming one is not permission:
/// the candidate carries no grant, and admission (Executive/gateway) is
/// what later checks permission, deadline and budget. `depth` records how
/// many intentions the adopted scheduler state had already formed, so
/// chained self-triggering is observable and bounded by quota/cooldown.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IntentionCandidate {
    pub reason: String,
    pub evidence_refs: Vec<String>,
    pub expires_at: u64,
    pub cooldown_until: u64,
    pub depth: u16,
    pub goal_ref: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SocialContext {
    pub speaker: Option<ActorId>,
    pub addressed_entity: Option<EntityId>,
    pub audience: Audience,
    pub message: Option<MessageMetadata>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ParticipationDecision {
    pub decision_id: String,
    pub trigger_refs: Vec<String>,
    pub context_ref: Option<String>,
    pub state_revision: u64,
    pub identity_revision: u64,
    pub outcome: DecisionOutcome,
    pub reason: DecisionReason,
    pub recipient: Option<ActorId>,
    pub audience: Audience,
    /// Deterministic rationale tokens (see [`DecisionFactor`]).
    pub rationale_factors: Vec<DecisionFactor>,
    pub evidence_refs: Vec<String>,
    pub needs_reasoning: bool,
    /// Defer revisit time and decision expiry share this field: for
    /// `Defer` it is when to re-evaluate; otherwise it is the decision's
    /// expiry (ms epoch). `None` means no expiry recorded.
    pub revisit_at: Option<u64>,
    pub expiry: Option<u64>,
    /// Grant references consulted by admission. Empty until grants exist
    /// (Task 9); the scheduler never populates this.
    pub grant_refs: Vec<String>,
}

impl ParticipationDecision {
    /// Backwards-compatible constructor for pre-Task-7 call sites that only
    /// know outcome/reason/recipient/audience. New code should fill the
    /// audit fields explicitly.
    pub fn new(
        outcome: DecisionOutcome,
        reason: DecisionReason,
        recipient: Option<ActorId>,
        audience: Audience,
        needs_reasoning: bool,
        revisit_at: Option<u64>,
    ) -> Self {
        Self {
            decision_id: String::new(),
            trigger_refs: Vec::new(),
            context_ref: None,
            state_revision: 0,
            identity_revision: 0,
            outcome,
            reason,
            recipient,
            audience,
            rationale_factors: Vec::new(),
            evidence_refs: Vec::new(),
            needs_reasoning,
            revisit_at,
            expiry: None,
            grant_refs: Vec::new(),
        }
    }
}
