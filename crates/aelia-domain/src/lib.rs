#![forbid(unsafe_code)]

mod engine;
mod events;
mod memory;
mod provider;
mod tasks;

pub use engine::*;
pub use events::*;
pub use memory::*;
pub use provider::*;
pub use tasks::*;

macro_rules! identifier {
    ($name:ident) => {
        #[derive(Clone, Debug, PartialEq, Eq, Hash)]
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Audience {
    Participant(ActorId),
    Group,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecisionReason {
    AttributionUnknown,
    NotAddressed,
    QuietWindow,
    OutsideInterests,
    LocalGreeting,
    AddressedRequest,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SocialContext {
    pub speaker: Option<ActorId>,
    pub addressed_entity: Option<EntityId>,
    pub audience: Audience,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParticipationDecision {
    pub outcome: DecisionOutcome,
    pub reason: DecisionReason,
    pub recipient: Option<ActorId>,
    pub audience: Audience,
    pub needs_reasoning: bool,
    pub revisit_at: Option<u64>,
}
