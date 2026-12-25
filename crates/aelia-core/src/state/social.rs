use aelia_domain::{
    ActorId, Audience, ConversationKind, ConversationScope, EntityId, MessageOperation,
    SocialContext, valid_perception_id,
};

pub const RELATIONSHIP_WINDOW: usize = 32;
const DAY_MS: u64 = 86_400_000;

pub struct SocialObservation<'a> {
    scope: &'a ConversationScope,
    actor: &'a ActorId,
    addressed_entity: bool,
    observed_at_ms: u64,
}

impl<'a> SocialObservation<'a> {
    pub fn from_ingress(
        entity: &EntityId,
        social: &'a SocialContext,
        scope: &'a ConversationScope,
        now: u64,
    ) -> Option<Self> {
        let actor = social.speaker.as_ref()?;
        if actor.as_str() == entity.as_str()
            || !valid_perception_id(actor.as_str())
            || !scope.is_valid()
            || !match (&social.audience, scope.kind) {
                (Audience::Group, ConversationKind::Group) => true,
                (Audience::Participant(peer), ConversationKind::Direct) => peer == actor,
                _ => false,
            }
        {
            return None;
        }
        let observed_at_ms = match &social.message {
            Some(message)
                if message.scope == *scope
                    && message.operation == MessageOperation::Create
                    && message.attribution_confident
                    && message.speaker.as_ref() == Some(actor)
                    && message.observed_at <= now =>
            {
                message.observed_at
            }
            Some(_) => return None,
            None if scope.platform == aelia_domain::Platform::LocalChat
                && ConversationScope::local_chat(&scope.conversation, &social.audience)
                    .ok()
                    .as_ref()
                    == Some(scope) =>
            {
                now
            }
            None => return None,
        };
        Some(Self {
            scope,
            actor,
            addressed_entity: social.addressed_entity.as_ref() == Some(entity),
            observed_at_ms,
        })
    }

    pub fn scope(&self) -> &ConversationScope {
        self.scope
    }

    pub fn actor(&self) -> &ActorId {
        self.actor
    }

    pub fn addressed_entity(&self) -> bool {
        self.addressed_entity
    }

    pub fn observed_at_ms(&self) -> u64 {
        self.observed_at_ms
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InteractionEvidence {
    pub event_sequence: u64,
    pub observed_at_ms: u64,
    pub addressed_entity: bool,
    pub reciprocal_sequence: Option<u64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RelationshipView {
    pub observed_interactions: usize,
    pub first_observed_at_ms: u64,
    pub last_observed_at_ms: u64,
    pub familiarity: f32,
    pub interaction_frequency: f32,
    pub reciprocity: f32,
    pub latest_evidence: u64,
}

impl RelationshipView {
    pub fn from_evidence(evidence: &[InteractionEvidence], now: u64) -> Option<Self> {
        let latest = evidence.first()?;
        let mut contact = 0.0;
        let mut frequency = 0.0;
        let mut reciprocity = 0.0;
        for interaction in evidence {
            let age = now.saturating_sub(interaction.observed_at_ms) as f32 / DAY_MS as f32;
            let contact_weight = if interaction.addressed_entity {
                1.0
            } else {
                0.25
            };
            contact += contact_weight * 2.0_f32.powf(-age / 90.0);
            frequency += 2.0_f32.powf(-age / 7.0);
            if interaction.reciprocal_sequence.is_some() {
                reciprocity += 2.0_f32.powf(-age / 30.0);
            }
        }
        Some(Self {
            observed_interactions: evidence.len(),
            first_observed_at_ms: evidence.iter().map(|e| e.observed_at_ms).min()?,
            last_observed_at_ms: evidence.iter().map(|e| e.observed_at_ms).max()?,
            familiarity: contact / (contact + 4.0),
            interaction_frequency: frequency / (frequency + 4.0),
            reciprocity: reciprocity / (reciprocity + 3.0),
            latest_evidence: latest.event_sequence,
        })
    }

    pub fn recurring_direct_contact(&self) -> bool {
        self.observed_interactions >= 3 && self.familiarity >= 0.4
    }
}
