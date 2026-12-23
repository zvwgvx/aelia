//! Fail-closed authorization for normalized platform input.

use aelia_domain::{
    ActorId, Audience, ConversationKind, ConversationScope, EntityId, MessageMetadata,
    MessageOperation, PerceptionConfig, ReplyReference, SecretRef, SocialContext,
    valid_perception_id,
};

const RELATIONSHIP_RECENCY_MS: u64 = 900_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IngressDecision {
    Denied,
    ObserveOnly,
    ObserveAndReply,
}

pub struct PerceptionPolicy<'a> {
    config: &'a PerceptionConfig,
}

impl<'a> PerceptionPolicy<'a> {
    pub fn new(config: &'a PerceptionConfig) -> Self {
        Self { config }
    }

    pub fn authorize(&self, scope: &ConversationScope) -> IngressDecision {
        let Some(adapter) = self.config.adapters.iter().find(|adapter| {
            adapter.platform == scope.platform
                && adapter.account == scope.account
                && adapter.enabled
                && !matches!(adapter.secret_ref, SecretRef::Unavailable)
        }) else {
            return IngressDecision::Denied;
        };
        let Some(rule) = adapter.allowed_scopes.iter().find(|rule| {
            rule.kind == scope.kind
                && rule.conversation == scope.conversation
                && rule.thread == scope.thread
        }) else {
            return IngressDecision::Denied;
        };
        if !rule.observe {
            IngressDecision::Denied
        } else if rule.reply {
            IngressDecision::ObserveAndReply
        } else {
            IngressDecision::ObserveOnly
        }
    }

    pub fn relationship_query<'s>(
        &self,
        social: &'s SocialContext,
        now: u64,
    ) -> Option<RelationshipQuery<'s>> {
        let message = social.message.as_ref()?;
        if self.authorize(&message.scope) == IngressDecision::Denied
            || message.operation != MessageOperation::Create
            || !message.attribution_confident
            || !message.scope.is_valid()
            || message.observed_at > now
            || !valid_perception_id(&message.message_id)
        {
            return None;
        }
        let actor = social.speaker.as_ref().filter(|actor| {
            message.speaker.as_ref() == Some(*actor) && valid_perception_id(actor.as_str())
        })?;
        match (&social.audience, message.scope.kind) {
            (Audience::Participant(peer), ConversationKind::Direct) if peer == actor => {}
            (Audience::Group, ConversationKind::Group) => {}
            _ => return None,
        }
        let ReplyReference::Message(reply_to) = &message.reply_to else {
            return None;
        };
        if !valid_perception_id(reply_to) || reply_to == &message.message_id {
            return None;
        }
        Some(RelationshipQuery {
            actor,
            scope: &message.scope,
            audience: &social.audience,
            reply_to,
            observed_at: message.observed_at,
            now,
        })
    }
}

pub struct RelationshipQuery<'a> {
    actor: &'a ActorId,
    scope: &'a ConversationScope,
    audience: &'a Audience,
    reply_to: &'a str,
    observed_at: u64,
    now: u64,
}

pub struct AcknowledgedExchange<'a> {
    pub entity: &'a EntityId,
    pub opening: &'a MessageMetadata,
    pub audience: &'a Audience,
    pub external_id: &'a str,
    pub receipt_sequence: u64,
    pub opening_sequence: u64,
    pub acknowledged_at: u64,
}

pub struct RelationshipContext {
    evidence_sequence: u64,
}

impl RelationshipContext {
    pub fn evidence_sequence(&self) -> u64 {
        self.evidence_sequence
    }
}

impl RelationshipQuery<'_> {
    pub fn scope(&self) -> &ConversationScope {
        self.scope
    }

    pub fn reply_to(&self) -> &str {
        self.reply_to
    }

    pub fn earliest_acknowledgement_ms(&self) -> u64 {
        self.now.saturating_sub(RELATIONSHIP_RECENCY_MS - 1)
    }

    pub fn project(&self, exchange: AcknowledgedExchange<'_>) -> Option<RelationshipContext> {
        (exchange.opening.scope == *self.scope
            && exchange.opening.operation == MessageOperation::Create
            && exchange.opening.attribution_confident
            && exchange.opening.speaker.as_ref() == Some(self.actor)
            && exchange.opening.addressed_entity.as_ref() == Some(exchange.entity)
            && exchange.audience == self.audience
            && exchange.external_id == self.reply_to
            && exchange.opening_sequence > 0
            && exchange.receipt_sequence > exchange.opening_sequence
            && exchange.acknowledged_at >= exchange.opening.observed_at
            && exchange.acknowledged_at <= self.observed_at
            && exchange.acknowledged_at >= self.earliest_acknowledgement_ms())
        .then_some(RelationshipContext {
            evidence_sequence: exchange.receipt_sequence,
        })
    }
}
