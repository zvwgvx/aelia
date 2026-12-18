use super::discord::normalization as discord;
use super::queue::{AdmissionSender, EnqueueError};
use super::telegram::normalization::{self as telegram, ChatKind, Reply};
use aelia_core::perception::{IngressDecision, PerceptionPolicy};
use aelia_domain::{
    ActorId, ConversationKind, ConversationScope, MessageContent, MessageEvent, MessageOperation,
    Origin, PerceptionAudience, Platform, ReplyReference, SourceEventIdentity,
};
use serde_json::Value;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdmissionCorrelation {
    TelegramUpdate(i64),
    TelegramAttempt { update_id: i64, attempt: u64 },
}

pub struct AdmittedMessage {
    pub permission: IngressDecision,
    pub event: MessageEvent,
    pub correlation: Option<AdmissionCorrelation>,
    pub enqueued_at: std::time::Instant,
}

impl AdmittedMessage {
    pub fn queued_bytes(&self) -> usize {
        self.event.queued_bytes()
    }
}

#[derive(Debug)]
pub enum IngressError {
    Normalize(telegram::NormalizeError),
    InvalidScope,
    Discord(discord::NormalizeError),
    DiscordWire(super::discord::bot::wire::WireError),
}

#[derive(Debug, PartialEq, Eq)]
pub enum DiscordAdmission {
    Ignored,
    Queued,
    Retry,
    Disconnected,
}

pub fn enqueue_discord_dispatch(
    policy: &PerceptionPolicy<'_>,
    normalizer: &discord::DiscordNormalizer,
    name: &str,
    payload: &Value,
    channel: discord::DiscordChannel,
    observed_at: u64,
    sender: &AdmissionSender<AdmittedMessage>,
) -> Result<DiscordAdmission, IngressError> {
    let scope = normalizer
        .admission_scope(&channel)
        .map_err(IngressError::Discord)?;
    if policy.authorize(&scope) == IngressDecision::Denied {
        return Ok(DiscordAdmission::Ignored);
    }
    let Some(message) =
        super::discord::bot::wire::parse_message_dispatch(name, payload, channel, observed_at)
            .map_err(IngressError::DiscordWire)?
    else {
        return Ok(DiscordAdmission::Ignored);
    };
    let Some(message) = discord_ingress(policy, normalizer, message)? else {
        return Ok(DiscordAdmission::Ignored);
    };
    Ok(match sender.try_send(message) {
        Ok(()) => DiscordAdmission::Queued,
        Err(EnqueueError::Full(_)) => DiscordAdmission::Retry,
        Err(EnqueueError::Disconnected(_)) => DiscordAdmission::Disconnected,
    })
}

pub fn discord_ingress(
    policy: &PerceptionPolicy<'_>,
    normalizer: &discord::DiscordNormalizer,
    message: discord::DiscordMessage,
) -> Result<Option<AdmittedMessage>, IngressError> {
    let scope = normalizer
        .admission_scope(&message.channel)
        .map_err(IngressError::Discord)?;
    if policy.authorize(&scope) == IngressDecision::Denied {
        return Ok(None);
    }
    let Some(input) = normalizer
        .normalize(message)
        .map_err(IngressError::Discord)?
    else {
        return Ok(None);
    };
    let kind = scope.kind;
    let reply_to = match input.reply_to {
        discord::Field::Unknown => ReplyReference::Unknown,
        discord::Field::Known(None) => ReplyReference::None,
        discord::Field::Known(Some(id)) => ReplyReference::Message(id),
    };
    let mentions = match input.mentions {
        discord::Field::Unknown => None,
        discord::Field::Known(ids) => Some(ids.into_iter().map(ActorId::new).collect()),
    };
    let identity = input.source_identity.to_domain_stable_id().map_or(
        SourceEventIdentity::Unavailable,
        SourceEventIdentity::Stable,
    );
    Ok(Some(AdmittedMessage {
        permission: IngressDecision::ObserveOnly,
        enqueued_at: std::time::Instant::now(),
        correlation: None,
        event: MessageEvent {
            source_identity: identity,
            scope,
            message_id: input.message_id,
            operation: match input.kind {
                discord::EventKind::Create => MessageOperation::Create,
                discord::EventKind::Edit => MessageOperation::Edit,
                discord::EventKind::Delete => MessageOperation::Delete,
            },
            actor: input.actor_id.map(ActorId::new),
            audience: match kind {
                ConversationKind::Direct => PerceptionAudience::Direct { participant: None },
                ConversationKind::Group => PerceptionAudience::Group,
            },
            addressed_entity: None,
            mentions_own_account: input.mentioned_own_account,
            mentions,
            reply_to,
            occurred_at: input.occurred_at,
            observed_at: input.observed_at,
            content: match input.content {
                discord::ContentStatus::Present(text) => MessageContent::Present(text),
                discord::ContentStatus::Unavailable => MessageContent::Unavailable,
                discord::ContentStatus::NoneForDelete => MessageContent::NoneForDelete,
            },
            origin: Origin::External,
            attribution_confident: input.attribution_confident,
        },
    }))
}

#[derive(Debug, PartialEq, Eq)]
pub enum TelegramAdmission {
    Ignored,
    Queued,
    Retry,
    Disconnected,
}

pub fn enqueue_telegram(
    policy: &PerceptionPolicy<'_>,
    account: &str,
    update: &Value,
    observed_at: u64,
    sender: &AdmissionSender<AdmittedMessage>,
) -> Result<TelegramAdmission, IngressError> {
    let Some(message) = telegram_ingress(policy, account, update, observed_at)? else {
        return Ok(TelegramAdmission::Ignored);
    };
    Ok(match sender.try_send(message) {
        Ok(()) => TelegramAdmission::Queued,
        Err(EnqueueError::Full(_)) => TelegramAdmission::Retry,
        Err(EnqueueError::Disconnected(_)) => TelegramAdmission::Disconnected,
    })
}

pub fn telegram_ingress(
    policy: &PerceptionPolicy<'_>,
    account: &str,
    update: &Value,
    observed_at: u64,
) -> Result<Option<AdmittedMessage>, IngressError> {
    let Some((update_id, _, _, chat_id, chat_kind, topic_id)) =
        telegram::update_header(account, update).map_err(IngressError::Normalize)?
    else {
        return Ok(None);
    };
    let kind = if chat_kind == ChatKind::Private {
        ConversationKind::Direct
    } else {
        ConversationKind::Group
    };
    let conversation = chat_id.to_string();
    let thread = topic_id.map(|id| id.to_string());
    let scope = ConversationScope::new(
        Platform::TelegramBot,
        account,
        kind,
        &conversation,
        thread.as_deref(),
    )
    .map_err(|_| IngressError::InvalidScope)?;
    if policy.authorize(&scope) == IngressDecision::Denied {
        return Ok(None);
    }
    let Some(input) =
        telegram::normalize_update(account, update).map_err(IngressError::Normalize)?
    else {
        return Ok(None);
    };
    let actor = input.actor.and_then(|actor| {
        if actor.sender_chat_id.is_some() {
            None
        } else {
            actor.user_id.map(|id| ActorId::new(id.to_string()))
        }
    });
    let confident = actor.is_some();
    let occurred_at = match input.operation {
        telegram::MessageOperation::Create => input.occurred_at,
        telegram::MessageOperation::Edit => input.edited_at,
    }
    .map(|time| {
        time.checked_mul(1_000).ok_or(IngressError::Normalize(
            telegram::NormalizeError::InvalidMessage,
        ))
    })
    .transpose()?;
    let audience = match kind {
        ConversationKind::Direct => PerceptionAudience::Direct { participant: None },
        ConversationKind::Group => PerceptionAudience::Group,
    };
    let reply_to = match input.reply_to {
        None => ReplyReference::None,
        Some(Reply::InChat { message_id }) => ReplyReference::Message(message_id.to_string()),
        Some(Reply::External { .. }) => ReplyReference::Unknown,
    };
    Ok(Some(AdmittedMessage {
        permission: IngressDecision::ObserveOnly,
        enqueued_at: std::time::Instant::now(),
        correlation: Some(AdmissionCorrelation::TelegramUpdate(update_id)),
        event: MessageEvent {
            source_identity: SourceEventIdentity::Unavailable,
            scope,
            message_id: input.message_id.to_string(),
            operation: match input.operation {
                telegram::MessageOperation::Create => MessageOperation::Create,
                telegram::MessageOperation::Edit => MessageOperation::Edit,
            },
            actor,
            audience,
            addressed_entity: None,
            mentions_own_account: None,
            mentions: None,
            reply_to,
            occurred_at,
            observed_at,
            content: match input.content {
                telegram::MessageContent::Present(text) => MessageContent::Present(text),
                telegram::MessageContent::Unavailable => MessageContent::Unavailable,
            },
            origin: Origin::External,
            attribution_confident: confident,
        },
    }))
}
