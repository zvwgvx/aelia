//! Pure Discord message normalization boundary. This module contains no transport,
//! authorization, deduplication, persistence, or live selfbot implementation.
//! Scope and source identity must be used together. Stable revisions must be
//! supplied only when verified by the source, never inferred from observation time.
//! The caller must derive `known_own_output` from reliable delivery correlation;
//! missing actor and missing correlation cannot prove an event is external. Such
//! events carry `attribution_confident = false` and must not trigger a response.
//! The standalone types retain distinctions not yet expressible in domain events;
//! integration must supply an explicit identity mapping and avoid silently treating
//! unknown mentions or reply references as known negative values.

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DiscordMode {
    Bot,
    Selfbot,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConversationKind {
    DirectMessage,
    GroupDirectMessage,
    Guild,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConversationScope {
    pub platform: DiscordMode,
    pub account_id: String,
    pub conversation_id: String,
    pub thread_id: Option<String>,
    pub kind: ConversationKind,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DiscordChannel {
    DirectMessage {
        channel_id: String,
    },
    GroupDirectMessage {
        channel_id: String,
    },
    GuildChannel {
        guild_id: String,
        channel_id: String,
    },
    GuildThread {
        guild_id: String,
        parent_channel_id: Option<String>,
        thread_id: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Field<T> {
    Unknown,
    Known(T),
}

#[derive(Clone, PartialEq, Eq)]
pub enum DiscordEvent {
    Create {
        content: Option<String>,
    },
    Edit {
        content: Option<String>,
        stable_revision: Option<String>,
    },
    Delete,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiscordMessage {
    pub channel: DiscordChannel,
    pub message_id: String,
    pub actor_id: Option<String>,
    pub known_own_output: bool,
    pub mentions: Field<Vec<String>>,
    pub reply_to: Field<Option<String>>,
    pub occurred_at: Option<u64>,
    pub observed_at: u64,
    pub event: DiscordEvent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EventKind {
    Create,
    Edit,
    Delete,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SourceEventIdentity {
    Create {
        message_id: String,
    },
    Edit {
        message_id: String,
        revision: String,
    },
    Delete {
        message_id: String,
    },
    Unavailable,
}

impl SourceEventIdentity {
    /// Encode operation and source components without delimiter ambiguity.
    /// The enclosing identity still includes the full account/conversation scope.
    pub fn to_domain_stable_id(&self) -> Option<String> {
        match self {
            Self::Create { message_id } => {
                Some(format!("discord:create:{}:{message_id}", message_id.len()))
            }
            Self::Edit {
                message_id,
                revision,
            } => Some(format!(
                "discord:edit:{}:{message_id}:{}:{revision}",
                message_id.len(),
                revision.len()
            )),
            Self::Delete { message_id } => {
                Some(format!("discord:delete:{}:{message_id}", message_id.len()))
            }
            Self::Unavailable => None,
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
pub enum ContentStatus {
    Present(String),
    Unavailable,
    NoneForDelete,
}

impl std::fmt::Debug for DiscordEvent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Create { content } => f
                .debug_struct("Create")
                .field("content", &content.as_ref().map(|_| "[REDACTED]"))
                .finish(),
            Self::Edit {
                content,
                stable_revision,
            } => f
                .debug_struct("Edit")
                .field("content", &content.as_ref().map(|_| "[REDACTED]"))
                .field("stable_revision", stable_revision)
                .finish(),
            Self::Delete => f.write_str("Delete"),
        }
    }
}

impl std::fmt::Debug for ContentStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Present(_) => f.write_str("Present([REDACTED])"),
            Self::Unavailable => f.write_str("Unavailable"),
            Self::NoneForDelete => f.write_str("NoneForDelete"),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Origin {
    External,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Audience {
    Direct,
    GroupDirect,
    Guild { guild_id: String },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PerceptionEvent {
    pub scope: ConversationScope,
    pub message_id: String,
    pub source_identity: SourceEventIdentity,
    pub kind: EventKind,
    pub actor_id: Option<String>,
    pub attribution_confident: bool,
    pub origin: Origin,
    pub audience: Audience,
    pub mentions: Field<Vec<String>>,
    pub mentioned_own_account: Option<bool>,
    pub reply_to: Field<Option<String>>,
    pub occurred_at: Option<u64>,
    pub observed_at: u64,
    pub content: ContentStatus,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NormalizeError {
    MissingAccountId,
    MissingOwnActorId,
    MissingChannelId,
    MissingGuildId,
    MissingThreadParent,
    MissingThreadId,
    MissingMessageId,
    MissingActorId,
    MissingRevision,
    MissingMentionId,
    MissingReplyId,
    TooManyMentions,
}

// Match the current domain boundary without coupling this standalone module to it.
fn valid_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':'))
}

pub struct DiscordNormalizer {
    mode: DiscordMode,
    account_id: String,
    own_actor_id: String,
}

impl DiscordNormalizer {
    pub fn new(
        mode: DiscordMode,
        account_id: impl Into<String>,
        own_actor_id: impl Into<String>,
    ) -> Result<Self, NormalizeError> {
        let account_id = account_id.into();
        let own_actor_id = own_actor_id.into();
        if !valid_id(&account_id) {
            return Err(NormalizeError::MissingAccountId);
        }
        if !valid_id(&own_actor_id) {
            return Err(NormalizeError::MissingOwnActorId);
        }
        Ok(Self {
            mode,
            account_id,
            own_actor_id,
        })
    }

    pub(in crate::platform) fn admission_scope(
        &self,
        channel: &DiscordChannel,
    ) -> Result<aelia_domain::ConversationScope, NormalizeError> {
        let (kind, conversation, thread) = match channel {
            DiscordChannel::DirectMessage { channel_id } => (
                aelia_domain::ConversationKind::Direct,
                channel_id.as_str(),
                None,
            ),
            DiscordChannel::GroupDirectMessage { channel_id }
            | DiscordChannel::GuildChannel { channel_id, .. } => (
                aelia_domain::ConversationKind::Group,
                channel_id.as_str(),
                None,
            ),
            DiscordChannel::GuildThread {
                parent_channel_id,
                thread_id,
                ..
            } => (
                aelia_domain::ConversationKind::Group,
                parent_channel_id
                    .as_deref()
                    .ok_or(NormalizeError::MissingThreadParent)?,
                Some(thread_id.as_str()),
            ),
        };
        let platform = match self.mode {
            DiscordMode::Bot => aelia_domain::Platform::DiscordBot,
            DiscordMode::Selfbot => aelia_domain::Platform::DiscordSelfbot,
        };
        aelia_domain::ConversationScope::new(platform, &self.account_id, kind, conversation, thread)
            .map_err(|_| NormalizeError::MissingChannelId)
    }

    pub fn normalize(
        &self,
        message: DiscordMessage,
    ) -> Result<Option<PerceptionEvent>, NormalizeError> {
        if message.known_own_output || message.actor_id.as_deref() == Some(&self.own_actor_id) {
            return Ok(None);
        }
        if !valid_id(&message.message_id) {
            return Err(NormalizeError::MissingMessageId);
        }
        if message.actor_id.as_deref().is_some_and(|id| !valid_id(id)) {
            return Err(NormalizeError::MissingActorId);
        }
        if let Field::Known(mentions) = &message.mentions {
            if mentions.len() > 128 {
                return Err(NormalizeError::TooManyMentions);
            }
            if mentions.iter().any(|id| !valid_id(id)) {
                return Err(NormalizeError::MissingMentionId);
            }
        }
        if let Field::Known(Some(reply_to)) = &message.reply_to
            && !valid_id(reply_to)
        {
            return Err(NormalizeError::MissingReplyId);
        }
        let (conversation_id, thread_id, kind, audience) = match message.channel {
            DiscordChannel::DirectMessage { channel_id } => {
                if !valid_id(&channel_id) {
                    return Err(NormalizeError::MissingChannelId);
                }
                (
                    channel_id,
                    None,
                    ConversationKind::DirectMessage,
                    Audience::Direct,
                )
            }
            DiscordChannel::GroupDirectMessage { channel_id } => {
                if !valid_id(&channel_id) {
                    return Err(NormalizeError::MissingChannelId);
                }
                (
                    channel_id,
                    None,
                    ConversationKind::GroupDirectMessage,
                    Audience::GroupDirect,
                )
            }
            DiscordChannel::GuildChannel {
                guild_id,
                channel_id,
            } => {
                if !valid_id(&guild_id) {
                    return Err(NormalizeError::MissingGuildId);
                }
                if !valid_id(&channel_id) {
                    return Err(NormalizeError::MissingChannelId);
                }
                (
                    channel_id,
                    None,
                    ConversationKind::Guild,
                    Audience::Guild { guild_id },
                )
            }
            DiscordChannel::GuildThread {
                guild_id,
                parent_channel_id,
                thread_id,
            } => {
                if !valid_id(&guild_id) {
                    return Err(NormalizeError::MissingGuildId);
                }
                let parent_channel_id = parent_channel_id
                    .filter(|parent| valid_id(parent))
                    .ok_or(NormalizeError::MissingThreadParent)?;
                if !valid_id(&thread_id) {
                    return Err(NormalizeError::MissingThreadId);
                }
                (
                    parent_channel_id,
                    Some(thread_id),
                    ConversationKind::Guild,
                    Audience::Guild { guild_id },
                )
            }
        };
        let (kind_of_event, source_identity, content) = match message.event {
            DiscordEvent::Create { content } => (
                EventKind::Create,
                SourceEventIdentity::Create {
                    message_id: message.message_id.clone(),
                },
                content.map_or(ContentStatus::Unavailable, ContentStatus::Present),
            ),
            DiscordEvent::Edit {
                content,
                stable_revision,
            } => {
                let source_identity = match stable_revision {
                    Some(revision) if !valid_id(&revision) => {
                        return Err(NormalizeError::MissingRevision);
                    }
                    Some(revision) => SourceEventIdentity::Edit {
                        message_id: message.message_id.clone(),
                        revision,
                    },
                    None => SourceEventIdentity::Unavailable,
                };
                (
                    EventKind::Edit,
                    source_identity,
                    content.map_or(ContentStatus::Unavailable, ContentStatus::Present),
                )
            }
            DiscordEvent::Delete => (
                EventKind::Delete,
                SourceEventIdentity::Delete {
                    message_id: message.message_id.clone(),
                },
                ContentStatus::NoneForDelete,
            ),
        };
        let mentioned_own_account = match &message.mentions {
            Field::Unknown => None,
            Field::Known(mentions) => Some(mentions.contains(&self.own_actor_id)),
        };
        Ok(Some(PerceptionEvent {
            scope: ConversationScope {
                platform: self.mode,
                account_id: self.account_id.clone(),
                conversation_id,
                thread_id,
                kind,
            },
            message_id: message.message_id,
            source_identity,
            kind: kind_of_event,
            attribution_confident: message.actor_id.is_some(),
            actor_id: message.actor_id,
            origin: Origin::External,
            audience,
            mentions: message.mentions,
            mentioned_own_account,
            reply_to: message.reply_to,
            occurred_at: message.occurred_at,
            observed_at: message.observed_at,
            content,
        }))
    }
}
