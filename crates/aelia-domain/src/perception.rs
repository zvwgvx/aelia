//! Platform-neutral text ingress and exact conversation boundaries.

use crate::{ActorId, EntityId, Origin, SecretRef};
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum Platform {
    DiscordBot,
    DiscordSelfbot,
    TelegramBot,
    LocalChat,
}

impl Platform {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DiscordBot => "discord_bot",
            Self::DiscordSelfbot => "discord_selfbot",
            Self::TelegramBot => "telegram_bot",
            Self::LocalChat => "local_chat",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "discord_bot" => Some(Self::DiscordBot),
            "discord_selfbot" => Some(Self::DiscordSelfbot),
            "telegram_bot" => Some(Self::TelegramBot),
            "local_chat" => Some(Self::LocalChat),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum ConversationKind {
    Direct,
    Group,
}

impl ConversationKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Direct => "dm",
            Self::Group => "group",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "dm" => Some(Self::Direct),
            "group" => Some(Self::Group),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct ConversationScope {
    pub platform: Platform,
    pub account: String,
    pub kind: ConversationKind,
    pub conversation: String,
    pub thread: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InvalidPerceptionId;

/// IDs are opaque exact matches, not usernames, patterns or wildcards.
pub fn valid_perception_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value.bytes().any(|byte| byte.is_ascii_alphanumeric())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':'))
}

impl ConversationScope {
    pub fn local_chat(
        conversation: &str,
        audience: &crate::Audience,
    ) -> Result<Self, InvalidPerceptionId> {
        let (kind, peer) = match audience {
            crate::Audience::Group => (ConversationKind::Group, None),
            crate::Audience::Participant(peer) => (ConversationKind::Direct, Some(peer.as_str())),
            crate::Audience::Unknown => return Err(InvalidPerceptionId),
        };
        Self::new(Platform::LocalChat, "operator", kind, conversation, peer)
    }

    pub fn new(
        platform: Platform,
        account: &str,
        kind: ConversationKind,
        conversation: &str,
        thread: Option<&str>,
    ) -> Result<Self, InvalidPerceptionId> {
        if !valid_perception_id(account)
            || !valid_perception_id(conversation)
            || thread.is_some_and(|value| !valid_perception_id(value))
        {
            return Err(InvalidPerceptionId);
        }
        Ok(Self {
            platform,
            account: account.to_owned(),
            kind,
            conversation: conversation.to_owned(),
            thread: thread.map(str::to_owned),
        })
    }

    pub fn is_valid(&self) -> bool {
        valid_perception_id(&self.account)
            && valid_perception_id(&self.conversation)
            && self.thread.as_deref().is_none_or(valid_perception_id)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct AllowedScope {
    pub kind: ConversationKind,
    pub conversation: String,
    pub thread: Option<String>,
    pub observe: bool,
    pub reply: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlatformConfig {
    pub platform: Platform,
    pub account: String,
    pub enabled: bool,
    pub secret_ref: SecretRef,
    pub allowed_scopes: Vec<AllowedScope>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PerceptionConfig {
    pub adapters: Vec<PlatformConfig>,
}

impl PerceptionConfig {
    /// Fingerprints effective permissions and reference identity, never resolved secrets.
    /// This value identifies the current process configuration, not a cryptographic proof.
    pub fn revision(&self) -> u64 {
        let mut hasher = DefaultHasher::new();
        for adapter in &self.adapters {
            adapter.platform.hash(&mut hasher);
            adapter.account.hash(&mut hasher);
            adapter.enabled.hash(&mut hasher);
            match &adapter.secret_ref {
                SecretRef::Env(value) => (0_u8, value).hash(&mut hasher),
                SecretRef::File(value) => (1_u8, value).hash(&mut hasher),
                SecretRef::Unavailable => 2_u8.hash(&mut hasher),
                SecretRef::JsonEnv { path, name } => (3_u8, path, name).hash(&mut hasher),
            }
            adapter.allowed_scopes.hash(&mut hasher);
        }
        hasher.finish()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum SourceEventIdentity {
    Stable(String),
    Unavailable,
}

impl SourceEventIdentity {
    pub fn stable_id(&self) -> Option<&str> {
        match self {
            Self::Stable(value) => Some(value),
            Self::Unavailable => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum MessageOperation {
    Create,
    Edit,
    Delete,
}

impl MessageOperation {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Create => "create",
            Self::Edit => "edit",
            Self::Delete => "delete",
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
pub enum MessageContent {
    Present(String),
    Unavailable,
    NoneForDelete,
}

impl std::fmt::Debug for MessageContent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Present(_) => f.write_str("Present([REDACTED])"),
            Self::Unavailable => f.write_str("Unavailable"),
            Self::NoneForDelete => f.write_str("NoneForDelete"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ReplyReference {
    Unknown,
    None,
    Message(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PerceptionAudience {
    Direct { participant: Option<ActorId> },
    Group,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageEvent {
    pub source_identity: SourceEventIdentity,
    pub scope: ConversationScope,
    pub message_id: String,
    pub operation: MessageOperation,
    pub actor: Option<ActorId>,
    pub audience: PerceptionAudience,
    pub addressed_entity: Option<EntityId>,
    pub mentions_own_account: Option<bool>,
    pub mentions: Option<Vec<ActorId>>,
    pub reply_to: ReplyReference,
    pub occurred_at: Option<u64>,
    pub observed_at: u64,
    pub content: MessageContent,
    pub origin: Origin,
    pub attribution_confident: bool,
}

impl MessageEvent {
    pub fn queued_bytes(&self) -> usize {
        let text = match &self.content {
            MessageContent::Present(text) => text.len(),
            _ => 0,
        };
        let reply = match &self.reply_to {
            ReplyReference::Message(id) => id.len(),
            _ => 0,
        };
        let audience = match &self.audience {
            PerceptionAudience::Direct {
                participant: Some(id),
            } => id.as_str().len(),
            _ => 0,
        };
        let mentions = self.mentions.iter().flatten().fold(0usize, |total, actor| {
            total
                .saturating_add(size_of::<ActorId>())
                .saturating_add(actor.as_str().len())
        });
        [
            size_of::<Self>(),
            text,
            reply,
            audience,
            mentions,
            self.scope.account.len(),
            self.scope.conversation.len(),
            self.scope.thread.as_deref().map_or(0, str::len),
            self.message_id.len(),
            self.source_identity.stable_id().map_or(0, str::len),
            self.actor.as_ref().map_or(0, |id| id.as_str().len()),
            self.addressed_entity
                .as_ref()
                .map_or(0, |id| id.as_str().len()),
        ]
        .into_iter()
        .fold(0, usize::saturating_add)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct SourceAccount {
    pub platform: Platform,
    pub account: String,
}

impl From<&ConversationScope> for SourceAccount {
    fn from(scope: &ConversationScope) -> Self {
        Self {
            platform: scope.platform,
            account: scope.account.clone(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceCheckpoint {
    pub account: SourceAccount,
    pub epoch: u64,
    pub cursor: i64,
    pub last_observed_at_ms: u64,
    pub policy_revision: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CheckpointTransition {
    pub expected: Option<SourceCheckpoint>,
    pub next: SourceCheckpoint,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IngressReceipt {
    AcceptedTransient,
    AcceptedDurable { sequence: u64 },
    IgnoredByPolicy,
    Duplicate,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IngressError {
    Retryable,
    Unavailable,
    Invalid,
}

impl From<crate::CommitError> for IngressError {
    fn from(error: crate::CommitError) -> Self {
        match error {
            crate::CommitError::Busy | crate::CommitError::RevisionConflict { .. } => {
                Self::Retryable
            }
            crate::CommitError::InvalidInput | crate::CommitError::IdempotencyConflict => {
                Self::Invalid
            }
            _ => Self::Unavailable,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MessageMetadata {
    pub scope: ConversationScope,
    pub operation: MessageOperation,
    pub message_id: String,
    pub speaker: Option<ActorId>,
    pub addressed_entity: Option<EntityId>,
    pub mentions: Option<Vec<ActorId>>,
    pub reply_to: ReplyReference,
    pub observed_at: u64,
    pub occurred_at: Option<u64>,
    pub attribution_confident: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReplayStatus {
    New,
    AlreadyTerminal,
    Uncertain,
}
