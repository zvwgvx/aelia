//! Offline Telegram Bot API message normalization and polling coordination.
//!
//! This module deliberately performs no network, credential or storage access.
//! Wire payloads are untrusted; only the fields needed for the text-first
//! contract are extracted. Message content is omitted from debug output.

use serde_json::Value;
use std::fmt;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChatKind {
    Private,
    Group,
    Supergroup,
    Channel,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MessageOperation {
    Create,
    Edit,
}

/// Telegram may supply both fields, including for messages sent on behalf of a chat.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Actor {
    pub user_id: Option<i64>,
    pub sender_chat_id: Option<i64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reply {
    InChat {
        message_id: i64,
    },
    External {
        chat_id: Option<i64>,
        message_id: Option<i64>,
    },
}

#[derive(Clone, PartialEq, Eq)]
pub enum MessageContent {
    Present(String),
    Unavailable,
}

impl fmt::Debug for MessageContent {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Present(_) => formatter.write_str("Present([redacted])"),
            Self::Unavailable => formatter.write_str("Unavailable"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TelegramMessageEvent {
    pub account: String,
    pub source_update_id: i64,
    pub chat_id: i64,
    pub chat_kind: ChatKind,
    pub topic_id: Option<i64>,
    pub message_id: i64,
    pub operation: MessageOperation,
    pub actor: Option<Actor>,
    pub reply_to: Option<Reply>,
    pub occurred_at: Option<u64>,
    pub edited_at: Option<u64>,
    pub content: MessageContent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NormalizeError {
    InvalidAccount,
    InvalidUpdate,
    AmbiguousMessage,
    InvalidMessage,
    InvalidChat,
}

/// Normalize a message update or return `None` for another update kind.
///
/// Unsupported updates still have a source ID and require a caller-selected
/// terminal or retryable disposition before the polling cursor may advance.
pub fn normalize_update(
    account: &str,
    update: &Value,
) -> Result<Option<TelegramMessageEvent>, NormalizeError> {
    let Some((source_update_id, message, operation, chat_id, chat_kind, topic_id)) =
        update_header(account, update)?
    else {
        return Ok(None);
    };
    let message_id = required_positive_id(message, "message_id")?;
    let user_id = optional_object_id(message, "from")?;
    if user_id.is_some_and(|id| id <= 0) {
        return Err(NormalizeError::InvalidMessage);
    }
    let sender_chat_id = optional_object_id(message, "sender_chat")?;
    let actor = if user_id.is_some() || sender_chat_id.is_some() {
        Some(Actor {
            user_id,
            sender_chat_id,
        })
    } else {
        None
    };
    let reply_to = match (
        message.get("reply_to_message"),
        message.get("external_reply"),
    ) {
        (Some(_), Some(_)) => return Err(NormalizeError::InvalidMessage),
        (Some(reply), None) => {
            if optional_object_id(reply, "chat")?.is_some_and(|id| id != chat_id) {
                return Err(NormalizeError::InvalidMessage);
            }
            Some(Reply::InChat {
                message_id: required_positive_id(reply, "message_id")?,
            })
        }
        (None, Some(reply)) => {
            if !reply.is_object() {
                return Err(NormalizeError::InvalidMessage);
            }
            Some(Reply::External {
                chat_id: optional_object_id(reply, "chat")?,
                message_id: optional_positive_id(reply, "message_id")?,
            })
        }
        (None, None) => None,
    };
    let content = match message.get("text") {
        None => MessageContent::Unavailable,
        Some(Value::String(text)) => MessageContent::Present(text.clone()),
        Some(_) => return Err(NormalizeError::InvalidMessage),
    };
    Ok(Some(TelegramMessageEvent {
        account: account.to_owned(),
        source_update_id,
        chat_id,
        chat_kind,
        topic_id,
        message_id,
        operation,
        actor,
        reply_to,
        occurred_at: optional_timestamp(message, "date")?,
        edited_at: optional_timestamp(message, "edit_date")?,
        content,
    }))
}

type UpdateHeader<'a> = (i64, &'a Value, MessageOperation, i64, ChatKind, Option<i64>);

pub(in crate::platform) fn update_header<'a>(
    account: &str,
    update: &'a Value,
) -> Result<Option<UpdateHeader<'a>>, NormalizeError> {
    if !aelia_domain::valid_perception_id(account) {
        return Err(NormalizeError::InvalidAccount);
    }
    let id = update
        .get("update_id")
        .and_then(Value::as_i64)
        .filter(|id| *id > 0 && *id < i64::MAX)
        .ok_or(NormalizeError::InvalidUpdate)?;
    let (message, operation) = match (update.get("message"), update.get("edited_message")) {
        (Some(_), Some(_)) => return Err(NormalizeError::AmbiguousMessage),
        (Some(message), None) => (message, MessageOperation::Create),
        (None, Some(message)) => (message, MessageOperation::Edit),
        (None, None) => return Ok(None),
    };
    let chat = message.get("chat").ok_or(NormalizeError::InvalidChat)?;
    let chat_id = chat
        .get("id")
        .and_then(Value::as_i64)
        .filter(|id| *id != 0)
        .ok_or(NormalizeError::InvalidChat)?;
    let chat_kind = match chat.get("type").and_then(Value::as_str) {
        Some("private") => ChatKind::Private,
        Some("group") => ChatKind::Group,
        Some("supergroup") => ChatKind::Supergroup,
        Some("channel") => ChatKind::Channel,
        _ => return Err(NormalizeError::InvalidChat),
    };
    let topic_id = optional_positive_id(message, "message_thread_id")?;
    Ok(Some((id, message, operation, chat_id, chat_kind, topic_id)))
}

fn required_positive_id(value: &Value, field: &str) -> Result<i64, NormalizeError> {
    value
        .get(field)
        .and_then(Value::as_i64)
        .filter(|id| *id > 0)
        .ok_or(NormalizeError::InvalidMessage)
}

fn optional_positive_id(value: &Value, field: &str) -> Result<Option<i64>, NormalizeError> {
    match value.get(field) {
        None => Ok(None),
        Some(value) => value
            .as_i64()
            .filter(|id| *id > 0)
            .map(Some)
            .ok_or(NormalizeError::InvalidMessage),
    }
}

fn optional_object_id(value: &Value, field: &str) -> Result<Option<i64>, NormalizeError> {
    match value.get(field) {
        None => Ok(None),
        Some(value) => value
            .get("id")
            .and_then(Value::as_i64)
            .filter(|id| *id != 0)
            .map(Some)
            .ok_or(NormalizeError::InvalidMessage),
    }
}

fn optional_timestamp(value: &Value, field: &str) -> Result<Option<u64>, NormalizeError> {
    match value.get(field) {
        None => Ok(None),
        Some(value) => value
            .as_u64()
            .map(Some)
            .ok_or(NormalizeError::InvalidMessage),
    }
}
