use super::super::normalization::{DiscordChannel, DiscordEvent, DiscordMessage, Field};
use serde_json::Value;

#[derive(Debug, PartialEq, Eq)]
pub enum WireError {
    InvalidPayload,
    ChannelMismatch,
}

pub fn parse_channel(payload: &Value) -> Result<DiscordChannel, WireError> {
    let id = payload
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .ok_or(WireError::InvalidPayload)?;
    let kind = payload
        .get("type")
        .and_then(Value::as_u64)
        .ok_or(WireError::InvalidPayload)?;
    let guild = payload.get("guild_id");
    let guild_id = || {
        guild
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .ok_or(WireError::InvalidPayload)
    };
    match kind {
        1 | 3 if guild.is_none() || guild == Some(&Value::Null) => {
            if kind == 1 {
                Ok(DiscordChannel::DirectMessage {
                    channel_id: id.to_owned(),
                })
            } else {
                Ok(DiscordChannel::GroupDirectMessage {
                    channel_id: id.to_owned(),
                })
            }
        }
        0 | 5 | 15 | 16 => Ok(DiscordChannel::GuildChannel {
            guild_id: guild_id()?.to_owned(),
            channel_id: id.to_owned(),
        }),
        10..=12 => {
            let parent = payload
                .get("parent_id")
                .and_then(Value::as_str)
                .filter(|id| !id.is_empty())
                .ok_or(WireError::InvalidPayload)?;
            Ok(DiscordChannel::GuildThread {
                guild_id: guild_id()?.to_owned(),
                parent_channel_id: Some(parent.to_owned()),
                thread_id: id.to_owned(),
            })
        }
        _ => Err(WireError::InvalidPayload),
    }
}

pub fn parse_message_dispatch(
    event_name: &str,
    payload: &Value,
    channel: DiscordChannel,
    observed_at: u64,
) -> Result<Option<DiscordMessage>, WireError> {
    if !matches!(
        event_name,
        "MESSAGE_CREATE" | "MESSAGE_UPDATE" | "MESSAGE_DELETE"
    ) {
        return Ok(None);
    }
    let id = payload
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .ok_or(WireError::InvalidPayload)?;
    let channel_id = payload
        .get("channel_id")
        .and_then(Value::as_str)
        .ok_or(WireError::InvalidPayload)?;
    let expected = match &channel {
        DiscordChannel::DirectMessage { channel_id }
        | DiscordChannel::GroupDirectMessage { channel_id }
        | DiscordChannel::GuildChannel { channel_id, .. } => channel_id,
        DiscordChannel::GuildThread { thread_id, .. } => thread_id,
    };
    if channel_id != expected {
        return Err(WireError::ChannelMismatch);
    }
    let guild = match payload.get("guild_id") {
        None | Some(Value::Null) => None,
        Some(Value::String(id)) => Some(id.as_str()),
        _ => return Err(WireError::InvalidPayload),
    };
    match &channel {
        DiscordChannel::DirectMessage { .. } | DiscordChannel::GroupDirectMessage { .. }
            if guild.is_some() =>
        {
            return Err(WireError::ChannelMismatch);
        }
        DiscordChannel::GuildChannel { guild_id, .. }
        | DiscordChannel::GuildThread { guild_id, .. }
            if guild != Some(guild_id.as_str()) =>
        {
            return Err(WireError::ChannelMismatch);
        }
        _ => {}
    }
    let content = match payload.get("content") {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) => Some(text.clone()),
        _ => return Err(WireError::InvalidPayload),
    };
    let actor_id = match payload.get("author") {
        None | Some(Value::Null) => None,
        Some(author) => Some(
            author
                .get("id")
                .and_then(Value::as_str)
                .ok_or(WireError::InvalidPayload)?
                .to_owned(),
        ),
    };
    let mentions = match payload.get("mentions") {
        None => Field::Unknown,
        Some(Value::Array(mentions)) => Field::Known(
            mentions
                .iter()
                .map(|item| {
                    item.get("id")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                        .ok_or(WireError::InvalidPayload)
                })
                .collect::<Result<Vec<_>, _>>()?,
        ),
        _ => return Err(WireError::InvalidPayload),
    };
    let reply_to = match payload.get("message_reference") {
        None => Field::Unknown,
        Some(Value::Null) => Field::Known(None),
        Some(reference) => match (reference.get("channel_id"), reference.get("message_id")) {
            (Some(Value::String(reference_channel)), Some(Value::String(id)))
                if reference_channel == channel_id && !id.is_empty() =>
            {
                Field::Known(Some(id.clone()))
            }
            _ => Field::Unknown,
        },
    };
    let occurred_at = match event_name {
        "MESSAGE_CREATE" => payload.get("timestamp"),
        "MESSAGE_UPDATE" => payload.get("edited_timestamp"),
        _ => None,
    }
    .and_then(Value::as_str)
    .and_then(timestamp_micros);
    let event = match event_name {
        "MESSAGE_CREATE" => DiscordEvent::Create { content },
        "MESSAGE_UPDATE" => DiscordEvent::Edit {
            stable_revision: content
                .as_ref()
                .and(occurred_at)
                .map(|value| value.to_string()),
            content,
        },
        _ => DiscordEvent::Delete,
    };
    Ok(Some(DiscordMessage {
        channel,
        message_id: id.to_owned(),
        actor_id,
        known_own_output: false,
        mentions,
        reply_to,
        occurred_at: occurred_at.map(|time| time / 1_000),
        observed_at,
        event,
    }))
}

fn timestamp_micros(value: &str) -> Option<u64> {
    let bytes = value.as_bytes();
    let number = |part: &[u8]| -> Option<i64> {
        if part.is_empty() || !part.iter().all(u8::is_ascii_digit) {
            return None;
        }
        std::str::from_utf8(part).ok()?.parse().ok()
    };
    if !(20..=32).contains(&bytes.len())
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || bytes[10] != b'T'
        || bytes[13] != b':'
        || bytes[16] != b':'
    {
        return None;
    }
    let year = number(&bytes[..4])?;
    let month = number(&bytes[5..7])?;
    let day = number(&bytes[8..10])?;
    let hour = number(&bytes[11..13])?;
    let minute = number(&bytes[14..16])?;
    let second = number(&bytes[17..19])?;
    let leap = |year: i64| year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let months = [
        31,
        if leap(year) { 29 } else { 28 },
        31,
        30,
        31,
        30,
        31,
        31,
        30,
        31,
        30,
        31,
    ];
    if year < 1970
        || !(1..=12).contains(&month)
        || !(1..=months[month as usize - 1]).contains(&day)
        || hour > 23
        || minute > 59
        || second > 59
    {
        return None;
    }
    let tail = &bytes[19..];
    let zone = tail
        .iter()
        .position(|byte| matches!(byte, b'Z' | b'+' | b'-'))?;
    let fraction = match &tail[..zone] {
        [] => 0,
        [b'.', digits @ ..] if (1..=6).contains(&digits.len()) => {
            number(digits)? * 10_i64.pow(6 - digits.len() as u32)
        }
        _ => return None,
    };
    let offset = match &tail[zone..] {
        [b'Z'] => 0,
        [sign @ (b'+' | b'-'), a, b, b':', c, d] => {
            let hours = number(&[*a, *b])?;
            let minutes = number(&[*c, *d])?;
            if hours > 23 || minutes > 59 || (*sign == b'-' && hours == 0 && minutes == 0) {
                return None;
            }
            (hours * 3_600 + minutes * 60) * if *sign == b'+' { 1 } else { -1 }
        }
        _ => return None,
    };
    let leaps = |end_year: i64| end_year / 4 - end_year / 100 + end_year / 400;
    let days = (year - 1970) * 365 + leaps(year - 1) - leaps(1969)
        + months[..month as usize - 1].iter().sum::<i64>()
        + day
        - 1;
    let utc_seconds = days * 86_400 + hour * 3_600 + minute * 60 + second - offset;
    u64::try_from(utc_seconds * 1_000_000 + fraction).ok()
}
