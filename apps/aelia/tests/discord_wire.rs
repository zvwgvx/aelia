use aelia_infra::platform::discord::bot::wire::{WireError, parse_channel, parse_message_dispatch};
use aelia_infra::platform::discord::normalization::{DiscordChannel, DiscordEvent, Field};
use serde_json::json;

#[test]
fn channel_metadata_classifies_scope_and_rejects_incomplete_threads() {
    assert_eq!(
        parse_channel(&json!({"id":"123","type":1})).unwrap(),
        DiscordChannel::DirectMessage {
            channel_id: "123".into()
        }
    );
    assert_eq!(
        parse_channel(&json!({"id":"123","type":3})).unwrap(),
        DiscordChannel::GroupDirectMessage {
            channel_id: "123".into()
        }
    );
    assert_eq!(
        parse_channel(&json!({"id":"123","type":0,"guild_id":"99"})).unwrap(),
        DiscordChannel::GuildChannel {
            guild_id: "99".into(),
            channel_id: "123".into()
        }
    );
    assert_eq!(
        parse_channel(&json!({"id":"123","type":11,"guild_id":"99","parent_id":"88"})).unwrap(),
        DiscordChannel::GuildThread {
            guild_id: "99".into(),
            parent_channel_id: Some("88".into()),
            thread_id: "123".into()
        }
    );
    assert!(parse_channel(&json!({"id":"123","type":11,"guild_id":"99"})).is_err());
    assert!(parse_channel(&json!({"id":"123","type":1,"guild_id":"99"})).is_err());
    assert!(parse_channel(&json!({"id":"123","type":999})).is_err());
}

#[test]
fn parses_create_without_inventing_missing_content_or_metadata() {
    let channel = DiscordChannel::DirectMessage {
        channel_id: "123".into(),
    };
    let message = parse_message_dispatch(
        "MESSAGE_CREATE",
        &json!({"id":"456", "channel_id":"123", "author":{"id":"789"}}),
        channel,
        100,
    )
    .unwrap()
    .unwrap();
    assert_eq!(message.actor_id.as_deref(), Some("789"));
    assert_eq!(message.event, DiscordEvent::Create { content: None });
    assert_eq!(message.mentions, Field::Unknown);
    assert_eq!(message.reply_to, Field::Unknown);
}

#[test]
fn reply_reference_requires_confirmed_same_channel() {
    let channel = DiscordChannel::DirectMessage {
        channel_id: "123".into(),
    };
    for reference in [
        json!({"message_id":"456", "channel_id":"other"}),
        json!({"message_id":"456"}),
    ] {
        let message = parse_message_dispatch(
            "MESSAGE_CREATE",
            &json!({"id":"789", "channel_id":"123", "message_reference":reference}),
            channel.clone(),
            100,
        )
        .unwrap()
        .unwrap();
        assert_eq!(message.reply_to, Field::Unknown);
    }
    let message = parse_message_dispatch("MESSAGE_CREATE", &json!({"id":"789", "channel_id":"123", "message_reference":{"message_id":"456", "channel_id":"123"}}), channel, 100).unwrap().unwrap();
    assert_eq!(message.reply_to, Field::Known(Some("456".into())));
}

#[test]
fn rejects_mismatched_channel_and_keeps_edit_revision_unknown() {
    let channel = DiscordChannel::DirectMessage {
        channel_id: "123".into(),
    };
    assert_eq!(
        parse_message_dispatch(
            "MESSAGE_CREATE",
            &json!({"id":"456", "channel_id":"other"}),
            channel.clone(),
            100
        ),
        Err(WireError::ChannelMismatch)
    );
    assert_eq!(
        parse_message_dispatch(
            "MESSAGE_CREATE",
            &json!({"id":"456", "channel_id":"123", "guild_id":"999"}),
            channel.clone(),
            100
        ),
        Err(WireError::ChannelMismatch)
    );
    let message = parse_message_dispatch(
        "MESSAGE_UPDATE",
        &json!({"id":"456", "channel_id":"123", "content":"hi"}),
        channel,
        100,
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        message.event,
        DiscordEvent::Edit {
            content: Some("hi".into()),
            stable_revision: None
        }
    );
}

#[test]
fn verified_edit_timestamp_identifies_revision_independently_of_local_observation() {
    let channel = DiscordChannel::DirectMessage {
        channel_id: "123".into(),
    };
    let parse = |timestamp: &str, observed| {
        parse_message_dispatch(
            "MESSAGE_UPDATE",
            &json!({"id":"456","channel_id":"123","content":"hi","edited_timestamp":timestamp}),
            channel.clone(),
            observed,
        )
        .unwrap()
        .unwrap()
    };
    let utc = parse("1970-01-02T00:00:00.123456Z", 100);
    let offset = parse("1970-01-02T01:00:00.123456+01:00", 300);
    assert_eq!(utc.event, offset.event);
    assert_eq!(utc.occurred_at, Some(86_400_123));
    assert_eq!(offset.observed_at, 300);
    let invalid = parse("2026-02-29T00:00:00Z", 500);
    assert_eq!(invalid.occurred_at, None);
    assert!(matches!(
        invalid.event,
        DiscordEvent::Edit {
            stable_revision: None,
            ..
        }
    ));
}
