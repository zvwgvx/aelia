use aelia_infra::platform::discord::normalization::{
    Audience, ContentStatus, ConversationKind, ConversationScope, DiscordChannel, DiscordEvent,
    DiscordMessage, DiscordMode, DiscordNormalizer, EventKind, Field, Origin, SourceEventIdentity,
};

fn dm_message(event: DiscordEvent) -> DiscordMessage {
    DiscordMessage {
        channel: DiscordChannel::DirectMessage {
            channel_id: "dm-1".into(),
        },
        message_id: "message-1".into(),
        actor_id: Some("external-user".into()),
        known_own_output: false,
        mentions: Field::Known(vec![]),
        reply_to: Field::Known(None),
        occurred_at: Some(100),
        observed_at: 200,
        event,
    }
}

#[test]
fn bot_dm_create_preserves_scope_actor_and_source_identity() {
    let normalizer = DiscordNormalizer::new(DiscordMode::Bot, "bot-account", "bot-user")
        .expect("valid adapter identity");
    let message = dm_message(DiscordEvent::Create {
        content: Some("hello".into()),
    });

    let normalized = normalizer
        .normalize(message)
        .expect("valid event")
        .expect("external event");

    assert_eq!(
        normalized.scope,
        ConversationScope {
            platform: DiscordMode::Bot,
            account_id: "bot-account".into(),
            conversation_id: "dm-1".into(),
            thread_id: None,
            kind: ConversationKind::DirectMessage,
        }
    );
    assert_eq!(normalized.message_id, "message-1");
    assert_eq!(normalized.kind, EventKind::Create);
    assert_eq!(
        normalized.source_identity,
        SourceEventIdentity::Create {
            message_id: "message-1".into(),
        }
    );
    assert_eq!(normalized.actor_id.as_deref(), Some("external-user"));
    assert_eq!(normalized.origin, Origin::External);
    assert_eq!(normalized.audience, Audience::Direct);
    assert_eq!(normalized.content, ContentStatus::Present("hello".into()));
    assert_eq!(normalized.occurred_at, Some(100));
    assert_eq!(normalized.observed_at, 200);
}

#[test]
fn bot_and_selfbot_keep_identical_channel_and_actor_ids_in_separate_scopes() {
    let bot = DiscordNormalizer::new(DiscordMode::Bot, "account-a", "own-user").unwrap();
    let selfbot = DiscordNormalizer::new(DiscordMode::Selfbot, "account-a", "own-user").unwrap();
    let other_bot = DiscordNormalizer::new(DiscordMode::Bot, "account-b", "own-user").unwrap();
    let input = dm_message(DiscordEvent::Create {
        content: Some("hi".into()),
    });
    let bot_event = bot.normalize(input.clone()).unwrap().unwrap();
    let selfbot_event = selfbot.normalize(input.clone()).unwrap().unwrap();
    let other_event = other_bot.normalize(input).unwrap().unwrap();
    assert_ne!(bot_event.scope, selfbot_event.scope);
    assert_ne!(bot_event.scope, other_event.scope);
    assert_eq!(selfbot_event.scope.platform, DiscordMode::Selfbot);
    assert_eq!(other_event.scope.account_id, "account-b");
}

#[test]
fn guild_threads_require_and_preserve_parent_and_distinct_thread_identity() {
    let normalizer = DiscordNormalizer::new(DiscordMode::Bot, "bot", "bot-user").unwrap();
    let mut parent_message = dm_message(DiscordEvent::Create { content: None });
    parent_message.channel = DiscordChannel::GuildChannel {
        guild_id: "guild-1".into(),
        channel_id: "channel-1".into(),
    };
    let mut thread_message = parent_message.clone();
    thread_message.channel = DiscordChannel::GuildThread {
        guild_id: "guild-1".into(),
        parent_channel_id: Some("channel-1".into()),
        thread_id: "thread-1".into(),
    };
    let parent = normalizer.normalize(parent_message).unwrap().unwrap();
    let thread = normalizer
        .normalize(thread_message.clone())
        .unwrap()
        .unwrap();
    assert_eq!(thread.scope.conversation_id, "channel-1");
    assert_eq!(thread.scope.thread_id.as_deref(), Some("thread-1"));
    assert_ne!(parent.scope, thread.scope);
    assert_eq!(
        thread.audience,
        Audience::Guild {
            guild_id: "guild-1".into()
        }
    );
    thread_message.channel = DiscordChannel::GuildThread {
        guild_id: "guild-1".into(),
        parent_channel_id: None,
        thread_id: "thread-1".into(),
    };
    assert!(normalizer.normalize(thread_message).is_err());
}

#[test]
fn mention_and_reply_information_is_preserved_without_assuming_missing_values() {
    let normalizer = DiscordNormalizer::new(DiscordMode::Selfbot, "account", "own-user").unwrap();
    let mut input = dm_message(DiscordEvent::Create {
        content: Some("reply".into()),
    });
    input.mentions = Field::Known(vec!["someone-else".into(), "own-user".into()]);
    input.reply_to = Field::Known(Some("prior-message".into()));
    let event = normalizer.normalize(input.clone()).unwrap().unwrap();
    assert_eq!(
        event.mentions,
        Field::Known(vec!["someone-else".into(), "own-user".into()])
    );
    assert_eq!(event.mentioned_own_account, Some(true));
    assert_eq!(event.reply_to, Field::Known(Some("prior-message".into())));
    input.mentions = Field::Unknown;
    input.reply_to = Field::Unknown;
    let unknown = normalizer.normalize(input).unwrap().unwrap();
    assert_eq!(unknown.mentions, Field::Unknown);
    assert_eq!(unknown.mentioned_own_account, None);
    assert_eq!(unknown.reply_to, Field::Unknown);
}

#[test]
fn message_content_missing_and_empty_are_distinct_for_create_and_edit() {
    let normalizer = DiscordNormalizer::new(DiscordMode::Bot, "bot", "own").unwrap();
    for event in [
        DiscordEvent::Create { content: None },
        DiscordEvent::Edit {
            content: None,
            stable_revision: None,
        },
    ] {
        let normalized = normalizer.normalize(dm_message(event)).unwrap().unwrap();
        assert_eq!(normalized.content, ContentStatus::Unavailable);
    }
    for event in [
        DiscordEvent::Create {
            content: Some(String::new()),
        },
        DiscordEvent::Edit {
            content: Some(String::new()),
            stable_revision: None,
        },
    ] {
        let normalized = normalizer.normalize(dm_message(event)).unwrap().unwrap();
        assert_eq!(normalized.content, ContentStatus::Present(String::new()));
    }
}

#[test]
fn edit_revision_identity_is_distinct_and_missing_revision_never_invents_one() {
    let normalizer = DiscordNormalizer::new(DiscordMode::Bot, "bot", "own").unwrap();
    let create = normalizer
        .normalize(dm_message(DiscordEvent::Create { content: None }))
        .unwrap()
        .unwrap();
    let mut first = dm_message(DiscordEvent::Edit {
        content: Some("edited".into()),
        stable_revision: Some("revision-1".into()),
    });
    let edit = normalizer.normalize(first.clone()).unwrap().unwrap();
    first.observed_at = 999;
    let replay = normalizer.normalize(first).unwrap().unwrap();
    let unknown = normalizer
        .normalize(dm_message(DiscordEvent::Edit {
            content: None,
            stable_revision: None,
        }))
        .unwrap()
        .unwrap();
    assert_eq!(edit.kind, EventKind::Edit);
    assert_eq!(
        edit.source_identity,
        SourceEventIdentity::Edit {
            message_id: "message-1".into(),
            revision: "revision-1".into(),
        }
    );
    assert_ne!(edit.source_identity, create.source_identity);
    assert_eq!(edit.source_identity, replay.source_identity);
    assert_eq!(unknown.source_identity, SourceEventIdentity::Unavailable);
}

#[test]
fn deletion_is_a_distinct_contentless_event_even_when_actor_is_missing() {
    let normalizer = DiscordNormalizer::new(DiscordMode::Bot, "bot", "own").unwrap();
    let mut input = dm_message(DiscordEvent::Delete);
    input.actor_id = None;
    input.mentions = Field::Unknown;
    input.reply_to = Field::Unknown;
    input.occurred_at = None;
    let deletion = normalizer.normalize(input).unwrap().unwrap();
    assert_eq!(deletion.kind, EventKind::Delete);
    assert_eq!(
        deletion.source_identity,
        SourceEventIdentity::Delete {
            message_id: "message-1".into()
        }
    );
    assert_eq!(deletion.content, ContentStatus::NoneForDelete);
    assert_eq!(deletion.actor_id, None);
    assert_eq!(deletion.occurred_at, None);
}

#[test]
fn own_create_edit_delete_are_ignored_in_both_modes() {
    for mode in [DiscordMode::Bot, DiscordMode::Selfbot] {
        let normalizer = DiscordNormalizer::new(mode, "account", "own").unwrap();
        for event in [
            DiscordEvent::Create {
                content: Some("self".into()),
            },
            DiscordEvent::Edit {
                content: Some("self-edit".into()),
                stable_revision: None,
            },
            DiscordEvent::Delete,
        ] {
            let mut message = dm_message(event);
            message.actor_id = Some("own".into());
            assert!(normalizer.normalize(message).unwrap().is_none());
        }
        let mut known_own_deletion = dm_message(DiscordEvent::Delete);
        known_own_deletion.actor_id = None;
        known_own_deletion.known_own_output = true;
        assert!(normalizer.normalize(known_own_deletion).unwrap().is_none());
    }
}

#[test]
fn missing_scope_identity_is_rejected_instead_of_merging_conversations() {
    assert!(DiscordNormalizer::new(DiscordMode::Bot, "", "own").is_err());
    assert!(DiscordNormalizer::new(DiscordMode::Bot, "account", "").is_err());
    let normalizer = DiscordNormalizer::new(DiscordMode::Bot, "account", "own").unwrap();
    let mut input = dm_message(DiscordEvent::Create { content: None });
    input.message_id.clear();
    assert!(normalizer.normalize(input).is_err());
    let mut input = dm_message(DiscordEvent::Create { content: None });
    input.channel = DiscordChannel::DirectMessage {
        channel_id: "".into(),
    };
    assert!(normalizer.normalize(input).is_err());
    let mut input = dm_message(DiscordEvent::Edit {
        content: None,
        stable_revision: Some("".into()),
    });
    assert!(normalizer.normalize(input.clone()).is_err());
    input.event = DiscordEvent::Create { content: None };
    input.actor_id = Some("".into());
    assert!(normalizer.normalize(input).is_err());
}

#[test]
fn group_dm_has_direct_channel_identity_but_a_group_audience() {
    let normalizer = DiscordNormalizer::new(DiscordMode::Bot, "account", "own").unwrap();
    let mut input = dm_message(DiscordEvent::Create { content: None });
    input.channel = DiscordChannel::GroupDirectMessage {
        channel_id: "group-1".into(),
    };
    let event = normalizer.normalize(input).unwrap().unwrap();
    assert_eq!(event.scope.conversation_id, "group-1");
    assert_eq!(event.scope.kind, ConversationKind::GroupDirectMessage);
    assert_eq!(event.audience, Audience::GroupDirect);
}

#[test]
fn missing_or_empty_nested_identifiers_are_not_turned_into_known_targets() {
    let normalizer = DiscordNormalizer::new(DiscordMode::Bot, "account", "own").unwrap();
    let mut input = dm_message(DiscordEvent::Create { content: None });
    input.mentions = Field::Known(vec![String::new()]);
    assert!(normalizer.normalize(input.clone()).is_err());
    input.mentions = Field::Unknown;
    input.reply_to = Field::Known(Some(String::new()));
    assert!(normalizer.normalize(input).is_err());
}

#[test]
fn no_content_bearing_debug_output_is_generated_by_adapter_types() {
    let message = dm_message(DiscordEvent::Create {
        content: Some("private-synthetic-marker".into()),
    });
    assert!(!format!("{message:?}").contains("private-synthetic-marker"));
    let normalizer = DiscordNormalizer::new(DiscordMode::Bot, "account", "own").unwrap();
    let event = normalizer.normalize(message).unwrap().unwrap();
    assert!(!format!("{event:?}").contains("private-synthetic-marker"));
    assert!(!format!("{:?}", event.content).contains("private-synthetic-marker"));
}

#[test]
fn source_event_identifier_is_stable_and_scoped_with_lossless_component_boundaries() {
    let normalizer = DiscordNormalizer::new(DiscordMode::Bot, "account", "own").unwrap();
    let mut event_a = dm_message(DiscordEvent::Edit {
        content: None,
        stable_revision: Some("b:c".into()),
    });
    event_a.message_id = "a".into();
    let mut event_b = event_a.clone();
    event_b.message_id = "a:b".into();
    event_b.event = DiscordEvent::Edit {
        content: None,
        stable_revision: Some("c".into()),
    };
    let a = normalizer.normalize(event_a).unwrap().unwrap();
    let b = normalizer.normalize(event_b).unwrap().unwrap();
    assert_ne!(
        a.source_identity.to_domain_stable_id(),
        b.source_identity.to_domain_stable_id()
    );
    assert_eq!(SourceEventIdentity::Unavailable.to_domain_stable_id(), None);
    assert_ne!(
        SourceEventIdentity::Create {
            message_id: "1".into()
        }
        .to_domain_stable_id(),
        SourceEventIdentity::Delete {
            message_id: "1".into()
        }
        .to_domain_stable_id(),
    );
}

#[test]
fn identifiers_enforce_domain_boundaries_and_bounded_metadata() {
    assert!(DiscordNormalizer::new(DiscordMode::Bot, "a b", "own").is_err());
    assert!(DiscordNormalizer::new(DiscordMode::Bot, "a".repeat(129), "own").is_err());
    let normalizer = DiscordNormalizer::new(DiscordMode::Bot, "account", "own").unwrap();
    let mut input = dm_message(DiscordEvent::Create { content: None });
    input.channel = DiscordChannel::DirectMessage {
        channel_id: "*".into(),
    };
    assert!(normalizer.normalize(input.clone()).is_err());
    input.channel = DiscordChannel::DirectMessage {
        channel_id: "1".into(),
    };
    input.mentions = Field::Known(vec!["1".into(); 129]);
    assert!(normalizer.normalize(input).is_err());
}

#[test]
fn absent_actor_is_explicitly_unverified_and_is_not_assumed_to_be_own() {
    let normalizer = DiscordNormalizer::new(DiscordMode::Bot, "bot", "own").unwrap();
    let mut input = dm_message(DiscordEvent::Delete);
    input.actor_id = None;
    let event = normalizer.normalize(input).unwrap().unwrap();
    assert!(!event.attribution_confident);
}
