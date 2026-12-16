use aelia_core::perception::{IngressDecision, PerceptionPolicy};
use aelia_domain::{AppConfig, ConversationKind, ConversationScope, Platform};
use std::collections::BTreeMap;

#[test]
fn direct_audience_can_be_unknown_without_inventing_a_participant() {
    use aelia_domain::PerceptionAudience;
    let audience = PerceptionAudience::Direct { participant: None };
    assert_eq!(audience, PerceptionAudience::Direct { participant: None });
}

#[test]
fn message_content_debug_does_not_expose_text() {
    let content = aelia_domain::MessageContent::Present("private-message-text".into());
    assert!(!format!("{content:?}").contains("private-message-text"));
}
use std::path::PathBuf;

fn config(text: Option<&str>) -> Result<AppConfig, aelia_domain::ConfigError> {
    AppConfig::load_layered(
        PathBuf::from("/tmp/aelia-perception"),
        "aelia",
        text,
        &BTreeMap::new(),
        &BTreeMap::new(),
    )
}

fn scope(
    platform: Platform,
    account: &str,
    kind: ConversationKind,
    conversation: &str,
    thread: Option<&str>,
) -> ConversationScope {
    ConversationScope::new(platform, account, kind, conversation, thread).unwrap()
}

const CONFIG: &str = r#"
[[perception.adapters]]
platform = "discord_bot"
account = "account-a"
enabled = true
secret_ref = "env:AELIA_DISCORD_TOKEN"
[[perception.adapters.allowed_scopes]]
conversation_kind = "group"
conversation_id = "42"
observe = true
reply = false
[[perception.adapters.allowed_scopes]]
conversation_kind = "dm"
conversation_id = "dm-1"
observe = true
reply = true
"#;

#[test]
fn no_adapter_is_enabled_by_default() {
    let config = config(None).unwrap();
    assert!(config.perception.adapters.is_empty());
    let policy = PerceptionPolicy::new(&config.perception);
    assert_eq!(
        policy.authorize(&scope(
            Platform::DiscordBot,
            "account-a",
            ConversationKind::Direct,
            "dm-1",
            None
        )),
        IngressDecision::Denied
    );
}

#[test]
fn exact_platform_account_and_conversation_are_required() {
    let config = config(Some(CONFIG)).unwrap();
    let policy = PerceptionPolicy::new(&config.perception);
    assert_eq!(
        policy.authorize(&scope(
            Platform::DiscordBot,
            "account-a",
            ConversationKind::Group,
            "42",
            None
        )),
        IngressDecision::ObserveOnly
    );
    assert_eq!(
        policy.authorize(&scope(
            Platform::DiscordBot,
            "account-b",
            ConversationKind::Group,
            "42",
            None
        )),
        IngressDecision::Denied
    );
    assert_eq!(
        policy.authorize(&scope(
            Platform::TelegramBot,
            "account-a",
            ConversationKind::Group,
            "42",
            None
        )),
        IngressDecision::Denied
    );
    assert_eq!(
        policy.authorize(&scope(
            Platform::DiscordSelfbot,
            "account-a",
            ConversationKind::Group,
            "42",
            None
        )),
        IngressDecision::Denied
    );
    assert_eq!(
        policy.authorize(&scope(
            Platform::DiscordBot,
            "account-a",
            ConversationKind::Direct,
            "42",
            None
        )),
        IngressDecision::Denied
    );
}

#[test]
fn dm_whitelist_does_not_allow_other_dm_or_thread() {
    let config = config(Some(CONFIG)).unwrap();
    let policy = PerceptionPolicy::new(&config.perception);
    assert_eq!(
        policy.authorize(&scope(
            Platform::DiscordBot,
            "account-a",
            ConversationKind::Direct,
            "dm-1",
            None
        )),
        IngressDecision::ObserveAndReply
    );
    assert_eq!(
        policy.authorize(&scope(
            Platform::DiscordBot,
            "account-a",
            ConversationKind::Direct,
            "dm-2",
            None
        )),
        IngressDecision::Denied
    );
    assert_eq!(
        policy.authorize(&scope(
            Platform::DiscordBot,
            "account-a",
            ConversationKind::Group,
            "42",
            Some("thread-1")
        )),
        IngressDecision::Denied
    );
}

#[test]
fn explicitly_whitelisted_thread_is_allowed_but_siblings_are_not() {
    let text = format!(
        "{CONFIG}\n[[perception.adapters.allowed_scopes]]\nconversation_kind = \"group\"\nconversation_id = \"42\"\nthread_id = \"thread-1\"\nobserve = true\nreply = true\n"
    );
    let config = config(Some(&text)).unwrap();
    let policy = PerceptionPolicy::new(&config.perception);
    assert_eq!(
        policy.authorize(&scope(
            Platform::DiscordBot,
            "account-a",
            ConversationKind::Group,
            "42",
            Some("thread-1")
        )),
        IngressDecision::ObserveAndReply
    );
    assert_eq!(
        policy.authorize(&scope(
            Platform::DiscordBot,
            "account-a",
            ConversationKind::Group,
            "42",
            Some("thread-2")
        )),
        IngressDecision::Denied
    );
}

#[test]
fn disabled_adapter_never_authorizes_scopes() {
    let text = CONFIG.replace("enabled = true", "enabled = false");
    let config = config(Some(&text)).unwrap();
    let policy = PerceptionPolicy::new(&config.perception);
    assert_eq!(
        policy.authorize(&scope(
            Platform::DiscordBot,
            "account-a",
            ConversationKind::Direct,
            "dm-1",
            None
        )),
        IngressDecision::Denied
    );
}

#[test]
fn secret_literal_and_unknown_keys_are_rejected_without_leaking_content() {
    for value in ["raw-secret-value", "env:", "file:"] {
        let text = CONFIG.replace("env:AELIA_DISCORD_TOKEN", value);
        let err = config(Some(&text)).unwrap_err();
        assert!(matches!(err, aelia_domain::ConfigError::SecretMustBeRef));
        if value == "raw-secret-value" {
            assert!(!err.to_string().contains(value));
        }
    }
    assert!(config(Some(&format!("{CONFIG}\nunknown_privilege = true\n"))).is_err());
}

#[test]
fn invalid_and_wildcard_identifiers_are_rejected() {
    assert!(
        ConversationScope::new(
            Platform::DiscordBot,
            "account-a",
            ConversationKind::Group,
            "*",
            None
        )
        .is_err()
    );
    assert!(
        ConversationScope::new(
            Platform::DiscordBot,
            "",
            ConversationKind::Group,
            "42",
            None
        )
        .is_err()
    );
    assert!(
        config(Some(&CONFIG.replace(
            "conversation_id = \"42\"",
            "conversation_id = \"*\""
        )))
        .is_err()
    );
}

#[test]
fn telegram_negative_group_identifiers_are_valid_but_invalid_patterns_are_not() {
    assert!(
        ConversationScope::new(
            Platform::TelegramBot,
            "bot",
            ConversationKind::Group,
            "-100123456",
            None
        )
        .is_ok()
    );
    assert!(
        ConversationScope::new(
            Platform::TelegramBot,
            "bot",
            ConversationKind::Group,
            "--",
            None
        )
        .is_err()
    );
}

#[test]
fn noncanonical_secret_references_are_rejected() {
    for value in ["env:INVALID NAME", "env:abc\nnext", "file:relative", "env:"] {
        let text = CONFIG.replace("env:AELIA_DISCORD_TOKEN", value);
        assert!(config(Some(&text)).is_err(), "accepted invalid reference");
    }
}

#[test]
fn permission_revision_changes_with_scope_but_not_secret_value() {
    let a = config(Some(CONFIG)).unwrap();
    let b = config(Some(&CONFIG.replace("dm-1", "dm-2"))).unwrap();
    assert_ne!(a.perception.revision(), b.perception.revision());
    let first = a.perception.revision();
    assert_eq!(first, config(Some(CONFIG)).unwrap().perception.revision());
}
