use aelia_core::perception::{IngressDecision, PerceptionPolicy};
use aelia_domain::{AppConfig, MessageContent, PerceptionAudience};
use aelia_infra::platform::discord::normalization::{
    DiscordChannel, DiscordEvent, DiscordMessage, DiscordMode, DiscordNormalizer, Field,
};
use aelia_infra::platform::ingress::{discord_ingress, telegram_ingress};
use serde_json::json;
use std::{collections::BTreeMap, path::PathBuf};

fn policy_config() -> AppConfig {
    AppConfig::load_layered(
        PathBuf::from("/tmp/aelia-ingress"),
        "aelia",
        Some(
            r#"
[[perception.adapters]]
platform = "telegram_bot"
account = "bot"
enabled = true
secret_ref = "env:AELIA_TELEGRAM_TOKEN"
[[perception.adapters.allowed_scopes]]
conversation_kind = "dm"
conversation_id = "23"
observe = true
reply = true
"#,
        ),
        &BTreeMap::new(),
        &BTreeMap::new(),
    )
    .unwrap()
}

#[test]
fn discord_ingress_discards_unlisted_and_preserves_missing_content() {
    let config = AppConfig::load_layered(
        PathBuf::from("/tmp/aelia-ingress"),
        "aelia",
        Some(
            r#"
[[perception.adapters]]
platform = "discord_bot"
account = "bot"
enabled = true
secret_ref = "env:AELIA_DISCORD_TOKEN"
[[perception.adapters.allowed_scopes]]
conversation_kind = "dm"
conversation_id = "allowed"
observe = true
reply = true
"#,
        ),
        &BTreeMap::new(),
        &BTreeMap::new(),
    )
    .unwrap();
    let policy = PerceptionPolicy::new(&config.perception);
    let normalizer = DiscordNormalizer::new(DiscordMode::Bot, "bot", "own").unwrap();
    let mut message = DiscordMessage {
        channel: DiscordChannel::DirectMessage {
            channel_id: "allowed".into(),
        },
        message_id: "1".into(),
        actor_id: None,
        known_own_output: false,
        mentions: Field::Unknown,
        reply_to: Field::Unknown,
        occurred_at: None,
        observed_at: 200,
        event: DiscordEvent::Create { content: None },
    };
    let admitted = discord_ingress(&policy, &normalizer, message.clone())
        .unwrap()
        .unwrap();
    assert_eq!(admitted.permission, IngressDecision::ObserveOnly);
    assert_eq!(admitted.event.content, MessageContent::Unavailable);
    assert_eq!(
        admitted.event.reply_to,
        aelia_domain::ReplyReference::Unknown
    );
    message.channel = DiscordChannel::DirectMessage {
        channel_id: "other".into(),
    };
    assert!(
        discord_ingress(&policy, &normalizer, message)
            .unwrap()
            .is_none()
    );
}

#[test]
fn discord_wire_admission_enforces_scope_and_backpressure() {
    use aelia_infra::platform::ingress::{DiscordAdmission, enqueue_discord_dispatch};
    use aelia_infra::platform::queue::AdmissionQueue;
    let config = AppConfig::load_layered(
        PathBuf::from("/tmp/aelia-ingress"),
        "aelia",
        Some(
            r#"
[[perception.adapters]]
platform = "discord_bot"
account = "bot"
enabled = true
secret_ref = "env:AELIA_DISCORD_TOKEN"
[[perception.adapters.allowed_scopes]]
conversation_kind = "dm"
conversation_id = "123"
observe = true
reply = true
"#,
        ),
        &BTreeMap::new(),
        &BTreeMap::new(),
    )
    .unwrap();
    let policy = PerceptionPolicy::new(&config.perception);
    let normalizer = DiscordNormalizer::new(DiscordMode::Bot, "bot", "own").unwrap();
    let (sender, receiver) = AdmissionQueue::bounded(1).unwrap();
    let channel = DiscordChannel::DirectMessage {
        channel_id: "123".into(),
    };
    let payload = json!({"id":"456", "channel_id":"123", "author":{"id":"789"}, "content":"hello"});
    assert_eq!(
        enqueue_discord_dispatch(
            &policy,
            &normalizer,
            "MESSAGE_CREATE",
            &payload,
            channel.clone(),
            200,
            &sender
        )
        .unwrap(),
        DiscordAdmission::Queued
    );
    assert_eq!(
        enqueue_discord_dispatch(
            &policy,
            &normalizer,
            "MESSAGE_CREATE",
            &payload,
            channel.clone(),
            200,
            &sender
        )
        .unwrap(),
        DiscordAdmission::Retry
    );
    assert_eq!(
        receiver.try_recv().unwrap().event.content,
        MessageContent::Present("hello".into())
    );
    drop(receiver);
    assert_eq!(
        enqueue_discord_dispatch(
            &policy,
            &normalizer,
            "MESSAGE_CREATE",
            &payload,
            channel,
            200,
            &sender
        )
        .unwrap(),
        DiscordAdmission::Disconnected
    );
    let denied = json!({"id":"456", "channel_id":"999", "content":"secret"});
    assert_eq!(
        enqueue_discord_dispatch(
            &policy,
            &normalizer,
            "MESSAGE_CREATE",
            &denied,
            DiscordChannel::DirectMessage {
                channel_id: "999".into()
            },
            200,
            &sender
        )
        .unwrap(),
        DiscordAdmission::Ignored
    );
}

#[test]
fn discord_pending_dispatch_retries_backpressure_without_duplicate_enqueue() {
    use aelia_infra::platform::discord::bot::runtime::{DispatchAdmission, PendingDiscordDispatch};
    use aelia_infra::platform::queue::AdmissionQueue;
    let config = AppConfig::load_layered(
        PathBuf::from("/tmp/aelia-ingress"),
        "aelia",
        Some(
            r#"
[[perception.adapters]]
platform = "discord_bot"
account = "bot"
enabled = true
secret_ref = "env:AELIA_DISCORD_TOKEN"
[[perception.adapters.allowed_scopes]]
conversation_kind = "dm"
conversation_id = "123"
observe = true
reply = false
"#,
        ),
        &BTreeMap::new(),
        &BTreeMap::new(),
    )
    .unwrap();
    let policy = PerceptionPolicy::new(&config.perception);
    let normalizer = DiscordNormalizer::new(DiscordMode::Bot, "bot", "own").unwrap();
    let (sender, receiver) = AdmissionQueue::bounded(1).unwrap();
    let channel = DiscordChannel::DirectMessage {
        channel_id: "123".into(),
    };
    let payload = json!({"id":"456", "channel_id":"123", "author":{"id":"789"}, "content":"hello"});
    let mut first = PendingDiscordDispatch::new("MESSAGE_CREATE".into(), payload.clone());
    let mut second = PendingDiscordDispatch::new("MESSAGE_CREATE".into(), payload);
    assert_eq!(
        first
            .admit(&policy, &normalizer, channel.clone(), 200, &sender)
            .unwrap(),
        DispatchAdmission::Queued
    );
    assert_eq!(
        first
            .admit(&policy, &normalizer, channel.clone(), 200, &sender)
            .unwrap(),
        DispatchAdmission::AwaitingCompletion
    );
    assert_eq!(
        second
            .admit(&policy, &normalizer, channel.clone(), 200, &sender)
            .unwrap(),
        DispatchAdmission::Retry
    );
    receiver.try_recv().unwrap();
    assert_eq!(
        second
            .admit(&policy, &normalizer, channel, 200, &sender)
            .unwrap(),
        DispatchAdmission::Queued
    );
    receiver.try_recv().unwrap();
    assert!(receiver.try_recv().is_err());
}

#[test]
fn telegram_driver_waits_for_completion_before_checkpointing() {
    use aelia_infra::platform::queue::AdmissionQueue;
    use aelia_infra::platform::telegram::bot::polling::{
        PendingAction, PollingState, ReplayEvidence,
    };
    use aelia_infra::platform::telegram::bot::runtime::{AdmissionOutcome, TelegramDriver};
    use aelia_infra::platform::telegram::bot::transport::TelegramTransport;
    use std::io::{Read, Write};
    use std::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        let mut request = [0; 8192];
        assert!(socket.read(&mut request).unwrap() > 0);
        let body = r#"{"ok":true,"result":[{"update_id":120,"message":{"message_id":45,"chat":{"id":23,"type":"private"},"text":"hello"}}]}"#;
        write!(
            socket,
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        )
        .unwrap();
    });
    let transport =
        TelegramTransport::for_loopback_fixture(&format!("http://{address}"), "fixture-token")
            .unwrap();
    let config = policy_config();
    let policy = PerceptionPolicy::new(&config.perception);
    let (sender, receiver) = AdmissionQueue::bounded(1).unwrap();
    let mut driver = TelegramDriver::new(PollingState::restore(None, "bot", 200).unwrap());
    assert_eq!(
        driver.fetch(&transport, || 200, 0).unwrap(),
        PendingAction::Reconcile(120)
    );
    assert_eq!(
        driver.reconcile(ReplayEvidence::New, |_| Ok(())).unwrap(),
        PendingAction::Process(120)
    );
    assert!(driver.complete(120, |_, _| Ok(())).is_err());
    assert_eq!(
        driver.admit(&policy, 200, &sender).unwrap(),
        AdmissionOutcome::Queued
    );
    assert!(driver.complete(121, |_, _| Ok(())).is_err());
    assert_eq!(
        driver.admit(&policy, 200, &sender).unwrap(),
        AdmissionOutcome::AwaitingCompletion
    );
    assert!(driver.fetch(&transport, || 201, 0).is_err());
    let admitted = receiver.try_recv().unwrap();
    let first_attempt = admitted.correlation.unwrap();
    assert!(matches!(
        first_attempt,
        aelia_infra::platform::ingress::AdmissionCorrelation::TelegramAttempt {
            update_id: 120,
            ..
        }
    ));
    assert_eq!(
        driver.retry_completion(&first_attempt).unwrap(),
        PendingAction::Process(120)
    );
    assert!(driver.complete(120, |_, _| Ok(())).is_err());
    assert_eq!(
        driver.admit(&policy, 201, &sender).unwrap(),
        AdmissionOutcome::Queued
    );
    let retried = receiver.try_recv().unwrap();
    let second_attempt = retried.correlation.unwrap();
    assert_ne!(first_attempt, second_attempt);
    assert!(
        driver
            .complete_attempt(&first_attempt, |_, _| Ok(()))
            .is_err()
    );
    assert!(driver.retry_completion(&first_attempt).is_err());
    assert!(driver.complete(120, |_, _| Ok(())).is_err());
    let mut checkpoint = None;
    assert_eq!(
        driver
            .complete_attempt(&second_attempt, |id, cp| {
                assert_eq!(id, 120);
                checkpoint = cp.next_offset;
                Ok(())
            })
            .unwrap(),
        PendingAction::Done
    );
    assert_eq!(checkpoint, Some(121));
    server.join().unwrap();
}

#[test]
fn telegram_driver_halts_on_failed_terminal_commit() {
    use aelia_infra::platform::queue::AdmissionQueue;
    use aelia_infra::platform::telegram::bot::polling::{
        PendingAction, PollingState, ReplayEvidence,
    };
    use aelia_infra::platform::telegram::bot::runtime::{
        AdmissionOutcome, RuntimeError, TelegramDriver,
    };
    use aelia_infra::platform::telegram::bot::transport::TelegramTransport;
    use std::io::{Read, Write};
    use std::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        let mut request = [0; 8192];
        assert!(socket.read(&mut request).unwrap() > 0);
        let body = r#"{"ok":true,"result":[{"update_id":120,"message":{"message_id":45,"chat":{"id":23,"type":"private"},"text":"hello"}}]}"#;
        write!(
            socket,
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        )
        .unwrap();
    });
    let transport =
        TelegramTransport::for_loopback_fixture(&format!("http://{address}"), "fixture-token")
            .unwrap();
    let config = policy_config();
    let policy = PerceptionPolicy::new(&config.perception);
    let (sender, receiver) = AdmissionQueue::bounded(1).unwrap();
    let mut driver = TelegramDriver::new(PollingState::restore(None, "bot", 200).unwrap());
    assert_eq!(
        driver.fetch(&transport, || 200, 0).unwrap(),
        PendingAction::Reconcile(120)
    );
    driver.reconcile(ReplayEvidence::New, |_| Ok(())).unwrap();
    assert_eq!(
        driver.admit(&policy, 200, &sender).unwrap(),
        AdmissionOutcome::Queued
    );
    let correlation = receiver.try_recv().unwrap().correlation.unwrap();
    assert_eq!(
        driver
            .complete_attempt(&correlation, |_, _| Err(()))
            .unwrap_err(),
        RuntimeError::CheckpointFailed
    );
    assert_eq!(
        driver
            .complete_attempt(&correlation, |_, _| Ok(()))
            .unwrap_err(),
        RuntimeError::Halted
    );
    assert!(driver.fetch(&transport, || 201, 0).is_err());
    server.join().unwrap();
}

#[test]
fn telegram_queue_admission_applies_whitelist_and_backpressure() {
    use aelia_infra::platform::ingress::{TelegramAdmission, enqueue_telegram};
    use aelia_infra::platform::queue::AdmissionQueue;
    let config = policy_config();
    let policy = PerceptionPolicy::new(&config.perception);
    let (sender, receiver) = AdmissionQueue::bounded(1).unwrap();
    let allowed = json!({"update_id": 120, "message": {"message_id": 45, "chat": {"id": 23, "type": "private"}, "text": "hello"}});
    let denied = json!({"update_id": 121, "message": {"message_id": 46, "chat": {"id": 24, "type": "private"}, "text": "secret"}});
    assert!(matches!(
        enqueue_telegram(&policy, "bot", &denied, 200, &sender).unwrap(),
        TelegramAdmission::Ignored
    ));
    assert!(matches!(
        enqueue_telegram(&policy, "bot", &allowed, 200, &sender).unwrap(),
        TelegramAdmission::Queued
    ));
    assert!(matches!(
        enqueue_telegram(&policy, "bot", &allowed, 200, &sender).unwrap(),
        TelegramAdmission::Retry
    ));
    assert_eq!(
        receiver.try_recv().unwrap().event.content,
        MessageContent::Present("hello".into())
    );
    drop(receiver);
    assert!(matches!(
        enqueue_telegram(&policy, "bot", &allowed, 200, &sender).unwrap(),
        TelegramAdmission::Disconnected
    ));
}

#[test]
fn polling_admission_does_not_checkpoint_volatile_queue() {
    use aelia_infra::platform::ingress::{TelegramAdmission, enqueue_telegram};
    use aelia_infra::platform::queue::AdmissionQueue;
    use aelia_infra::platform::telegram::bot::polling::{
        PendingAction, PollingState, ReplayEvidence,
    };
    use aelia_infra::platform::telegram::bot::runtime::PollRuntime;
    let config = policy_config();
    let policy = PerceptionPolicy::new(&config.perception);
    let (sender, _receiver) = AdmissionQueue::bounded(1).unwrap();
    let update = json!({"update_id": 120, "message": {"message_id": 45, "chat": {"id": 23, "type": "private"}, "text": "hello"}});
    let mut poll = PollRuntime::new(PollingState::restore(None, "bot", 200).unwrap());
    poll.begin_poll(200).unwrap();
    assert_eq!(
        poll.receive_batch(std::slice::from_ref(&update), 200)
            .unwrap(),
        PendingAction::Reconcile(120)
    );
    poll.reconcile(120, ReplayEvidence::New).unwrap();
    assert!(matches!(
        enqueue_telegram(&policy, "bot", &update, 200, &sender).unwrap(),
        TelegramAdmission::Queued
    ));
    assert!(poll.begin_poll(201).is_err());
}

#[test]
fn telegram_pending_admission_does_not_enqueue_twice() {
    use aelia_infra::platform::queue::AdmissionQueue;
    use aelia_infra::platform::telegram::bot::runtime::{AdmissionOutcome, PendingAdmission};
    let config = policy_config();
    let policy = PerceptionPolicy::new(&config.perception);
    let (sender, receiver) = AdmissionQueue::bounded(2).unwrap();
    let update = json!({"update_id": 120, "message": {"message_id": 45, "chat": {"id": 23, "type": "private"}, "text": "hello"}});
    let mut pending = PendingAdmission::new(120, update).unwrap();
    assert_eq!(
        pending.try_admit(&policy, "bot", 200, &sender).unwrap(),
        AdmissionOutcome::Queued
    );
    assert_eq!(
        pending.try_admit(&policy, "bot", 200, &sender).unwrap(),
        AdmissionOutcome::AwaitingCompletion
    );
    assert!(receiver.try_recv().is_ok());
    assert!(receiver.try_recv().is_err());
}

#[test]
fn telegram_pending_admission_retries_after_backpressure() {
    use aelia_infra::platform::queue::AdmissionQueue;
    use aelia_infra::platform::telegram::bot::runtime::{AdmissionOutcome, PendingAdmission};
    let config = policy_config();
    let policy = PerceptionPolicy::new(&config.perception);
    let (sender, receiver) = AdmissionQueue::bounded(1).unwrap();
    let update = json!({"update_id": 120, "message": {"message_id": 45, "chat": {"id": 23, "type": "private"}, "text": "hello"}});
    let mut first = PendingAdmission::new(120, update.clone()).unwrap();
    let mut second = PendingAdmission::new(120, update).unwrap();
    assert_eq!(
        first.try_admit(&policy, "bot", 200, &sender).unwrap(),
        AdmissionOutcome::Queued
    );
    assert_eq!(
        second.try_admit(&policy, "bot", 200, &sender).unwrap(),
        AdmissionOutcome::Retry
    );
    receiver.try_recv().unwrap();
    assert_eq!(
        second.try_admit(&policy, "bot", 201, &sender).unwrap(),
        AdmissionOutcome::Queued
    );
    drop(receiver);
    assert_eq!(
        second.try_admit(&policy, "bot", 201, &sender).unwrap(),
        AdmissionOutcome::AwaitingCompletion
    );
}

#[test]
fn telegram_ingress_enforces_scope_and_preserves_unknown_audience() {
    let config = policy_config();
    let policy = PerceptionPolicy::new(&config.perception);
    let payload = json!({"update_id": 120, "message": {"message_id": 45, "chat": {"id": 23, "type": "private"}, "text": "hello"}});
    let admitted = telegram_ingress(&policy, "bot", &payload, 200)
        .unwrap()
        .unwrap();
    assert_eq!(admitted.permission, IngressDecision::ObserveOnly);
    assert_eq!(
        admitted.event.audience,
        PerceptionAudience::Direct { participant: None }
    );
    assert_eq!(
        admitted.event.content,
        MessageContent::Present("hello".into())
    );
    let denied = json!({"update_id": 121, "message": {"message_id": 46, "chat": {"id": 24, "type": "private"}, "text": "secret"}});
    assert!(
        telegram_ingress(&policy, "bot", &denied, 200)
            .unwrap()
            .is_none()
    );
}
