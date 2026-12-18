#[path = "support/perception.rs"]
#[allow(dead_code)]
mod fixture;
mod support;

use aelia::runtime::perception::{DiscordIngress, TelegramProgress, TelegramUpdates};
use aelia_domain::{
    ActorId, Audience, DecisionOutcome, DecisionReason, IngressReceipt, Platform,
    PlatformDeliveryState, PlatformReceipt,
};
use aelia_infra::platform::{
    discord::bot::protocol::ProtocolAction, discord::normalization::DiscordChannel,
    ingress::DiscordAdmission,
};
use aelia_infra::storage::{DispatchClaim, PlatformSender, SqliteStore};
use serde_json::json;
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::time::{Duration, Instant};

struct Sender {
    accepted: SyncSender<(Platform, String)>,
    release: Option<Receiver<()>>,
}

impl PlatformSender for Sender {
    fn send(&mut self, claim: &DispatchClaim, text: &str) -> PlatformReceipt {
        assert_eq!(text, "Hello.");
        let intent = claim.intent();
        self.accepted
            .send((
                intent.target.scope.platform,
                intent.target.reply_to_message.clone(),
            ))
            .unwrap();
        if let Some(release) = &self.release {
            release.recv_timeout(Duration::from_secs(3)).unwrap();
        }
        PlatformReceipt::Acknowledged {
            external_id: format!("receipt-{}", intent.delivery_id.0),
        }
    }
}

fn ready(discord: &mut DiscordIngress) {
    assert_eq!(
        discord
            .receive(&json!({"op":10,"d":{"heartbeat_interval":1000}}), 100)
            .unwrap(),
        ProtocolAction::Identify
    );
    assert_eq!(
        discord
            .receive(
                &json!({"op":0,"s":1,"t":"READY","d":{"session_id":"synthetic"}}),
                100
            )
            .unwrap(),
        ProtocolAction::Ready
    );
}

fn dm(
    discord: &mut DiscordIngress,
    sequence: u64,
    id: &str,
    actor: &str,
    text: &str,
) -> DiscordAdmission {
    discord
        .receive(
            &json!({"op":0,"s":sequence,"t":"MESSAGE_CREATE","d":{
                "id":id,"channel_id":"42","author":{"id":actor},"content":text,
            }}),
            101,
        )
        .unwrap();
    discord
        .admit(
            DiscordChannel::DirectMessage {
                channel_id: "42".into(),
            },
            101,
        )
        .unwrap()
}

#[test]
fn three_modes_use_exact_scopes_and_only_claimed_greetings_reach_fake_senders() {
    let dir = support::private_temp();
    let mut gateway = fixture::gateway(dir.path(), fixture::config());
    let (accepted, effects) = mpsc::sync_channel(8);
    for platform in [Platform::DiscordBot, Platform::DiscordSelfbot] {
        let input = fixture::register(&mut gateway, platform);
        gateway
            .register_reply_worker(
                &input,
                Sender {
                    accepted: accepted.clone(),
                    release: None,
                },
            )
            .unwrap();
        let mut discord = input.discord("70").unwrap();
        ready(&mut discord);
        assert_eq!(
            dm(&mut discord, 2, "43", "51", "hello"),
            DiscordAdmission::Queued
        );
        assert_eq!(
            gateway.dispatch_next(101).unwrap().1,
            Ok(IngressReceipt::AcceptedTransient)
        );
        let record = gateway
            .controller()
            .store()
            .last_participation()
            .unwrap()
            .unwrap();
        assert_eq!(record.decision.recipient, Some(ActorId::new("51")));
        assert_eq!(
            record.decision.audience,
            Audience::Participant(ActorId::new("51"))
        );
        assert_eq!(record.message.unwrap().scope.platform, platform);
        assert_eq!(
            effects.recv_timeout(Duration::from_secs(2)).unwrap(),
            (platform, "43".into())
        );
        let before = gateway.controller().store().head().unwrap().state_revision;
        assert_eq!(
            dm(&mut discord, 3, "43", "51", "changed fixture payload"),
            DiscordAdmission::Queued
        );
        assert_eq!(
            gateway.dispatch_next(102).unwrap().1,
            Ok(IngressReceipt::Duplicate)
        );
        assert_eq!(
            gateway.controller().store().head().unwrap().state_revision,
            before
        );
        assert_eq!(
            dm(&mut discord, 4, "44", "70", "hello"),
            DiscordAdmission::Ignored
        );
        let payload = json!({"id":"44","channel_id":"7","guild_id":"72","author":{"id":"51"},"content":"hello","mentions":[]});
        discord
            .receive(&json!({"op":0,"s":5,"t":"MESSAGE_CREATE","d":payload}), 102)
            .unwrap();
        assert_eq!(
            discord
                .admit(
                    DiscordChannel::GuildThread {
                        guild_id: "72".into(),
                        parent_channel_id: Some("-42".into()),
                        thread_id: "7".into()
                    },
                    102
                )
                .unwrap(),
            DiscordAdmission::Queued
        );
        assert_eq!(
            gateway.dispatch_next(102).unwrap().1,
            Ok(IngressReceipt::AcceptedTransient)
        );
        let decision = gateway.controller().last_decision().unwrap();
        assert_eq!(decision.outcome, DecisionOutcome::Observe);
        assert_eq!(decision.audience, Audience::Group);
    }
    let input = fixture::register(&mut gateway, Platform::TelegramBot);
    gateway
        .register_reply_worker(
            &input,
            Sender {
                accepted,
                release: None,
            },
        )
        .unwrap();
    let (mut driver, _) = gateway.restore_telegram(&input, 1).unwrap();
    driver.begin_poll(1).unwrap();
    driver
        .receive_updates(vec![fixture::telegram_dm(43, 42, "hello")], 1)
        .unwrap();
    assert_eq!(
        gateway.advance_telegram(&input, &mut driver, 1),
        Ok(TelegramProgress::Terminal(
            IngressReceipt::AcceptedTransient
        ))
    );
    assert_eq!(
        effects.recv_timeout(Duration::from_secs(2)).unwrap(),
        (Platform::TelegramBot, "43".into())
    );
    assert_eq!(driver.begin_poll(2).unwrap(), Some(44));
    driver
        .receive_updates(vec![fixture::telegram_group(44, "hello")], 2)
        .unwrap();
    assert_eq!(
        gateway.advance_telegram(&input, &mut driver, 2),
        Ok(TelegramProgress::Terminal(
            IngressReceipt::AcceptedTransient
        ))
    );
    assert_eq!(
        gateway.controller().last_decision().unwrap().outcome,
        DecisionOutcome::Observe
    );
    assert!(effects.try_recv().is_err());
    settle(&mut gateway, 2_001);
    assert_eq!(gateway.reply_failures(), 0);
    let conn = rusqlite::Connection::open(dir.path().join("canonical.sqlite3")).unwrap();
    let acknowledgements: i64 = conn
        .query_row(
            "SELECT count(*) FROM platform_deliveries WHERE state='acknowledged'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(acknowledgements, 3);
}

#[test]
fn busy_reply_worker_does_not_block_other_ingress_or_pause() {
    let dir = support::private_temp();
    let mut gateway = fixture::gateway(dir.path(), fixture::config());
    let bot = fixture::register(&mut gateway, Platform::DiscordBot);
    let other = fixture::register(&mut gateway, Platform::DiscordSelfbot);
    let (accepted, effects) = mpsc::sync_channel(2);
    let (release, wait) = mpsc::sync_channel(1);
    gateway
        .register_reply_worker(
            &bot,
            Sender {
                accepted,
                release: Some(wait),
            },
        )
        .unwrap();
    let mut discord = bot.discord("70").unwrap();
    let mut other = other.discord("70").unwrap();
    ready(&mut discord);
    ready(&mut other);
    assert_eq!(
        dm(&mut discord, 2, "43", "51", "hello"),
        DiscordAdmission::Queued
    );
    assert_eq!(
        gateway.dispatch_next(101).unwrap().1,
        Ok(IngressReceipt::AcceptedTransient)
    );
    effects.recv_timeout(Duration::from_secs(2)).unwrap();
    let decision = gateway
        .controller()
        .last_decision()
        .unwrap()
        .decision_id
        .clone();
    let intent = gateway
        .controller()
        .store()
        .delivery_for_decision(&decision)
        .unwrap()
        .unwrap();
    assert_eq!(
        gateway
            .controller()
            .store()
            .delivery_state(intent.delivery_id)
            .unwrap(),
        Some(PlatformDeliveryState::Dispatched)
    );
    assert_eq!(gateway.revoke_reply(&intent.target.scope).unwrap(), 1);
    assert_eq!(
        dm(&mut discord, 3, "45", "51", "hello"),
        DiscordAdmission::Queued
    );
    assert_eq!(
        gateway.dispatch_next(102).unwrap().1,
        Ok(IngressReceipt::AcceptedTransient)
    );
    assert_eq!(
        gateway.controller().last_decision().unwrap().reason,
        DecisionReason::ReplyNotGranted
    );
    assert_eq!(
        dm(&mut other, 2, "53", "61", "unknown topic"),
        DiscordAdmission::Queued
    );
    assert_eq!(
        gateway.dispatch_next(102).unwrap().0.platform,
        Platform::DiscordSelfbot
    );
    gateway.pause().unwrap();
    discord.receive(&json!({"op":0,"s":3,"t":"MESSAGE_CREATE","d":{"id":"44","channel_id":"42","author":{"id":"51"},"content":"hello"}}), 103).unwrap();
    assert_eq!(
        discord
            .admit(
                DiscordChannel::DirectMessage {
                    channel_id: "42".into()
                },
                103
            )
            .unwrap(),
        DiscordAdmission::Retry
    );
    assert!(gateway.has_inflight_replies());
    release.send(()).unwrap();
    settle(&mut gateway, 104);
    assert_eq!(
        gateway
            .controller()
            .store()
            .delivery_state(intent.delivery_id)
            .unwrap(),
        Some(PlatformDeliveryState::Acknowledged)
    );
    assert_eq!(gateway.controller().health(), "paused");
    assert!(effects.try_recv().is_err());
}

#[test]
fn unknown_incomplete_and_unstable_edits_cannot_trigger_reply() {
    let dir = support::private_temp();
    let mut gateway = fixture::gateway(dir.path(), fixture::config());
    let bot = fixture::register(&mut gateway, Platform::DiscordBot);
    let mut discord = bot.discord("70").unwrap();
    ready(&mut discord);
    let channel = DiscordChannel::DirectMessage {
        channel_id: "42".into(),
    };
    for (seq, name, data, reason) in [
        (
            2,
            "MESSAGE_CREATE",
            json!({"id":"43","channel_id":"42","content":"hello"}),
            DecisionReason::AttributionUnknown,
        ),
        (
            3,
            "MESSAGE_CREATE",
            json!({"id":"44","channel_id":"42","author":{"id":"51"}}),
            DecisionReason::ContentUnavailable,
        ),
        (
            4,
            "MESSAGE_UPDATE",
            json!({"id":"43","channel_id":"42","author":{"id":"51"},"content":"hello"}),
            DecisionReason::ContentUnavailable,
        ),
        (
            5,
            "MESSAGE_UPDATE",
            json!({"id":"43","channel_id":"42","author":{"id":"51"},"content":"hello"}),
            DecisionReason::ContentUnavailable,
        ),
    ] {
        discord
            .receive(&json!({"op":0,"s":seq,"t":name,"d":data}), 101)
            .unwrap();
        assert_eq!(
            discord.admit(channel.clone(), 101).unwrap(),
            DiscordAdmission::Queued
        );
        assert_eq!(
            gateway.dispatch_next(101).unwrap().1,
            Ok(IngressReceipt::AcceptedTransient)
        );
        assert_eq!(gateway.controller().last_decision().unwrap().reason, reason);
    }
    assert_eq!(gateway.controller().store().head().unwrap().sequence, 4);
    assert_eq!(gateway.controller().store().head().unwrap().pending_jobs, 0);
    discord.receive(&json!({"op":9,"d":false}), 102).unwrap();
    assert!(discord.possible_gap());
}

#[test]
fn per_adapter_fairness_preserves_fifo_and_reserved_control_blocks_later_admission() {
    let dir = support::private_temp();
    let mut gateway = fixture::gateway(dir.path(), fixture::config());
    let input = gateway
        .register(fixture::account(Platform::DiscordBot), 2, 4096)
        .unwrap();
    let other = fixture::register(&mut gateway, Platform::DiscordSelfbot);
    let mut first = input.discord("70").unwrap();
    let mut second = other.discord("70").unwrap();
    ready(&mut first);
    ready(&mut second);
    assert_eq!(
        dm(&mut first, 2, "1", "51", "hello"),
        DiscordAdmission::Queued
    );
    assert_eq!(
        dm(&mut first, 3, "2", "51", "hello"),
        DiscordAdmission::Queued
    );
    assert_eq!(
        dm(&mut first, 4, "3", "51", "hello"),
        DiscordAdmission::Retry
    );
    assert_eq!(
        dm(&mut second, 2, "1", "51", "hello"),
        DiscordAdmission::Queued
    );
    for (platform, id) in [
        (Platform::DiscordBot, "1"),
        (Platform::DiscordSelfbot, "1"),
        (Platform::DiscordBot, "2"),
    ] {
        assert_eq!(gateway.dispatch_next(101).unwrap().0.platform, platform);
        assert_eq!(
            gateway
                .controller()
                .store()
                .last_participation()
                .unwrap()
                .unwrap()
                .message
                .unwrap()
                .message_id,
            id
        );
    }
    assert_eq!(
        first
            .admit(
                DiscordChannel::DirectMessage {
                    channel_id: "42".into()
                },
                101
            )
            .unwrap(),
        DiscordAdmission::Queued
    );
    let (control, thread) = gateway.start(|| 101, |_, _| {}).unwrap();
    control
        .pause()
        .unwrap()
        .recv_timeout(Duration::from_millis(500))
        .unwrap()
        .unwrap();
    first.receive(&json!({"op":0,"s":5,"t":"MESSAGE_CREATE","d":{"id":"4","channel_id":"42","author":{"id":"51"},"content":"hello"}}), 102).unwrap();
    assert_eq!(
        first
            .admit(
                DiscordChannel::DirectMessage {
                    channel_id: "42".into()
                },
                102
            )
            .unwrap(),
        DiscordAdmission::Retry
    );
    control
        .drain(Instant::now() + Duration::from_millis(250))
        .unwrap();
    let report = thread.join().unwrap();
    assert_eq!(report.refused, 0);
    assert!(report.discarded_unacknowledged <= 1);
}

struct PollFixture {
    requests: SyncSender<Option<i64>>,
    response: Receiver<Vec<serde_json::Value>>,
    actor: Option<i64>,
}

impl TelegramUpdates for PollFixture {
    fn authenticated_actor(
        &mut self,
    ) -> Result<Option<i64>, aelia_infra::platform::telegram::bot::transport::TransportError> {
        Ok(self.actor)
    }
    fn verify_polling(
        &mut self,
    ) -> Result<(), aelia_infra::platform::telegram::bot::transport::TransportError> {
        Ok(())
    }

    fn get_updates(
        &mut self,
        offset: Option<i64>,
        _: u8,
    ) -> Result<
        Vec<serde_json::Value>,
        aelia_infra::platform::telegram::bot::transport::TransportError,
    > {
        self.requests.send(offset).map_err(|_| {
            aelia_infra::platform::telegram::bot::transport::TransportError::Network
        })?;
        self.response
            .recv_timeout(Duration::from_secs(3))
            .map_err(|_| aelia_infra::platform::telegram::bot::transport::TransportError::Network)
    }
}

#[test]
fn runtime_polls_telegram_off_loop_and_keeps_discord_and_control_responsive() {
    let dir = support::private_temp();
    let mut gateway = fixture::gateway(dir.path(), fixture::config());
    let telegram = fixture::register(&mut gateway, Platform::TelegramBot);
    let discord = fixture::register(&mut gateway, Platform::DiscordBot);
    let mut discord = discord.discord("70").unwrap();
    ready(&mut discord);
    let (requests, offsets) = mpsc::sync_channel(2);
    let (send, response) = mpsc::sync_channel(2);
    let (completed, receipts) = mpsc::sync_channel(4);
    let (control, thread) = gateway
        .start_with_telegram(
            vec![(
                telegram,
                PollFixture {
                    requests,
                    response,
                    actor: None,
                },
            )],
            10,
            || 1_000,
            move |account, receipt| {
                let _ = completed.try_send((account.platform, receipt));
            },
        )
        .unwrap();
    assert_eq!(offsets.recv_timeout(Duration::from_secs(2)).unwrap(), None);
    assert_eq!(
        dm(&mut discord, 2, "43", "51", "unknown topic"),
        DiscordAdmission::Queued
    );
    assert_eq!(
        receipts.recv_timeout(Duration::from_secs(2)).unwrap(),
        (Platform::DiscordBot, Ok(IngressReceipt::AcceptedTransient))
    );
    control
        .pause()
        .unwrap()
        .recv_timeout(Duration::from_millis(500))
        .unwrap()
        .unwrap();
    send.send(vec![fixture::telegram_dm(10, 42, "hello")])
        .unwrap();
    assert!(receipts.try_recv().is_err());
    control
        .resume()
        .unwrap()
        .recv_timeout(Duration::from_millis(500))
        .unwrap()
        .unwrap();
    assert_eq!(
        receipts.recv_timeout(Duration::from_secs(2)).unwrap(),
        (Platform::TelegramBot, Ok(IngressReceipt::AcceptedTransient))
    );
    assert_eq!(
        offsets.recv_timeout(Duration::from_secs(2)).unwrap(),
        Some(11)
    );
    control
        .drain(Instant::now() + Duration::from_millis(250))
        .unwrap();
    let report = thread.join().unwrap();
    assert_eq!(report.completed, 2);
    assert_eq!(report.transport_errors, 0);
    assert_eq!(report.telegram_polls_inflight, 1);
    send.send(Vec::new()).unwrap();
}

#[test]
fn authenticated_telegram_self_output_checkpoints_without_a_turn() {
    let dir = support::private_temp();
    let mut gateway = fixture::gateway(dir.path(), fixture::config());
    let telegram = fixture::register(&mut gateway, Platform::TelegramBot);
    let (requests, offsets) = mpsc::sync_channel(2);
    let (sender, response) = mpsc::sync_channel(2);
    let (complete, receipts) = mpsc::sync_channel(2);
    let (control, runner) = gateway
        .start_with_telegram(
            vec![(
                telegram,
                PollFixture {
                    requests,
                    response,
                    actor: Some(51),
                },
            )],
            10,
            || 1000,
            move |_, result| {
                let _ = complete.try_send(result);
            },
        )
        .unwrap();
    assert_eq!(offsets.recv_timeout(Duration::from_secs(2)).unwrap(), None);
    sender
        .send(vec![fixture::telegram_dm(9, 42, "hello")])
        .unwrap();
    assert_eq!(
        receipts.recv_timeout(Duration::from_secs(2)).unwrap(),
        Ok(IngressReceipt::IgnoredByPolicy)
    );
    assert_eq!(
        offsets.recv_timeout(Duration::from_secs(2)).unwrap(),
        Some(10)
    );
    assert_eq!(
        SqliteStore::inspect_existing(dir.path())
            .unwrap()
            .1
            .sequence,
        0
    );
    control
        .drain(Instant::now() + Duration::from_millis(200))
        .unwrap();
    assert_eq!(runner.join().unwrap().completed, 1);
    sender.send(Vec::new()).unwrap();
}

#[test]
fn failed_terminal_in_a_batched_prefix_rolls_back_previous_decisions_and_offset() {
    let dir = support::private_temp();
    let mut gateway = fixture::gateway(dir.path(), fixture::config());
    let input = fixture::register(&mut gateway, Platform::TelegramBot);
    let conn = rusqlite::Connection::open(dir.path().join("canonical.sqlite3")).unwrap();
    conn.execute_batch("CREATE TRIGGER reject_prefix_update BEFORE INSERT ON source_terminals WHEN NEW.cursor=14 BEGIN SELECT RAISE(ABORT,'fixture'); END;").unwrap();
    let (requests, offsets) = mpsc::sync_channel(2);
    let (send, response) = mpsc::sync_channel(2);
    let (complete, receipts) = mpsc::sync_channel(8);
    let (control, thread) = gateway
        .start_with_telegram(
            vec![(
                input,
                PollFixture {
                    requests,
                    response,
                    actor: None,
                },
            )],
            10,
            || 1_000,
            move |_, out| {
                let _ = complete.try_send(out);
            },
        )
        .unwrap();
    assert_eq!(offsets.recv_timeout(Duration::from_secs(2)).unwrap(), None);
    send.send(vec![fixture::telegram_dm(10, 42, "hello")])
        .unwrap();
    assert_eq!(
        receipts.recv_timeout(Duration::from_secs(2)).unwrap(),
        Ok(IngressReceipt::AcceptedTransient)
    );
    assert_eq!(
        offsets.recv_timeout(Duration::from_secs(2)).unwrap(),
        Some(11)
    );
    let before = SqliteStore::inspect_existing(dir.path()).unwrap().1;
    send.send(
        (11..17)
            .map(|id| fixture::telegram_dm(id, 42, "hello"))
            .collect(),
    )
    .unwrap();
    assert_eq!(
        receipts.recv_timeout(Duration::from_secs(2)).unwrap(),
        Err(aelia_domain::IngressError::Unavailable)
    );
    assert!(receipts.try_recv().is_err());
    assert_eq!(SqliteStore::inspect_existing(dir.path()).unwrap().1, before);
    let cursor: i64 = conn
        .query_row("SELECT cursor FROM source_checkpoints", [], |r| r.get(0))
        .unwrap();
    assert_eq!(cursor, 11);
    assert!(offsets.try_recv().is_err());
    control
        .drain(Instant::now() + Duration::from_millis(250))
        .unwrap();
    assert_eq!(thread.join().unwrap().completed, 1);
}

fn settle(
    gateway: &mut aelia::runtime::perception::PerceptionGateway<fixture::NoEngine>,
    now: u64,
) {
    let deadline = Instant::now() + Duration::from_secs(2);
    while gateway.has_inflight_replies() && Instant::now() < deadline {
        gateway.collect_receipts(now);
        std::thread::yield_now();
    }
    assert!(!gateway.has_inflight_replies());
}
