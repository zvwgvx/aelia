#[path = "support/perception.rs"]
#[allow(dead_code)]
mod fixture;
mod support;

use aelia_core::perception::PerceptionPolicy;
use aelia_domain::{
    Audience, DecisionOutcome, IngressReceipt, Platform, PlatformDeliveryState, PlatformReceipt,
    ReplyTarget, TaskCommand, TaskState,
};
use aelia_infra::platform::{
    discord::bot::wire::parse_message_dispatch,
    discord::normalization::{DiscordMode, DiscordNormalizer},
    ingress::discord_ingress,
};
use aelia_infra::storage::{
    ActionGateway, DeliveryError, ParticipationRecord, SqliteStore, target_for,
};
use rusqlite::Connection;
use serde_json::json;

fn turn(
    dir: &tempfile::TempDir,
    group: bool,
) -> (
    SqliteStore,
    ParticipationRecord,
    aelia_domain::PerceptionConfig,
) {
    use aelia_infra::platform::discord::normalization::DiscordChannel;
    let config = fixture::config();
    let mut gateway = fixture::gateway(dir.path(), config.clone());
    let input = fixture::register(&mut gateway, Platform::DiscordBot);
    let (channel, wire) = if group {
        (
            DiscordChannel::GuildChannel {
                guild_id: "72".into(),
                channel_id: "-43".into(),
            },
            json!({"id":"43","channel_id":"-43","guild_id":"72","content":"hello","author":{"id":"51"},"mentions":[{"id":"70"}]}),
        )
    } else {
        (
            DiscordChannel::DirectMessage {
                channel_id: "42".into(),
            },
            json!({"id":"43","channel_id":"42","content":"hello","author":{"id":"51"}}),
        )
    };
    let normalizer = DiscordNormalizer::new(DiscordMode::Bot, "fixture", "70").unwrap();
    let event = discord_ingress(
        &PerceptionPolicy::new(&config),
        &normalizer,
        parse_message_dispatch("MESSAGE_CREATE", &wire, channel, 100)
            .unwrap()
            .unwrap(),
    )
    .unwrap()
    .unwrap()
    .event;
    input.queue(event).unwrap();
    assert_eq!(
        gateway.dispatch_next(100).unwrap().1,
        Ok(IngressReceipt::AcceptedTransient)
    );
    let record = gateway
        .controller()
        .store()
        .last_participation()
        .unwrap()
        .unwrap();
    (gateway.into_controller().into_store(), record, config)
}

#[test]
fn observe_permission_and_cross_account_or_audience_cannot_prepare_delivery() {
    let dir = support::private_temp();
    let (mut store, observed, config) = turn(&dir, true);
    assert_eq!(observed.decision.outcome, DecisionOutcome::Observe);
    let message = observed.message.unwrap();
    let target = ReplyTarget {
        scope: message.scope,
        recipient: message.speaker.unwrap(),
        audience: Audience::Group,
        reply_to_message: message.message_id,
    };
    assert_eq!(
        ActionGateway::new(&mut store, &config).prepare(
            &observed.decision.decision_id,
            &target,
            101
        ),
        Err(DeliveryError::Denied)
    );
    assert_eq!(store.head().unwrap().pending_jobs, 0);

    let dir = support::private_temp();
    let (mut store, record, config) = turn(&dir, false);
    let mut target = target_for(&record.decision, record.message.as_ref().unwrap()).unwrap();
    target.scope.platform = Platform::DiscordSelfbot;
    assert_eq!(
        ActionGateway::new(&mut store, &config).prepare(&record.decision.decision_id, &target, 101),
        Err(DeliveryError::Denied)
    );
    target.scope.platform = Platform::DiscordBot;
    target.audience = Audience::Group;
    assert_eq!(
        ActionGateway::new(&mut store, &config).prepare(&record.decision.decision_id, &target, 101),
        Err(DeliveryError::Denied)
    );
}

#[test]
fn group_threads_keep_recipient_audience_and_reply_revision_separate_across_restart() {
    use aelia_domain::{ActorId, AllowedScope, ConversationKind, ReplyReference};
    use aelia_infra::platform::discord::normalization::DiscordChannel;

    let dir = support::private_temp();
    let mut config = fixture::config();
    config.adapters[0]
        .allowed_scopes
        .extend(["71", "72"].map(|thread| AllowedScope {
            kind: ConversationKind::Group,
            conversation: "66".into(),
            thread: Some(thread.into()),
            observe: true,
            reply: true,
        }));
    let normalizer = DiscordNormalizer::new(DiscordMode::Bot, "fixture", "70").unwrap();
    let policy = PerceptionPolicy::new(&config);
    let event = |operation: &str,
                 thread: &str,
                 author: &str,
                 mentioned: &str,
                 reference_channel: &str,
                 now| {
        let wire = json!({
            "id": "500", "channel_id": thread, "guild_id": "73", "content": "hello",
            "author": {"id": author}, "mentions": [{"id": mentioned}],
            "message_reference": {"channel_id": reference_channel, "message_id": "499"},
            "edited_timestamp": "2026-12-15T00:00:00Z"
        });
        discord_ingress(
            &policy,
            &normalizer,
            parse_message_dispatch(
                operation,
                &wire,
                DiscordChannel::GuildThread {
                    guild_id: "73".into(),
                    parent_channel_id: Some("66".into()),
                    thread_id: thread.into(),
                },
                now,
            )
            .unwrap()
            .unwrap(),
        )
        .unwrap()
        .unwrap()
        .event
    };
    let mut gateway = fixture::gateway(dir.path(), config.clone());
    let input = fixture::register(&mut gateway, Platform::DiscordBot);
    let addressed = event("MESSAGE_CREATE", "71", "51", "70", "71", 100);
    input.queue(addressed.clone()).unwrap();
    assert_eq!(
        gateway.dispatch_next(100).unwrap().1,
        Ok(IngressReceipt::AcceptedTransient)
    );
    let record = gateway
        .controller()
        .store()
        .last_participation()
        .unwrap()
        .unwrap();
    let message = record.message.as_ref().unwrap();
    let target = target_for(&record.decision, message).unwrap();
    assert_eq!(message.reply_to, ReplyReference::Message("499".into()));
    assert_eq!(target.reply_to_message, "500");
    assert_eq!(target.recipient, ActorId::new("51"));
    assert_eq!(target.audience, Audience::Group);
    assert_eq!(target.scope.thread.as_deref(), Some("71"));
    let overheard = event("MESSAGE_CREATE", "72", "52", "51", "71", 101);
    input.queue(overheard.clone()).unwrap();
    assert_eq!(
        gateway.dispatch_next(101).unwrap().1,
        Ok(IngressReceipt::AcceptedTransient)
    );
    let unrelated = gateway
        .controller()
        .store()
        .last_participation()
        .unwrap()
        .unwrap();
    assert_eq!(unrelated.decision.outcome, DecisionOutcome::Observe);
    assert_eq!(unrelated.decision.audience, Audience::Group);
    assert_eq!(unrelated.decision.recipient, None);
    let sibling = unrelated.message.unwrap();
    assert_eq!(sibling.speaker, Some(ActorId::new("52")));
    assert_eq!(sibling.reply_to, ReplyReference::Unknown);
    assert_eq!(sibling.scope.thread.as_deref(), Some("72"));
    assert_eq!(gateway.controller().store().head().unwrap().pending_jobs, 0);

    input
        .queue(event("MESSAGE_UPDATE", "72", "52", "51", "72", 102))
        .unwrap();
    assert_eq!(
        gateway.dispatch_next(102).unwrap().1,
        Ok(IngressReceipt::AcceptedTransient)
    );
    let mut store = gateway.into_controller().into_store();
    let action = |store: &mut SqliteStore, target: &ReplyTarget| {
        ActionGateway::new(store, &config).prepare(&record.decision.decision_id, target, 103)
    };
    assert_eq!(
        action(
            &mut store,
            &ReplyTarget {
                scope: sibling.scope,
                ..target.clone()
            }
        ),
        Err(DeliveryError::Denied)
    );
    assert_eq!(
        action(
            &mut store,
            &ReplyTarget {
                recipient: ActorId::new("52"),
                ..target.clone()
            }
        ),
        Err(DeliveryError::Denied)
    );
    assert_eq!(
        action(
            &mut store,
            &ReplyTarget {
                audience: Audience::Participant(target.recipient.clone()),
                ..target.clone()
            }
        ),
        Err(DeliveryError::Denied)
    );
    let pending = action(&mut store, &target).unwrap();
    assert_eq!(pending.target, target);
    let controller = aelia::runtime::controller::Controller::boot(
        aelia::runtime::controller::ControllerConfig::new(store.entity().clone(), 1_000)
            .with_perception(config.clone()),
        store,
        fixture::NoEngine,
    )
    .unwrap();
    let mut gateway = aelia::runtime::perception::PerceptionGateway::new(controller);
    let input = fixture::register(&mut gateway, Platform::DiscordBot);
    for duplicate in [addressed, overheard] {
        input.queue(duplicate).unwrap();
        assert_eq!(
            gateway.dispatch_next(104).unwrap().1,
            Ok(IngressReceipt::Duplicate)
        );
    }
    input
        .queue(event("MESSAGE_UPDATE", "71", "51", "52", "71", 105))
        .unwrap();
    assert_eq!(
        gateway.dispatch_next(105).unwrap().1,
        Ok(IngressReceipt::AcceptedTransient)
    );
    let mut store = gateway.into_controller().into_store();
    assert_eq!(
        store.delivery_state(pending.delivery_id).unwrap(),
        Some(PlatformDeliveryState::Cancelled)
    );
    assert_eq!(
        ActionGateway::new(&mut store, &config).prepare(&record.decision.decision_id, &target, 106),
        Err(DeliveryError::Denied)
    );
    assert_eq!(store.head().unwrap().pending_jobs, 0);
}

#[test]
fn only_a_current_exact_scope_acknowledgement_projects_social_continuity() {
    use aelia::runtime::controller::{Controller, ControllerConfig};
    use aelia_domain::{
        ActorId, ConversationKind, MessageContent, MessageEvent, MessageOperation, Origin,
        PerceptionAudience, ReplyReference, SourceEventIdentity,
    };

    let dir = support::private_temp();
    let (mut store, record, mut config) = turn(&dir, false);
    let opening = record.message.as_ref().unwrap();
    let target = target_for(&record.decision, opening).unwrap();
    let intent = ActionGateway::new(&mut store, &config)
        .prepare(&record.decision.decision_id, &target, 101)
        .unwrap();
    let claim = ActionGateway::new(&mut store, &config)
        .claim(intent.delivery_id, 102)
        .unwrap();
    ActionGateway::new(&mut store, &config)
        .record_receipt(&claim, PlatformReceipt::Uncertain, 103)
        .unwrap();
    let boot = |store: SqliteStore, config: &aelia_domain::PerceptionConfig| {
        Controller::boot(
            ControllerConfig::new(store.entity().clone(), 1_000).with_perception(config.clone()),
            store,
            fixture::NoEngine,
        )
        .unwrap()
    };
    let message = |id: &str, now| MessageEvent {
        source_identity: SourceEventIdentity::Stable(id.into()),
        scope: opening.scope.clone(),
        message_id: id.into(),
        operation: MessageOperation::Create,
        actor: opening.speaker.clone(),
        audience: PerceptionAudience::Direct { participant: None },
        addressed_entity: opening.addressed_entity.clone(),
        mentions_own_account: None,
        mentions: None,
        reply_to: ReplyReference::Message("fixture-reply".into()),
        occurred_at: None,
        observed_at: now,
        content: MessageContent::Present("An attributed continuation.".into()),
        origin: Origin::External,
        attribution_confident: true,
    };
    let mut controller = boot(store, &config);
    let mut check = |event, expected| {
        assert_eq!(
            controller.ingest(event),
            Ok(IngressReceipt::AcceptedTransient)
        );
        let row = controller.store().last_participation().unwrap().unwrap();
        assert_eq!(
            row.decision
                .rationale_factors
                .iter()
                .any(|f| f.as_str() == "scoped-acknowledged-exchange"),
            expected
        );
    };
    check(message("uncertain", 104), false);
    let mut store = controller.into_store();
    ActionGateway::new(&mut store, &config)
        .record_receipt(
            &claim,
            PlatformReceipt::Acknowledged {
                external_id: "fixture-reply".into(),
            },
            105,
        )
        .unwrap();
    drop(store);

    let mut other_scope = opening.scope.clone();
    other_scope.thread = Some("different-thread".into());
    config.adapters[0]
        .allowed_scopes
        .push(aelia_domain::AllowedScope {
            kind: ConversationKind::Direct,
            conversation: other_scope.conversation.clone(),
            thread: other_scope.thread.clone(),
            observe: true,
            reply: false,
        });
    let store = SqliteStore::open(dir.path(), &aelia_domain::EntityId::new("aelia")).unwrap();
    let sequence: i64 = Connection::open(dir.path().join("canonical.sqlite3"))
        .unwrap()
        .query_row(
            "SELECT sequence FROM events WHERE kind='delivery.acknowledged'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let mut controller = boot(store, &config);
    let mut check = |event, expected| {
        assert_eq!(
            controller.ingest(event),
            Ok(IngressReceipt::AcceptedTransient)
        );
        let row = controller.store().last_participation().unwrap().unwrap();
        assert_eq!(
            row.decision
                .rationale_factors
                .iter()
                .any(|f| f.as_str() == "scoped-acknowledged-exchange"),
            expected
        );
        assert_eq!(
            row.decision
                .evidence_refs
                .contains(&format!("event:{sequence}")),
            expected
        );
        assert!(row.decision.grant_refs.is_empty());
        assert!(
            controller
                .store()
                .task_record_for_decision(&row.decision.decision_id)
                .unwrap()
                .is_none()
        );
    };
    check(message("linked", 106), true);
    check(message("repeated-link", 106), true);
    check(
        MessageEvent {
            actor: Some(ActorId::new("different-actor")),
            ..message("other-actor", 107)
        },
        false,
    );
    check(
        MessageEvent {
            scope: other_scope.clone(),
            ..message("other-thread", 108)
        },
        false,
    );
    check(
        MessageEvent {
            attribution_confident: false,
            ..message("unknown-actor", 109)
        },
        false,
    );
    check(
        MessageEvent {
            audience: PerceptionAudience::Unknown,
            ..message("unknown-audience", 110)
        },
        false,
    );
    let actor = opening.speaker.as_ref().unwrap();
    let evidence = |controller: &Controller<fixture::NoEngine>| {
        controller
            .store()
            .social_interactions(&opening.scope, actor, None, 32)
            .unwrap()
    };
    let linked = evidence(&controller);
    assert_eq!(
        linked
            .iter()
            .filter(|row| row.reciprocal_sequence.is_some())
            .count(),
        1
    );
    assert!(
        linked
            .iter()
            .any(|row| row.reciprocal_sequence == Some(sequence as u64))
    );
    let version = |id, scope, now| MessageEvent {
        scope,
        message_id: opening.message_id.clone(),
        operation: MessageOperation::Edit,
        reply_to: ReplyReference::None,
        ..message(id, now)
    };
    assert_eq!(
        controller.ingest(version("foreign-edit", other_scope, 111)),
        Ok(IngressReceipt::AcceptedTransient)
    );
    assert_eq!(evidence(&controller), linked);
    assert_eq!(
        controller.ingest(MessageEvent {
            message_id: "historical-reply-delete".into(),
            operation: MessageOperation::Delete,
            content: MessageContent::NoneForDelete,
            reply_to: ReplyReference::None,
            ..message("unrelated-delete", 112)
        }),
        Ok(IngressReceipt::AcceptedTransient)
    );
    assert_eq!(evidence(&controller), linked);
    assert_eq!(
        controller.ingest(MessageEvent {
            message_id: "fixture-reply".into(),
            operation: MessageOperation::Delete,
            content: MessageContent::NoneForDelete,
            reply_to: ReplyReference::None,
            ..message("acknowledged-response-deleted", 113)
        }),
        Ok(IngressReceipt::AcceptedTransient)
    );
    let removed_reply = evidence(&controller);
    assert_eq!(removed_reply.len(), linked.len());
    assert!(
        removed_reply
            .iter()
            .any(|row| row.event_sequence == record.sequence)
    );
    assert!(
        removed_reply
            .iter()
            .all(|row| row.reciprocal_sequence.is_none())
    );
    assert_eq!(
        controller.ingest(message("after-response-delete", 114)),
        Ok(IngressReceipt::AcceptedTransient)
    );
    assert!(
        !controller
            .store()
            .last_participation()
            .unwrap()
            .unwrap()
            .decision
            .evidence_refs
            .contains(&format!("event:{sequence}"))
    );
    let before_edit = evidence(&controller).len();
    assert_eq!(
        controller.ingest(version("opening-edited", opening.scope.clone(), 115)),
        Ok(IngressReceipt::AcceptedTransient)
    );
    drop(controller.into_store());
    let schema_32 = Connection::open(dir.path().join("canonical.sqlite3")).unwrap();
    schema_32
        .execute_batch("DROP INDEX participation_message_changes; PRAGMA user_version=32;")
        .unwrap();
    drop(schema_32);
    let store = SqliteStore::open(dir.path(), &aelia_domain::EntityId::new("aelia")).unwrap();
    let mut controller = boot(store, &config);
    let revised = evidence(&controller);
    assert_eq!(revised.len(), before_edit - 1);
    assert!(
        revised
            .iter()
            .all(|row| row.event_sequence != record.sequence && row.reciprocal_sequence.is_none())
    );
    assert_eq!(
        controller.ingest(message("after-edit", 116)),
        Ok(IngressReceipt::AcceptedTransient)
    );
    assert!(
        evidence(&controller)
            .iter()
            .all(|row| row.reciprocal_sequence.is_none())
    );
    let local = controller
        .ingest_text(
            "51",
            Some("aelia"),
            "A local label.",
            1_000_000,
            "local-label",
        )
        .unwrap();
    assert!(
        !local
            .decision
            .evidence_refs
            .contains(&format!("event:{sequence}"))
    );
    assert_eq!(controller.store().head().unwrap().pending_jobs, 0);
}

#[test]
fn duplicate_response_slot_has_one_intent_and_claim() {
    let dir = support::private_temp();
    let (mut store, record, config) = turn(&dir, false);
    let target = target_for(&record.decision, record.message.as_ref().unwrap()).unwrap();
    let mut gateway = ActionGateway::new(&mut store, &config);
    let intent = gateway
        .prepare(&record.decision.decision_id, &target, 101)
        .unwrap();
    assert_eq!(
        gateway
            .prepare(&record.decision.decision_id, &target, 102)
            .unwrap(),
        intent
    );
    let claim = gateway.claim(intent.delivery_id, 103).unwrap();
    assert_eq!(claim.intent(), &intent);
    assert!(matches!(
        gateway.claim(intent.delivery_id, 103),
        Err(DeliveryError::NotPending)
    ));
    gateway
        .record_receipt(
            &claim,
            PlatformReceipt::Acknowledged {
                external_id: "receipt-1".into(),
            },
            104,
        )
        .unwrap();
    assert_eq!(
        store.delivery_state(intent.delivery_id).unwrap(),
        Some(PlatformDeliveryState::Acknowledged)
    );
    assert_eq!(
        store.task_state(intent.task()).unwrap(),
        Some(TaskState::Succeeded)
    );
    assert_eq!(store.head().unwrap().pending_jobs, 0);
    let conn = Connection::open(dir.path().join("canonical.sqlite3")).unwrap();
    let rows: (i64, i64) = conn.query_row("SELECT (SELECT count(*) FROM platform_deliveries),(SELECT count(*) FROM outbox WHERE destination='platform_delivery')", [],
        |row| Ok((row.get(0)?, row.get(1)?))).unwrap();
    assert_eq!(rows, (1, 1));
}

#[test]
fn standing_reply_limit_binds_the_revision_and_expiry_until_dispatch() {
    use aelia_domain::ReplyGrant;
    let dir = support::private_temp();
    let config = fixture::config();
    let gateway = fixture::gateway(dir.path(), config.clone());
    let normalizer = DiscordNormalizer::new(DiscordMode::Bot, "fixture", "70").unwrap();
    let wire = json!({"id":"555","channel_id":"42","content":"hello","author":{"id":"51"}});
    let message = discord_ingress(
        &PerceptionPolicy::new(&config),
        &normalizer,
        parse_message_dispatch(
            "MESSAGE_CREATE",
            &wire,
            aelia_infra::platform::discord::normalization::DiscordChannel::DirectMessage {
                channel_id: "42".into(),
            },
            100,
        )
        .unwrap()
        .unwrap(),
    )
    .unwrap()
    .unwrap()
    .event;
    let grant = ReplyGrant {
        scope: message.scope.clone(),
        revision: 1,
        policy_revision: config.revision(),
        expires_at: 110,
    };
    let mut store = gateway.into_controller().into_store();
    store.limit_reply_grant(&grant, None, 90).unwrap();
    let entity = store.entity().clone();
    let mut controller = aelia::runtime::controller::Controller::boot(
        aelia::runtime::controller::ControllerConfig::new(entity, 1000)
            .with_perception(config.clone()),
        store,
        fixture::NoEngine,
    )
    .unwrap();
    assert_eq!(
        controller.ingest(message).unwrap(),
        IngressReceipt::AcceptedTransient
    );
    let mut store = controller.into_store();
    let reply = store.last_participation().unwrap().unwrap();
    assert_eq!(reply.decision.expiry, Some(110));
    assert!(
        reply
            .decision
            .grant_refs
            .iter()
            .any(|grant| grant == "reply-limit:1")
    );
    let target = target_for(&reply.decision, reply.message.as_ref().unwrap()).unwrap();
    let request = ActionGateway::new(&mut store, &config)
        .prepare(&reply.decision.decision_id, &target, 105)
        .unwrap();
    assert_eq!(request.grant_revision, Some(1));
    assert!(matches!(
        ActionGateway::new(&mut store, &config).claim(request.delivery_id, 110),
        Err(DeliveryError::Denied)
    ));
    store
        .limit_reply_grant(
            &ReplyGrant {
                revision: 2,
                expires_at: 130,
                ..grant
            },
            Some(1),
            106,
        )
        .unwrap();
    assert!(matches!(
        ActionGateway::new(&mut store, &config).claim(request.delivery_id, 107),
        Err(DeliveryError::Denied)
    ));
    assert_eq!(
        store.delivery_state(request.delivery_id).unwrap(),
        Some(PlatformDeliveryState::Pending)
    );
}

#[test]
fn revoke_cancel_and_pause_before_claim_block_sends() {
    let dir = support::private_temp();
    let (mut store, record, config) = turn(&dir, false);
    let target = target_for(&record.decision, record.message.as_ref().unwrap()).unwrap();
    let intent = ActionGateway::new(&mut store, &config)
        .prepare(&record.decision.decision_id, &target, 101)
        .unwrap();
    let mut revoked = config.clone();
    revoked.adapters[0].allowed_scopes[0].reply = false;
    assert!(matches!(
        ActionGateway::new(&mut store, &revoked).claim(intent.delivery_id, 102),
        Err(DeliveryError::Denied)
    ));
    store.set_controller_paused(true).unwrap();
    assert!(matches!(
        ActionGateway::new(&mut store, &config).claim(intent.delivery_id, 102),
        Err(DeliveryError::Store(aelia_domain::CommitError::Busy))
    ));
    store.set_controller_paused(false).unwrap();
    store
        .task_command(TaskCommand::Cancel {
            task: intent.task(),
        })
        .unwrap();
    assert!(matches!(
        ActionGateway::new(&mut store, &config).claim(intent.delivery_id, 103),
        Err(DeliveryError::Stale)
    ));
    ActionGateway::new(&mut store, &config)
        .abandon_pending(intent.delivery_id)
        .unwrap();
    assert_eq!(
        store.delivery_state(intent.delivery_id).unwrap(),
        Some(PlatformDeliveryState::Cancelled)
    );
}

#[test]
fn lost_receipt_and_cancel_after_dispatch_reconcile_without_reviving_task() {
    let dir = support::private_temp();
    let (mut store, record, config) = turn(&dir, false);
    let target = target_for(&record.decision, record.message.as_ref().unwrap()).unwrap();
    let mut gateway = ActionGateway::new(&mut store, &config);
    let intent = gateway
        .prepare(&record.decision.decision_id, &target, 101)
        .unwrap();
    let _claim = gateway.claim(intent.delivery_id, 102).unwrap();
    store
        .task_command(TaskCommand::Cancel {
            task: intent.task(),
        })
        .unwrap();
    drop(store);

    let gateway = fixture::gateway(dir.path(), config.clone());
    let mut store = gateway.into_controller().into_store();
    assert_eq!(
        store.delivery_state(intent.delivery_id).unwrap(),
        Some(PlatformDeliveryState::Uncertain)
    );
    let mut gateway = ActionGateway::new(&mut store, &config);
    assert!(matches!(
        gateway.claim(intent.delivery_id, 103),
        Err(DeliveryError::NotPending)
    ));
    gateway
        .reconcile_receipt(
            intent.delivery_id,
            intent.attempt,
            PlatformReceipt::Acknowledged {
                external_id: "late-1".into(),
            },
            104,
        )
        .unwrap();
    assert_eq!(
        store.task_state(intent.task()).unwrap(),
        Some(TaskState::Cancelled)
    );
    assert_eq!(
        store.delivery_state(intent.delivery_id).unwrap(),
        Some(PlatformDeliveryState::Acknowledged)
    );
}

#[test]
fn restart_cancels_prepared_delivery_instead_of_regenerating_draft() {
    let dir = support::private_temp();
    let (mut store, record, config) = turn(&dir, false);
    let target = target_for(&record.decision, record.message.as_ref().unwrap()).unwrap();
    let intent = ActionGateway::new(&mut store, &config)
        .prepare(&record.decision.decision_id, &target, 101)
        .unwrap();
    drop(store);
    let gateway = fixture::gateway(dir.path(), config);
    let store = gateway.controller().store();
    assert_eq!(
        store.delivery_state(intent.delivery_id).unwrap(),
        Some(PlatformDeliveryState::Cancelled)
    );
    assert_eq!(
        store.task_state(intent.task()).unwrap(),
        Some(TaskState::Cancelled)
    );
    assert_eq!(store.head().unwrap().pending_jobs, 0);
}

#[test]
fn edit_invalidates_deferred_volatile_input_before_revisit() {
    use aelia::runtime::controller::{Controller, ControllerConfig, TickOutcome};
    use aelia_infra::platform::discord::normalization::DiscordChannel;
    let dir = support::private_temp();
    let policy = fixture::config();
    let entity = aelia_domain::EntityId::new("aelia");
    let store = SqliteStore::open(dir.path(), &entity).unwrap();
    let mut controller = Controller::boot(
        ControllerConfig::new(entity, 1_000).with_perception(policy.clone()),
        store,
        fixture::NoEngine,
    )
    .unwrap();
    controller.set_quiet_until(150);
    let normalized = |name, text: &str, time| {
        let normalizer = DiscordNormalizer::new(DiscordMode::Bot, "fixture", "70").unwrap();
        let wire = json!({"id":"43","channel_id":"42","content":text,"author":{"id":"51"}});
        discord_ingress(
            &PerceptionPolicy::new(&policy),
            &normalizer,
            parse_message_dispatch(
                name,
                &wire,
                DiscordChannel::DirectMessage {
                    channel_id: "42".into(),
                },
                time,
            )
            .unwrap()
            .unwrap(),
        )
        .unwrap()
        .unwrap()
        .event
    };
    assert_eq!(
        controller.ingest(normalized("MESSAGE_CREATE", "hello", 100)),
        Ok(IngressReceipt::AcceptedTransient)
    );
    assert_eq!(
        controller.last_decision().unwrap().outcome,
        DecisionOutcome::Defer
    );
    assert_eq!(
        controller.ingest(normalized("MESSAGE_UPDATE", "changed invitation", 125)),
        Ok(IngressReceipt::AcceptedTransient)
    );
    assert_eq!(controller.tick(150), TickOutcome::Deferred);
    let store = controller.into_store();
    let record = store.last_participation().unwrap().unwrap();
    assert_eq!(
        record.decision.reason,
        aelia_domain::DecisionReason::VolatileInputLost
    );
    assert_eq!(
        target_for(&record.decision, record.message.as_ref().unwrap()),
        Err(DeliveryError::Denied)
    );
    assert_eq!(store.head().unwrap().pending_jobs, 0);
}

#[test]
fn discord_and_telegram_http_senders_emit_only_the_claimed_reply_target() {
    use aelia_infra::platform::{
        discord::bot::rest::DiscordBotReplySender,
        telegram::bot::transport::{TelegramReplySender, TelegramTransport},
    };
    use aelia_infra::storage::PlatformSender;
    let discord_dir = support::private_temp();
    let (mut store, record, policy) = turn(&discord_dir, false);
    let target = target_for(&record.decision, record.message.as_ref().unwrap()).unwrap();
    let mut action = ActionGateway::new(&mut store, &policy);
    let intent = action
        .prepare(&record.decision.decision_id, &target, 101)
        .unwrap();
    let claim = action.claim(intent.delivery_id, 102).unwrap();
    let nonce = intent.delivery_id.0.to_string();
    let (url, worker) = single_http_response(
        "/api/v10/channels/42/messages",
        json!({"id":"401","channel_id":"42"}),
    );
    let mut sender = DiscordBotReplySender::for_loopback_fixture(
        "fixture",
        "fixture-token",
        &format!("{url}/api/v10"),
    )
    .unwrap();
    assert_eq!(
        sender.send(&claim, "Hello."),
        PlatformReceipt::Acknowledged {
            external_id: "401".into()
        }
    );
    let sent = worker.join().unwrap();
    assert_eq!(sent["message_reference"]["message_id"], "43");
    assert_eq!(sent["allowed_mentions"]["parse"], json!([]));
    assert_eq!(sent["nonce"], nonce);
    assert_eq!(sent["enforce_nonce"], true);

    let telegram_dir = support::private_temp();
    let policy = fixture::config();
    let mut gateway = fixture::gateway(telegram_dir.path(), policy.clone());
    let input = fixture::register(&mut gateway, Platform::TelegramBot);
    let (mut driver, _) = gateway.restore_telegram(&input, 10).unwrap();
    driver.begin_poll(10).unwrap();
    driver
        .receive_updates(vec![fixture::telegram_dm(10, 42, "hello")], 10)
        .unwrap();
    gateway.advance_telegram(&input, &mut driver, 10).unwrap();
    let mut store = gateway.into_controller().into_store();
    let record = store.last_participation().unwrap().unwrap();
    let target = target_for(&record.decision, record.message.as_ref().unwrap()).unwrap();
    let mut action = ActionGateway::new(&mut store, &policy);
    let intent = action
        .prepare(&record.decision.decision_id, &target, 10_001)
        .unwrap();
    let claim = action.claim(intent.delivery_id, 10_002).unwrap();
    let (url, worker) = single_http_response(
        "/botfixture-token/sendMessage",
        json!({"ok":true,"result":{"message_id":402,"chat":{"id":42}}}),
    );
    let transport = TelegramTransport::for_loopback_fixture(&url, "fixture-token").unwrap();
    let mut sender = TelegramReplySender::new("fixture", transport).unwrap();
    assert_eq!(
        sender.send(&claim, "Hello."),
        PlatformReceipt::Acknowledged {
            external_id: "402".into()
        }
    );
    let sent = worker.join().unwrap();
    assert_eq!(sent["chat_id"], 42);
    assert_eq!(
        sent["reply_parameters"],
        json!({"message_id":10,"allow_sending_without_reply":false})
    );
    assert!(sent.get("message_thread_id").is_none());
}

fn single_http_response(
    path: &'static str,
    response: serde_json::Value,
) -> (String, std::thread::JoinHandle<serde_json::Value>) {
    use std::{
        io::{BufRead, BufReader, Read, Write},
        net::{Ipv4Addr, TcpListener},
        time::{Duration, Instant},
    };
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let worker = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(3);
        let stream = loop {
            match listener.accept() {
                Ok((stream, _)) => break stream,
                Err(error)
                    if error.kind() == std::io::ErrorKind::WouldBlock
                        && Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(2))
                }
                Err(error) => panic!("loopback sender did not connect: {error}"),
            }
        };
        stream.set_nonblocking(false).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let mut reader = BufReader::new(stream);
        let mut first = String::new();
        reader.read_line(&mut first).unwrap();
        assert_eq!(first, format!("POST {path} HTTP/1.1\r\n"));
        let mut length = None;
        loop {
            let mut line = String::new();
            assert!(reader.read_line(&mut line).unwrap() > 0);
            if line == "\r\n" {
                break;
            }
            if let Some((name, value)) = line.split_once(':')
                && name.eq_ignore_ascii_case("content-length")
            {
                length = Some(value.trim().parse::<usize>().unwrap());
            }
        }
        let length = length.unwrap();
        assert!(length <= 16_384);
        let mut body = vec![0; length];
        reader.read_exact(&mut body).unwrap();
        let reply = response.to_string();
        write!(reader.get_mut(),"HTTP/1.1 200 OK\r\nContent-Length: {}\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n{reply}",reply.len()).unwrap();
        serde_json::from_slice(&body).unwrap()
    });
    (url, worker)
}

#[test]
fn failed_claim_transaction_creates_no_dispatch_authority() {
    let dir = support::private_temp();
    let (mut store, record, config) = turn(&dir, false);
    let target = target_for(&record.decision, record.message.as_ref().unwrap()).unwrap();
    let intent = ActionGateway::new(&mut store, &config)
        .prepare(&record.decision.decision_id, &target, 101)
        .unwrap();
    let conn = Connection::open(dir.path().join("canonical.sqlite3")).unwrap();
    conn.execute_batch("CREATE TRIGGER refuse_claim BEFORE UPDATE OF status ON outbox WHEN NEW.status='uncertain' BEGIN SELECT RAISE(ABORT,'fixture'); END;").unwrap();
    assert!(matches!(
        ActionGateway::new(&mut store, &config).claim(intent.delivery_id, 102),
        Err(DeliveryError::Store(_))
    ));
    assert_eq!(
        store.delivery_state(intent.delivery_id).unwrap(),
        Some(PlatformDeliveryState::Pending)
    );
    assert_eq!(store.head().unwrap().pending_jobs, 1);
}
