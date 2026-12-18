mod support;

use aelia::runtime::controller::{Controller, ControllerConfig, DisabledEngine};
use aelia::runtime::perception::PerceptionGateway;
use aelia_core::executive::goals::GoalCommand;
use aelia_core::tasks::TransitionError;
use aelia_domain::{
    AttemptResult, CanonicalCommand, EntityId, TaskCommand, TaskOutcome, TaskState,
};
use aelia_infra::storage::{SqliteStore, TaskCommitError};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::time::{Duration, Instant};

#[test]
fn autonomous_loop_reviews_goals_and_decays_without_ingress() {
    let dir = support::private_temp();
    let entity = EntityId::new("aelia");
    let store = SqliteStore::open(dir.path(), &entity).unwrap();
    let config = ControllerConfig::new(entity.clone(), 1_000);
    let mut controller = Controller::boot(config.clone(), store, DisabledEngine).unwrap();
    controller
        .ingest_text("speaker", None, "rust", 10, "ambient")
        .unwrap();
    let salience = controller
        .current_state()
        .unwrap()
        .attention
        .salience_of("rust");
    let mut store = controller.into_store();
    store
        .goal_command("review", 0, GoalCommand::Propose)
        .unwrap();
    let controller = Controller::boot(config, store, DisabledEngine).unwrap();
    let now = Arc::new(AtomicU64::new(10));
    let clock = Arc::clone(&now);
    let (control, worker) = PerceptionGateway::new(controller)
        .start(
            move || clock.load(Ordering::Acquire),
            |_, _| panic!("no input submitted"),
        )
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let (_, head) = SqliteStore::inspect_existing(dir.path()).unwrap();
        if head.state_revision >= 2 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "idle loop failed to form a goal review"
        );
        std::thread::yield_now();
    }
    now.store(60_010, Ordering::Release);
    loop {
        let (_, head) = SqliteStore::inspect_existing(dir.path()).unwrap();
        if head.state_revision >= 4 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "idle loop failed to decay and refill"
        );
        std::thread::yield_now();
    }
    control
        .drain(Instant::now() + Duration::from_millis(200))
        .unwrap();
    assert_eq!(worker.join().unwrap().completed, 0);
    let store = SqliteStore::open(dir.path(), &entity).unwrap();
    let current = aelia_core::state::kernel::StateStore::current_state(&store).unwrap();
    assert!(current.attention.salience_of("rust") < salience);
    assert_eq!(current.scheduler.last_formed_at, Some(60_010));
    assert_eq!(
        store.last_participation().unwrap().unwrap().decision.reason,
        aelia_domain::DecisionReason::PendingGoals
    );
}

#[test]
fn durable_goal_review_budget_and_deadline_survive_restart() {
    let directory = support::private_temp();
    let entity = EntityId::new("aelia");
    let mut store = SqliteStore::open(directory.path(), &entity).unwrap();
    store
        .propose_goal(
            "bounded",
            aelia_infra::storage::GoalSpec {
                initiator: "owner".into(),
                priority: 20,
                deadline_ms: Some(70_000),
                criterion_sequence: None,
                review_budget: 1,
            },
            1,
        )
        .unwrap();
    let config = ControllerConfig::new(entity.clone(), 1_000);
    let mut controller = Controller::boot(config.clone(), store, DisabledEngine).unwrap();
    assert_eq!(
        controller.tick(10),
        aelia::runtime::controller::TickOutcome::Acted
    );
    assert_eq!(
        controller.last_decision().unwrap().evidence_refs,
        vec!["goal:bounded"]
    );
    drop(controller);
    let store = SqliteStore::open(directory.path(), &entity).unwrap();
    let mut controller = Controller::boot_at(config, store, DisabledEngine, 60_010).unwrap();
    assert_eq!(
        controller.tick(60_010),
        aelia::runtime::controller::TickOutcome::Idle
    );
    controller.tick(70_000);
    assert_eq!(
        controller.store().goal("bounded").unwrap().unwrap().state,
        aelia_core::executive::goals::GoalState::Failed
    );
}

#[test]
fn storage_records_refuse_retention_without_losing_control_or_inflight_receipts() {
    use aelia_domain::{
        CommitError, CommitStatus, MemoryBinding, MemoryOperationStatus, Retention, StorageConfig,
    };
    use aelia_infra::storage::{MemoryJobResult, MemoryWorkKind};

    let dir = support::private_temp();
    let entity = EntityId::new("aelia");
    let limits = StorageConfig {
        records_high: 8,
        records_low: 5,
        ..StorageConfig::default()
    };
    let mut store = SqliteStore::open_with_storage(dir.path(), &entity, limits).unwrap();
    let binding = MemoryBinding {
        bank: "fixture".into(),
        revision: 1,
        conversation: None,
    };
    store.bind_memory(&binding).unwrap();
    let experience = |key: &str| CanonicalCommand::Experience {
        key: key.into(),
        source: "fixture".into(),
        text: format!("approved {key}"),
        retention: Retention::IndexEligible,
    };
    let first = store
        .commit(&experience("first"))
        .unwrap()
        .sequence
        .unwrap();
    let retain = store
        .claim_memory_job(&binding, 1, 30_000)
        .unwrap()
        .unwrap();
    assert_eq!(retain.kind(), MemoryWorkKind::Submit);
    let second = store
        .commit(&experience("second"))
        .unwrap()
        .sequence
        .unwrap();
    assert_eq!(store.storage_metrics().unwrap().unwrap().records, 6);
    let head = store.head().unwrap();
    assert_eq!(store.commit(&experience("refuse")), Err(CommitError::Busy));
    assert_eq!(store.head().unwrap(), head);
    assert_eq!(
        store.commit(&experience("first")).unwrap().status,
        CommitStatus::Duplicate
    );
    assert!(matches!(
        store.claim_memory_job(&binding, 2, 30_000),
        Err(CommitError::Busy)
    ));

    store.set_controller_paused(true).unwrap();
    store
        .finish_memory_job(
            retain,
            MemoryJobResult::Retain {
                operation_ref: "op-first".into(),
                status: MemoryOperationStatus::Pending,
            },
            2,
        )
        .unwrap();
    store.set_controller_paused(false).unwrap();
    let poll = store
        .claim_memory_job(&binding, 502, 30_000)
        .unwrap()
        .unwrap();
    assert_eq!(poll.kind(), MemoryWorkKind::Poll);
    assert_eq!(poll.operation_ref(), Some("op-first"));
    let provenance = poll.provenance().clone();
    store
        .finish_memory_job(
            poll,
            MemoryJobResult::Retain {
                operation_ref: "op-first".into(),
                status: MemoryOperationStatus::Completed,
            },
            503,
        )
        .unwrap();
    assert!(
        store
            .memory_evidence_current(&binding, &provenance)
            .unwrap()
    );
    assert_eq!(
        store.read_retained(second).unwrap().as_deref(),
        Some("approved second")
    );
    assert!(store.storage_metrics().unwrap().unwrap().throttled);
    store.suppress_source(first).unwrap();
    let delete = store
        .claim_memory_job(&binding, 504, 30_000)
        .unwrap()
        .unwrap();
    assert_eq!(delete.kind(), MemoryWorkKind::Delete);
    store
        .finish_memory_job(delete, MemoryJobResult::Deleted, 505)
        .unwrap();
    assert!(
        !store
            .memory_evidence_current(&binding, &provenance)
            .unwrap()
    );
    assert!(store.read_retained(first).unwrap().is_none());
    assert!(matches!(
        store.claim_memory_job(&binding, 506, 30_000),
        Err(CommitError::Busy)
    ));
}

#[test]
fn storage_pressure_does_not_let_an_older_submit_starve_a_due_poll() {
    use aelia_domain::{
        CommitError, MemoryBinding, MemoryOperationStatus, Retention, StorageConfig,
    };
    use aelia_infra::storage::{MemoryJobResult, MemoryWorkKind};

    let dir = support::private_temp();
    let entity = EntityId::new("aelia");
    let limits = StorageConfig {
        records_high: 8,
        records_low: 5,
        ..StorageConfig::default()
    };
    let mut store = SqliteStore::open_with_storage(dir.path(), &entity, limits).unwrap();
    let binding = MemoryBinding {
        bank: "fixture".into(),
        revision: 1,
        conversation: None,
    };
    store.bind_memory(&binding).unwrap();
    let experience = |key: &str| CanonicalCommand::Experience {
        key: key.into(),
        source: "fixture".into(),
        text: format!("approved {key}"),
        retention: Retention::IndexEligible,
    };
    let older = store
        .commit(&experience("older"))
        .unwrap()
        .sequence
        .unwrap();
    let newer = store
        .commit(&experience("newer"))
        .unwrap()
        .sequence
        .unwrap();
    let inspector = rusqlite::Connection::open(dir.path().join("canonical.sqlite3")).unwrap();
    inspector
        .execute(
            "UPDATE outbox SET next_retry_at=100 WHERE source_sequence=?1 AND destination='memory'",
            [older as i64],
        )
        .unwrap();
    drop(inspector);
    let retain = store.claim_memory_job(&binding, 1, 5_000).unwrap().unwrap();
    assert_eq!(retain.kind(), MemoryWorkKind::Submit);
    assert_eq!(retain.provenance().source_revision, newer);
    store
        .finish_memory_job(
            retain,
            MemoryJobResult::Retain {
                operation_ref: "op-newer".into(),
                status: MemoryOperationStatus::Pending,
            },
            2,
        )
        .unwrap();
    assert_eq!(store.commit(&experience("refuse")), Err(CommitError::Busy));
    assert!(store.storage_metrics().unwrap().unwrap().throttled);
    assert!(matches!(
        store.claim_memory_job(&binding, 501, 5_000),
        Err(CommitError::Busy)
    ));

    let poll = store
        .claim_memory_job(&binding, 502, 5_000)
        .unwrap()
        .unwrap();
    assert_eq!(poll.kind(), MemoryWorkKind::Poll);
    assert_eq!(poll.provenance().source_revision, newer);
    assert_eq!(poll.operation_ref(), Some("op-newer"));
    let evidence = poll.provenance().clone();
    store
        .finish_memory_job(
            poll,
            MemoryJobResult::Retain {
                operation_ref: "op-newer".into(),
                status: MemoryOperationStatus::Completed,
            },
            503,
        )
        .unwrap();
    assert_eq!(store.memory_evidence_current(&binding, &evidence), Ok(true));
    assert!(matches!(
        store.claim_memory_job(&binding, 504, 5_000),
        Err(CommitError::Busy)
    ));
}

#[test]
fn wal_pressure_does_not_wait_for_a_reader_and_recovers_after_it_releases() {
    use aelia_domain::{CommitError, CommitStatus, StorageConfig};
    use rusqlite::{Connection, OpenFlags};

    let dir = support::private_temp();
    let entity = EntityId::new("aelia");
    drop(SqliteStore::open(dir.path(), &entity).unwrap());
    let db = dir.path().join("canonical.sqlite3");
    let initial_bytes = db.metadata().unwrap().len();
    let limits = StorageConfig {
        bytes_high: initial_bytes + 384 * 1024,
        bytes_low: initial_bytes + 192 * 1024,
        ..StorageConfig::default()
    };
    let mut store = SqliteStore::open_with_storage(dir.path(), &entity, limits).unwrap();
    store.check_storage_admission().unwrap();
    let reader = Connection::open_with_flags(&db, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    reader.execute_batch("BEGIN").unwrap();
    let read_head = || {
        reader
            .query_row("SELECT sequence FROM canonical_head", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap()
    };
    assert_eq!(read_head(), 0);

    let (head, refused) = (0..64)
        .find_map(|i| {
            let head = store.head().unwrap();
            let command = CanonicalCommand::SetState {
                key: format!("wal-{i}"),
                expected_revision: head.state_revision,
                value: i,
            };
            match store.commit(&command) {
                Ok(result) => {
                    assert_eq!(result.status, CommitStatus::Applied);
                    None
                }
                Err(CommitError::Busy) => Some((head, command)),
                Err(error) => panic!("unexpected storage error: {error:?}"),
            }
        })
        .expect("pinned WAL should reach the byte watermark");
    assert!(head.sequence > 0);
    assert_eq!(store.head().unwrap(), head);
    let pressure = store.storage_metrics().unwrap().unwrap();
    assert!(pressure.throttled && pressure.bytes >= limits.bytes_low);
    assert!(pressure.records < limits.records_low);
    assert!(pressure.free_bytes.unwrap() > limits.free_bytes_resume);

    let probing = Instant::now();
    assert_eq!(store.maintain_storage(), Err(CommitError::Busy));
    assert!(
        probing.elapsed() < Duration::from_millis(200),
        "storage maintenance waited for the pinned reader: {:?}",
        probing.elapsed()
    );
    assert_eq!(read_head(), 0);
    drop(reader);

    store.maintain_storage().unwrap();
    let recovered = store.storage_metrics().unwrap().unwrap();
    assert!(!recovered.throttled && recovered.bytes < limits.bytes_low);
    assert_eq!(recovered.records, pressure.records);
    assert_eq!(store.head().unwrap(), head);
    assert_eq!(
        store.commit(&refused).unwrap().status,
        CommitStatus::Applied
    );
    drop(store);
    let reopened = SqliteStore::open_with_storage(dir.path(), &entity, limits).unwrap();
    assert_eq!(reopened.head().unwrap().sequence, head.sequence + 1);
}

#[test]
fn task_capacity_does_not_block_control_or_extend_deadlines() {
    let mut store = SqliteStore::in_memory(&EntityId::new("aelia")).unwrap();
    for id in 0..32 {
        store
            .task_command(TaskCommand::Admit {
                decision: format!("queued-{id}"),
                deadline: 10,
                now: 1,
            })
            .unwrap();
    }
    assert_eq!(
        store.task_command(TaskCommand::Admit {
            decision: "overflow".into(),
            deadline: 10,
            now: 1
        }),
        Err(TaskCommitError::Transition(TransitionError::Capacity))
    );
    store.set_controller_paused(true).unwrap();
    assert!(matches!(
        store.task_command(TaskCommand::Claim {
            task: aelia_domain::TaskId(1),
            now: 2
        }),
        Err(TaskCommitError::Store(aelia_domain::CommitError::Busy))
    ));
    store.expire_tasks(10).unwrap();
    assert_eq!(
        store.task_state(aelia_domain::TaskId(1)).unwrap(),
        Some(TaskState::Expired)
    );
    assert_eq!(store.task_usage(false).unwrap().queued, 0);
}

#[test]
fn outbox_high_water_refuses_platform_observation_before_decision() {
    use aelia_domain::{
        ActorId, AllowedScope, ConversationKind, ConversationScope, IngressError, MessageContent,
        MessageEvent, MessageOperation, Origin, PerceptionAudience, PerceptionConfig, Platform,
        PlatformConfig, ReplyReference, SecretRef, SourceEventIdentity,
    };
    let entity = EntityId::new("aelia");
    let mut store = SqliteStore::in_memory(&entity).unwrap();
    for revision in 0..256 {
        store
            .commit(&CanonicalCommand::SetState {
                key: format!("fixture:{revision}"),
                expected_revision: revision,
                value: 1,
            })
            .unwrap();
    }
    let policy = PerceptionConfig {
        adapters: vec![PlatformConfig {
            platform: Platform::DiscordBot,
            account: "fixture".into(),
            enabled: true,
            secret_ref: SecretRef::Env("FIXTURE_TOKEN".into()),
            allowed_scopes: vec![AllowedScope {
                kind: ConversationKind::Direct,
                conversation: "42".into(),
                thread: None,
                observe: true,
                reply: true,
            }],
        }],
    };
    let mut controller = Controller::boot(
        ControllerConfig::new(entity, 1_000).with_perception(policy),
        store,
        DisabledEngine,
    )
    .unwrap();
    let head = controller.store().head().unwrap();
    let event = MessageEvent {
        source_identity: SourceEventIdentity::Stable("message:1".into()),
        scope: ConversationScope::new(
            Platform::DiscordBot,
            "fixture",
            ConversationKind::Direct,
            "42",
            None,
        )
        .unwrap(),
        message_id: "1".into(),
        operation: MessageOperation::Create,
        actor: Some(ActorId::new("speaker")),
        audience: PerceptionAudience::Direct { participant: None },
        addressed_entity: None,
        mentions_own_account: None,
        mentions: None,
        reply_to: ReplyReference::None,
        occurred_at: None,
        observed_at: 10,
        content: MessageContent::Present("hello".into()),
        origin: Origin::External,
        attribution_confident: true,
    };
    assert_eq!(controller.ingest(event), Err(IngressError::Retryable));
    assert!(controller.last_decision().is_none());
    assert_eq!(controller.store().head().unwrap(), head);
    controller.pause().unwrap();
    assert!(controller.store().controller_paused().unwrap());
}

#[test]
fn drain_cutoff_does_not_commit_queued_observations() {
    use aelia_domain::{
        ActorId, AllowedScope, ConversationKind, ConversationScope, MessageContent, MessageEvent,
        MessageOperation, Origin, PerceptionAudience, PerceptionConfig, Platform, PlatformConfig,
        ReplyReference, SecretRef, SourceAccount, SourceEventIdentity,
    };
    let dir = support::private_temp();
    let entity = EntityId::new("aelia");
    let store = SqliteStore::open(dir.path(), &entity).unwrap();
    let policy = PerceptionConfig {
        adapters: vec![PlatformConfig {
            platform: Platform::DiscordBot,
            account: "fixture".into(),
            enabled: true,
            secret_ref: SecretRef::Env("FIXTURE_TOKEN".into()),
            allowed_scopes: vec![AllowedScope {
                kind: ConversationKind::Direct,
                conversation: "42".into(),
                thread: None,
                observe: true,
                reply: false,
            }],
        }],
    };
    let controller = Controller::boot(
        ControllerConfig::new(entity, 1_000).with_perception(policy),
        store,
        DisabledEngine,
    )
    .unwrap();
    let mut gateway = PerceptionGateway::new(controller);
    let input = gateway
        .register(
            SourceAccount {
                platform: Platform::DiscordBot,
                account: "fixture".into(),
            },
            4,
            65_536,
        )
        .unwrap();
    input
        .queue(MessageEvent {
            source_identity: SourceEventIdentity::Stable("after-cutoff:1".into()),
            scope: ConversationScope::new(
                Platform::DiscordBot,
                "fixture",
                ConversationKind::Direct,
                "42",
                None,
            )
            .unwrap(),
            message_id: "1".into(),
            operation: MessageOperation::Create,
            actor: Some(ActorId::new("speaker")),
            audience: PerceptionAudience::Direct { participant: None },
            addressed_entity: None,
            mentions_own_account: None,
            mentions: None,
            reply_to: ReplyReference::None,
            occurred_at: None,
            observed_at: 10,
            content: MessageContent::Present("synthetic drain fixture".into()),
            origin: Origin::External,
            attribution_confident: true,
        })
        .unwrap();
    let head = gateway.controller().store().head().unwrap();
    let (control, receiver) = aelia::runtime::perception::GatewayControl::channel();
    control
        .drain(Instant::now() + Duration::from_millis(200))
        .unwrap();
    let report = gateway.run(receiver, || 10, |_, _| {});
    assert_eq!((report.completed, report.discarded_unacknowledged), (0, 1));
    assert_eq!(SqliteStore::inspect_existing(dir.path()).unwrap().1, head);
}

#[test]
fn cancellation_fences_late_completion_before_settlement() {
    let mut store = SqliteStore::in_memory(&EntityId::new("aelia")).unwrap();
    let TaskOutcome::Admitted(task) = store
        .task_command(TaskCommand::Admit {
            decision: "fixture".into(),
            deadline: 100,
            now: 1,
        })
        .unwrap()
    else {
        panic!()
    };
    let TaskOutcome::Claimed(attempt) = store
        .task_command(TaskCommand::Claim { task, now: 1 })
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(
        store.task_command(TaskCommand::BeginCancel { task }),
        Ok(TaskOutcome::Transition(TaskState::Cancelling))
    );
    assert_eq!(
        store.task_command(TaskCommand::Complete {
            attempt,
            result: AttemptResult::LocalComplete,
            now: 2
        }),
        Err(TaskCommitError::Transition(TransitionError::StaleAttempt))
    );
    assert_eq!(
        store.task_command(TaskCommand::FinishCancel { task }),
        Ok(TaskOutcome::Transition(TaskState::Cancelled))
    );
}
