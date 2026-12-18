#[path = "support/perception.rs"]
#[allow(dead_code)]
mod fixture;
mod support;

use aelia::runtime::perception::TelegramProgress;
use aelia_domain::{IngressError, IngressReceipt, Platform};
use aelia_infra::platform::telegram::bot::polling::{IDLE_RESET_SECONDS, PendingAction};
use rusqlite::Connection;
use serde_json::json;

#[test]
fn denied_event_checkpoints_without_entering_core_or_processing_content() {
    let dir = support::private_temp();
    let mut gateway = fixture::gateway(dir.path(), fixture::config());
    let account = fixture::account(Platform::TelegramBot);
    let input = fixture::register(&mut gateway, account.platform);
    let (mut driver, _) = gateway.restore_telegram(&input, 10).unwrap();
    assert_eq!(driver.begin_poll(10).unwrap(), None);
    let malformed_unlisted = json!({"update_id":10,"message":{"chat":{"id":99,"type":"private"}, "text":{"untrusted":"not text"}}});
    driver
        .receive_updates(
            vec![malformed_unlisted, fixture::telegram_dm(11, 42, "hello")],
            10,
        )
        .unwrap();
    assert_eq!(
        gateway.advance_telegram(&input, &mut driver, 10),
        Ok(TelegramProgress::Terminal(IngressReceipt::IgnoredByPolicy))
    );
    assert_eq!(driver.action(), PendingAction::Done);
    assert!(gateway.controller().last_decision().is_none());
    assert_eq!(
        gateway
            .controller()
            .store()
            .source_checkpoint(&account)
            .unwrap()
            .unwrap()
            .cursor,
        11
    );
    assert_eq!(driver.begin_poll(11).unwrap(), Some(11));
}

#[test]
fn byte_limit_returns_retryable_before_checkpoint() {
    let dir = support::private_temp();
    let mut gateway = fixture::gateway(dir.path(), fixture::config());
    let account = fixture::account(Platform::TelegramBot);
    let input = gateway.register(account.clone(), 8, 32).unwrap();
    let (mut driver, _) = gateway.restore_telegram(&input, 10).unwrap();
    assert_eq!(driver.begin_poll(10).unwrap(), None);
    driver
        .receive_updates(vec![fixture::telegram_dm(10, 42, "hello")], 10)
        .unwrap();
    assert_eq!(
        gateway.advance_telegram(&input, &mut driver, 10),
        Err(IngressError::Retryable)
    );
    assert!(
        gateway
            .controller()
            .store()
            .source_checkpoint(&account)
            .unwrap()
            .is_none()
    );
    assert!(gateway.controller().last_decision().is_none());
    assert_eq!(driver.action(), PendingAction::Process(10));
}

#[test]
fn telegram_middle_failure_keeps_offset_before_failed_update_and_rolls_back_decision() {
    let dir = support::private_temp();
    let mut gateway = fixture::gateway(dir.path(), fixture::config());
    let account = fixture::account(Platform::TelegramBot);
    let input = fixture::register(&mut gateway, account.platform);
    let (mut driver, _) = gateway.restore_telegram(&input, 10).unwrap();
    assert_eq!(driver.begin_poll(10).unwrap(), None);
    driver
        .receive_updates(vec![fixture::telegram_dm(9, 42, "hello")], 10)
        .unwrap();
    gateway.advance_telegram(&input, &mut driver, 10).unwrap();
    assert_eq!(driver.begin_poll(11).unwrap(), Some(10));
    let batch = (10..=12)
        .map(|id| fixture::telegram_dm(id, 42, "hello"))
        .collect::<Vec<_>>();
    driver.receive_updates(batch.clone(), 11).unwrap();
    gateway.advance_telegram(&input, &mut driver, 11).unwrap();
    let before = gateway.controller().store().head().unwrap();
    let locker = Connection::open(dir.path().join("canonical.sqlite3")).unwrap();
    locker.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert_eq!(
        gateway.advance_telegram(&input, &mut driver, 11),
        Err(IngressError::Retryable)
    );
    locker.execute_batch("ROLLBACK").unwrap();
    assert_eq!(gateway.controller().store().head().unwrap(), before);
    assert_eq!(
        gateway
            .controller()
            .store()
            .source_checkpoint(&account)
            .unwrap()
            .unwrap()
            .cursor,
        11
    );
    assert_eq!(driver.action(), PendingAction::Process(11));
    driver.retry_from_prefix().unwrap();
    assert_eq!(driver.begin_poll(12).unwrap(), Some(11));
    driver.receive_updates(batch[1..].to_vec(), 12).unwrap();
    gateway.advance_telegram(&input, &mut driver, 12).unwrap();
    gateway.advance_telegram(&input, &mut driver, 12).unwrap();
    assert_eq!(driver.begin_poll(13).unwrap(), Some(13));
}

#[test]
fn wal_byte_watermark_refuses_the_prefix_commit_and_rolls_back_terminals() {
    use aelia_domain::{
        CheckpointTransition, CommitError, EntityId, SourceCheckpoint, StorageConfig,
    };
    use aelia_infra::storage::SqliteStore;

    let dir = support::private_temp();
    let entity = EntityId::new("aelia");
    let account = fixture::account(Platform::TelegramBot);
    let first = SourceCheckpoint {
        account: account.clone(),
        epoch: 1,
        cursor: 11,
        last_observed_at_ms: 10_000,
        policy_revision: 1,
    };
    let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
    store
        .commit_source_checkpoint(
            &CheckpointTransition {
                expected: None,
                next: first.clone(),
            },
            IngressReceipt::IgnoredByPolicy,
        )
        .unwrap();
    drop(store);

    let store =
        SqliteStore::open_with_storage(dir.path(), &entity, StorageConfig::default()).unwrap();
    let ready_bytes = store.storage_metrics().unwrap().unwrap().bytes;
    drop(store);
    let limits = StorageConfig {
        bytes_low: ready_bytes + 4 * 1024,
        bytes_high: ready_bytes + 8 * 1024,
        ..StorageConfig::default()
    };
    let mut store = SqliteStore::open_with_storage(dir.path(), &entity, limits).unwrap();
    let before = store.head().unwrap();
    store.check_storage_admission().unwrap();
    store.begin_ingress_prefix().unwrap();
    let mut prior = first.clone();
    for cursor in 12..=13 {
        let next = SourceCheckpoint {
            cursor,
            ..first.clone()
        };
        store
            .commit_source_checkpoint(
                &CheckpointTransition {
                    expected: Some(prior),
                    next: next.clone(),
                },
                IngressReceipt::IgnoredByPolicy,
            )
            .unwrap();
        prior = next;
    }
    assert_eq!(store.source_checkpoint(&account).unwrap(), Some(prior));
    assert_eq!(store.storage_metrics().unwrap().unwrap().records, 3);
    assert_eq!(store.finish_ingress_prefix(true), Err(CommitError::Busy));
    assert!(store.storage_metrics().unwrap().unwrap().bytes >= limits.bytes_high);
    store.finish_ingress_prefix(false).unwrap();

    assert_eq!(store.head().unwrap(), before);
    assert_eq!(
        store.source_checkpoint(&account).unwrap(),
        Some(first.clone())
    );
    assert_eq!(store.storage_metrics().unwrap().unwrap().records, 1);
    drop(store);
    let store = SqliteStore::open_with_storage(dir.path(), &entity, limits).unwrap();
    assert_eq!(store.source_checkpoint(&account).unwrap(), Some(first));
    assert_eq!(store.storage_metrics().unwrap().unwrap().records, 1);
}

#[test]
fn checkpoint_insert_failure_rolls_back_adoption_and_participation() {
    let dir = support::private_temp();
    let mut gateway = fixture::gateway(dir.path(), fixture::config());
    let account = fixture::account(Platform::TelegramBot);
    let input = fixture::register(&mut gateway, account.platform);
    let (mut driver, _) = gateway.restore_telegram(&input, 10).unwrap();
    let conn = Connection::open(dir.path().join("canonical.sqlite3")).unwrap();
    conn.execute_batch("CREATE TRIGGER reject_terminal BEFORE INSERT ON source_terminals BEGIN SELECT RAISE(ABORT,'fixture'); END;").unwrap();
    driver.begin_poll(10).unwrap();
    driver
        .receive_updates(vec![fixture::telegram_dm(10, 42, "hello")], 10)
        .unwrap();
    assert_eq!(
        gateway.advance_telegram(&input, &mut driver, 10),
        Err(IngressError::Unavailable)
    );
    assert_eq!(gateway.controller().store().head().unwrap().sequence, 0);
    assert_eq!(gateway.controller().current_state().unwrap().revision, 0);
    assert!(
        gateway
            .controller()
            .store()
            .source_checkpoint(&account)
            .unwrap()
            .is_none()
    );
    assert_eq!(driver.action(), PendingAction::Process(10));
    assert_eq!(gateway.controller().health(), "degraded");
}

#[test]
fn idle_reset_can_accept_new_lower_id_but_not_an_ambiguous_old_collision() {
    let dir = support::private_temp();
    let config = fixture::config();
    let mut gateway = fixture::gateway(dir.path(), config.clone());
    let input = fixture::register(&mut gateway, Platform::TelegramBot);
    let (mut driver, _) = gateway.restore_telegram(&input, 10).unwrap();
    driver.begin_poll(10).unwrap();
    driver
        .receive_updates(vec![fixture::telegram_dm(99, 42, "hello")], 10)
        .unwrap();
    gateway.advance_telegram(&input, &mut driver, 10).unwrap();
    drop(gateway);

    let mut gateway = fixture::gateway(dir.path(), config);
    let input = fixture::register(&mut gateway, Platform::TelegramBot);
    let now = IDLE_RESET_SECONDS + 11;
    let (mut driver, recovery) = gateway.restore_telegram(&input, now).unwrap();
    assert!(recovery.possible_gap);
    assert!(recovery.transient_payload_unrecoverable);
    assert_eq!(driver.begin_poll(now).unwrap(), None);
    driver
        .receive_updates(vec![fixture::telegram_dm(99, 42, "hello")], now)
        .unwrap();
    assert_eq!(
        gateway.advance_telegram(&input, &mut driver, now),
        Ok(TelegramProgress::ReplayUncertain)
    );
    assert_eq!(driver.action(), PendingAction::Reconcile(99));
    driver.retry_from_prefix().unwrap();
    assert_eq!(driver.begin_poll(now).unwrap(), None);
    driver
        .receive_updates(
            vec![
                fixture::telegram_dm(12, 42, "hello"),
                fixture::telegram_dm(19, 42, "hello"),
            ],
            now,
        )
        .unwrap();
    assert_eq!(
        gateway.advance_telegram(&input, &mut driver, now),
        Ok(TelegramProgress::Terminal(
            IngressReceipt::AcceptedTransient
        ))
    );
    assert_eq!(driver.action(), PendingAction::Done);
    assert_eq!(driver.checkpoint().epoch, 2);
    assert_eq!(driver.begin_poll(now + 1).unwrap(), Some(13));
}

#[test]
fn transient_cursor_and_metadata_survive_without_payload_or_backup() {
    let dir = support::private_temp();
    let config = fixture::config();
    let mut gateway = fixture::gateway(dir.path(), config.clone());
    let input = fixture::register(&mut gateway, Platform::TelegramBot);
    let marker = "input-unique-scoped-fixture-marker-93ea7";
    let (mut driver, _) = gateway.restore_telegram(&input, 10).unwrap();
    driver.begin_poll(10).unwrap();
    driver
        .receive_updates(vec![fixture::telegram_dm(10, 42, marker)], 10)
        .unwrap();
    gateway.advance_telegram(&input, &mut driver, 10).unwrap();
    let head = gateway.controller().store().head().unwrap();
    assert_eq!(head.pending_jobs, 0);
    for entry in std::fs::read_dir(dir.path()).unwrap() {
        let bytes = std::fs::read(entry.unwrap().path()).unwrap();
        assert!(
            !bytes
                .windows(marker.len())
                .any(|window| window == marker.as_bytes())
        );
    }
    let mut store = gateway.into_controller().into_store();
    let backup = dir.path().join("backup");
    assert!(store.backup_to_new_directory(&backup).is_err());
    assert!(!backup.exists());
    drop(store);
    let mut gateway = fixture::gateway(dir.path(), config);
    let input = fixture::register(&mut gateway, Platform::TelegramBot);
    let (mut driver, recovery) = gateway.restore_telegram(&input, 11).unwrap();
    assert!(recovery.transient_payload_unrecoverable);
    assert!(!recovery.possible_gap);
    assert_eq!(driver.begin_poll(11).unwrap(), Some(11));
    assert_eq!(gateway.controller().store().head().unwrap(), head);
}
