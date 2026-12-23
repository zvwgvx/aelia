mod support;

use aelia_domain::{
    CanonicalCommand, CommitError, CommitStatus, EntityId, Retention, StorageConfig,
};
use aelia_infra::storage::{DeletionProgress, SqliteStore};

#[test]
fn suppression_removes_old_content_and_pending_index_work_from_local_reads() {
    let temp = support::private_temp();
    let entity = EntityId::new("aelia");
    let mut store = SqliteStore::open(temp.path(), &entity).unwrap();
    let outcome = store
        .commit(&CanonicalCommand::Experience {
            key: "record".into(),
            source: "fixture".into(),
            text: "synthetic retained statement".into(),
            retention: Retention::IndexEligible,
        })
        .unwrap();
    let source = outcome.sequence.unwrap();
    assert_eq!(
        store.read_retained(source).unwrap().as_deref(),
        Some("synthetic retained statement")
    );
    assert_eq!(store.head().unwrap().pending_jobs, 1);
    assert_eq!(
        store.suppress_source(source).unwrap(),
        DeletionProgress::CanonicalSuppressed { generation: 1 }
    );
    assert_eq!(store.read_retained(source).unwrap(), None);
    assert_eq!(store.head().unwrap().pending_jobs, 0);
    let sequence = store.head().unwrap().sequence;
    drop(store);
    let mut store = SqliteStore::open(temp.path(), &entity).unwrap();
    assert_eq!(
        store.suppress_source(source).unwrap(),
        DeletionProgress::CanonicalSuppressed { generation: 1 }
    );
    assert_eq!(store.head().unwrap().sequence, sequence);
    assert_eq!(store.read_retained(source).unwrap(), None);
}

#[test]
fn correction_replaces_a_local_source_once_without_expanding_retention() {
    let dir = support::private_temp();
    let entity = EntityId::new("aelia");
    let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
    let old = store
        .commit(&CanonicalCommand::Experience {
            key: "original".into(),
            source: "fixture".into(),
            text: "old instruction sheet".into(),
            retention: Retention::Journal,
        })
        .unwrap()
        .sequence
        .unwrap();
    let command = CanonicalCommand::CorrectLocalExperience {
        key: "correction".into(),
        source_sequence: old,
        text: "updated instruction sheet".into(),
    };
    let corrected = store.commit(&command).unwrap();
    let new = corrected.sequence.unwrap();
    assert!(new > old);
    assert_eq!(corrected.status, CommitStatus::Applied);
    assert_eq!(store.read_retained(old), Ok(None));
    assert_eq!(store.suppression_generation(old), Ok(1));
    assert_eq!(
        store.read_retained(new).unwrap().as_deref(),
        Some("updated instruction sheet")
    );
    assert_eq!(store.head().unwrap().pending_jobs, 0);
    let head = store.head().unwrap();
    drop(store);
    let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
    let duplicate = store.commit(&command).unwrap();
    assert_eq!(duplicate.status, CommitStatus::Duplicate);
    assert_eq!(duplicate.sequence, corrected.sequence);
    assert_eq!(store.read_retained(old), Ok(None));
    assert_eq!(
        store.read_retained(new).unwrap().as_deref(),
        Some("updated instruction sheet")
    );
    assert_eq!(
        store.commit(&CanonicalCommand::CorrectLocalExperience {
            key: "correction".into(),
            source_sequence: old,
            text: "conflict".into(),
        }),
        Err(CommitError::IdempotencyConflict)
    );
    assert_eq!(
        store.commit(&CanonicalCommand::CorrectLocalExperience {
            key: "another".into(),
            source_sequence: old,
            text: "stale".into(),
        }),
        Err(CommitError::InvalidInput)
    );
    assert_eq!(store.head().unwrap(), head);
    let conn = rusqlite::Connection::open_with_flags(
        dir.path().join("canonical.sqlite3"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let link: (String, String, bool, Option<i64>, Option<i64>, i64) = conn
        .query_row(
            "SELECT provenance_ref,retention_class,memory_eligible,occurred_at,observed_at,ingested_at_ms
             FROM events WHERE sequence=?1",
            [new as i64],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?)),
        )
        .unwrap();
    let (provenance, class, eligible, occurred, observed, recorded) = link;
    assert_eq!(
        (provenance, class, eligible),
        (format!("aelia:{old}"), "journal".into(), false)
    );
    assert_eq!((occurred, observed), (None, None));
    assert!(recorded > 0);
}

#[test]
fn failed_correction_leaves_suppression_content_receipt_and_outbox_uncommitted() {
    let dir = support::private_temp();
    let entity = EntityId::new("aelia");
    let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
    let old = store
        .commit(&CanonicalCommand::Experience {
            key: "original".into(),
            source: "fixture".into(),
            text: "old retained sheet".into(),
            retention: Retention::IndexEligible,
        })
        .unwrap()
        .sequence
        .unwrap();
    let head = store.head().unwrap();
    let command = CanonicalCommand::CorrectLocalExperience {
        key: "correction".into(),
        source_sequence: old,
        text: "corrected retained sheet".into(),
    };
    let conn = rusqlite::Connection::open(dir.path().join("canonical.sqlite3")).unwrap();
    conn.execute_batch(
        "CREATE TRIGGER fail_correction_outbox BEFORE INSERT ON outbox
        WHEN NEW.destination='memory' AND NEW.source_sequence>1
        BEGIN SELECT RAISE(ABORT,'fixture outbox write failure'); END",
    )
    .unwrap();
    assert_eq!(store.commit(&command), Err(CommitError::Unavailable));
    assert_eq!(store.head().unwrap(), head);
    assert_eq!(
        store.read_retained(old).unwrap().as_deref(),
        Some("old retained sheet")
    );
    assert_eq!(store.suppression_generation(old), Ok(0));
    assert_eq!(store.read_retained(old + 1), Ok(None));
    conn.execute_batch("DROP TRIGGER fail_correction_outbox")
        .unwrap();
    drop(conn);
    drop(store);

    let mut pressured = SqliteStore::open_with_storage(
        dir.path(),
        &entity,
        StorageConfig {
            records_high: 7,
            records_low: 5,
            ..StorageConfig::default()
        },
    )
    .unwrap();
    assert_eq!(pressured.commit(&command), Err(CommitError::Busy));
    assert_eq!(pressured.head().unwrap(), head);
    assert_eq!(pressured.suppression_generation(old), Ok(0));
    drop(pressured);
    let mut store =
        SqliteStore::open_with_storage(dir.path(), &entity, StorageConfig::default()).unwrap();
    let corrected = store.commit(&command).unwrap();
    assert_eq!(corrected.status, CommitStatus::Applied);
    assert_eq!(store.head().unwrap().pending_jobs, 1);
    assert_eq!(store.read_retained(old), Ok(None));
    assert_eq!(
        store
            .read_retained(corrected.sequence.unwrap())
            .unwrap()
            .as_deref(),
        Some("corrected retained sheet")
    );
}

#[test]
fn a_transient_retry_cannot_reuse_a_committed_request_key() {
    let temp = support::private_temp();
    let mut store = SqliteStore::open(temp.path(), &EntityId::new("aelia")).unwrap();
    for retention in [Retention::Journal, Retention::Transient] {
        let result = store.commit(&CanonicalCommand::Experience {
            key: "retention-key".into(),
            source: "fixture".into(),
            text: "same text".into(),
            retention,
        });
        if retention == Retention::Journal {
            assert!(result.is_ok());
        } else {
            assert_eq!(result, Err(aelia_domain::CommitError::IdempotencyConflict));
        }
    }
    assert_eq!(store.head().unwrap().sequence, 1);
}

#[test]
fn retained_payloads_cannot_enter_a_checkpoint_without_a_restore_ledger() {
    let temp = support::private_temp();
    let mut store = SqliteStore::open(&temp.path().join("store"), &EntityId::new("aelia")).unwrap();
    store
        .commit(&CanonicalCommand::Experience {
            key: "record".into(),
            source: "fixture".into(),
            text: "retained test content".into(),
            retention: Retention::Journal,
        })
        .unwrap();
    let checkpoint = temp.path().join("backup");
    assert!(store.backup_to_new_directory(&checkpoint).is_err());
    assert!(!checkpoint.exists());
}

#[cfg(unix)]
#[test]
fn store_refuses_group_or_other_access_and_creates_private_directory() {
    use std::os::unix::fs::PermissionsExt;
    let temp = tempfile::tempdir().unwrap();
    let open = temp.path().join("open");
    std::fs::create_dir(&open).unwrap();
    std::fs::set_permissions(&open, std::fs::Permissions::from_mode(0o755)).unwrap();
    let entity = EntityId::new("aelia");
    assert!(matches!(
        SqliteStore::open(&open, &entity),
        Err(aelia_domain::CommitError::InsecureDirectory)
    ));
    assert!(!open.join("canonical.sqlite3").exists());
    let private = temp.path().join("private");
    let store = SqliteStore::open(&private, &entity).unwrap();
    assert_eq!(
        std::fs::metadata(private).unwrap().permissions().mode() & 0o077,
        0
    );
    drop(store);
}

#[test]
fn suppression_rejects_control_records_and_unknown_sources() {
    let temp = support::private_temp();
    let mut store = SqliteStore::open(temp.path(), &EntityId::new("aelia")).unwrap();
    let head = store
        .commit(&CanonicalCommand::SetState {
            key: "internal".into(),
            expected_revision: 0,
            value: 7,
        })
        .unwrap();
    assert!(store.suppress_source(head.sequence.unwrap()).is_err());
    assert!(store.suppress_source(90).is_err());
    assert_eq!(store.head().unwrap().sequence, 1);
}
