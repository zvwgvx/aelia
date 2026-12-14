mod support;

use aelia_domain::{CanonicalCommand, EntityId, Retention};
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
