mod support;

use aelia_domain::{CanonicalCommand, CommitError, CommitStatus, EntityId, Retention};
use aelia_infra::storage::{CanonicalWriter, SqliteStore};
use rusqlite::Connection;
use std::{fs, path::PathBuf, process::Command};
use tempfile::TempDir;

#[test]
fn restart_preserves_identity_state_and_single_event_on_retry() {
    let dir = TestDir::new("restart");
    let entity = EntityId::new("local-aelia");
    let command = mutation("request-1", 0, 7);
    let first = {
        let mut store = SqliteStore::open(&dir.0, &entity).unwrap();
        let result = store.commit(&command).unwrap();
        assert_eq!(result.sequence, Some(1));
        assert_eq!(result.state_revision, 1);
        assert_eq!(store.head().unwrap().pending_jobs, 1);
        result
    };
    let mut restarted = SqliteStore::open(&dir.0, &entity).unwrap();
    assert_eq!(restarted.entity(), &entity);
    assert_eq!(restarted.head().unwrap().state_value, 7);
    let replay = restarted.commit(&command).unwrap();
    assert_eq!(replay.status, CommitStatus::Duplicate);
    assert_eq!(replay.sequence, first.sequence);
    assert_eq!(restarted.head().unwrap().sequence, 1);
    assert_eq!(restarted.head().unwrap().pending_jobs, 1);
    drop(restarted);
    assert!(matches!(
        SqliteStore::open(&dir.0, &EntityId::new("other")),
        Err(CommitError::EntityMismatch)
    ));
}

#[test]
fn conflicting_body_with_same_key_does_not_replace_first_commit() {
    let dir = TestDir::new("conflict");
    let mut store = SqliteStore::open(&dir.0, &EntityId::new("aelia")).unwrap();
    store.commit(&mutation("same", 0, 7)).unwrap();
    assert_eq!(
        store.commit(&mutation("same", 0, 9)),
        Err(CommitError::IdempotencyConflict)
    );
    assert_eq!(
        store.commit(&mutation("different", 0, 9)),
        Err(CommitError::RevisionConflict { actual: 1 })
    );
    let head = store.head().unwrap();
    assert_eq!(
        (head.state_value, head.sequence, head.pending_jobs),
        (7, 1, 1)
    );
}

#[test]
fn transient_content_never_reaches_db_or_job() {
    let dir = TestDir::new("retention");
    let mut store = SqliteStore::open(&dir.0, &EntityId::new("aelia")).unwrap();
    let result = store
        .commit(&CanonicalCommand::Experience {
            key: "transient".into(),
            source: "fixture".into(),
            text: "never retain this".into(),
            retention: Retention::Transient,
        })
        .unwrap();
    assert_eq!(result.sequence, None);
    assert_eq!(store.head().unwrap().sequence, 0);
    assert_eq!(store.head().unwrap().pending_jobs, 0);
    let approved = store
        .commit(&CanonicalCommand::Experience {
            key: "record".into(),
            source: "fixture".into(),
            text: "approved fixture".into(),
            retention: Retention::IndexEligible,
        })
        .unwrap();
    assert_eq!(approved.sequence, Some(1));
    assert_eq!(approved.state_revision, 0);
    assert_eq!(store.head().unwrap().pending_jobs, 1);
}

#[test]
fn a_second_runtime_cannot_open_the_same_store_for_writing() {
    let dir = TestDir::new("exclusive");
    let entity = EntityId::new("aelia");
    let first = SqliteStore::open(&dir.0, &entity).unwrap();
    assert!(matches!(
        SqliteStore::open(&dir.0, &entity),
        Err(CommitError::WriterAlreadyOpen)
    ));
    drop(first);
    assert!(SqliteStore::open(&dir.0, &entity).is_ok());
}

fn mutation(key: &str, expected_revision: u64, value: i64) -> CanonicalCommand {
    CanonicalCommand::SetState {
        key: key.into(),
        expected_revision,
        value,
    }
}

struct TestDir(PathBuf, #[allow(dead_code)] TempDir);
impl TestDir {
    fn new(_label: &str) -> Self {
        let dir = support::private_temp();
        Self(dir.path().to_owned(), dir)
    }
}

#[test]
fn sqlite_abort_at_each_insert_rolls_back_canonical_rows() {
    for table in ["events", "command_results", "outbox"] {
        let dir = TestDir::new(table);
        let entity = EntityId::new("aelia");
        let mut store = SqliteStore::open(&dir.0, &entity).unwrap();
        let inspector = Connection::open(dir.0.join("canonical.sqlite3")).unwrap();
        inspector.execute_batch(&format!("CREATE TRIGGER test_abort BEFORE INSERT ON {table} BEGIN SELECT RAISE(ABORT, 'fixture'); END;")).unwrap();
        assert_eq!(
            store.commit(&mutation("fault", 0, 7)),
            Err(CommitError::Unavailable)
        );
        drop(store);
        let mut store = SqliteStore::open(&dir.0, &entity).unwrap();
        assert_eq!(
            store.head().unwrap(),
            aelia_domain::CanonicalHead {
                state_value: 0,
                state_revision: 0,
                sequence: 0,
                pending_jobs: 0
            }
        );
        let events: i64 = inspector
            .query_row("SELECT count(*) FROM events", [], |row| row.get(0))
            .unwrap();
        assert_eq!(events, 0);
        inspector.execute_batch("DROP TRIGGER test_abort").unwrap();
        assert_eq!(
            store.commit(&mutation("fault", 0, 7)).unwrap().sequence,
            Some(1)
        );
    }
}

#[test]
fn dropped_reply_receiver_does_not_roll_back_accepted_work() {
    let dir = TestDir::new("lost-reply");
    let entity = EntityId::new("aelia");
    let writer = CanonicalWriter::start(&dir.0, &entity, 3).unwrap();
    let command = mutation("lost-reply", 0, 42);
    drop(writer.submit(command.clone()).unwrap());
    let result = writer.submit(command).unwrap().recv().unwrap().unwrap();
    assert_eq!(result.status, CommitStatus::Duplicate);
    assert_eq!(result.sequence, Some(1));
}

#[test]
fn process_exit_after_local_commit_does_not_duplicate_effects_on_restart() {
    let dir = TestDir::new("exit-after-commit");
    let child = Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", "recovery_child_after_commit"])
        .env_clear()
        .env("AELIA_TEST_STORE", &dir.0)
        .output()
        .unwrap();
    assert_eq!(child.status.code(), Some(93));
    let mut store = SqliteStore::open(&dir.0, &EntityId::new("aelia")).unwrap();
    assert_eq!(
        store.commit(&mutation("crash-key", 0, 7)).unwrap().status,
        CommitStatus::Duplicate
    );
    assert_eq!(store.head().unwrap().pending_jobs, 1);
}

#[test]
#[ignore = "subprocess fixture; invoked only by the parent crash test"]
fn recovery_child_after_commit() {
    let path =
        PathBuf::from(std::env::var_os("AELIA_TEST_STORE").expect("isolated fixture directory"));
    let mut store = SqliteStore::open(&path, &EntityId::new("aelia")).unwrap();
    store.commit(&mutation("crash-key", 0, 7)).unwrap();
    std::process::exit(93);
}

#[test]
fn process_exit_during_outbox_insert_leaves_no_partial_transaction() {
    let dir = TestDir::new("exit-before-commit");
    let child = Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", "recovery_child_before_commit"])
        .env_clear()
        .env("AELIA_TEST_STORE", &dir.0)
        .output()
        .unwrap();
    assert_eq!(child.status.code(), Some(94), "{child:?}");
    let mut store = SqliteStore::open(&dir.0, &EntityId::new("aelia")).unwrap();
    let head = store.head().unwrap();
    assert_eq!(
        (
            head.sequence,
            head.state_revision,
            head.state_value,
            head.pending_jobs
        ),
        (0, 0, 0, 0)
    );
    let inspector = Connection::open(dir.0.join("canonical.sqlite3")).unwrap();
    inspector
        .execute_batch("DROP TRIGGER fixture_crash")
        .unwrap();
    assert_eq!(
        store
            .commit(&mutation("after-restart", 0, 7))
            .unwrap()
            .sequence,
        Some(1)
    );
}

#[test]
#[ignore = "subprocess-only: opens a disposable canonical test store and exits abruptly"]
fn recovery_child_before_commit() {
    let path =
        PathBuf::from(std::env::var_os("AELIA_TEST_STORE").expect("isolated fixture directory"));
    drop(SqliteStore::open(&path, &EntityId::new("aelia")).unwrap());
    let inspector = Connection::open(path.join("canonical.sqlite3")).unwrap();
    inspector
        .create_scalar_function(
            "fixture_exit",
            0,
            rusqlite::functions::FunctionFlags::SQLITE_UTF8,
            |_| -> rusqlite::Result<i64> { std::process::exit(94) },
        )
        .unwrap();
    inspector.execute_batch("CREATE TRIGGER fixture_crash BEFORE INSERT ON outbox BEGIN SELECT fixture_exit(); END; BEGIN IMMEDIATE; UPDATE canonical_head SET sequence=1, state_revision=1, state_value=7; INSERT INTO events(sequence,event_id,schema_version,kind,source,scope,state_revision,identity_revision) VALUES(1,'aelia:1',1,'state.changed','fixture','local',1,1); INSERT INTO outbox(source_sequence,destination) VALUES(1,'fixture');").unwrap();
    panic!("fixture was expected to exit before COMMIT");
}

#[cfg(unix)]
#[test]
fn read_only_status_rejects_a_database_in_a_symlinked_state_directory() {
    let root = TestDir::new("link-parent");
    let private = TestDir::new("actual-state");
    let entity = EntityId::new("fixture");
    drop(SqliteStore::open(&private.0, &entity).unwrap());
    let alias = root.0.join("alias");
    std::os::unix::fs::symlink(&private.0, &alias).unwrap();
    assert_eq!(
        SqliteStore::inspect_existing(&alias),
        Err(CommitError::WrongDatabase)
    );
}

#[cfg(unix)]
#[test]
fn fresh_store_refuses_database_symlink_without_touching_target() {
    let dir = TestDir::new("symlink");
    let target_dir = TestDir::new("target");
    let target = target_dir.0.join("opaque.db");
    fs::write(&target, b"never open this").unwrap();
    std::os::unix::fs::symlink(&target, dir.0.join("canonical.sqlite3")).unwrap();
    assert!(matches!(
        SqliteStore::open(&dir.0, &EntityId::new("aelia")),
        Err(CommitError::WrongDatabase)
    ));
    assert_eq!(fs::read(target).unwrap(), b"never open this");
}
