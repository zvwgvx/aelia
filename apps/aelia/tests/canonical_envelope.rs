mod support;

use aelia_core::ports::canonical::CanonicalStore;
use aelia_domain::{
    CanonicalCommand, CommitError, CommitStatus, EntityId, EventDraft, EventPayload,
    EventProvenance, EventScope, EventSource, MemoryBinding, MemoryOperationStatus,
    MemorySourceTime, OutboxJobSpec, RetentionClass, SourceEventIdentity,
};
use aelia_infra::storage::{MemoryJobResult, SqliteStore};
use rusqlite::Connection;
use std::path::PathBuf;
use tempfile::TempDir;

fn draft(kind: &str, payload: EventPayload, retention_class: RetentionClass) -> EventDraft {
    EventDraft {
        schema_version: 1,
        event_id: "evt-1".into(),
        entity_id: EntityId::new("aelia"),
        kind: kind.into(),
        base_state_revision: None,
        task_ref: None,
        task_attempt_ref: None,
        context_ref: Some("ctx-1".into()),
        occurred_at: Some(1_000),
        observed_at: 1_001,
        ingested_at: 1_002,
        source_identity: SourceEventIdentity::Unavailable,
        source: EventSource {
            adapter_id: "test-adapter".into(),
            actor_id: None,
            actor_type: "system".into(),
            source_kind: "fixture".into(),
        },
        correlation_id: Some("corr-1".into()),
        causation_id: None,
        provenance: EventProvenance {
            source_ref: "fixture:1".into(),
            verification: "test".into(),
        },
        scope: EventScope {
            visibility: "local".into(),
            conversation: None,
            retention_class,
            memory_eligible: retention_class == RetentionClass::IndexEligible,
        },
        payload,
    }
}

fn experience_command(
    key: &str,
    text: &str,
    retention: RetentionClass,
    job_key: &str,
) -> CanonicalCommand {
    let mut event = draft(
        "experience.recorded",
        EventPayload::Experience { text: text.into() },
        retention,
    );
    event.event_id = format!("evt-{key}");
    CanonicalCommand::Envelope {
        key: key.into(),
        draft: Box::new(event),
        jobs: vec![OutboxJobSpec::new("memory", job_key)],
    }
}

fn store(dir: &TestDir) -> Box<dyn CanonicalStore> {
    Box::new(SqliteStore::open(&dir.0, &EntityId::new("aelia")).unwrap())
}

fn inspector(dir: &TestDir) -> Connection {
    Connection::open(dir.0.join("canonical.sqlite3")).unwrap()
}

#[test]
fn duplicate_commit_returns_original_sequence_without_second_outbox_row() {
    let dir = TestDir::new();
    let mut store = store(&dir);
    let command = experience_command(
        "req-1",
        "approved fixture",
        RetentionClass::IndexEligible,
        "mem-job-1",
    );

    let first = store.commit(command.clone()).unwrap();
    assert_eq!(first.status, CommitStatus::Applied);
    assert_eq!(first.sequence, Some(1));
    assert_eq!(first.identity_revision, 1);

    // Duplicate retry: same logical outcome, no second event or outbox row.
    let replay = store.commit(command.clone()).unwrap();
    assert_eq!(replay.status, CommitStatus::Duplicate);
    assert_eq!(replay.sequence, first.sequence);
    assert_eq!(replay.identity_revision, first.identity_revision);

    // Same request key with a different payload is a conflict, not a new commit.
    let conflicting = experience_command(
        "req-1",
        "different text",
        RetentionClass::IndexEligible,
        "mem-job-1",
    );
    assert_eq!(
        store.commit(conflicting),
        Err(CommitError::IdempotencyConflict)
    );

    let conn = inspector(&dir);
    let events: i64 = conn
        .query_row("SELECT count(*) FROM events", [], |row| row.get(0))
        .unwrap();
    let jobs: i64 = conn
        .query_row("SELECT count(*) FROM outbox", [], |row| row.get(0))
        .unwrap();
    assert_eq!((events, jobs), (1, 1));
}

#[test]
fn retained_retry_ignores_local_timestamps_and_keeps_the_original_receipt() {
    let dir = TestDir::new();
    let entity = EntityId::new("aelia");
    let mut store = SqliteStore::open(&dir.0, &entity).unwrap();
    let binding = MemoryBinding {
        bank: "canonical-fixture-bank".into(),
        conversation: None,
        revision: 1,
    };
    store.bind_memory(&binding).unwrap();
    let command = experience_command(
        "timestamped",
        "Irin reported the latch was closed.",
        RetentionClass::IndexEligible,
        "mem-timestamped",
    );
    let first = store.commit(&command).unwrap();
    let mut retry = command;
    if let CanonicalCommand::Envelope { draft, .. } = &mut retry {
        draft.observed_at += 100;
        draft.ingested_at += 100;
    }
    let duplicate = store.commit(&retry).unwrap();
    assert_eq!(duplicate.status, CommitStatus::Duplicate);
    assert_eq!(duplicate.sequence, first.sequence);
    assert_eq!(store.head().unwrap().pending_jobs, 1);
    let job = store
        .claim_memory_job(&binding, 8_000, 100)
        .unwrap()
        .unwrap();
    let source = job.provenance().clone();
    assert_eq!(Some(source.source_revision), first.sequence);
    assert!(
        store
            .current_memory_source(&binding, &source)
            .unwrap()
            .is_none()
    );
    store
        .finish_memory_job(
            job,
            MemoryJobResult::Retain {
                operation_ref: "timestamped-operation".into(),
                status: MemoryOperationStatus::Completed,
            },
            8_001,
        )
        .unwrap();
    drop(store);
    let mut store = SqliteStore::open(&dir.0, &entity).unwrap();
    let evidence = store
        .current_memory_source(&binding, &source)
        .unwrap()
        .unwrap();
    assert_eq!(
        evidence.approved_text,
        "Irin reported the latch was closed."
    );
    assert_eq!(
        evidence.time,
        MemorySourceTime {
            occurred_at_ms: Some(1_000),
            observed_at_ms: Some(1_001),
            recorded_at_ms: Some(1_002),
        }
    );
    for noncurrent in [
        aelia_domain::Provenance {
            scope: "other".into(),
            ..source.clone()
        },
        aelia_domain::Provenance {
            source_revision: source.source_revision + 1,
            ..source.clone()
        },
        aelia_domain::Provenance {
            deletion_generation: 1,
            ..source.clone()
        },
    ] {
        assert!(
            store
                .current_memory_source(&binding, &noncurrent)
                .unwrap()
                .is_none()
        );
    }
    store.suppress_source(first.sequence.unwrap()).unwrap();
    assert!(
        store
            .current_memory_source(&binding, &source)
            .unwrap()
            .is_none()
    );
}

#[test]
fn suppression_does_not_leave_the_full_envelope_text_readable_in_json() {
    let dir = TestDir::new();
    let mut store = SqliteStore::open(&dir.0, &EntityId::new("aelia")).unwrap();
    let command = experience_command(
        "suppress",
        "unique retained fixture marker",
        RetentionClass::IndexEligible,
        "mem-suppress",
    );
    let sequence = store.commit(&command).unwrap().sequence.unwrap();
    store.suppress_source(sequence).unwrap();
    assert_eq!(store.read_retained(sequence).unwrap(), None);
    let copies: (bool, bool) = inspector(&dir)
        .query_row(
            "SELECT approved_text IS NULL, payload_json IS NULL FROM events WHERE sequence=?1",
            [i64::try_from(sequence).unwrap()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(copies, (true, true));
    assert!(
        store
            .backup_to_new_directory(&dir.0.join("backup"))
            .is_err()
    );
}

#[test]
fn checkpoint_refuses_unclassified_generic_envelope_content() {
    let dir = TestDir::new();
    let mut store = SqliteStore::open(&dir.0, &EntityId::new("aelia")).unwrap();
    store
        .commit(&CanonicalCommand::Envelope {
            key: "generic".into(),
            draft: Box::new(draft(
                "perception.text.received",
                EventPayload::Generic {
                    kind: "text".into(),
                    json: r#"{"text":"private fixture"}"#.into(),
                },
                RetentionClass::Journal,
            )),
            jobs: vec![],
        })
        .unwrap();
    let backup = dir.0.join("backup");
    assert!(store.backup_to_new_directory(&backup).is_err());
    assert!(!backup.exists());
}

#[test]
fn stale_expected_revision_leaves_head_unchanged() {
    let dir = TestDir::new();
    let mut store = store(&dir);

    let mut stale_draft = draft(
        "state.changed",
        EventPayload::StateChanged { value: 7 },
        RetentionClass::Journal,
    );
    stale_draft.event_id = "evt-stale".into();
    stale_draft.base_state_revision = Some(99);
    let stale = CanonicalCommand::Envelope {
        key: "stale-1".into(),
        draft: Box::new(stale_draft),
        jobs: vec![],
    };
    assert_eq!(
        store.commit(stale),
        Err(CommitError::RevisionConflict { actual: 0 })
    );

    let conn = inspector(&dir);
    let head: (i64, i64) = conn
        .query_row(
            "SELECT sequence, state_revision FROM canonical_head WHERE singleton = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(head, (0, 0));

    // A commit against the current revision applies and advances it exactly once.
    let mut good_draft = draft(
        "state.changed",
        EventPayload::StateChanged { value: 7 },
        RetentionClass::Journal,
    );
    good_draft.event_id = "evt-good".into();
    good_draft.base_state_revision = Some(0);
    let mut job = OutboxJobSpec::new("projection", "proj-job-1");
    job.deletion_generation = 3;
    job.scope_revision = 5;
    job.bank_revision = 6;
    job.config_revision = 7;
    let good = CanonicalCommand::Envelope {
        key: "good-1".into(),
        draft: Box::new(good_draft),
        jobs: vec![job],
    };
    let applied = store.commit(good).unwrap();
    assert_eq!(applied.status, CommitStatus::Applied);
    assert_eq!(applied.sequence, Some(1));
    assert_eq!(applied.state_revision, 1);
    assert_eq!(applied.identity_revision, 1);

    // The envelope and shared outbox spec are persisted in full.
    let envelope_row: (String, String, String, i64, i64, String, String, i64) = conn
        .query_row(
            "SELECT entity_id, kind, retention_class, memory_eligible, occurred_at, correlation_id, provenance_ref, payload_json IS NOT NULL FROM events WHERE sequence = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?, row.get(6)?, row.get(7)?)),
        )
        .unwrap();
    assert_eq!(
        envelope_row,
        (
            "aelia".into(),
            "state.changed".into(),
            "journal".into(),
            0,
            1_000,
            "corr-1".into(),
            "fixture:1".into(),
            1
        )
    );
    let job_row: (String, String, i64, i64, i64, i64, i64, i64, String) = conn
        .query_row(
            "SELECT destination, status, attempt, source_revision, deletion_generation, scope_revision, bank_revision, config_revision, idempotency_key FROM outbox WHERE source_sequence = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?, row.get(6)?, row.get(7)?, row.get(8)?)),
        )
        .unwrap();
    assert_eq!(
        job_row,
        (
            "projection".into(),
            "pending".into(),
            0,
            1,
            3,
            5,
            6,
            7,
            "proj-job-1".into()
        )
    );

    // Replaying against the now-stale base revision conflicts without moving the head.
    let mut replay_draft = draft(
        "state.changed",
        EventPayload::StateChanged { value: 9 },
        RetentionClass::Journal,
    );
    replay_draft.event_id = "evt-replay".into();
    replay_draft.base_state_revision = Some(0);
    let replay = CanonicalCommand::Envelope {
        key: "good-2".into(),
        draft: Box::new(replay_draft),
        jobs: vec![],
    };
    assert_eq!(
        store.commit(replay),
        Err(CommitError::RevisionConflict { actual: 1 })
    );
    let state_value: i64 = conn
        .query_row(
            "SELECT state_value FROM canonical_head WHERE singleton = 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(state_value, 7);
}

#[test]
fn transient_event_has_no_sequence_and_writes_no_payload() {
    let dir = TestDir::new();
    let mut concrete = SqliteStore::open(&dir.0, &EntityId::new("aelia")).unwrap();
    let command = CanonicalCommand::Envelope {
        key: "transient-1".into(),
        draft: Box::new(draft(
            "experience.recorded",
            EventPayload::Experience {
                text: "never retain this".into(),
            },
            RetentionClass::Transient,
        )),
        jobs: vec![OutboxJobSpec::new("memory", "mem-transient")],
    };
    let result = concrete.commit(&command).unwrap();
    assert_eq!(result.status, CommitStatus::Transient);
    assert_eq!(result.sequence, None);
    assert_eq!(result.identity_revision, 1);
    // Nothing was journalled: no retained payload exists to read back.
    assert_eq!(concrete.read_retained(1).unwrap(), None);

    let conn = inspector(&dir);
    let events: i64 = conn
        .query_row("SELECT count(*) FROM events", [], |row| row.get(0))
        .unwrap();
    let jobs: i64 = conn
        .query_row("SELECT count(*) FROM outbox", [], |row| row.get(0))
        .unwrap();
    assert_eq!((events, jobs), (0, 0));
}

#[test]
fn missing_scope_is_invalid_before_transaction() {
    let dir = TestDir::new();
    let mut store = store(&dir);
    let mut scoped = draft(
        "experience.recorded",
        EventPayload::Experience {
            text: "approved fixture".into(),
        },
        RetentionClass::Journal,
    );
    scoped.scope.visibility = String::new();
    let command = CanonicalCommand::Envelope {
        key: "no-scope-1".into(),
        draft: Box::new(scoped),
        jobs: vec![],
    };
    assert_eq!(store.commit(command), Err(CommitError::InvalidInput));

    // The head is untouched and a well-scoped commit still lands first.
    let accepted = store
        .commit(experience_command(
            "scoped-1",
            "approved fixture",
            RetentionClass::Journal,
            "mem-job-2",
        ))
        .unwrap();
    assert_eq!(accepted.sequence, Some(1));
}

#[test]
fn control_commit_completes_under_ordinary_saturation() {
    let dir = TestDir::new();
    // Capacity 3 reserves one slot: the ordinary lane admits two submissions.
    let writer =
        aelia_infra::storage::CanonicalWriter::start(&dir.0, &EntityId::new("aelia"), 3).unwrap();
    let mut ordinary = Vec::new();
    for index in 0..2 {
        ordinary.push(
            writer
                .submit(experience_command(
                    &format!("ordinary-{index}"),
                    "ordinary fixture",
                    RetentionClass::Journal,
                    &format!("mem-ordinary-{index}"),
                ))
                .unwrap(),
        );
    }

    // The priority lane accepts and completes control work even though the
    // ordinary lane was saturated by the submissions above.
    let mut control_draft = draft(
        "experience.recorded",
        EventPayload::Experience {
            text: "control fixture".into(),
        },
        RetentionClass::Journal,
    );
    control_draft.event_id = "evt-control-1".into();
    let control = writer
        .submit_control(CanonicalCommand::Envelope {
            key: "control-1".into(),
            draft: Box::new(control_draft),
            jobs: vec![],
        })
        .unwrap();
    let outcome = control.recv().unwrap();
    assert_eq!(
        outcome.as_ref().map(|result| result.status),
        Ok(CommitStatus::Applied)
    );
    let control_result = outcome.unwrap();
    assert_eq!(control_result.status, CommitStatus::Applied);
    assert!(control_result.sequence.is_some());

    for receiver in ordinary {
        receiver.recv().unwrap().unwrap();
    }
}

struct TestDir(PathBuf, #[allow(dead_code)] TempDir);

impl TestDir {
    fn new() -> Self {
        let dir = support::private_temp();
        Self(dir.path().to_owned(), dir)
    }
}
