mod support;

use aelia_domain::{
    CanonicalCommand, CommitStatus, EntityId, MemoryBinding, MemoryOperationStatus,
    ReflectionProposal, Retention,
};
use aelia_infra::storage::{BeliefAdoption, MemoryJobResult, RestoreError, SqliteStore};
use std::{io::Write, path::Path, process::Command};

#[test]
fn retained_checkpoint_requires_current_ledger_and_does_not_resurrect_deleted_text() {
    let dir = support::private_temp();
    let entity = EntityId::new("aelia");
    let source = dir.path().join("source");
    let checkpoint = dir.path().join("checkpoint");
    let destination = dir.path().join("restored");
    let mut authority = SqliteStore::open(&source, &entity).unwrap();
    let gone = experience("gone", "deleted-experience-fixture", Retention::Journal);
    let kept = experience("kept", "eligible-experience-fixture", Retention::Journal);
    authority.commit(&gone).unwrap();
    authority.commit(&kept).unwrap();
    authority
        .commit(&experience(
            "temp",
            "transient-fixture-marker",
            Retention::Transient,
        ))
        .unwrap();
    drop(authority);

    let run = |subcommand: &str, flag: Option<&str>, paths: &[&Path]| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_aelia"));
        cmd.arg(subcommand).args(flag).args(paths).output().unwrap()
    };
    let saved = run(
        "checkpoint",
        Some("--retained-local"),
        &[&source, &checkpoint],
    );
    assert!(saved.status.success(), "{saved:?}");
    let bytes = std::fs::read(checkpoint.join("canonical.sqlite3")).unwrap();
    assert!(
        !bytes
            .windows(b"transient-fixture-marker".len())
            .any(|w| w == b"transient-fixture-marker")
    );
    assert!(SqliteStore::open(&checkpoint, &entity).is_err());
    assert_eq!(
        SqliteStore::restore_to_directory(&checkpoint, &destination, None),
        Err(RestoreError::LedgerRequired)
    );
    assert!(!destination.exists());

    let mut authority = SqliteStore::open(&source, &entity).unwrap();
    let correction = authority
        .commit(&CanonicalCommand::CorrectLocalExperience {
            key: "current-replacement".into(),
            source_sequence: 1,
            text: "replacement retained after checkpoint".into(),
        })
        .unwrap()
        .sequence
        .unwrap();
    let other = dir.path().join("other");
    let mut unrelated = SqliteStore::open(&other, &entity).unwrap();
    unrelated.commit(&gone).unwrap();
    unrelated.commit(&kept).unwrap();
    drop(unrelated);
    let refused = run(
        "restore",
        Some("--ledger-from"),
        &[&other, &checkpoint, &destination],
    );
    assert!(!refused.status.success());
    assert!(!destination.exists());
    let busy = run(
        "restore",
        Some("--ledger-from"),
        &[&source, &checkpoint, &destination],
    );
    assert!(!busy.status.success());
    assert!(!destination.exists());
    drop(authority);

    let recovered = run(
        "restore",
        Some("--ledger-from"),
        &[&source, &checkpoint, &destination],
    );
    assert!(recovered.status.success(), "{recovered:?}");
    let mut restored = SqliteStore::open(&destination, &entity).unwrap();
    assert_eq!(restored.read_retained(1).unwrap(), None);
    assert_eq!(restored.suppression_generation(1).unwrap(), 1);
    assert_eq!(restored.read_retained(correction), Ok(None));
    assert_eq!(
        restored.read_retained(2).unwrap().as_deref(),
        Some("eligible-experience-fixture")
    );
    let retry = restored.commit(&gone).unwrap();
    assert_eq!(
        (retry.status, retry.sequence),
        (CommitStatus::Duplicate, Some(1))
    );
    assert!(restored.controller_paused().unwrap());
    let bytes = std::fs::read(destination.join("canonical.sqlite3")).unwrap();
    assert!(
        !bytes
            .windows(b"deleted-experience-fixture".len())
            .any(|w| w == b"deleted-experience-fixture")
    );
}

#[test]
fn restore_keeps_adopted_content_but_fences_previously_attempted_provider_work() {
    let dir = support::private_temp();
    let entity = EntityId::new("aelia");
    let mut authority = SqliteStore::open(&dir.path().join("source"), &entity).unwrap();
    let binding = MemoryBinding {
        bank: "fixture-bank".into(),
        conversation: None,
        revision: 1,
    };
    authority.bind_memory(&binding).unwrap();
    let mut revoked_source = None;
    for id in ["supported", "revoked"] {
        let sequence = authority
            .commit(&experience(id, id, Retention::IndexEligible))
            .unwrap()
            .sequence;
        if id == "revoked" {
            revoked_source = sequence;
        }
        let job = authority
            .claim_memory_job(&binding, 1, 1_000)
            .unwrap()
            .unwrap();
        let evidence = vec![job.provenance().clone()];
        authority
            .finish_memory_job(
                job,
                MemoryJobResult::Retain {
                    operation_ref: format!("op-{id}"),
                    status: MemoryOperationStatus::Completed,
                },
                2,
            )
            .unwrap();
        for expected_revision in 0..2 {
            let expected_state = authority.head().unwrap().state_revision;
            authority
                .adopt_reflection(BeliefAdoption {
                    binding: &binding,
                    id,
                    expected_revision,
                    expected_state,
                    expected_identity: 1,
                    attempt: None,
                    now_ms: 3,
                    proposal: ReflectionProposal {
                        bank_revision: 1,
                        evidence: evidence.clone(),
                        text: format!("{id}-belief-{expected_revision}"),
                    },
                    max_bytes: 1_024,
                })
                .unwrap();
        }
    }
    let original = authority
        .adopted_belief(&binding, "supported")
        .unwrap()
        .unwrap();
    assert!(
        authority
            .adopted_belief(&binding, "revoked")
            .unwrap()
            .is_some()
    );
    let leased = authority
        .commit(&experience(
            "lease",
            "leased-before-checkpoint",
            Retention::IndexEligible,
        ))
        .unwrap()
        .sequence
        .unwrap();
    let _inflight = authority
        .claim_memory_job(&binding, 4, 1_000)
        .unwrap()
        .unwrap();
    let sent_after = authority
        .commit(&experience(
            "sent",
            "sent-after-checkpoint",
            Retention::IndexEligible,
        ))
        .unwrap()
        .sequence
        .unwrap();
    let fresh = authority
        .commit(&experience(
            "never-sent",
            "never-submitted",
            Retention::IndexEligible,
        ))
        .unwrap()
        .sequence
        .unwrap();
    let checkpoint = dir.path().join("checkpoint");
    let base = authority.create_retained_checkpoint(&checkpoint).unwrap();
    let _late_claim = authority
        .claim_memory_job(&binding, 5, 1_000)
        .unwrap()
        .unwrap();
    authority.suppress_source(revoked_source.unwrap()).unwrap();
    let destination = dir.path().join("restored");
    let reported = authority
        .restore_retained_checkpoint(&checkpoint, &destination)
        .unwrap();
    let (state, identity) = (reported.state_revision, reported.identity_revision);
    assert_eq!(
        (state, identity),
        (base.state_revision + 1, base.identity_revision)
    );
    assert_eq!(reported.sequence, base.sequence + 2);
    let mut restored = SqliteStore::open(&destination, &entity).unwrap();
    let diagnostics = restored.memory_diagnostics(i64::MAX as u64).unwrap();
    assert!(diagnostics.projections_quarantined);
    assert_eq!(diagnostics.current_projections, 0);
    assert_eq!(diagnostics.latest_current_source_sequence, None);
    assert!(diagnostics.queued_retains > 0 && diagnostics.uncertain_jobs > 0);
    let accepted = restored
        .adopted_belief(&binding, "supported")
        .unwrap()
        .unwrap();
    assert!(accepted == original);
    assert!(
        restored
            .adopted_belief(&binding, "revoked")
            .unwrap()
            .is_none()
    );
    assert!(
        !restored
            .memory_evidence_current(&binding, &accepted.evidence[0])
            .unwrap()
    );
    let raw = rusqlite::Connection::open(destination.join("canonical.sqlite3")).unwrap();
    for seq in [leased, sent_after] {
        let row: (String, Option<String>) = raw.query_row("SELECT status,lease_token FROM outbox WHERE source_sequence=?1 AND destination='memory'", [i64::try_from(seq).unwrap()], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
        assert_eq!(row, ("uncertain".into(), None));
    }
    assert!(restored.claim_memory_job(&binding, 2_000, 100).is_err());
    restored.set_controller_paused(false).unwrap();
    assert!(restored.claim_memory_job(&binding, 2_000, 100).is_err());
    assert!(restored.validate_provider_binding(&binding).is_err());
    let status: String = raw
        .query_row(
            "SELECT status FROM outbox WHERE source_sequence=?1 AND destination='memory'",
            [i64::try_from(fresh).unwrap()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(status, "pending");
}

#[test]
fn retained_restore_refuses_a_missing_authority_segment_and_never_installs_it() {
    let dir = support::private_temp();
    let entity = EntityId::new("aelia");
    let source = dir.path().join("source");
    let mut authority = SqliteStore::open(&source, &entity).unwrap();
    authority
        .commit(&experience("gap", "fixture", Retention::Journal))
        .unwrap();
    let checkpoint = dir.path().join("checkpoint");
    authority.create_retained_checkpoint(&checkpoint).unwrap();
    authority.suppress_source(1).unwrap();
    let raw = rusqlite::Connection::open(source.join("canonical.sqlite3")).unwrap();
    raw.execute("DELETE FROM events WHERE sequence=2", [])
        .unwrap();
    let destination = dir.path().join("no-install");
    assert_eq!(
        authority.restore_retained_checkpoint(&checkpoint, &destination),
        Err(RestoreError::JournalGap)
    );
    assert!(!destination.exists());
}

fn experience(key: &str, text: &str, retention: Retention) -> CanonicalCommand {
    CanonicalCommand::Experience {
        key: key.into(),
        source: "fixture".into(),
        text: text.into(),
        retention,
    }
}

#[test]
fn content_free_checkpoint_restores_coherent_wal_revision_without_side_effects() {
    let dir = support::private_temp();
    let entity = EntityId::new("aelia");
    let mut store = SqliteStore::open(&dir.path().join("original"), &entity).unwrap();
    store
        .commit(&CanonicalCommand::SetState {
            key: "first".into(),
            expected_revision: 0,
            value: 42,
        })
        .unwrap();
    let checkpoint = dir.path().join("checkpoint");
    let manifest = store.create_checkpoint(&checkpoint).unwrap();
    assert_eq!((manifest.sequence, manifest.state_revision), (1, 1));
    store
        .commit(&CanonicalCommand::SetState {
            key: "second".into(),
            expected_revision: 1,
            value: 99,
        })
        .unwrap();
    let gap = dir.path().join("gap");
    assert_eq!(
        SqliteStore::restore_to_directory(&checkpoint, &gap, Some(2)),
        Err(RestoreError::JournalGap)
    );
    assert!(!gap.exists());
    let restored = dir.path().join("restored");
    assert_eq!(
        SqliteStore::restore_to_directory(&checkpoint, &restored, Some(1)).unwrap(),
        manifest
    );
    let restored = SqliteStore::open(&restored, &entity).unwrap();
    let head = restored.head().unwrap();
    assert_eq!(
        (
            head.sequence,
            head.state_revision,
            head.state_value,
            head.pending_jobs
        ),
        (1, 1, 42, 1)
    );
    assert_eq!(store.head().unwrap().state_value, 99);
}

#[test]
fn scalar_replay_restores_contiguous_revisions_and_preserves_request_receipts() {
    let dir = support::private_temp();
    let entity = EntityId::new("aelia");
    let src = dir.path().join("source");
    let mut store = SqliteStore::open(&src, &entity).unwrap();
    let set = |revision, value| CanonicalCommand::SetState {
        key: format!("revision-{revision}"),
        expected_revision: revision,
        value,
    };
    store.commit(&set(0, 10)).unwrap();
    let checkpoint = dir.path().join("checkpoint");
    store.create_checkpoint(&checkpoint).unwrap();
    store.commit(&set(1, 20)).unwrap();
    store.commit(&set(2, 30)).unwrap();
    let destination = dir.path().join("through-3");
    assert_eq!(
        store
            .replay_scalar_checkpoint(&checkpoint, &destination, 3)
            .unwrap(),
        3
    );
    let mut restored = SqliteStore::open(&destination, &entity).unwrap();
    assert_eq!(restored.head().unwrap(), store.head().unwrap());
    let replay = restored.commit(&set(2, 30)).unwrap();
    assert_eq!(
        (replay.status, replay.sequence),
        (aelia_domain::CommitStatus::Duplicate, Some(3))
    );
    let foreign = dir.path().join("unverified-4");
    let result = store.replay_scalar_checkpoint(&checkpoint, &foreign, 4);
    assert_eq!(result, Err(RestoreError::JournalGap));
    assert!(!foreign.exists());
    store
        .commit(&CanonicalCommand::Experience {
            key: "not-replayable".into(),
            source: "fixture".into(),
            text: "private".into(),
            retention: Retention::Journal,
        })
        .unwrap();
    assert_eq!(
        store.replay_scalar_checkpoint(&checkpoint, &foreign, 4),
        Err(RestoreError::UnsupportedHistory)
    );
    assert!(!foreign.exists());
}

#[test]
fn checkpoint_rejects_modified_database_and_retained_history() {
    let dir = support::private_temp();
    let entity = EntityId::new("aelia");
    let mut store = SqliteStore::open(&dir.path().join("original"), &entity).unwrap();
    let checkpoint = dir.path().join("checkpoint");
    store.create_checkpoint(&checkpoint).unwrap();
    std::fs::OpenOptions::new()
        .append(true)
        .open(checkpoint.join("canonical.sqlite3"))
        .unwrap()
        .write_all(b"tampered")
        .unwrap();
    let dest = dir.path().join("restored");
    assert_eq!(
        SqliteStore::restore_to_directory(&checkpoint, &dest, None),
        Err(RestoreError::Integrity)
    );
    assert!(!dest.exists());
    let outcome = store
        .commit(&CanonicalCommand::Experience {
            key: "retained".into(),
            source: "fixture".into(),
            text: "retained fixture".into(),
            retention: Retention::Journal,
        })
        .unwrap();
    store.suppress_source(outcome.sequence.unwrap()).unwrap();
    assert!(matches!(
        store.create_checkpoint(&dest),
        Err(RestoreError::Store(_))
    ));
    assert!(!dest.exists());
}
