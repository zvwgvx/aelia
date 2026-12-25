mod support;

use aelia_domain::{
    ActorId, Audience, BeliefConfidence, BeliefConfidenceMethod, BeliefReason, BeliefStatus,
    BeliefUpdate, BeliefValidity, CanonicalCommand, CognitionConfig, CommitError,
    ConversationScope, DecisionOutcome, DecisionReason, EntityId, ExecutionBudget, MemoryBinding,
    MemoryOperationStatus, ParticipationDecision, Provenance, ReflectionProposal, Retention,
    StorageConfig, TaskCommand, TaskOutcome, TaskState,
};
use aelia_infra::storage::{
    BeliefAdoption, BeliefChange, BeliefRevision, ExportPackage, MemoryJobResult,
    ParticipationCommit, RestoreError, SqliteStore,
};
use rusqlite::Connection;
use serde_json::Value;

#[test]
fn conflicting_reports_require_review_and_leave_the_prior_revision_intact() {
    let dir = support::private_temp();
    let entity = EntityId::new("belief-review");
    let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
    let binding = binding(&mut store);
    let rafa = recorded(&mut store, &binding, "rafa");
    let lei = recorded(&mut store, &binding, "lei");
    let first = store
        .revise_belief(change(&binding, 0, 0, adopt(&rafa, "Rafa reports intact")))
        .unwrap();
    assert_eq!(first.status, BeliefStatus::Adopted);
    assert_eq!(first.confidence, BeliefConfidence::Provisional);
    assert_eq!(
        first.confidence_method,
        Some(BeliefConfidenceMethod::EvidenceReviewV1)
    );
    assert_eq!(first.validity.valid_from_ms, Some(1));
    assert_eq!(first.validity.valid_to_ms, Some(20));
    assert!(matches!(
        store.revise_belief(change(
            &binding,
            1,
            1,
            BeliefUpdate::Contest {
                contradicting: vec![rafa.clone()]
            }
        )),
        Err(CommitError::InvalidInput)
    ));
    let disputed = store
        .revise_belief(change(
            &binding,
            1,
            1,
            BeliefUpdate::Contest {
                contradicting: vec![lei.clone()],
            },
        ))
        .unwrap();
    assert_eq!(disputed.reason, BeliefReason::ContradictoryReports);
    assert_eq!(disputed.status, BeliefStatus::Contested);
    assert_eq!(disputed.confidence, BeliefConfidence::Disputed);
    assert_eq!(disputed.supporting, std::slice::from_ref(&rafa));
    assert_eq!(disputed.contradicting, std::slice::from_ref(&lei));
    assert!(store.adopted_belief(&binding, "seal").unwrap().is_none());
    assert!(exported_beliefs(&store, &binding).is_empty());
    assert!(matches!(
        store.adopt_reflection(BeliefAdoption {
            binding: &binding,
            id: "seal",
            expected_revision: 2,
            expected_state: 2,
            expected_identity: 1,
            attempt: None,
            now_ms: 102,
            proposal: ReflectionProposal {
                bank_revision: binding.revision,
                text: "an automatic reinterpretation".into(),
                evidence: vec![lei.clone()],
            },
            max_bytes: 4096,
        }),
        Err(CommitError::InvalidInput)
    ));
    assert!(matches!(
        store.revise_belief(change(&binding, 1, 2, adopt(&lei, "stale revision"))),
        Err(CommitError::RevisionConflict { actual: 2 })
    ));
    assert!(matches!(
        store.revise_belief(change(&binding, 2, 1, adopt(&lei, "stale state"))),
        Err(CommitError::Busy)
    ));
    let reviewed = store
        .revise_belief(change(&binding, 2, 2, adopt(&lei, "Lei reports broken")))
        .unwrap();
    assert_eq!(reviewed.revision, 3);
    assert_eq!(
        exported_beliefs(&store, &binding),
        [serde_json::json!(["seal", 3, "Lei reports broken", [lei]])]
    );
    let withdrawn = store
        .revise_belief(change(&binding, 3, 3, BeliefUpdate::Retract))
        .unwrap();
    assert_eq!(withdrawn.status, BeliefStatus::Retracted);
    assert!(withdrawn.proposition.is_none());
    assert_eq!(store.head().unwrap().state_revision, 4);
    drop(store);
    let store = SqliteStore::open(dir.path(), &entity).unwrap();
    for expected in [first, disputed, reviewed, withdrawn] {
        let actual = store
            .belief_revision(&binding, "seal", expected.revision)
            .unwrap();
        assert!(
            actual.as_ref() == Some(&expected),
            "persisted belief revision {} differs from the committed revision",
            expected.revision
        );
    }
    assert!(store.adopted_belief(&binding, "seal").unwrap().is_none());
    assert!(exported_beliefs(&store, &binding).is_empty());
}

#[test]
fn portable_history_keeps_canonical_revisions_and_refreshes_imported_status() {
    let dir = support::private_temp();
    let entity = EntityId::new("portable-review");
    let mut origin = SqliteStore::in_memory(&entity).unwrap();
    let binding = binding(&mut origin);
    let rafa = recorded(&mut origin, &binding, "rafa");
    let lei = recorded(&mut origin, &binding, "lei");
    let first = origin
        .revise_belief(change(&binding, 0, 0, adopt(&rafa, "accepted report")))
        .unwrap();
    let original = history_package(&origin, &binding);
    let mut target = SqliteStore::open(dir.path(), &entity).unwrap();
    target.bind_memory(&binding).unwrap();
    let report = target.import_memory(&original, &origin).unwrap();
    assert_eq!(
        (report.experiences, report.beliefs, report.duplicates),
        (2, 1, 0)
    );
    assert_transferred(&target, &binding, &first);
    let contested = origin
        .revise_belief(change(
            &binding,
            1,
            1,
            BeliefUpdate::Contest {
                contradicting: vec![lei.clone()],
            },
        ))
        .unwrap();
    assert_eq!(
        target.import_memory(&original, &origin),
        Err(CommitError::IdempotencyConflict)
    );
    assert!(target.adopted_belief(&binding, "seal").unwrap().is_none());
    assert_eq!(target.head().unwrap().state_revision, 2);
    assert_eq!(target.state_snapshot().unwrap().state().revision, 2);
    assert!(
        target
            .belief_revision(&binding, "seal", 2)
            .unwrap()
            .is_none()
    );
    let report = target
        .import_memory(&history_package(&origin, &binding), &origin)
        .unwrap();
    assert_eq!((report.beliefs, report.duplicates), (1, 3));
    assert_transferred(&target, &binding, &contested);
    assert_transferred(&target, &binding, &first);

    let reviewed = origin
        .revise_belief(change(&binding, 2, 2, adopt(&lei, "reviewed report")))
        .unwrap();
    let revised_package = history_package(&origin, &binding);
    let report = target.import_memory(&revised_package, &origin).unwrap();
    assert_eq!((report.beliefs, report.duplicates), (1, 4));
    assert_transferred(&target, &binding, &reviewed);
    assert_eq!(
        target
            .adopted_belief(&binding, "seal")
            .unwrap()
            .unwrap()
            .claim,
        "reviewed report"
    );
    let withdrawn = origin
        .revise_belief(change(&binding, 3, 3, BeliefUpdate::Retract))
        .unwrap();
    let package = history_package(&origin, &binding);
    let authority_head = origin.head().unwrap();
    assert_eq!(target.import_memory(&package, &origin).unwrap().beliefs, 1);
    let head = target.head().unwrap();
    assert_eq!((head.state_revision, head.pending_jobs), (6, 2));
    assert_eq!(target.identity_projection().unwrap().revision, 1);
    assert_eq!(target.state_snapshot().unwrap().state().revision, 6);
    assert_eq!(
        target.import_memory(&revised_package, &origin),
        Err(CommitError::IdempotencyConflict)
    );
    assert_eq!(
        target.import_memory(&package, &origin).unwrap().duplicates,
        6
    );
    assert_eq!(target.head().unwrap(), head);
    drop(target);
    let target = SqliteStore::open(dir.path(), &entity).unwrap();
    assert!(target.adopted_belief(&binding, "seal").unwrap().is_none());
    assert!(target.read_retained(1).unwrap().is_some());
    assert!(target.read_retained(2).unwrap().is_some());
    for expected in [&first, &contested, &reviewed, &withdrawn] {
        assert_transferred(&target, &binding, expected);
    }
    let mut clean = SqliteStore::in_memory(&entity).unwrap();
    clean.bind_memory(&binding).unwrap();
    assert_eq!(clean.import_memory(&package, &origin).unwrap().beliefs, 4);
    assert!(clean.adopted_belief(&binding, "seal").unwrap().is_none());
    for expected in [&first, &contested, &reviewed, &withdrawn] {
        assert_transferred(&clean, &binding, expected);
    }
    assert_eq!(origin.head().unwrap(), authority_head);
    assert!(matches!(
        target.export_memory_history(&binding),
        Err(CommitError::InvalidInput)
    ));
    let raw = Connection::open(dir.path().join("canonical.sqlite3")).unwrap();
    let imported_origins = raw.prepare("SELECT portable_origin_sequence FROM events WHERE kind='belief.imported' ORDER BY sequence")
        .unwrap().query_map([], |r| r.get::<_,i64>(0)).unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
    assert_eq!(
        imported_origins,
        [
            first.event_sequence as i64,
            contested.event_sequence as i64,
            reviewed.event_sequence as i64,
            withdrawn.event_sequence as i64
        ]
    );
}

#[test]
fn scoped_portable_history_rebuilds_only_exact_current_evidence() {
    let dir = support::private_temp();
    let entity = EntityId::new("scoped-portable");
    let mut origin = SqliteStore::in_memory(&entity).unwrap();
    let group = scoped_binding(&mut origin, "studio-group", Audience::Group);
    let dm = scoped_binding(
        &mut origin,
        "studio-fern",
        Audience::Participant(ActorId::new("fern")),
    );
    let first = scoped_report(&mut origin, &group, "reed", "The kiln sensor read 73.");
    let counter = scoped_report(&mut origin, &group, "moss", "The kiln sensor read 31.");
    let private = scoped_report(&mut origin, &dm, "fern", "The private lamp code is Q42.");
    let unrelated = binding(&mut origin);
    recorded(&mut origin, &unrelated, "local-only");
    let adopted = origin
        .revise_belief(change(&group, 0, 0, adopt(&first, "Reed's sensor report")))
        .unwrap();
    let contested = origin
        .contest_scoped_report(&group, "seal", 1, counter.source_revision, 110)
        .unwrap();
    let times = origin
        .current_memory_source(&group, &first)
        .unwrap()
        .unwrap()
        .time;
    assert!(times.recorded_at_ms.is_some());
    assert_eq!((times.occurred_at_ms, times.observed_at_ms), (None, None));
    assert!(matches!(
        origin.export_memory(&group),
        Err(CommitError::InvalidInput)
    ));
    let package = history_package(&origin, &group);
    let json: Value = serde_json::from_slice(&package.to_json().unwrap()).unwrap();
    assert_eq!(json["version"], 3);
    assert_eq!(json["sources"].as_array().unwrap().len(), 2);
    assert_eq!(json["history"].as_array().unwrap().len(), 2);
    assert!(!json.to_string().contains("Q42"));
    assert!(!json.to_string().contains("local-only"));

    let mut target = SqliteStore::open(dir.path(), &entity).unwrap();
    target.bind_memory(&group).unwrap();
    target.bind_memory(&dm).unwrap();
    assert_eq!(
        target
            .import_memory(&history_package(&origin, &dm), &origin)
            .unwrap()
            .experiences,
        1
    );
    let before = target.head().unwrap();
    let mut wrong_scope = json.clone();
    wrong_scope["binding"]["conversation"] = serde_json::to_value(&dm.conversation).unwrap();
    let mut wrong_revision = json.clone();
    wrong_revision["binding"]["revision"] = Value::from(2);
    let mut altered_time = json.clone();
    altered_time["sources"][0][4]["time"]["occurred_at_ms"] = Value::from(7);
    let mut altered_review = json.clone();
    altered_review["history"][1][7]["reviewed_at_ms"] = Value::from(700);
    let mut foreign_source = json.clone();
    let foreign: Value = serde_json::from_slice(
        &origin
            .export_memory_history(&dm)
            .unwrap()
            .to_json()
            .unwrap(),
    )
    .unwrap();
    foreign_source["sources"]
        .as_array_mut()
        .unwrap()
        .push(foreign["sources"][0].clone());
    for (value, error) in [
        (wrong_scope, CommitError::InvalidInput),
        (wrong_revision, CommitError::InvalidInput),
        (altered_time, CommitError::IdempotencyConflict),
        (altered_review, CommitError::IdempotencyConflict),
        (foreign_source, CommitError::IdempotencyConflict),
    ] {
        let forged = ExportPackage::from_json(&serde_json::to_vec(&value).unwrap()).unwrap();
        assert_eq!(target.import_memory(&forged, &origin), Err(error));
        assert_eq!(target.head().unwrap(), before);
    }
    let report = target.import_memory(&package, &origin).unwrap();
    assert_eq!((report.experiences, report.beliefs), (2, 2));
    assert_eq!(
        target.import_memory(&package, &origin).unwrap().duplicates,
        4
    );
    assert_eq!(target.memory_diagnostics(0).unwrap().current_projections, 0);
    assert!(
        target
            .current_memory_source(&group, &first)
            .unwrap()
            .is_none()
    );
    assert_transferred(&target, &group, &adopted);
    assert_transferred(&target, &group, &contested);
    for (binding, source, text) in [
        (&group, &first, "reed reported: The kiln sensor read 73."),
        (&group, &counter, "moss reported: The kiln sensor read 31."),
        (
            &dm,
            &private,
            "fern reported: The private lamp code is Q42.",
        ),
    ] {
        let job = target.claim_memory_job(binding, 10, 100).unwrap().unwrap();
        assert_eq!(job.provenance(), source);
        assert_eq!(
            target
                .memory_job_text(binding, &job, 10)
                .unwrap()
                .as_deref(),
            Some(text)
        );
        target
            .finish_memory_job(
                job,
                MemoryJobResult::Retain {
                    operation_ref: format!("reindex-{}", source.source_revision),
                    status: MemoryOperationStatus::Completed,
                },
                11,
            )
            .unwrap();
    }
    let evidence = target
        .current_memory_source(&group, &first)
        .unwrap()
        .unwrap();
    assert_eq!(evidence.time, times);
    assert!(
        target
            .current_memory_source(&group, &private)
            .unwrap()
            .is_none()
    );
    assert!(target.current_memory_source(&dm, &first).unwrap().is_none());
    assert!(
        target
            .recalled_belief_reviews(&group, &[&first], 115)
            .unwrap()
            .is_empty()
    );
    let reviews = target
        .recalled_belief_reviews(&group, &[&first, &counter], 115)
        .unwrap();
    assert_eq!(reviews.len(), 1);
    assert_eq!(reviews[0].status, BeliefStatus::Contested);
    assert_eq!(reviews[0].review.reviewed_at_ms, Some(110));
    assert!(reviews[0].outside_validity_window);

    let corrected = origin
        .commit(&CanonicalCommand::CorrectScopedExperience {
            key: "sensor-correction".into(),
            binding: group.clone(),
            source_sequence: counter.source_revision,
            text: "The second sensor reading was for a different kiln.".into(),
        })
        .unwrap()
        .sequence
        .unwrap();
    let reviewed = origin
        .review_scoped_report(&group, "seal", 2, corrected, 120)
        .unwrap();
    assert_eq!(
        target.import_memory(&package, &origin),
        Err(CommitError::IdempotencyConflict)
    );
    drop(target);
    let mut target = SqliteStore::open(dir.path(), &entity).unwrap();
    assert!(
        target
            .current_memory_source(&group, &counter)
            .unwrap()
            .is_none()
    );
    assert!(
        target
            .current_memory_source(&dm, &private)
            .unwrap()
            .is_some()
    );
    assert_transferred(&target, &group, &adopted);
    let redacted = target.belief_revision(&group, "seal", 2).unwrap().unwrap();
    assert!(redacted.redacted && redacted.proposition.is_none());
    assert_eq!(redacted.contradicting, [counter.clone()]);
    let fresh = history_package(&origin, &group);
    let report = target.import_memory(&fresh, &origin).unwrap();
    assert_eq!((report.experiences, report.beliefs), (1, 1));
    assert_transferred(&target, &group, &reviewed);
    let deletion = target.claim_memory_job(&group, 20, 100).unwrap().unwrap();
    assert_eq!(
        deletion.kind(),
        aelia_infra::storage::MemoryWorkKind::Delete
    );
    assert_eq!(deletion.provenance(), &counter);
    assert!(target.claim_memory_job(&dm, 20, 100).unwrap().is_none());
    assert!(matches!(
        target.export_memory_history(&group),
        Err(CommitError::InvalidInput)
    ));

    let mut clean = SqliteStore::in_memory(&entity).unwrap();
    clean.bind_memory(&group).unwrap();
    let report = clean.import_memory(&fresh, &origin).unwrap();
    assert_eq!((report.experiences, report.beliefs), (2, 3));
    let redacted = clean.belief_revision(&group, "seal", 2).unwrap().unwrap();
    assert!(redacted.redacted && redacted.proposition.is_none());
    assert_transferred(&clean, &group, &reviewed);
}

#[test]
fn scoped_import_and_new_contact_have_distinct_provenance_after_sequence_overlap() {
    let entity = EntityId::new("scoped-continuation");
    let mut origin = SqliteStore::in_memory(&entity).unwrap();
    let group = scoped_binding(&mut origin, "studio-group", Audience::Group);
    origin
        .commit(&CanonicalCommand::Experience {
            key: "before-report".into(),
            source: "fixture".into(),
            text: "Owner only".into(),
            retention: Retention::Journal,
        })
        .unwrap();
    let original = scoped_report(&mut origin, &group, "reed", "Original report");
    let package = history_package(&origin, &group);
    let mut target = SqliteStore::in_memory(&entity).unwrap();
    target.bind_memory(&group).unwrap();
    assert_eq!(
        target.import_memory(&package, &origin).unwrap().experiences,
        1
    );
    let job = target.claim_memory_job(&group, 1, 100).unwrap().unwrap();
    assert_eq!(job.provenance(), &original);
    target
        .finish_memory_job(
            job,
            MemoryJobResult::Retain {
                operation_ref: "rebuild-first".into(),
                status: MemoryOperationStatus::Completed,
            },
            2,
        )
        .unwrap();
    let later = scoped_report(&mut target, &group, "moss", "Independent later report");
    assert_eq!(original.source_revision, later.source_revision);
    assert_ne!(original.source_id, later.source_id);
    origin.suppress_source(original.source_revision).unwrap();
    assert_eq!(
        target.import_memory(&package, &origin).unwrap().suppressed,
        1
    );
    assert!(
        target
            .current_memory_source(&group, &original)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        target
            .current_memory_source_text(&group, &later)
            .unwrap()
            .as_deref(),
        Some("moss reported: Independent later report")
    );
}

#[test]
fn portable_history_rejects_altered_or_missing_reviews_and_unowned_beliefs() {
    let mut origin = SqliteStore::in_memory(&EntityId::new("portable-conflict")).unwrap();
    let binding = binding(&mut origin);
    let rafa = recorded(&mut origin, &binding, "rafa");
    let lei = recorded(&mut origin, &binding, "lei");
    origin
        .revise_belief(change(&binding, 0, 0, adopt(&rafa, "first report")))
        .unwrap();
    origin
        .revise_belief(change(&binding, 1, 1, adopt(&lei, "reviewed report")))
        .unwrap();
    let package = history_package(&origin, &binding);
    let original: Value = serde_json::from_slice(&package.to_json().unwrap()).unwrap();
    let mut missing = original.clone();
    missing["history"].as_array_mut().unwrap().remove(0);
    let mut altered = original.clone();
    altered["history"][0][7]["reviewed_at_ms"] = Value::from(99);
    let mut clean = SqliteStore::in_memory(origin.entity()).unwrap();
    clean.bind_memory(&binding).unwrap();
    let head = clean.head().unwrap();
    for value in [missing, altered] {
        let decoded = ExportPackage::from_json(&serde_json::to_vec(&value).unwrap()).unwrap();
        assert_eq!(
            clean.import_memory(&decoded, &origin),
            Err(CommitError::IdempotencyConflict)
        );
        assert_eq!(clean.head().unwrap(), head);
    }
    let mut oversized = original.clone();
    oversized["history"] = Value::Array(vec![original["history"][0].clone(); 1025]);
    let mut incompatible = original;
    incompatible["version"] = Value::from(1);
    for value in [oversized, incompatible] {
        assert!(matches!(
            ExportPackage::from_json(&serde_json::to_vec(&value).unwrap()),
            Err(CommitError::InvalidInput)
        ));
    }

    let independent = recorded(&mut clean, &binding, "independent");
    clean
        .revise_belief(change(
            &binding,
            0,
            0,
            adopt(&independent, "local interpretation"),
        ))
        .unwrap();
    let before = clean.head().unwrap();
    assert_eq!(
        clean.import_memory(&package, &origin),
        Err(CommitError::IdempotencyConflict)
    );
    assert_eq!(clean.head().unwrap(), before);
    assert_eq!(
        clean
            .adopted_belief(&binding, "seal")
            .unwrap()
            .unwrap()
            .claim,
        "local interpretation"
    );
}

#[test]
fn portable_history_revokes_stale_adoption_even_when_new_revision_is_not_admitted() {
    let dir = support::private_temp();
    let entity = EntityId::new("portable-pressure");
    let mut origin = SqliteStore::in_memory(&entity).unwrap();
    let binding = binding(&mut origin);
    let support = recorded(&mut origin, &binding, "support");
    origin
        .revise_belief(change(&binding, 0, 0, adopt(&support, "accepted report")))
        .unwrap();
    let original = history_package(&origin, &binding);
    let mut target = SqliteStore::open(dir.path(), &entity).unwrap();
    target.bind_memory(&binding).unwrap();
    assert_eq!(target.import_memory(&original, &origin).unwrap().beliefs, 1);
    drop(target);
    let limits = StorageConfig {
        records_high: 8,
        records_low: 6,
        ..StorageConfig::default()
    };
    let mut target = SqliteStore::open_with_storage(dir.path(), &entity, limits).unwrap();
    assert_eq!(target.storage_metrics().unwrap().unwrap().records, 5);
    target.check_storage_admission().unwrap();
    origin
        .revise_belief(change(&binding, 1, 1, BeliefUpdate::Retract))
        .unwrap();
    let fresh = history_package(&origin, &binding);
    assert_eq!(
        target.import_memory(&fresh, &origin),
        Err(CommitError::Busy)
    );
    assert_eq!(target.head().unwrap().state_revision, 2);
    let metrics = target.storage_metrics().unwrap().unwrap();
    assert_eq!(metrics.records, 6);
    assert!(metrics.throttled);
    drop(target);
    let mut target = SqliteStore::open(dir.path(), &entity).unwrap();
    assert!(target.adopted_belief(&binding, "seal").unwrap().is_none());
    assert!(
        target
            .belief_revision(&binding, "seal", 2)
            .unwrap()
            .is_none()
    );
    assert!(target.read_retained(1).unwrap().is_some());
    assert_eq!(target.import_memory(&fresh, &origin).unwrap().beliefs, 1);
    assert_eq!(
        target
            .belief_revision(&binding, "seal", 2)
            .unwrap()
            .unwrap()
            .status,
        BeliefStatus::Retracted
    );
}

#[test]
fn portable_history_applies_current_deletion_to_support_and_counterevidence() {
    let mut origin = SqliteStore::in_memory(&EntityId::new("portable-redaction")).unwrap();
    let binding = binding(&mut origin);
    let rafa = recorded(&mut origin, &binding, "rafa");
    let lei = recorded(&mut origin, &binding, "lei");
    let first = origin
        .revise_belief(change(&binding, 0, 0, adopt(&rafa, "accepted report")))
        .unwrap();
    origin
        .revise_belief(change(
            &binding,
            1,
            1,
            BeliefUpdate::Contest {
                contradicting: vec![lei.clone()],
            },
        ))
        .unwrap();
    let reviewed = origin
        .revise_belief(change(&binding, 2, 2, adopt(&rafa, "reviewed report")))
        .unwrap();
    let package = history_package(&origin, &binding);
    let mut target = SqliteStore::in_memory(origin.entity()).unwrap();
    target.bind_memory(&binding).unwrap();
    assert_eq!(target.import_memory(&package, &origin).unwrap().beliefs, 3);
    origin.suppress_source(lei.source_revision).unwrap();
    let fresh = history_package(&origin, &binding);
    let mut clean = SqliteStore::in_memory(origin.entity()).unwrap();
    clean.bind_memory(&binding).unwrap();
    let report = clean.import_memory(&fresh, &origin).unwrap();
    assert_eq!((report.experiences, report.beliefs), (1, 3));
    let before = target.head().unwrap();
    assert_eq!(
        target.import_memory(&package, &origin).unwrap().suppressed,
        2
    );
    assert_eq!(target.head().unwrap().state_revision, before.state_revision);
    assert_eq!(target.read_retained(2).unwrap(), None);
    for store in [&target, &clean] {
        assert_transferred(store, &binding, &first);
        assert_transferred(store, &binding, &reviewed);
        let prior = store.belief_revision(&binding, "seal", 2).unwrap().unwrap();
        assert_eq!(prior.status, BeliefStatus::Contested);
        assert_eq!(
            prior.confidence_method,
            Some(BeliefConfidenceMethod::EvidenceReviewV1)
        );
        assert_eq!(prior.contradicting, std::slice::from_ref(&lei));
        assert!(prior.redacted && prior.proposition.is_none());
        assert_eq!(
            store
                .adopted_belief(&binding, "seal")
                .unwrap()
                .unwrap()
                .claim,
            "reviewed report"
        );
    }
}

#[test]
fn correction_redacts_historical_propositions_even_if_the_current_belief_uses_other_evidence() {
    let mut store = SqliteStore::in_memory(&EntityId::new("belief-delete")).unwrap();
    let binding = binding(&mut store);
    let rafa = recorded(&mut store, &binding, "rafa");
    let lei = recorded(&mut store, &binding, "lei");
    store
        .revise_belief(change(
            &binding,
            0,
            0,
            adopt(&rafa, "withdrawn historical proposition"),
        ))
        .unwrap();
    store
        .revise_belief(change(
            &binding,
            1,
            1,
            adopt(&lei, "independent current proposition"),
        ))
        .unwrap();
    store
        .commit(&CanonicalCommand::CorrectLocalExperience {
            key: "correct-rafa".into(),
            source_sequence: rafa.source_revision,
            text: "replacement source".into(),
        })
        .unwrap();
    let prior = store.belief_revision(&binding, "seal", 1).unwrap().unwrap();
    assert!(prior.redacted && prior.proposition.is_none());
    assert_eq!(store.head().unwrap().state_revision, 2);
    assert_eq!(
        store
            .adopted_belief(&binding, "seal")
            .unwrap()
            .unwrap()
            .claim,
        "independent current proposition"
    );
}

#[test]
fn retained_restore_redacts_a_deleted_counter_report_without_changing_current_adoption() {
    let dir = support::private_temp();
    let entity = EntityId::new("belief-restore");
    let mut store = SqliteStore::open(&dir.path().join("authority"), &entity).unwrap();
    let binding = binding(&mut store);
    let rafa = recorded(&mut store, &binding, "rafa");
    let lei = recorded(&mut store, &binding, "lei");
    let first = store
        .revise_belief(change(&binding, 0, 0, adopt(&rafa, "original report")))
        .unwrap();
    let contested = store
        .revise_belief(change(
            &binding,
            1,
            1,
            BeliefUpdate::Contest {
                contradicting: vec![lei.clone()],
            },
        ))
        .unwrap();
    let reviewed = store
        .revise_belief(change(&binding, 2, 2, adopt(&rafa, "reviewed decision")))
        .unwrap();
    let checkpoint = dir.path().join("checkpoint");
    let base = store.create_retained_checkpoint(&checkpoint).unwrap();
    store.suppress_source(lei.source_revision).unwrap();
    assert_eq!(store.head().unwrap().state_revision, base.state_revision);
    let destination = dir.path().join("restored");
    let report = store
        .restore_retained_checkpoint(&checkpoint, &destination)
        .unwrap();
    assert_eq!(report.sequence, base.sequence + 2);
    assert_eq!(report.state_revision, base.state_revision);
    assert_eq!(report.identity_revision, base.identity_revision);
    let restored = SqliteStore::open(&destination, &entity).unwrap();
    assert_eq!(restored.read_retained(lei.source_revision).unwrap(), None);
    assert_eq!(
        restored
            .suppression_generation(lei.source_revision)
            .unwrap(),
        1
    );
    assert!(restored.belief_revision(&binding, "seal", 1).unwrap() == Some(first));
    assert!(restored.belief_revision(&binding, "seal", 3).unwrap() == Some(reviewed));
    let historical = restored
        .belief_revision(&binding, "seal", 2)
        .unwrap()
        .unwrap();
    assert_eq!(historical.status, BeliefStatus::Contested);
    assert_eq!(historical.contradicting, [lei]);
    assert_eq!(historical.confidence_method, contested.confidence_method);
    assert!(historical.redacted && historical.proposition.is_none());
    assert_eq!(
        restored
            .adopted_belief(&binding, "seal")
            .unwrap()
            .unwrap()
            .claim,
        "reviewed decision"
    );
    let raw = Connection::open(destination.join("canonical.sqlite3")).unwrap();
    assert!(raw.query_row("SELECT proposition IS NULL FROM belief_revisions WHERE belief_id='seal' AND revision=2", [], |row| row.get::<_, bool>(0)).unwrap());
}

#[test]
fn projection_disagreement_refuses_reads_mutation_import_and_retained_checkpoint() {
    let dir = support::private_temp();
    let entity = EntityId::new("belief-projection");
    let origin = dir.path().join("origin");
    let target = dir.path().join("target");
    let mut store = SqliteStore::open(&origin, &entity).unwrap();
    let binding = binding(&mut store);
    let evidence = recorded(&mut store, &binding, "rafa");
    store
        .revise_belief(change(&binding, 0, 0, adopt(&evidence, "accepted report")))
        .unwrap();
    let package = store.export_memory(&binding).unwrap();
    let mut imported = SqliteStore::open(&target, &entity).unwrap();
    imported.bind_memory(&binding).unwrap();
    assert_eq!(imported.import_memory(&package, &store).unwrap().beliefs, 1);
    let imported_revision = imported
        .belief_revision(&binding, "seal", 1)
        .unwrap()
        .unwrap();
    assert_eq!(imported_revision.confidence, BeliefConfidence::Unknown);
    assert_eq!(imported_revision.confidence_method, None);
    assert_eq!(imported_revision.reviewed_at_ms, None);
    assert_eq!(imported_revision.validity, BeliefValidity::default());
    let imported_head = imported.head().unwrap();
    assert_eq!(
        imported.import_memory(&package, &store).unwrap().duplicates,
        2
    );
    let head = store.head().unwrap();
    let raw_target = Connection::open(target.join("canonical.sqlite3")).unwrap();
    raw_target
        .execute("DELETE FROM belief_revisions WHERE belief_id='seal'", [])
        .unwrap();
    assert_eq!(
        imported.import_memory(&package, &store),
        Err(CommitError::Unavailable)
    );
    assert_eq!(imported.head().unwrap(), imported_head);
    let raw_origin = Connection::open(origin.join("canonical.sqlite3")).unwrap();
    raw_origin
        .execute(
            "UPDATE adopted_beliefs SET claim='unreviewed substitute' WHERE belief_id='seal'",
            [],
        )
        .unwrap();
    assert!(matches!(
        store.adopted_belief(&binding, "seal"),
        Err(CommitError::Unavailable)
    ));
    assert!(matches!(
        store.export_memory(&binding),
        Err(CommitError::Unavailable)
    ));
    assert_eq!(
        imported.import_memory(&package, &store),
        Err(CommitError::Unavailable)
    );
    assert!(matches!(
        store.revise_belief(change(&binding, 1, 1, BeliefUpdate::Retract)),
        Err(CommitError::Unavailable)
    ));
    let checkpoint = dir.path().join("refused");
    assert!(matches!(
        store.create_retained_checkpoint(&checkpoint),
        Err(RestoreError::Integrity)
    ));
    assert!(!checkpoint.exists());
    assert_eq!(store.head().unwrap(), head);
}

#[test]
fn schema_28_upgrade_preserves_only_the_surviving_belief_without_inventing_review_metadata() {
    let dir = support::private_temp();
    let entity = EntityId::new("belief-upgrade");
    let store = SqliteStore::open(dir.path(), &entity).unwrap();
    drop(store);
    let raw = Connection::open(dir.path().join("canonical.sqlite3")).unwrap();
    raw.execute_batch(
        "DROP INDEX participation_message_changes;
        DROP TABLE social_interactions;
        ALTER TABLE participation DROP COLUMN local_scope_json;
        DROP TABLE local_presentations;
        DROP TRIGGER memory_retain_enqueued;
        ALTER TABLE outbox DROP COLUMN enqueued_at_ms;
        ALTER TABLE outbox DROP COLUMN observed_indexed_at_ms;
        DROP TABLE belief_revisions;
        PRAGMA user_version=28;",
    )
    .unwrap();
    raw.execute_batch(
        "INSERT INTO memory_bindings (bank,scope_key,revision) VALUES ('reports','null',1);
        INSERT INTO events (sequence,event_id,schema_version,kind,source,scope,state_revision,identity_revision,entity_id,approved_text,retention_class,memory_eligible,content_history) VALUES
            (1,'belief-upgrade:1',1,'experience.recorded','fixture','local',0,1,'belief-upgrade','legacy report','index_eligible',1,1),
            (2,'belief-upgrade:2',1,'belief.adopted','core','local',0,1,'belief-upgrade',NULL,'journal',0,1),
            (3,'belief-upgrade:3',1,'belief.adopted','core','local',0,1,'belief-upgrade',NULL,'journal',0,1),
            (4,'belief-upgrade:4',1,'experience.recorded','fixture','local',0,1,'belief-upgrade',NULL,'index_eligible',0,1),
            (5,'belief-upgrade:5',1,'belief.adopted','core','local',0,1,'belief-upgrade',NULL,'journal',0,1);
        INSERT INTO suppressions VALUES (4,1);
        INSERT INTO adopted_beliefs VALUES
            ('seal',2,'reports',1,'surviving proposition','[{\"source_id\":\"belief-upgrade:1\",\"source_revision\":1,\"deletion_generation\":0,\"scope\":\"reports\"}]',3),
            ('deleted',1,'reports',1,'','[{\"source_id\":\"belief-upgrade:4\",\"source_revision\":4,\"deletion_generation\":0,\"scope\":\"reports\"}]',5);
        UPDATE canonical_head SET sequence=5 WHERE singleton=1;",
    ).unwrap();
    drop(raw);
    let (_, before) = SqliteStore::inspect_existing(dir.path()).unwrap();
    let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
    let binding = binding(&mut store);
    assert_eq!(store.head().unwrap(), before);
    assert!(
        store
            .belief_revision(&binding, "seal", 1)
            .unwrap()
            .is_none()
    );
    let legacy = store.belief_revision(&binding, "seal", 2).unwrap().unwrap();
    assert_eq!(legacy.status, BeliefStatus::Adopted);
    assert_eq!(legacy.reason, BeliefReason::Legacy);
    assert_eq!(legacy.event_sequence, 3);
    assert_eq!(legacy.proposition.as_deref(), Some("surviving proposition"));
    assert_eq!(legacy.confidence, BeliefConfidence::Unknown);
    assert_eq!(legacy.confidence_method, None);
    assert_eq!(legacy.reviewed_at_ms, None);
    assert_eq!(legacy.validity, BeliefValidity::default());
    let redacted = store
        .belief_revision(&binding, "deleted", 1)
        .unwrap()
        .unwrap();
    assert!(redacted.redacted && redacted.proposition.is_none());
    assert_eq!(redacted.status, BeliefStatus::Adopted);
    assert_eq!(redacted.reason, BeliefReason::Legacy);
    assert!(store.adopted_belief(&binding, "deleted").unwrap().is_none());
    let next = store
        .revise_belief(change(
            &binding,
            2,
            0,
            adopt(&legacy.supporting[0], "new review"),
        ))
        .unwrap();
    assert_eq!((next.revision, next.event_sequence), (3, 6));
    assert_eq!(store.head().unwrap().state_revision, 1);
    assert_eq!(store.state_snapshot().unwrap().state().revision, 1);
    let raw = Connection::open(dir.path().join("canonical.sqlite3")).unwrap();
    assert_eq!(
        raw.pragma_query_value(None, "user_version", |row| row.get::<_, i64>(0))
            .unwrap(),
        33
    );
}

#[test]
fn task_contest_requires_the_original_grant_fence_and_deadline() {
    let dir = support::private_temp();
    let mut store = SqliteStore::open(dir.path(), &EntityId::new("belief-attempt")).unwrap();
    let binding = binding(&mut store);
    let rafa = recorded(&mut store, &binding, "rafa");
    let lei = recorded(&mut store, &binding, "lei");
    store
        .revise_belief(change(&binding, 0, 0, adopt(&rafa, "initial report")))
        .unwrap();
    let TaskOutcome::Claimed(ungranted) = claim_review(&mut store, "ungranted", false) else {
        panic!("ungranted fixture was not claimed");
    };
    let review = |attempt, now_ms| BeliefChange {
        attempt: Some(attempt),
        now_ms,
        ..change(
            &binding,
            1,
            1,
            BeliefUpdate::Contest {
                contradicting: vec![lei.clone()],
            },
        )
    };
    assert!(matches!(
        store.revise_belief(review(ungranted, 102)),
        Err(CommitError::InvalidInput)
    ));
    store
        .task_command(TaskCommand::Cancel {
            task: ungranted.task_id,
        })
        .unwrap();
    let TaskOutcome::Claimed(attempt) = claim_review(&mut store, "review", true) else {
        panic!("review fixture was not claimed");
    };
    let head = store.head().unwrap();
    assert!(matches!(
        store.revise_belief(review(
            aelia_domain::AttemptRef {
                fence: attempt.fence + 1,
                ..attempt
            },
            102
        )),
        Err(CommitError::InvalidInput)
    ));
    assert!(matches!(
        store.revise_belief(review(attempt, 150)),
        Err(CommitError::InvalidInput)
    ));
    assert!(matches!(
        store.revise_belief(BeliefChange {
            update: adopt(&lei, "attempt cannot choose adoption"),
            ..review(attempt, 102)
        }),
        Err(CommitError::InvalidInput)
    ));
    assert_eq!(store.head().unwrap(), head);
    let accepted = store.revise_belief(review(attempt, 102)).unwrap();
    assert_eq!(accepted.status, BeliefStatus::Contested);
    assert_eq!(
        store.task_state(attempt.task_id).unwrap(),
        Some(TaskState::Running)
    );
    assert_eq!(store.head().unwrap().state_revision, 2);
    assert_eq!(store.state_snapshot().unwrap().state().revision, 2);
    let raw = Connection::open(dir.path().join("canonical.sqlite3")).unwrap();
    let lineage = raw.query_row("SELECT base_state_revision,state_revision,task_ref,task_attempt_ref,context_ref,ingested_at_ms FROM events WHERE sequence=?1", [i64::try_from(accepted.event_sequence).unwrap()], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?, row.get::<_, String>(2)?, row.get::<_, String>(3)?, row.get::<_, String>(4)?, row.get::<_, i64>(5)?))).unwrap();
    assert_eq!(
        lineage,
        (
            1,
            2,
            format!("task:{}", attempt.task_id.0),
            format!(
                "{}:{}:{}",
                attempt.task_id.0, attempt.attempt_id, attempt.fence
            ),
            "review-context".into(),
            102
        )
    );
    store
        .task_command(TaskCommand::Cancel {
            task: attempt.task_id,
        })
        .unwrap();
    let head = store.head().unwrap();
    assert!(matches!(
        store.revise_belief(review(attempt, 103)),
        Err(CommitError::InvalidInput)
    ));
    assert_eq!(store.head().unwrap(), head);
}

fn claim_review(store: &mut SqliteStore, id: &str, granted: bool) -> TaskOutcome {
    let snapshot = store.state_snapshot().unwrap();
    let mut decision = ParticipationDecision::new(
        DecisionOutcome::Respond,
        DecisionReason::AddressedRequest,
        Some(ActorId::new("speaker")),
        Audience::Group,
        true,
        None,
    );
    decision.decision_id = id.into();
    decision.state_revision = snapshot.state().revision;
    decision.identity_revision = store.identity_projection().unwrap().revision;
    decision.context_ref = Some("review-context".into());
    if granted {
        decision.grant_refs.push("memory:reports:1".into());
    }
    store
        .commit_participation(ParticipationCommit {
            decision: &decision,
            proposal: None,
            snapshot: &snapshot,
            cognition: &CognitionConfig::default(),
            now_ms: 100,
            source_key: None,
            message: None,
            policy_revision: None,
            closes_defer: None,
            reviewed_goal: None,
            task_deadline: None,
            task_budget: None,
            checkpoint: None,
        })
        .unwrap();
    let TaskOutcome::Admitted(task) = store
        .task_command(TaskCommand::AdmitBounded {
            decision: id.into(),
            deadline: 150,
            now: 101,
            budget: ExecutionBudget {
                max_output_tokens: 0,
                max_wall_ms: 50,
                requires_engine: false,
            },
        })
        .unwrap()
    else {
        panic!("review fixture not admitted");
    };
    store
        .task_command(TaskCommand::Claim { task, now: 101 })
        .unwrap()
}

fn history_package(store: &SqliteStore, binding: &MemoryBinding) -> ExportPackage {
    let bytes = store
        .export_memory_history(binding)
        .unwrap()
        .to_json()
        .unwrap();
    ExportPackage::from_json(&bytes).unwrap()
}

fn assert_transferred(store: &SqliteStore, binding: &MemoryBinding, expected: &BeliefRevision) {
    let mut actual = store
        .belief_revision(binding, "seal", expected.revision)
        .unwrap()
        .unwrap();
    actual.event_sequence = expected.event_sequence;
    assert!(
        actual == *expected,
        "transferred revision {} changed",
        expected.revision
    );
}

fn exported_beliefs(store: &SqliteStore, binding: &MemoryBinding) -> Vec<Value> {
    let package = store.export_memory(binding).unwrap().to_json().unwrap();
    let value: Value = serde_json::from_slice(&package).unwrap();
    assert_eq!(value["version"], 1);
    value["beliefs"].as_array().unwrap().clone()
}

fn binding(store: &mut SqliteStore) -> MemoryBinding {
    let binding = MemoryBinding {
        bank: "reports".into(),
        conversation: None,
        revision: 1,
    };
    store.bind_memory(&binding).unwrap();
    binding
}

fn recorded(store: &mut SqliteStore, binding: &MemoryBinding, key: &str) -> Provenance {
    store
        .commit(&CanonicalCommand::Experience {
            key: key.into(),
            source: "fixture".into(),
            text: format!("{key}'s authorized report"),
            retention: Retention::IndexEligible,
        })
        .unwrap();
    let job = store.claim_memory_job(binding, 1, 100).unwrap().unwrap();
    let evidence = job.provenance().clone();
    store
        .finish_memory_job(
            job,
            MemoryJobResult::Retain {
                operation_ref: format!("{key}-op"),
                status: MemoryOperationStatus::Completed,
            },
            2,
        )
        .unwrap();
    evidence
}

fn scoped_binding(store: &mut SqliteStore, bank: &str, audience: Audience) -> MemoryBinding {
    let binding = MemoryBinding {
        bank: bank.into(),
        conversation: Some(ConversationScope::local_chat("studio", &audience).unwrap()),
        revision: 1,
    };
    store.bind_memory(&binding).unwrap();
    binding
}

fn scoped_report(
    store: &mut SqliteStore,
    binding: &MemoryBinding,
    speaker: &str,
    text: &str,
) -> Provenance {
    store
        .commit(&CanonicalCommand::RetainScopedReport {
            key: format!("report-{speaker}"),
            binding: binding.clone(),
            speaker: ActorId::new(speaker),
            text: text.into(),
        })
        .unwrap();
    let job = store.claim_memory_job(binding, 1, 100).unwrap().unwrap();
    let evidence = job.provenance().clone();
    store
        .finish_memory_job(
            job,
            MemoryJobResult::Retain {
                operation_ref: format!("retain-{speaker}"),
                status: MemoryOperationStatus::Completed,
            },
            2,
        )
        .unwrap();
    evidence
}

fn adopt(source: &Provenance, text: &str) -> BeliefUpdate {
    BeliefUpdate::Adopt {
        proposition: text.into(),
        supporting: vec![source.clone()],
        validity: BeliefValidity {
            valid_from_ms: Some(1),
            valid_to_ms: Some(20),
        },
    }
}

fn change(
    binding: &MemoryBinding,
    revision: u64,
    state: u64,
    update: BeliefUpdate,
) -> BeliefChange<'_> {
    BeliefChange {
        binding,
        id: "seal",
        expected_revision: revision,
        expected_state: state,
        expected_identity: 1,
        attempt: None,
        now_ms: 100 + revision,
        update,
        max_bytes: 4096,
    }
}
