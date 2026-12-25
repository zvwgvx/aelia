mod support;

use aelia_core::state::kernel::{StateKernel, StateStore};
use aelia_domain::{
    CanonicalCommand, CognitionConfig, CommitError, CommitStatus, ConversationKind,
    ConversationScope, EntityId, EventDraft, EventPayload, EventProvenance, EventScope,
    EventSource, OutboxJobSpec, Platform, ProposalOrigin, RetentionClass, SourceEventIdentity,
    StateProposal,
};
use aelia_infra::storage::SqliteStore;
use rusqlite::Connection;

fn scope(account: &str, conversation: &str, thread: Option<&str>) -> ConversationScope {
    ConversationScope::new(
        Platform::DiscordBot,
        account,
        ConversationKind::Group,
        conversation,
        thread,
    )
    .unwrap()
}

fn command(
    key: &str,
    scope: ConversationScope,
    kind: &str,
    text: &str,
    observed: u64,
) -> CanonicalCommand {
    CanonicalCommand::Envelope {
        key: key.into(),
        draft: Box::new(EventDraft {
            schema_version: 1,
            event_id: format!("event:{key}"),
            entity_id: EntityId::new("aelia"),
            kind: kind.into(),
            base_state_revision: None,
            task_ref: None,
            task_attempt_ref: None,
            context_ref: None,
            occurred_at: None,
            observed_at: observed,
            ingested_at: observed + 3,
            source: EventSource {
                adapter_id: "fixture".into(),
                actor_id: Some("synthetic".into()),
                actor_type: "user".into(),
                source_kind: "reported".into(),
            },
            source_identity: SourceEventIdentity::Stable("source-42".into()),
            correlation_id: Some(format!("attempt:{key}")),
            causation_id: None,
            provenance: EventProvenance {
                source_ref: "message:42".into(),
                verification: "unverified".into(),
            },
            scope: EventScope {
                visibility: "private".into(),
                conversation: Some(scope),
                retention_class: RetentionClass::Journal,
                memory_eligible: false,
            },
            payload: EventPayload::Experience { text: text.into() },
        }),
        jobs: vec![OutboxJobSpec::new("fixture", format!("job:{key}"))],
    }
}

#[test]
fn private_group_scope_and_unknown_occurrence_roundtrip() {
    let dir = support::private_temp();
    let mut store = SqliteStore::open(dir.path(), &EntityId::new("aelia")).unwrap();
    let exact = scope("bot-a", "42", Some("99"));
    let original = command(
        "private",
        exact.clone(),
        "perception.text.create",
        "retained fixture",
        100,
    );
    let sequence = store.commit(&original).unwrap().sequence.unwrap();
    assert_eq!(
        store
            .read_scoped_retained(sequence, &exact)
            .unwrap()
            .as_deref(),
        Some("retained fixture")
    );
    for denied in [
        scope("bot-b", "42", Some("99")),
        scope("bot-a", "41", Some("99")),
        scope("bot-a", "42", None),
    ] {
        assert_eq!(store.read_scoped_retained(sequence, &denied).unwrap(), None);
        assert_eq!(store.read_envelope(sequence, Some(&denied)).unwrap(), None);
    }
    assert_eq!(store.read_retained(sequence).unwrap(), None);
    assert_eq!(store.read_envelope(sequence, None).unwrap(), None);
    let envelope = store
        .read_envelope(sequence, Some(&exact))
        .unwrap()
        .unwrap();
    assert_eq!(envelope.scope.conversation, Some(exact.clone()));
    assert_eq!(envelope.scope.visibility, "private");
    assert_eq!(
        (
            envelope.occurred_at,
            envelope.observed_at,
            envelope.ingested_at
        ),
        (None, 100, 103)
    );
    store.suppress_source(sequence).unwrap();
    assert_eq!(store.read_envelope(sequence, Some(&exact)).unwrap(), None);
}

#[test]
fn local_correction_cannot_publish_a_private_retained_source() {
    let dir = support::private_temp();
    let mut store = SqliteStore::open(dir.path(), &EntityId::new("aelia")).unwrap();
    let exact = scope("bot-a", "42", Some("99"));
    let old = store
        .commit(&command(
            "private-source",
            exact.clone(),
            "experience.recorded",
            "private original",
            100,
        ))
        .unwrap()
        .sequence
        .unwrap();
    let before = store.head().unwrap();
    assert_eq!(
        store.commit(&CanonicalCommand::CorrectLocalExperience {
            key: "private-correction".into(),
            source_sequence: old,
            text: "private corrected text".into(),
        }),
        Err(CommitError::InvalidInput)
    );
    assert_eq!(store.head().unwrap(), before);
    assert_eq!(store.suppression_generation(old), Ok(0));
    assert_eq!(store.read_retained(old), Ok(None));
    assert_eq!(
        store.read_scoped_retained(old, &exact).unwrap().as_deref(),
        Some("private original")
    );
}

#[test]
fn stable_source_keeps_original_receipt_and_conflicts_only_on_changed_source_content() {
    let dir = support::private_temp();
    let mut store = SqliteStore::open(dir.path(), &EntityId::new("aelia")).unwrap();
    let exact = scope("bot-a", "42", None);
    let first = store
        .commit(&command(
            "first",
            exact.clone(),
            "perception.text.create",
            "fixture",
            100,
        ))
        .unwrap();
    let retry = store
        .commit(&command(
            "retry",
            exact.clone(),
            "perception.text.create",
            "fixture",
            500,
        ))
        .unwrap();
    assert_eq!(retry.status, CommitStatus::Duplicate);
    assert_eq!(retry.sequence, first.sequence);
    assert_eq!(
        store.commit(&command(
            "conflict",
            exact.clone(),
            "perception.text.create",
            "changed",
            600
        )),
        Err(CommitError::IdempotencyConflict)
    );
    let edited = store
        .commit(&command(
            "edit",
            exact,
            "perception.text.edit",
            "changed",
            700,
        ))
        .unwrap();
    assert_eq!(edited.status, CommitStatus::Applied);
    let cross_account = store
        .commit(&command(
            "other-account",
            scope("bot-b", "42", None),
            "perception.text.create",
            "changed",
            800,
        ))
        .unwrap();
    assert_eq!(cross_account.status, CommitStatus::Applied);
    assert_eq!(store.head().unwrap().pending_jobs, 3);
}

#[test]
fn upgrade_legacy_local_db_preserves_events_foreign_keys_and_revisions() {
    let dir = support::private_temp();
    let entity = EntityId::new("aelia");
    let inspector = Connection::open(dir.path().join("canonical.sqlite3")).unwrap();
    inspector
        .execute_batch(include_str!(
            "../../../crates/aelia-infra/migrations/0001_canonical.sql"
        ))
        .unwrap();
    inspector.execute_batch("INSERT INTO canonical_head VALUES(1,'aelia',1,3,1,42);
       INSERT INTO events(sequence,event_id,schema_version,kind,source,scope,state_revision,identity_revision,base_state_revision,state_value)
        VALUES(1,'aelia:1',1,'state.changed','core','local',3,1,2,42);
       INSERT INTO outbox(source_sequence,destination) VALUES(1,'projection');").unwrap();
    drop(inspector);
    let store = SqliteStore::open(dir.path(), &entity).unwrap();
    let head = store.head().unwrap();
    assert_eq!(
        (
            head.sequence,
            head.state_revision,
            head.state_value,
            head.pending_jobs
        ),
        (1, 3, 42, 1)
    );
    assert_eq!(store.current_state().unwrap().revision, 3);
    let conn = Connection::open(dir.path().join("canonical.sqlite3")).unwrap();
    assert!(
        !conn
            .prepare("PRAGMA foreign_key_check")
            .unwrap()
            .exists([])
            .unwrap()
    );
    let row: (String, String, i64, i64) = conn
        .query_row(
            "SELECT scope,visibility,state_revision,identity_revision FROM events",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .unwrap();
    assert_eq!(row, ("local".into(), "local".into(), 3, 1));
}

#[test]
fn legacy_attention_without_scope_is_not_released_as_owner_local() {
    let dir = support::private_temp();
    let entity = EntityId::new("aelia");
    let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
    use aelia_core::cognition::CognitiveDynamics;
    use aelia_domain::{
        AffectActivation, AffectSignal, AffectValence, SemanticTopic, TopicPriority,
    };

    let cfg = CognitionConfig::default();
    let signal = AffectSignal {
        valence: AffectValence::Positive,
        activation: AffectActivation::Activating,
        strength_percent: 100,
    };
    let proposal = CognitiveDynamics::new(cfg.clone())
        .apply_semantic_affect(
            &store.current_state().unwrap(),
            Some(&SemanticTopic {
                label: "legacy-topic".into(),
                priority: TopicPriority::Substantive,
                addressed: true,
            }),
            signal,
            "fixture".into(),
            10,
        )
        .unwrap();
    StateKernel::new(&mut store, cfg)
        .apply(proposal, 10)
        .unwrap();
    drop(store);

    let conn = Connection::open(dir.path().join("canonical.sqlite3")).unwrap();
    conn.execute(
        "UPDATE cognitive_state SET payload=json_remove(payload, '$.conversation_attention')",
        [],
    )
    .unwrap();
    drop(conn);
    let store = SqliteStore::open(dir.path(), &entity).unwrap();
    let state = store.current_state().unwrap();
    assert_eq!(
        (state.revision, state.updated_at, state.affect_updated_at),
        (1, 10, 10)
    );
    assert_eq!(state.affect, aelia_domain::AffectState::new(0.08, 0.06));
    assert!(state.attention.focus_topic.is_none());
    assert!(state.attention.salience.is_empty() && state.conversation_attention.is_empty());
}

#[test]
fn cognitive_topic_with_quotes_backslashes_and_unicode_roundtrips() {
    let dir = support::private_temp();
    let entity = EntityId::new("aelia");
    let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
    let mut state = store.current_state().unwrap();
    let topic = "trích \"dẫn\" \\ ";
    state.attention.focus_topic = Some(topic.into());
    state.attention.salience.insert(topic.into(), 0.75);
    let proposal = StateProposal::new(
        ProposalOrigin::Observe,
        0,
        vec!["fixture".into()],
        10,
        state,
    );
    StateKernel::new(&mut store, CognitionConfig::default())
        .apply(proposal, 10)
        .unwrap();
    drop(store);
    let store = SqliteStore::open(dir.path(), &entity).unwrap();
    let state = store.current_state().unwrap();
    assert_eq!(state.attention.focus_topic.as_deref(), Some(topic));
    assert_eq!(state.attention.salience_of(topic), 0.75);
    assert_eq!(state.updated_at, 10);
}
