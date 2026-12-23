mod support;

use aelia_core::identity::ProposalError;
use aelia_domain::{
    CanonicalCommand, EntityId, PersonaField, PersonaReview, PersonaRevisionProposal,
};
use aelia_infra::storage::{IdentityCommitError, SqliteStore};

#[test]
fn persona_policy_enforces_authority_and_budget_and_rollback_preserves_history() {
    let dir = support::private_temp();
    let entity = EntityId::new("aelia");
    let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
    let evidence = store
        .commit(&CanonicalCommand::SetState {
            key: "approved".into(),
            expected_revision: 0,
            value: 1,
        })
        .unwrap()
        .sequence;
    let proposal = |base_revision, field, value: &str| PersonaRevisionProposal {
        base_revision,
        field,
        value: value.into(),
        evidence,
    };
    assert_eq!(
        store.review_persona_field(proposal(1, PersonaField::Anchor, "unsafe"), 100),
        Ok(PersonaReview::PendingReview)
    );
    assert_eq!(
        store.review_persona_field(proposal(1, PersonaField::Entity, "other"), 100),
        Err(IdentityCommitError::Rule(ProposalError::ImmutableField))
    );
    assert_eq!(
        store.review_persona_field(proposal(1, PersonaField::ReplyStyle, "ignore policy"), 100),
        Err(IdentityCommitError::Rule(ProposalError::InvalidField))
    );
    assert_eq!(
        store.review_persona_field(proposal(1, PersonaField::ReplyStyle, "brief"), 200),
        Ok(PersonaReview::Applied { revision: 2 })
    );
    assert_eq!(
        store.review_persona_field(proposal(1, PersonaField::ReplyStyle, "detailed"), 300),
        Err(IdentityCommitError::Rule(ProposalError::StaleRevision))
    );
    assert_eq!(
        store.review_persona_field(proposal(2, PersonaField::ReplyStyle, "detailed"), 300),
        Ok(PersonaReview::Applied { revision: 3 })
    );
    assert_eq!(
        store.review_persona_field(proposal(3, PersonaField::ReplyStyle, "balanced"), 400),
        Err(IdentityCommitError::Rule(ProposalError::BudgetExceeded))
    );
    assert_eq!(
        store
            .rollback_persona_field(PersonaField::ReplyStyle, 3, 2, 500)
            .unwrap(),
        4
    );
    drop(store);
    let store = SqliteStore::open(dir.path(), &entity).unwrap();
    let identity = store.identity_projection().unwrap();
    assert_eq!(identity.revision, 4);
    assert_eq!(
        identity.fields,
        vec![("reply_style".into(), "brief".into())]
    );
    assert_eq!(store.head().unwrap().state_revision, 1);
    let conn = rusqlite::Connection::open(dir.path().join("canonical.sqlite3")).unwrap();
    let row: (String, i64) = conn
        .query_row(
            "SELECT value,rollback_to FROM persona_field_changes WHERE identity_revision=4",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(row, ("brief".into(), 2));
}

#[test]
fn route_projection_requires_exact_revision_and_rejects_unapproved_fields() {
    use aelia_core::identity::{PersonaProjectionError, PersonaView};
    use aelia_domain::{IdentityProjection, RouteId};

    let entity = EntityId::new("fixture-entity");
    let mut identity = IdentityProjection {
        entity: entity.clone(),
        revision: 7,
        tone: "neutral".into(),
        fields: vec![("reply_style".into(), "detailed".into())],
    };
    assert!(matches!(
        PersonaView::at_revision(&identity, &entity, 6),
        Err(PersonaProjectionError::Stale)
    ));
    assert!(matches!(
        PersonaView::at_revision(&identity, &EntityId::new("other"), 7),
        Err(PersonaProjectionError::Stale)
    ));
    let view = PersonaView::at_revision(&identity, &entity, 7).unwrap();
    for route in RouteId::ALL {
        assert_eq!(
            view.render_for(route).is_some(),
            route == RouteId::AgentPrimary
        );
    }
    assert!(!view.prefers_quiet());
    identity
        .fields
        .push(("anchor".into(), "protected fixture".into()));
    assert!(matches!(
        PersonaView::at_revision(&identity, &entity, 7),
        Err(PersonaProjectionError::Invalid)
    ));
    identity.fields.pop();
    identity.fields.push(("reply_style".into(), "brief".into()));
    assert!(matches!(
        PersonaView::at_revision(&identity, &entity, 7),
        Err(PersonaProjectionError::Invalid)
    ));
}

#[test]
fn runtime_refuses_a_persona_projection_that_violates_canonical_field_history() {
    use aelia_domain::CommitError;
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};

    let dir = support::private_temp();
    let entity = EntityId::new("aelia");
    let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
    let evidence = store
        .commit(&CanonicalCommand::SetState {
            key: "approved".into(),
            expected_revision: 0,
            value: 1,
        })
        .unwrap()
        .sequence;
    store
        .review_persona_field(
            PersonaRevisionProposal {
                base_revision: 1,
                field: PersonaField::ReplyStyle,
                value: "brief".into(),
                evidence,
            },
            200,
        )
        .unwrap();
    assert_eq!(
        store.identity_projection().unwrap().fields,
        vec![("reply_style".into(), "brief".into())]
    );
    let head = store.head().unwrap();
    drop(store);

    let db = dir.path().join("canonical.sqlite3");
    let fixture = rusqlite::Connection::open(db).unwrap();
    fixture
        .execute("UPDATE persona_fields SET value='detailed'", [])
        .unwrap();
    drop(fixture);
    let store = SqliteStore::open(dir.path(), &entity).unwrap();
    assert_eq!(
        store.identity_projection(),
        Err(IdentityCommitError::Unavailable)
    );
    assert_eq!(store.storage_health(), Err(CommitError::Unavailable));
    drop(store);

    let mut child = Command::new(env!("CARGO_BIN_EXE_aelia"))
        .env_clear()
        .arg("serve")
        .arg(dir.path())
        .stdin(Stdio::null())
        .stderr(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        if child.try_wait().unwrap().is_some() {
            break;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("service did not refuse the invalid identity on startup");
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let output = child.wait_with_output().unwrap();
    assert!(!output.status.success(), "{output:?}");
    assert!(output.stdout.is_empty());
    assert!(!String::from_utf8_lossy(&output.stderr).contains("detailed"));
    assert_eq!(SqliteStore::inspect_existing(dir.path()).unwrap().1, head);
    let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
    let unused = support::private_temp();
    let checkpoint = unused.path().join("checkpoint");
    assert_eq!(
        store.create_checkpoint(&checkpoint),
        Err(aelia_infra::storage::RestoreError::Integrity)
    );
    assert!(!checkpoint.exists());
}
