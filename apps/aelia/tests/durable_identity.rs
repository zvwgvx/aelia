mod support;

use aelia_core::identity::{IdentityPolicy, PersonaEdit, Proposal, ProposalError, Tone};
use aelia_domain::{CanonicalCommand, EntityId};
use aelia_infra::storage::{IdentityCommitError, SqliteStore};

#[test]
fn immutable_entity_and_committed_persona_revision_survive_restart() {
    let dir = support::private_temp();
    let entity = EntityId::new("fixture");
    let policy = IdentityPolicy::new(60);
    let revision = {
        let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
        let attempt = Proposal {
            base_revision: 1,
            edit: PersonaEdit::Tone(Tone::Warm),
            evidence: Some(42),
        };
        assert_eq!(
            store.review_identity(&policy, attempt, 100),
            Err(IdentityCommitError::Rule(ProposalError::MissingEvidence))
        );
        assert_eq!(store.head().unwrap().sequence, 0);
        let evidence = store
            .commit(&CanonicalCommand::SetState {
                key: "evidence".into(),
                expected_revision: 0,
                value: 1,
            })
            .unwrap()
            .sequence
            .unwrap();
        let result = store
            .review_identity(
                &policy,
                Proposal {
                    base_revision: 1,
                    edit: PersonaEdit::Tone(Tone::Warm),
                    evidence: Some(evidence),
                },
                100,
            )
            .unwrap();
        assert_eq!(result.revision(), 2);
        assert_eq!(store.head().unwrap().state_revision, 1);
        assert_eq!(store.head().unwrap().sequence, 2);
        result
    };
    let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
    assert_eq!(store.identity().unwrap(), revision);
    assert_eq!(
        store.review_identity(
            &policy,
            Proposal {
                base_revision: 2,
                edit: PersonaEdit::Tone(Tone::Formal),
                evidence: Some(1)
            },
            120
        ),
        Err(IdentityCommitError::Rule(ProposalError::Cooldown))
    );
    assert_eq!(store.identity().unwrap().entity(), &entity);
}
