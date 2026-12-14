use aelia_core::identity::{
    IdentityPolicy, IdentitySnapshot, PersonaEdit, Proposal, ProposalError, Tone,
};
use aelia_domain::EntityId;

#[test]
fn a_low_risk_revision_is_versioned_and_stale_proposals_are_rejected() {
    let entity = EntityId::new("aelia");
    let before = IdentitySnapshot::new(entity.clone());
    let policy = IdentityPolicy::new(60);
    let change = Proposal {
        base_revision: 1,
        edit: PersonaEdit::Tone(Tone::Warm),
        evidence: Some(8),
    };
    let after = policy.review(&before, change.clone(), 100).unwrap();
    assert_eq!(after.entity(), &entity);
    assert_eq!(after.revision(), 2);
    assert_eq!(after.tone(), Tone::Warm);
    assert_eq!(
        policy.review(&after, change, 200),
        Err(ProposalError::StaleRevision)
    );
}

#[test]
fn protected_change_and_unbounded_persona_drift_are_not_applied() {
    let initial = IdentitySnapshot::new(EntityId::new("aelia"));
    let policy = IdentityPolicy::new(60);
    assert_eq!(
        policy.review(
            &initial,
            Proposal {
                base_revision: 1,
                edit: PersonaEdit::ProtectedIdentity,
                evidence: Some(8)
            },
            100
        ),
        Err(ProposalError::OwnerApprovalRequired)
    );
    assert_eq!(
        policy.review(
            &initial,
            Proposal {
                base_revision: 1,
                edit: PersonaEdit::Tone(Tone::Warm),
                evidence: None
            },
            100
        ),
        Err(ProposalError::MissingEvidence)
    );
    let after = policy
        .review(
            &initial,
            Proposal {
                base_revision: 1,
                edit: PersonaEdit::Tone(Tone::Warm),
                evidence: Some(8),
            },
            100,
        )
        .unwrap();
    assert_eq!(
        policy.review(
            &after,
            Proposal {
                base_revision: 2,
                edit: PersonaEdit::Tone(Tone::Formal),
                evidence: Some(9)
            },
            120
        ),
        Err(ProposalError::Cooldown)
    );
}
