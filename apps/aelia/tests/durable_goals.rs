mod support;

use aelia_core::executive::goals::{GoalCommand, GoalError, GoalState};
use aelia_domain::{CanonicalCommand, EntityId};
use aelia_infra::storage::{GoalCommitError, SqliteStore};

#[test]
fn durable_goal_transition_is_revision_checked_and_journaled() {
    let dir = support::private_temp();
    let entity = EntityId::new("fixture");
    let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
    let goal = store
        .goal_command("read-test", 0, GoalCommand::Propose)
        .unwrap();
    assert_eq!(
        (goal.state, goal.revision, goal.sequence),
        (GoalState::Proposed, 1, 1)
    );
    assert_eq!(
        store.goal_command("read-test", 0, GoalCommand::Activate { admitted: true }),
        Err(GoalCommitError::RevisionConflict { actual: 1 })
    );
    drop(store);
    let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
    assert_eq!(store.goal("read-test").unwrap(), Some(goal));
    let active = store
        .goal_command("read-test", 1, GoalCommand::Activate { admitted: true })
        .unwrap();
    assert_eq!((active.state, active.revision), (GoalState::Active, 2));
    assert_eq!(store.head().unwrap().sequence, 2);
}

#[test]
fn durable_goal_rejects_missing_evidence_without_advancing_sequence() {
    let dir = support::private_temp();
    let mut store = SqliteStore::open(dir.path(), &EntityId::new("fixture")).unwrap();
    store
        .goal_command("read-test", 0, GoalCommand::Propose)
        .unwrap();
    store
        .goal_command("read-test", 1, GoalCommand::Activate { admitted: true })
        .unwrap();
    assert_eq!(
        store.goal_command(
            "read-test",
            2,
            GoalCommand::Achieve {
                evidence: Some(100)
            }
        ),
        Err(GoalCommitError::Rule(GoalError::EvidenceRequired))
    );
    assert_eq!(store.head().unwrap().sequence, 2);
    let evidence = store
        .commit(&CanonicalCommand::SetState {
            key: "fixture-record".into(),
            expected_revision: 0,
            value: 7,
        })
        .unwrap()
        .sequence
        .unwrap();
    let goal = store
        .goal_command(
            "read-test",
            2,
            GoalCommand::Achieve {
                evidence: Some(evidence),
            },
        )
        .unwrap();
    assert_eq!(goal.state, GoalState::Achieved { evidence });
    assert_eq!(store.head().unwrap().state_revision, 1);
}
