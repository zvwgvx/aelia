use aelia_core::executive::goals::{GoalCommand, GoalError, GoalState, reduce};

#[test]
fn a_goal_can_be_suspended_and_resumed_without_changing_intent() {
    let proposed = reduce(GoalState::Idle, GoalCommand::Propose).unwrap();
    let running = reduce(proposed, GoalCommand::Activate { admitted: true }).unwrap();
    assert_eq!(running, GoalState::Active);
    let resting = reduce(running, GoalCommand::Suspend).unwrap();
    assert_eq!(resting, GoalState::Suspended);
    assert_eq!(
        reduce(resting, GoalCommand::Activate { admitted: false }),
        Err(GoalError::AdmissionRequired)
    );
    assert_eq!(
        reduce(resting, GoalCommand::Activate { admitted: true }),
        Ok(GoalState::Active)
    );
}

#[test]
fn goals_are_not_achieved_without_matching_evidence_and_do_not_reopen() {
    let active = GoalState::Active;
    assert_eq!(
        reduce(active, GoalCommand::Achieve { evidence: None }),
        Err(GoalError::EvidenceRequired)
    );
    let done = reduce(active, GoalCommand::Achieve { evidence: Some(41) }).unwrap();
    assert_eq!(done, GoalState::Achieved { evidence: 41 });
    assert_eq!(
        reduce(done, GoalCommand::Activate { admitted: true }),
        Err(GoalError::InvalidTransition)
    );
}

#[test]
fn abandonment_is_terminal_even_if_a_late_outcome_has_evidence() {
    let state = reduce(GoalState::Active, GoalCommand::Abandon).unwrap();
    assert_eq!(state, GoalState::Abandoned);
    assert_eq!(
        reduce(state, GoalCommand::Achieve { evidence: Some(7) }),
        Err(GoalError::InvalidTransition)
    );
}
