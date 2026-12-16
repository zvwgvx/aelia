//! Pure goal transitions. `admitted` and `evidence` are outputs of trusted
//! coordinator validation, not authority granted by an engine proposal.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GoalState {
    Idle,
    Proposed,
    Active,
    Suspended,
    Achieved { evidence: u64 },
    Failed,
    Abandoned,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GoalCommand {
    Propose,
    Activate { admitted: bool },
    Suspend,
    Achieve { evidence: Option<u64> },
    Fail,
    Abandon,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GoalError {
    InvalidTransition,
    AdmissionRequired,
    EvidenceRequired,
}

pub fn reduce(state: GoalState, command: GoalCommand) -> Result<GoalState, GoalError> {
    use GoalCommand as Cmd;
    use GoalState as State;
    match (state, command) {
        (State::Idle, Cmd::Propose) => Ok(State::Proposed),
        (State::Proposed | State::Suspended, Cmd::Activate { admitted: true }) => Ok(State::Active),
        (State::Proposed | State::Suspended, Cmd::Activate { admitted: false }) => {
            Err(GoalError::AdmissionRequired)
        }
        (State::Active, Cmd::Suspend) => Ok(State::Suspended),
        (
            State::Active,
            Cmd::Achieve {
                evidence: Some(evidence),
            },
        ) if evidence > 0 => Ok(State::Achieved { evidence }),
        (State::Active, Cmd::Achieve { .. }) => Err(GoalError::EvidenceRequired),
        (State::Active | State::Suspended | State::Proposed, Cmd::Fail) => Ok(State::Failed),
        (State::Proposed | State::Active | State::Suspended, Cmd::Abandon) => Ok(State::Abandoned),
        _ => Err(GoalError::InvalidTransition),
    }
}
