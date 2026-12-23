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

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FollowUpCandidate {
    Form,
    Review {
        opening_sequence: u64,
        revision: u64,
        state: GoalState,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FollowUpPlan {
    Form {
        topic: String,
        priority: u8,
    },
    Review {
        opening_sequence: u64,
        revision: u64,
        action: FollowUpReview,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FollowUpAdvice {
    NoChange,
    Track,
    Wait,
    Resume,
    ReportedResolution,
    Withdraw,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FollowUpReview {
    Suspend,
    Resume,
    RecordResolution,
    Abandon,
}

impl FollowUpReview {
    pub fn select(state: GoalState, advice: FollowUpAdvice) -> Option<Self> {
        match (state, advice) {
            (GoalState::Active, FollowUpAdvice::Wait) => Some(Self::Suspend),
            (GoalState::Suspended, FollowUpAdvice::Resume) => Some(Self::Resume),
            (GoalState::Active | GoalState::Suspended, FollowUpAdvice::ReportedResolution) => {
                Some(Self::RecordResolution)
            }
            (GoalState::Active | GoalState::Suspended, FollowUpAdvice::Withdraw) => {
                Some(Self::Abandon)
            }
            _ => None,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Suspend => "suspend",
            Self::Resume => "resume",
            Self::RecordResolution => "record-resolution",
            Self::Abandon => "abandon",
        }
    }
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
