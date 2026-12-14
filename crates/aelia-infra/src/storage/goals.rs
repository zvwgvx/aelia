use super::SqliteStore;
use aelia_core::goals::{GoalCommand, GoalError, GoalState, reduce};
use aelia_domain::CommitError;
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GoalHead {
    pub state: GoalState,
    pub revision: u64,
    pub sequence: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GoalCommitError {
    Rule(GoalError),
    RevisionConflict { actual: u64 },
    InvalidGoalId,
    Unavailable,
}

impl SqliteStore {
    /// Trusted internal command. An `admitted` or `evidence` field is not a
    /// user-facing authorization token; a coordinator must validate it first.
    pub fn goal_command(
        &mut self,
        goal_id: &str,
        expected_revision: u64,
        command: GoalCommand,
    ) -> Result<GoalHead, GoalCommitError> {
        if !(1..=128).contains(&goal_id.len())
            || !goal_id
                .bytes()
                .all(|ch| ch.is_ascii_alphanumeric() || ch == b'-' || ch == b'_')
        {
            return Err(GoalCommitError::InvalidGoalId);
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(unavailable)?;
        let previous = read(&tx, goal_id)?;
        let revision = previous.map_or(0, |head| head.revision);
        if revision != expected_revision {
            return Err(GoalCommitError::RevisionConflict { actual: revision });
        }
        let state = reduce(previous.map_or(GoalState::Idle, |head| head.state), command)
            .map_err(GoalCommitError::Rule)?;
        let (status, evidence) = match state {
            GoalState::Proposed => ("proposed", None),
            GoalState::Active => ("active", None),
            GoalState::Suspended => ("suspended", None),
            GoalState::Failed => ("failed", None),
            GoalState::Abandoned => ("abandoned", None),
            GoalState::Idle => return Err(GoalCommitError::Unavailable),
            GoalState::Achieved { evidence } => {
                let evidence = i64::try_from(evidence)
                    .map_err(|_| GoalCommitError::Rule(GoalError::EvidenceRequired))?;
                let eligible: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM events WHERE sequence=?1 AND NOT EXISTS(SELECT 1 FROM suppressions WHERE source_sequence=?1))", [evidence], |row| row.get(0)).map_err(unavailable)?;
                if !eligible {
                    return Err(GoalCommitError::Rule(GoalError::EvidenceRequired));
                }
                ("achieved", Some(evidence))
            }
        };
        let revision = revision
            .checked_add(1)
            .ok_or(GoalCommitError::Unavailable)?;
        let sequence: i64 = tx.query_row("UPDATE canonical_head SET sequence=sequence+1 WHERE singleton=1 RETURNING sequence", [], |row| row.get(0)).map_err(unavailable)?;
        let event_id = format!("{}:{sequence}", self.entity.as_str());
        tx.execute("INSERT INTO events(sequence,event_id,schema_version,kind,source,scope,state_revision,identity_revision) SELECT ?1,?2,1,?3,?4,'local',state_revision,identity_revision FROM canonical_head WHERE singleton=1", params![sequence,event_id, format!("goal.{status}"), format!("goal:{goal_id}")]).map_err(unavailable)?;
        tx.execute("INSERT INTO goals VALUES (?1,?2,?3,?4,?5) ON CONFLICT(goal_id) DO UPDATE SET revision=excluded.revision,state=excluded.state,evidence=excluded.evidence,sequence=excluded.sequence", params![goal_id,i64::try_from(revision).map_err(unavailable)?,status,evidence,sequence]).map_err(unavailable)?;
        let outcome = GoalHead {
            state,
            revision,
            sequence: u64::try_from(sequence).map_err(unavailable)?,
        };
        tx.commit().map_err(unavailable)?;
        Ok(outcome)
    }

    pub fn goal(&self, goal_id: &str) -> Result<Option<GoalHead>, GoalCommitError> {
        read(&self.conn, goal_id)
    }
}

fn read(conn: &Connection, goal_id: &str) -> Result<Option<GoalHead>, GoalCommitError> {
    let row = conn
        .query_row(
            "SELECT state, revision, evidence, sequence FROM goals WHERE goal_id=?1",
            [goal_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, Option<i64>>(2)?,
                    row.get::<_, i64>(3)?,
                ))
            },
        )
        .optional()
        .map_err(unavailable)?;
    let Some((state, revision, evidence, sequence)) = row else {
        return Ok(None);
    };
    let state = match state.as_str() {
        "proposed" => GoalState::Proposed,
        "active" => GoalState::Active,
        "suspended" => GoalState::Suspended,
        "failed" => GoalState::Failed,
        "abandoned" => GoalState::Abandoned,
        "achieved" => GoalState::Achieved {
            evidence: u64::try_from(evidence.ok_or(GoalCommitError::Unavailable)?)
                .map_err(unavailable)?,
        },
        _ => return Err(GoalCommitError::Unavailable),
    };
    Ok(Some(GoalHead {
        state,
        revision: u64::try_from(revision).map_err(unavailable)?,
        sequence: u64::try_from(sequence).map_err(unavailable)?,
    }))
}

fn unavailable<E>(_error: E) -> GoalCommitError {
    GoalCommitError::Unavailable
}

impl From<GoalCommitError> for CommitError {
    fn from(error: GoalCommitError) -> Self {
        match error {
            GoalCommitError::RevisionConflict { actual } => Self::RevisionConflict { actual },
            GoalCommitError::Rule(_) | GoalCommitError::InvalidGoalId => Self::InvalidInput,
            GoalCommitError::Unavailable => Self::Unavailable,
        }
    }
}
