use crate::storage::SqliteStore;
use aelia_core::executive::goals::{GoalCommand, GoalError, GoalState, reduce};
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
    Busy,
    Unavailable,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GoalSpec {
    pub initiator: String,
    pub priority: i16,
    pub deadline_ms: Option<u64>,
    pub criterion_sequence: Option<u64>,
    pub review_budget: u16,
}

impl SqliteStore {
    pub fn propose_goal(
        &mut self,
        id: &str,
        spec: GoalSpec,
        now: u64,
    ) -> Result<GoalHead, GoalCommitError> {
        validate_id(id)?;
        if !aelia_domain::valid_perception_id(&spec.initiator)
            || spec.review_budget == 0
            || spec.review_budget > 32
            || spec.deadline_ms.is_some_and(|deadline| deadline <= now)
        {
            return Err(GoalCommitError::Rule(GoalError::InvalidTransition));
        }
        let tx = rusqlite::Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)
            .map_err(unavailable)?;
        self.admit_storage(1, crate::storage::pressure::WRITE_HEADROOM_BYTES)
            .map_err(admission_error)?;
        if let Some(evidence) = spec.criterion_sequence
            && !evidence_allowed(&tx, i64::try_from(evidence).map_err(unavailable)?)?
        {
            return Err(GoalCommitError::Rule(GoalError::EvidenceRequired));
        }
        let outcome = apply_goal(&tx, &self.entity, id, 0, GoalCommand::Propose)?;
        tx.execute("UPDATE goals SET initiator=?1,priority=?2,deadline_ms=?3,criterion_sequence=?4,review_budget=?5 WHERE goal_id=?6",
            params![spec.initiator,spec.priority,spec.deadline_ms.map(i64::try_from).transpose().map_err(unavailable)?,
                spec.criterion_sequence.map(i64::try_from).transpose().map_err(unavailable)?,spec.review_budget,id]).map_err(unavailable)?;
        self.check_storage_commit(crate::storage::pressure::WRITE_HEADROOM_BYTES)
            .map_err(admission_error)?;
        tx.commit().map_err(unavailable)?;
        Ok(outcome)
    }

    pub fn expire_goals(&mut self, now_ms: u64) -> Result<(), GoalCommitError> {
        let now = i64::try_from(now_ms).map_err(unavailable)?;
        let due = self.conn.prepare("SELECT goal_id,revision FROM goals WHERE deadline_ms<=?1 AND state IN ('proposed','active','suspended') ORDER BY deadline_ms,priority DESC LIMIT 16")
            .and_then(|mut statement|statement.query_map([now],|row|Ok((row.get::<_,String>(0)?,row.get::<_,i64>(1)?)))?.collect::<rusqlite::Result<Vec<_>>>()).map_err(unavailable)?;
        if due.is_empty() {
            return Ok(());
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(unavailable)?;
        for (id, revision) in due {
            apply_goal(
                &tx,
                &self.entity,
                &id,
                u64::try_from(revision).map_err(unavailable)?,
                GoalCommand::Fail,
            )?;
        }
        tx.commit().map_err(unavailable)
    }
    /// Trusted internal command. An `admitted` or `evidence` field is not a
    /// user-facing authorization token; a coordinator must validate it first.
    pub fn goal_command(
        &mut self,
        goal_id: &str,
        expected_revision: u64,
        command: GoalCommand,
    ) -> Result<GoalHead, GoalCommitError> {
        validate_id(goal_id)?;
        let tx = rusqlite::Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)
            .map_err(unavailable)?;
        let new_work = matches!(command, GoalCommand::Propose | GoalCommand::Activate { .. });
        if new_work {
            self.admit_storage(1, crate::storage::pressure::WRITE_HEADROOM_BYTES)
                .map_err(admission_error)?;
        }
        let outcome = apply_goal(&tx, &self.entity, goal_id, expected_revision, command)?;
        if new_work {
            self.check_storage_commit(crate::storage::pressure::WRITE_HEADROOM_BYTES)
                .map_err(admission_error)?;
        }
        tx.commit().map_err(unavailable)?;
        Ok(outcome)
    }

    pub fn goal(&self, goal_id: &str) -> Result<Option<GoalHead>, GoalCommitError> {
        read(&self.conn, goal_id)
    }
}

fn validate_id(id: &str) -> Result<(), GoalCommitError> {
    if !(1..=128).contains(&id.len())
        || !id
            .bytes()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, b'-' | b'_'))
    {
        return Err(GoalCommitError::InvalidGoalId);
    }
    Ok(())
}

fn evidence_allowed(conn: &Connection, sequence: i64) -> Result<bool, GoalCommitError> {
    conn.query_row("SELECT EXISTS(SELECT 1 FROM events WHERE sequence=?1 AND visibility='local' AND NOT EXISTS(SELECT 1 FROM suppressions WHERE source_sequence=?1))",[sequence],|row|row.get(0)).map_err(unavailable)
}

fn apply_goal(
    tx: &Connection,
    entity: &aelia_domain::EntityId,
    goal_id: &str,
    expected_revision: u64,
    command: GoalCommand,
) -> Result<GoalHead, GoalCommitError> {
    let previous = read(tx, goal_id)?;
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
            let criterion: Option<i64> = tx
                .query_row(
                    "SELECT criterion_sequence FROM goals WHERE goal_id=?1",
                    [goal_id],
                    |row| row.get(0),
                )
                .map_err(unavailable)?;
            if criterion.is_some_and(|criterion| criterion != evidence)
                || !evidence_allowed(tx, evidence)?
            {
                return Err(GoalCommitError::Rule(GoalError::EvidenceRequired));
            }
            ("achieved", Some(evidence))
        }
    };
    let revision = revision
        .checked_add(1)
        .ok_or(GoalCommitError::Unavailable)?;
    let sequence: i64 = tx
        .query_row(
            "UPDATE canonical_head SET sequence=sequence+1 WHERE singleton=1 RETURNING sequence",
            [],
            |row| row.get(0),
        )
        .map_err(unavailable)?;
    let event_id = format!("{}:{sequence}", entity.as_str());
    tx.execute("INSERT INTO events(sequence,event_id,schema_version,kind,source,scope,state_revision,identity_revision) SELECT ?1,?2,1,?3,?4,'local',state_revision,identity_revision FROM canonical_head WHERE singleton=1", params![sequence,event_id, format!("goal.{status}"), format!("goal:{goal_id}")]).map_err(unavailable)?;
    tx.execute("INSERT INTO goals(goal_id,revision,state,evidence,sequence) VALUES (?1,?2,?3,?4,?5) ON CONFLICT(goal_id) DO UPDATE SET revision=excluded.revision,state=excluded.state,evidence=excluded.evidence,sequence=excluded.sequence", params![goal_id,i64::try_from(revision).map_err(unavailable)?,status,evidence,sequence]).map_err(unavailable)?;
    let outcome = GoalHead {
        state,
        revision,
        sequence: u64::try_from(sequence).map_err(unavailable)?,
    };
    Ok(outcome)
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

fn admission_error(error: CommitError) -> GoalCommitError {
    if error == CommitError::Busy {
        GoalCommitError::Busy
    } else {
        GoalCommitError::Unavailable
    }
}

impl From<GoalCommitError> for CommitError {
    fn from(error: GoalCommitError) -> Self {
        match error {
            GoalCommitError::RevisionConflict { actual } => Self::RevisionConflict { actual },
            GoalCommitError::Rule(_) | GoalCommitError::InvalidGoalId => Self::InvalidInput,
            GoalCommitError::Busy => Self::Busy,
            GoalCommitError::Unavailable => Self::Unavailable,
        }
    }
}
