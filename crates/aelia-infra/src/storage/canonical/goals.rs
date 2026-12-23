use crate::storage::SqliteStore;
use aelia_core::executive::goals::{
    FollowUpCandidate, FollowUpPlan, FollowUpReview, GoalCommand, GoalError, GoalState, reduce,
};
use aelia_domain::{CommitError, EntityId};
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

pub(in crate::storage) const FOLLOW_UP_INITIATOR: &str = "self-report-follow-up";
const FOLLOW_UP_REVIEW_BUDGET: u16 = 4;

fn follow_up_id(opening_sequence: u64) -> String {
    format!("self-follow-up-{opening_sequence}")
}

impl SqliteStore {
    pub fn follow_up_candidate(
        &self,
        opening_sequence: u64,
        now: u64,
    ) -> Result<Option<FollowUpCandidate>, GoalCommitError> {
        let id = follow_up_id(opening_sequence);
        let eligible: bool = self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM goals WHERE goal_id=?1 AND initiator=?2 AND criterion_sequence=?3
                AND state IN ('active','suspended') AND review_budget>0 AND deadline_ms>?4)",
            params![id, FOLLOW_UP_INITIATOR, i64::try_from(opening_sequence).map_err(unavailable)?, i64::try_from(now).map_err(unavailable)?],
            |row| row.get(0),
        ).map_err(unavailable)?;
        if !eligible
            || !evidence_allowed(
                &self.conn,
                i64::try_from(opening_sequence).map_err(unavailable)?,
            )?
        {
            return Ok(None);
        }
        let head = read(&self.conn, &id)?.ok_or(GoalCommitError::Unavailable)?;
        Ok(Some(FollowUpCandidate::Review {
            opening_sequence,
            revision: head.revision,
            state: head.state,
        }))
    }

    pub fn may_open_follow_up(&self, now: u64, limit: u16) -> Result<bool, GoalCommitError> {
        can_open_follow_up(&self.conn, now, limit)
    }

    pub fn propose_goal(
        &mut self,
        id: &str,
        spec: GoalSpec,
        now: u64,
    ) -> Result<GoalHead, GoalCommitError> {
        validate_id(id)?;
        if id.starts_with("self-follow-up-")
            || !aelia_domain::valid_perception_id(&spec.initiator)
            || spec.initiator == FOLLOW_UP_INITIATOR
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
        let due = self.conn.prepare("SELECT goal_id,revision,criterion_sequence, initiator IS ?2 FROM goals
            WHERE deadline_ms<=?1 AND state IN ('proposed','active','suspended') ORDER BY deadline_ms,priority DESC,sequence LIMIT 16")
            .and_then(|mut statement|statement.query_map(params![now, FOLLOW_UP_INITIATOR],|row|Ok((row.get::<_,String>(0)?,row.get::<_,i64>(1)?,row.get::<_,Option<i64>>(2)?,row.get::<_,bool>(3)?)))?.collect::<rusqlite::Result<Vec<_>>>()).map_err(unavailable)?;
        if due.is_empty() {
            return Ok(());
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(unavailable)?;
        for (id, revision, opening, managed) in due {
            let failed = apply_goal(
                &tx,
                &self.entity,
                &id,
                u64::try_from(revision).map_err(unavailable)?,
                GoalCommand::Fail,
            )?;
            if managed {
                link_follow_up(
                    &tx,
                    failed.sequence,
                    u64::try_from(opening.ok_or(GoalCommitError::Unavailable)?)
                        .map_err(unavailable)?,
                    now,
                    "follow-up-deadline",
                )?;
            }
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
        if goal_id.starts_with("self-follow-up-") && command == GoalCommand::Propose {
            return Err(GoalCommitError::InvalidGoalId);
        }
        let tx = rusqlite::Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)
            .map_err(unavailable)?;
        if managed_follow_up(&tx, goal_id)?
            && !matches!(command, GoalCommand::Abandon | GoalCommand::Fail)
        {
            return Err(GoalCommitError::Rule(GoalError::InvalidTransition));
        }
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

fn managed_follow_up(conn: &Connection, id: &str) -> Result<bool, GoalCommitError> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM goals WHERE goal_id=?1 AND initiator=?2)",
        params![id, FOLLOW_UP_INITIATOR],
        |row| row.get(0),
    )
    .map_err(unavailable)
}

pub(in crate::storage) fn can_open_follow_up(
    conn: &Connection,
    now: u64,
    limit: u16,
) -> Result<bool, GoalCommitError> {
    if limit == 0 {
        return Ok(false);
    }
    conn.query_row(
        "SELECT NOT EXISTS(SELECT 1 FROM goals WHERE initiator=?1
           AND state IN ('active','suspended') AND deadline_ms>?2 LIMIT 1 OFFSET ?3)",
        params![
            FOLLOW_UP_INITIATOR,
            i64::try_from(now).map_err(unavailable)?,
            limit - 1
        ],
        |row| row.get(0),
    )
    .map_err(unavailable)
}

pub(in crate::storage) fn adopt_follow_up(
    conn: &Connection,
    entity: &EntityId,
    plan: &FollowUpPlan,
    trigger: u64,
    now: u64,
    deadline: u64,
) -> Result<(), GoalCommitError> {
    let (trigger_sql, now_sql) = (
        i64::try_from(trigger).map_err(unavailable)?,
        i64::try_from(now).map_err(unavailable)?,
    );
    if !evidence_allowed(conn, trigger_sql)? {
        return Err(GoalCommitError::Rule(GoalError::EvidenceRequired));
    }
    match *plan {
        FollowUpPlan::Form {
            ref topic,
            priority,
        } => {
            if deadline <= now
                || priority > 100
                || !aelia_core::cognition::valid_semantic_topic(topic)
            {
                return Err(GoalCommitError::Rule(GoalError::InvalidTransition));
            }
            let id = follow_up_id(trigger);
            let proposed = apply_goal(conn, entity, &id, 0, GoalCommand::Propose)?;
            conn.execute(
                "UPDATE goals SET initiator=?1,priority=?2,deadline_ms=?3,criterion_sequence=?4,review_budget=?5 WHERE goal_id=?6",
                params![FOLLOW_UP_INITIATOR, priority, i64::try_from(deadline).map_err(unavailable)?, trigger_sql, FOLLOW_UP_REVIEW_BUDGET, id],
            ).map_err(unavailable)?;
            link_follow_up(
                conn,
                proposed.sequence,
                trigger,
                now_sql,
                &format!("track-reported-resolution:{topic}"),
            )?;
            let active = apply_goal(
                conn,
                entity,
                &id,
                proposed.revision,
                GoalCommand::Activate { admitted: true },
            )?;
            link_follow_up(
                conn,
                active.sequence,
                trigger,
                now_sql,
                "admit-internal-follow-up",
            )?;
        }
        FollowUpPlan::Review {
            opening_sequence,
            revision,
            action,
        } => {
            let id = follow_up_id(opening_sequence);
            let opening = i64::try_from(opening_sequence).map_err(unavailable)?;
            if opening >= trigger_sql || !evidence_allowed(conn, opening)? {
                return Err(GoalCommitError::Rule(GoalError::EvidenceRequired));
            }
            let head = read(conn, &id)?.ok_or(GoalCommitError::Unavailable)?;
            if head.revision != revision {
                return Err(GoalCommitError::RevisionConflict {
                    actual: head.revision,
                });
            }
            let consumed = conn.execute(
                "UPDATE goals SET review_budget=review_budget-1 WHERE goal_id=?1 AND initiator=?2 AND criterion_sequence=?3
                 AND state IN ('active','suspended') AND deadline_ms>?4 AND review_budget>0",
                params![id, FOLLOW_UP_INITIATOR, opening, now_sql],
            ).map_err(unavailable)?;
            if consumed != 1 {
                return Err(GoalCommitError::Busy);
            }
            let mut head = head;
            let command = match action {
                FollowUpReview::Suspend => GoalCommand::Suspend,
                FollowUpReview::Resume => GoalCommand::Activate { admitted: true },
                FollowUpReview::Abandon => GoalCommand::Abandon,
                FollowUpReview::RecordResolution => {
                    if head.state == GoalState::Suspended {
                        head = apply_goal(
                            conn,
                            entity,
                            &id,
                            head.revision,
                            GoalCommand::Activate { admitted: true },
                        )?;
                        link_follow_up(
                            conn,
                            head.sequence,
                            trigger,
                            now_sql,
                            "resume-for-reported-resolution",
                        )?;
                    }
                    GoalCommand::Achieve {
                        evidence: Some(trigger),
                    }
                }
            };
            let result = apply_goal(conn, entity, &id, head.revision, command)?;
            link_follow_up(conn, result.sequence, trigger, now_sql, action.as_str())?;
        }
    }
    Ok(())
}

fn link_follow_up(
    conn: &Connection,
    sequence: u64,
    trigger: u64,
    now: i64,
    reason: &str,
) -> Result<(), GoalCommitError> {
    let updated = conn
        .execute(
            "UPDATE events SET entity_id=(SELECT entity_id FROM canonical_head WHERE singleton=1),
         observed_at=?3,occurred_at=?3,source_kind=?4,verification='validated_proposal',
         causation_id=(SELECT event_id FROM events WHERE sequence=?2),
         context_ref=(SELECT context_ref FROM events WHERE sequence=?2)
         WHERE sequence=?1",
            params![
                i64::try_from(sequence).map_err(unavailable)?,
                i64::try_from(trigger).map_err(unavailable)?,
                now,
                reason
            ],
        )
        .map_err(unavailable)?;
    if updated != 1 {
        return Err(GoalCommitError::Unavailable);
    }
    Ok(())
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
            let (criterion, follow_up): (Option<i64>, bool) = tx
                .query_row(
                    "SELECT criterion_sequence, initiator IS ?2 FROM goals WHERE goal_id=?1",
                    params![goal_id, FOLLOW_UP_INITIATOR],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(unavailable)?;
            if (!follow_up && criterion.is_some_and(|criterion| criterion != evidence))
                || (follow_up && criterion.is_none_or(|opening| opening >= evidence))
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
